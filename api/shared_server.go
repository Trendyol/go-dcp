package api

import (
	"cmp"
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"net"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"

	dcp "github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/metric"
	"github.com/Trendyol/go-dcp/models"
	"github.com/ansrivas/fiberprometheus/v2"
	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/adaptor"
	"github.com/gofiber/fiber/v2/middleware/pprof"
	fiberrecover "github.com/gofiber/fiber/v2/middleware/recover"
	"github.com/prometheus/client_golang/prometheus"
	promcollectors "github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	dto "github.com/prometheus/client_model/go"
)

const disambiguatorLabelName = "dcp_instance"

type sharedServerKey struct {
	bindAddress string
	port        int
}

var (
	sharedServersMu sync.Mutex
	sharedServers   = map[sharedServerKey]*sharedServer{}
)

type compositeRegistry struct {
	prometheus.Registerer
	server *sharedServer
}

type gatherOutcome struct {
	mfs []*dto.MetricFamily
	err error
}

func gatherSafe(g prometheus.Gatherer) (out gatherOutcome) {
	defer func() {
		if rec := recover(); rec != nil {
			logger.Log.Error("panic while gathering prometheus metrics", "panic", rec)
			out = gatherOutcome{err: fmt.Errorf("metric gather panic: %v", rec)}
		}
	}()
	mfs, err := g.Gather()
	return gatherOutcome{mfs: mfs, err: err}
}

func filterMetricFamiliesExcluding(candidate []*dto.MetricFamily, existing []gatherOutcome) []*dto.MetricFamily {
	if len(candidate) == 0 {
		return candidate
	}
	seen := make(map[string]struct{})
	for i := range existing {
		for _, mf := range existing[i].mfs {
			if mf != nil && mf.GetName() != "" {
				seen[mf.GetName()] = struct{}{}
			}
		}
	}
	if len(seen) == 0 {
		return candidate
	}
	filtered := make([]*dto.MetricFamily, 0, len(candidate))
	for _, mf := range candidate {
		if mf == nil {
			continue
		}
		if _, dup := seen[mf.GetName()]; dup {
			continue
		}
		filtered = append(filtered, mf)
	}
	return filtered
}

func (r *compositeRegistry) Gather() ([]*dto.MetricFamily, error) {
	gatherers, defaultGatherer, release := r.server.snapshotGatherers()
	defer release()

	total := len(gatherers)
	if defaultGatherer != nil {
		total++
	}
	if total == 0 {
		return nil, nil
	}
	if total == 1 && defaultGatherer == nil {
		return prometheus.Gatherers(gatherers).Gather()
	}

	outcomes := make([]gatherOutcome, total)
	var wg sync.WaitGroup
	for i, g := range gatherers {
		wg.Add(1)
		go func(idx int, gatherer prometheus.Gatherer) {
			defer wg.Done()
			outcomes[idx] = gatherSafe(gatherer)
		}(i, g)
	}
	if defaultGatherer != nil {
		defaultIdx := len(gatherers)
		wg.Add(1)
		go func() {
			defer wg.Done()
			outcomes[defaultIdx] = gatherSafe(defaultGatherer)
		}()
	}
	wg.Wait()

	if defaultGatherer != nil {
		defaultIdx := len(gatherers)
		outcomes[defaultIdx].mfs = filterMetricFamiliesExcluding(outcomes[defaultIdx].mfs, outcomes[:defaultIdx])
	}

	preGathered := make(prometheus.Gatherers, len(outcomes))
	for i := range outcomes {
		res := outcomes[i]
		preGathered[i] = prometheus.GathererFunc(func() ([]*dto.MetricFamily, error) {
			return res.mfs, res.err
		})
	}
	return preGathered.Gather()
}

type sharedServer struct {
	app           *fiber.App
	baseRegistry  *prometheus.Registry
	listener      net.Listener
	serveDoneCh   chan struct{}
	serveDoneOnce sync.Once
	instances     []*api
	metricPaths   map[string]int
	bindAddress   string
	mu            sync.RWMutex
	port          int
	nextInstance  int
	shared        bool
	started       bool
	stopped       bool
}

func acquireServerForInstance(inst *api, cfg *dcp.Dcp) *sharedServer {
	port := 0
	bindAddr := ""
	if cfg != nil {
		port = cfg.API.Port
		bindAddr = strings.TrimSpace(cfg.API.BindAddress)
	}

	if port <= 0 {
		srv := newSharedServer(port, cfg, false)
		srv.mu.Lock()
		srv.attachLocked(inst, cfg)
		srv.mu.Unlock()
		return srv
	}

	key := sharedServerKey{bindAddress: bindAddr, port: port}
	sharedServersMu.Lock()
	defer sharedServersMu.Unlock()

	if srv, exists := sharedServers[key]; exists {
		srv.mu.Lock()
		if !srv.stopped {
			srv.attachLocked(inst, cfg)
			srv.mu.Unlock()
			return srv
		}
		srv.mu.Unlock()
	}

	srv := newSharedServer(port, cfg, true)
	sharedServers[key] = srv

	srv.mu.Lock()
	srv.attachLocked(inst, cfg)
	srv.mu.Unlock()

	return srv
}

func newSharedServer(port int, initialCfg *dcp.Dcp, shared bool) *sharedServer {
	app := fiber.New(fiber.Config{
		DisableStartupMessage: true,
		ReadTimeout:           defaultAPIReadTimeout,
		WriteTimeout:          defaultAPIWriteTimeout,
		IdleTimeout:           defaultAPIIdleTimeout,
		BodyLimit:             defaultAPIBodyLimit,
	})
	app.Use(fiberrecover.New())

	baseRegistry := prometheus.NewRegistry()
	_ = baseRegistry.Register(promcollectors.NewGoCollector())
	_ = baseRegistry.Register(promcollectors.NewProcessCollector(promcollectors.ProcessCollectorOpts{}))

	bindAddr := ""
	if initialCfg != nil {
		bindAddr = strings.TrimSpace(initialCfg.API.BindAddress)
	}
	srv := &sharedServer{
		app:          app,
		baseRegistry: baseRegistry,
		serveDoneCh:  make(chan struct{}),
		metricPaths:  make(map[string]int),
		bindAddress:  bindAddr,
		port:         port,
		nextInstance: 1,
		shared:       shared,
	}

	compReg := &compositeRegistry{
		Registerer: baseRegistry,
		server:     srv,
	}

	primaryMetricPath := normalizeMetricPath(initialCfg)
	serviceName := ""
	if initialCfg != nil {
		serviceName = initialCfg.Dcp.Group.Name
	}

	promHandler := adaptor.HTTPHandler(promhttp.HandlerFor(compReg, promhttp.HandlerOpts{
		EnableOpenMetrics: true,
		ErrorHandling:     promhttp.ContinueOnError,
		ErrorLog:          promErrorLogger{},
	}))

	fiberPrometheus := fiberprometheus.NewWithRegistry(compReg, serviceName, "http", "", nil)
	fiberPrometheus.SetSkipPaths([]string{primaryMetricPath})
	// Serve all registered metric paths through exact-match middleware before
	// fiberPrometheus and API routes so metric.path is never interpreted as a
	// Fiber route pattern and detaching one path never shadows another.
	app.Use(func(c *fiber.Ctx) error {
		if c.Method() == fiber.MethodGet && srv.hasMetricPath(canonicalMetricPath(c.Path())) {
			return promHandler(c)
		}
		return c.Next()
	})
	logger.Log.Info("metric middleware registered", "path", primaryMetricPath)

	app.Use(fiberPrometheus.Middleware)

	app.Use(srv.authMiddleware)

	pprofHandler := pprof.New()
	app.Use(func(c *fiber.Ctx) error {
		if strings.HasPrefix(c.Path(), "/debug/pprof") && srv.hasDebugInstance() {
			return pprofHandler(c)
		}
		return c.Next()
	})

	app.Get("/status", srv.handleStatus)
	app.Get("/livez", srv.handleLivez)
	app.Get("/readyz", srv.handleReadyz)
	app.Get("/rebalance", srv.handleRebalance)
	app.Post("/rebalance", srv.handleRebalance)
	app.Get("/states/offset", srv.handleOffset)
	app.Get("/states/followers", srv.handleFollowers)
	app.Get("/states/lag", srv.handleLag)
	app.Post("/checkpoints/reset", srv.handleCheckpointReset)
	app.Put("/membership/info", srv.handleMembershipInfo)

	return srv
}

func canonicalAPIPath(raw string) string {
	if raw == "" {
		return "/"
	}
	cleaned := raw
	if !strings.HasPrefix(cleaned, "/") {
		cleaned = "/" + cleaned
	}
	cleaned = path.Clean(cleaned)
	if len(cleaned) > 1 {
		cleaned = strings.TrimRight(cleaned, "/")
		if cleaned == "" {
			return "/"
		}
	}
	return strings.ToLower(cleaned)
}

func protectedRouteSpec(canon string) (protected bool, processWide bool, predicate func(*api) bool) {
	if canon == "/debug/pprof" || strings.HasPrefix(canon, "/debug/pprof/") {
		return true, true, (*api).isDebug
	}
	switch canon {
	case "/rebalance":
		return true, false, nil
	case "/membership/info":
		return true, false, (*api).isDynamicMembership
	case "/checkpoints/reset", "/states/offset", "/states/followers", "/states/lag":
		return true, false, (*api).isDebug
	default:
		return false, false, nil
	}
}

func (s *sharedServer) hasAnyAuthToken() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, inst := range s.instances {
		if inst.config != nil && inst.config.API.AuthToken != "" {
			return true
		}
	}
	return false
}

func extractBearerToken(c *fiber.Ctx) ([]byte, bool) {
	authHeader := c.Get(fiber.HeaderAuthorization)
	const prefix = "Bearer "
	if len(authHeader) <= len(prefix) || !strings.EqualFold(authHeader[:len(prefix)], prefix) {
		return nil, false
	}
	return []byte(authHeader[len(prefix):]), true
}

func rejectUnauthorized(c *fiber.Ctx) error {
	c.Set(fiber.HeaderWWWAuthenticate, "Bearer")
	return c.Status(fiber.StatusUnauthorized).SendString("unauthorized")
}

func (s *sharedServer) authMiddleware(c *fiber.Ctx) error {
	canon := canonicalAPIPath(c.Path())
	protected, processWide, predicate := protectedRouteSpec(canon)
	if !protected {
		return c.Next()
	}

	var (
		targets []*api
		release func()
	)
	if processWide {
		// Process-wide routes (e.g. /debug/pprof/*) ignore ?instance=/?group=/?bucket=
		// when served, so authorize against every matching instance on the server.
		targets, release = s.snapshotInstances(predicate)
	} else {
		targets, release = s.matchingInstances(c, predicate)
	}
	defer release()

	if len(targets) == 0 {
		// If any instance on this server configures auth, do not let unauthenticated
		// callers probe route/instance existence.
		if !s.hasAnyAuthToken() {
			return c.Next()
		}
		got, ok := extractBearerToken(c)
		if !ok {
			return rejectUnauthorized(c)
		}
		s.mu.RLock()
		matchedAny := false
		for _, inst := range s.instances {
			if inst.config != nil && inst.config.API.AuthToken != "" &&
				subtle.ConstantTimeCompare(got, []byte(inst.config.API.AuthToken)) == 1 {
				matchedAny = true
				break
			}
		}
		s.mu.RUnlock()
		if !matchedAny {
			return rejectUnauthorized(c)
		}
		return c.Next()
	}

	// Collect all distinct non-empty tokens across the targeted instances. Every
	// targeted instance's configured token must match the presented Bearer token
	// so one co-hosted instance's token cannot authorize requests against another.
	var required []string
	for _, inst := range targets {
		if inst.config != nil && inst.config.API.AuthToken != "" {
			required = append(required, inst.config.API.AuthToken)
		}
	}
	if len(required) == 0 {
		return c.Next()
	}
	got, ok := extractBearerToken(c)
	if !ok {
		return rejectUnauthorized(c)
	}
	for _, expected := range required {
		if subtle.ConstantTimeCompare(got, []byte(expected)) != 1 {
			return rejectUnauthorized(c)
		}
	}
	return c.Next()
}

type promErrorLogger struct{}

func (promErrorLogger) Println(v ...interface{}) {
	logger.Log.Warn("prometheus metrics gather warning", "error", fmt.Sprint(v...))
}

var builtInMetricVariableLabels = map[string]struct{}{
	"type":     {},
	"status":   {},
	"reason":   {},
	"op":       {},
	"strategy": {},
	"vbId":     {},
	"address":  {},
	"is_dcp":   {},
}

const defaultMetricPath = "/metrics"

func canonicalMetricPath(path string) string {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return defaultMetricPath
	}
	if !strings.HasPrefix(trimmed, "/") {
		trimmed = "/" + trimmed
	}
	if len(trimmed) > 1 {
		trimmed = strings.TrimRight(trimmed, "/")
		if trimmed == "" {
			return "/"
		}
	}
	return strings.ToLower(trimmed)
}

func normalizeMetricPath(cfg *dcp.Dcp) string {
	if cfg == nil {
		return defaultMetricPath
	}
	return canonicalMetricPath(cfg.Metric.Path)
}

func resolveMetricLabels(cfg *dcp.Dcp) prometheus.Labels {
	labels := prometheus.Labels{}
	if cfg == nil {
		return labels
	}
	if cfg.BucketName != "" {
		labels["bucket"] = cfg.BucketName
	}
	if cfg.Dcp.Group.Name != "" {
		labels["group"] = cfg.Dcp.Group.Name
	}
	for k, v := range cfg.Metric.Labels {
		labels[k] = v
	}
	return labels
}

func labelsFingerprint(labels prometheus.Labels) string {
	if len(labels) == 0 {
		return ""
	}
	keys := make([]string, 0, len(labels))
	for k, v := range labels {
		if v == "" {
			continue
		}
		if _, isBuiltInVar := builtInMetricVariableLabels[k]; isBuiltInVar {
			continue
		}
		keys = append(keys, k)
	}
	slices.Sort(keys)

	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteByte('\x00')
		}
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(labels[k])
	}
	return b.String()
}

func baseInstanceID(labels prometheus.Labels) string {
	bucket := labels["bucket"]
	group := labels["group"]
	switch {
	case bucket != "" && group != "":
		return bucket + "/" + group
	case group != "":
		return group
	case bucket != "":
		return bucket
	default:
		return "default"
	}
}

func (s *sharedServer) hasFingerprintLocked(fp string) bool {
	for _, existing := range s.instances {
		if existing.labelFingerprint == fp {
			return true
		}
	}
	return false
}

func (s *sharedServer) hasInstanceIDLocked(id string) bool {
	for _, existing := range s.instances {
		if existing.instanceID == id {
			return true
		}
	}
	return false
}

func (s *sharedServer) attachLocked(inst *api, cfg *dcp.Dcp) {
	labels := resolveMetricLabels(cfg)
	fp := labelsFingerprint(labels)

	if s.hasFingerprintLocked(fp) {
		existingVal, hasExisting := labels[disambiguatorLabelName]
		for {
			s.nextInstance++
			candidate := strconv.Itoa(s.nextInstance)
			if hasExisting && existingVal != "" {
				candidate = fmt.Sprintf("%s-%d", existingVal, s.nextInstance)
			}
			labels[disambiguatorLabelName] = candidate
			fp = labelsFingerprint(labels)
			if !s.hasFingerprintLocked(fp) {
				break
			}
		}
		logger.Log.Warn(
			"duplicate metric labels detected on shared api server, assigning disambiguator label",
			"port", s.port,
			"label", disambiguatorLabelName,
			"value", labels[disambiguatorLabelName],
		)
	}

	id := baseInstanceID(labels)
	if s.hasInstanceIDLocked(id) {
		for n := 2; ; n++ {
			candidate := fmt.Sprintf("%s#%d", id, n)
			if !s.hasInstanceIDLocked(candidate) {
				id = candidate
				break
			}
		}
	}

	inst.metricLabels = labels
	inst.labelFingerprint = fp
	inst.instanceID = id
	inst.metricPath = normalizeMetricPath(cfg)
	inst.gatherer = metric.NewLabeledGatherer(inst.registry, labels)

	s.instances = append(s.instances, inst)
	s.metricPaths[inst.metricPath]++
}

func (s *sharedServer) hasInstanceLocked(target *api) bool {
	return slices.Contains(s.instances, target)
}

func (s *sharedServer) closeServeDone() {
	s.serveDoneOnce.Do(func() {
		close(s.serveDoneCh)
	})
}

func (s *sharedServer) listenAddress() string {
	if s.bindAddress == "" {
		return fmt.Sprintf(":%d", s.port)
	}
	return net.JoinHostPort(s.bindAddress, strconv.Itoa(s.port))
}

func (s *sharedServer) serverKey() sharedServerKey {
	return sharedServerKey{bindAddress: s.bindAddress, port: s.port}
}

func (s *sharedServer) evictFailedSharedServer() {
	if !s.shared {
		return
	}
	key := s.serverKey()
	sharedServersMu.Lock()
	s.mu.Lock()
	if !s.started && sharedServers[key] == s {
		delete(sharedServers, key)
	}
	s.mu.Unlock()
	sharedServersMu.Unlock()
}

func (s *sharedServer) ensureListening(caller *api) bool {
	s.mu.Lock()

	if s.stopped || !s.hasInstanceLocked(caller) {
		s.mu.Unlock()
		return false
	}
	if s.started {
		s.mu.Unlock()
		logger.Log.Info("api sharing existing listener", "port", s.port, "instance", caller.instanceID)
		return true
	}

	addr := s.listenAddress()
	logger.Log.Info("api starting", "address", addr, "port", s.port)

	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", addr)
	if err != nil {
		s.stopped = true
		s.mu.Unlock()
		s.evictFailedSharedServer()
		s.closeServeDone()
		logger.Log.Error("api cannot start", "address", addr, "port", s.port, "error", err)
		return false
	}

	s.listener = ln
	s.started = true
	s.mu.Unlock()

	go func() {
		defer func() {
			if s.shared {
				sharedServersMu.Lock()
			}
			s.mu.Lock()
			if s.listener == ln {
				_ = ln.Close()
				s.listener = nil
			}
			s.stopped = true
			if s.shared && sharedServers[s.serverKey()] == s {
				delete(sharedServers, s.serverKey())
			}
			s.mu.Unlock()
			if s.shared {
				sharedServersMu.Unlock()
			}
			s.closeServeDone()
		}()
		if serveErr := s.app.Listener(ln); serveErr != nil {
			logger.Log.Error("api cannot start", "port", s.port, "error", serveErr)
		} else {
			logger.Log.Info("api stopped")
		}
	}()

	return true
}

func (s *sharedServer) detach(inst *api) {
	if s.shared {
		sharedServersMu.Lock()
	}

	s.mu.Lock()
	idx := slices.Index(s.instances, inst)
	if idx == -1 {
		s.mu.Unlock()
		if s.shared {
			sharedServersMu.Unlock()
		}
		return
	}

	s.instances = slices.Delete(s.instances, idx, idx+1)
	if count := s.metricPaths[inst.metricPath]; count <= 1 {
		delete(s.metricPaths, inst.metricPath)
	} else {
		s.metricPaths[inst.metricPath] = count - 1
	}

	if len(s.instances) > 0 {
		s.mu.Unlock()
		if s.shared {
			sharedServersMu.Unlock()
		}
		inst.inFlight.Wait()
		return
	}

	s.stopped = true
	if s.shared && sharedServers[s.serverKey()] == s {
		delete(sharedServers, s.serverKey())
	}
	ln := s.listener
	s.listener = nil
	started := s.started
	if ln != nil {
		_ = ln.Close()
	}
	s.mu.Unlock()

	if s.shared {
		sharedServersMu.Unlock()
	}

	if started {
		if err := s.app.ShutdownWithTimeout(defaultAPIShutdownTimeout); err != nil && !errors.Is(err, net.ErrClosed) {
			logger.Log.Error("error while api shutdown", "error", err)
		}
		<-s.serveDoneCh
	}
	inst.inFlight.Wait()
}

func (s *sharedServer) snapshotGatherers() ([]prometheus.Gatherer, prometheus.Gatherer, func()) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	gatherers := make([]prometheus.Gatherer, 0, 1+len(s.instances))
	gatherers = append(gatherers, s.baseRegistry)
	held := make([]*api, 0, len(s.instances))
	for _, inst := range s.instances {
		if inst.gatherer != nil {
			inst.inFlight.Add(1)
			held = append(held, inst)
			gatherers = append(gatherers, inst.gatherer)
		}
	}
	return gatherers, prometheus.DefaultGatherer, func() {
		for _, inst := range held {
			inst.inFlight.Done()
		}
	}
}

func (s *sharedServer) snapshotInstances(predicate func(*api) bool) ([]*api, func()) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	result := make([]*api, 0, len(s.instances))
	for _, inst := range s.instances {
		if predicate == nil || predicate(inst) {
			inst.inFlight.Add(1)
			result = append(result, inst)
		}
	}
	return result, func() {
		for _, inst := range result {
			inst.inFlight.Done()
		}
	}
}

func (s *sharedServer) hasMetricPath(path string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.metricPaths[path] > 0
}

func (s *sharedServer) hasDebugInstance() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, inst := range s.instances {
		if inst.isDebug() {
			return true
		}
	}
	return false
}

func (s *sharedServer) matchingInstances(c *fiber.Ctx, predicate func(*api) bool) ([]*api, func()) {
	groupFilter := c.Query("group")
	bucketFilter := c.Query("bucket")
	instanceFilter := c.Query("instance")

	return s.snapshotInstances(func(inst *api) bool {
		if predicate != nil && !predicate(inst) {
			return false
		}
		if instanceFilter != "" && inst.instanceID != instanceFilter {
			return false
		}
		if groupFilter != "" && inst.groupName() != groupFilter {
			return false
		}
		if bucketFilter != "" && inst.bucketName() != bucketFilter {
			return false
		}
		return true
	})
}

func (s *sharedServer) runProbe(c *fiber.Ctx, parallel bool, check func(*api) error) error {
	targets, release := s.matchingInstances(c, nil)
	defer release()
	if len(targets) == 0 {
		return fiber.ErrNotFound
	}
	if len(targets) == 1 {
		return writeProbeResult(c, "", check(targets[0]))
	}

	errs := make([]error, len(targets))
	if parallel {
		var wg sync.WaitGroup
		for i, inst := range targets {
			wg.Add(1)
			go func(idx int, target *api) {
				defer wg.Done()
				defer func() {
					if rec := recover(); rec != nil {
						logger.Log.Error("panic during api probe", "instance", target.instanceID, "panic", rec)
						errs[idx] = fmt.Errorf("probe panic: %v", rec)
					}
				}()
				errs[idx] = check(target)
			}(i, inst)
		}
		wg.Wait()
	} else {
		for i, inst := range targets {
			errs[i] = check(inst)
		}
	}

	for i, err := range errs {
		if err != nil {
			return writeProbeResult(c, targets[i].instanceID, err)
		}
	}
	return c.SendString("OK")
}

func (s *sharedServer) handleStatus(c *fiber.Ctx) error {
	return s.runProbe(c, true, (*api).checkHealth)
}

func (s *sharedServer) handleLivez(c *fiber.Ctx) error {
	return s.runProbe(c, false, (*api).checkLiveness)
}

func (s *sharedServer) handleReadyz(c *fiber.Ctx) error {
	return s.runProbe(c, true, (*api).checkReadiness)
}

func (s *sharedServer) handleRebalance(c *fiber.Ctx) error {
	targets, release := s.matchingInstances(c, nil)
	defer release()
	if len(targets) == 0 {
		return fiber.ErrNotFound
	}
	if len(targets) == 1 {
		return targets[0].rebalance(c)
	}

	rebalanced := false
	allShuttingDown := true
	for _, inst := range targets {
		if inst.isShuttingDown() {
			continue
		}
		allShuttingDown = false
		if inst.stream != nil && inst.stream.IsOpen() {
			inst.stream.Rebalance()
			rebalanced = true
		}
	}
	if allShuttingDown {
		return c.Status(fiber.StatusServiceUnavailable).SendString("server is shutting down")
	}
	if !rebalanced {
		return c.SendString("rebalance skipped, stream is not open")
	}
	return c.SendString("OK")
}

func (s *sharedServer) handleOffset(c *fiber.Ctx) error {
	targets, release := s.matchingInstances(c, func(inst *api) bool {
		return inst.isDebug()
	})
	defer release()
	if len(targets) == 0 {
		return fiber.ErrNotFound
	}
	if len(targets) == 1 {
		return targets[0].offset(c)
	}

	slices.SortFunc(targets, func(a, b *api) int {
		return cmp.Compare(a.instanceID, b.instanceID)
	})
	resp := make(map[string]any, len(targets))
	for _, inst := range targets {
		if inst.stream == nil || !inst.stream.IsOpen() {
			resp[inst.instanceID] = "offset could not get, stream is not open"
			continue
		}
		offsets, _, _ := inst.stream.GetOffsets()
		resp[inst.instanceID] = offsets
	}
	return c.JSON(resp)
}

func (s *sharedServer) handleFollowers(c *fiber.Ctx) error {
	targets, release := s.matchingInstances(c, func(inst *api) bool {
		return inst.isDebug()
	})
	defer release()
	if len(targets) == 0 {
		return fiber.ErrNotFound
	}
	if len(targets) == 1 {
		return targets[0].followers(c)
	}

	slices.SortFunc(targets, func(a, b *api) int {
		return cmp.Compare(a.instanceID, b.instanceID)
	})
	resp := make(map[string]any, len(targets))
	for _, inst := range targets {
		if inst.serviceDiscovery == nil {
			resp[inst.instanceID] = "service discovery is not enabled"
			continue
		}
		resp[inst.instanceID] = inst.serviceDiscovery.GetAll()
	}
	return c.JSON(resp)
}

func (s *sharedServer) handleLag(c *fiber.Ctx) error {
	targets, release := s.matchingInstances(c, func(inst *api) bool {
		return inst.isDebug()
	})
	defer release()
	if len(targets) == 0 {
		return fiber.ErrNotFound
	}
	if len(targets) == 1 {
		return targets[0].lag(c)
	}

	slices.SortFunc(targets, func(a, b *api) int {
		return cmp.Compare(a.instanceID, b.instanceID)
	})
	snaps := make([]*models.LagSnapshot, len(targets))
	errs := make([]error, len(targets))
	var wg sync.WaitGroup
	for i, inst := range targets {
		wg.Add(1)
		go func(idx int, target *api) {
			defer wg.Done()
			defer func() {
				if rec := recover(); rec != nil {
					logger.Log.Error("panic while building lag snapshot", "instance", target.instanceID, "panic", rec)
					errs[idx] = fmt.Errorf("lag snapshot panic: %v", rec)
				}
			}()
			snaps[idx], errs[idx] = target.buildLagSnapshot()
		}(i, inst)
	}
	wg.Wait()

	resp := make(map[string]any, len(targets))
	for i, inst := range targets {
		if errs[i] != nil {
			logger.Log.Warn("failed to build lag snapshot", "instance", inst.instanceID, "error", errs[i])
			return c.Status(fiber.StatusServiceUnavailable).SendString(inst.instanceID + ": failed to fetch vbucket lag")
		}
		resp[inst.instanceID] = snaps[i]
	}
	return c.JSON(resp)
}

func (s *sharedServer) handleCheckpointReset(c *fiber.Ctx) error {
	targets, release := s.matchingInstances(c, func(inst *api) bool {
		return inst.isDebug()
	})
	defer release()
	if len(targets) == 0 {
		return fiber.ErrNotFound
	}
	if len(targets) > 1 {
		return c.Status(fiber.StatusBadRequest).SendString(
			"multiple instances matched; specify ?instance=, ?group=, or ?bucket= to reset checkpoints",
		)
	}
	return targets[0].resetCheckpoints(c)
}

func (s *sharedServer) handleMembershipInfo(c *fiber.Ctx) error {
	targets, release := s.matchingInstances(c, func(inst *api) bool {
		return inst.isDynamicMembership()
	})
	defer release()
	if len(targets) == 0 {
		return fiber.ErrNotFound
	}
	if len(targets) == 1 {
		return targets[0].info(c)
	}

	var req models.SetInfoRequest
	if err := decodeStrictJSON(c.Body(), &req); err != nil {
		return c.Status(fiber.StatusBadRequest).SendString("invalid request body: " + err.Error())
	}
	if err := validateSetInfoRequest(req); err != nil {
		return c.Status(fiber.StatusBadRequest).SendString(err.Error())
	}

	for _, inst := range targets {
		inst.applyMembershipInfo(req)
	}
	return c.SendString("OK")
}
