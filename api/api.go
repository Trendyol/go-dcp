package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	dcp "github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/membership"
	"github.com/Trendyol/go-dcp/metric"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/servicediscovery"
	"github.com/Trendyol/go-dcp/stream"
	"github.com/Trendyol/go-dcp/wrapper"
	"github.com/asaskevich/EventBus"
	"github.com/gofiber/fiber/v2"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/singleflight"
)

const (
	defaultAPIReadTimeout         = 10 * time.Second
	defaultAPIWriteTimeout        = 10 * time.Second
	defaultAPIIdleTimeout         = 30 * time.Second
	defaultAPIShutdownTimeout     = 5 * time.Second
	defaultStatusPingTimeout      = 2 * time.Second
	defaultStatusPingCacheTTL     = 2 * time.Second
	defaultLagSeqNoTimeout        = 3 * time.Second
	defaultLagSeqNoCacheTTL       = 2 * time.Second
	defaultCheckpointResetTimeout = 30 * time.Second
	defaultAPIBodyLimit           = 1024 * 1024
)

type API interface {
	Listen()
	Shutdown()
	UnregisterMetricCollectors()
}

type api struct {
	client           couchbase.Client
	stream           stream.Stream
	serviceDiscovery servicediscovery.ServiceDiscovery
	app              *fiber.App
	server           *sharedServer
	config           *dcp.Dcp
	registry         *prometheus.Registry
	gatherer         prometheus.Gatherer
	registerer       *metric.Registerer
	membershipInfo   *membership.Model
	bus              EventBus.Bus
	doneCh           chan struct{}
	metricLabels     prometheus.Labels
	labelFingerprint string
	instanceID       string
	metricPath       string
	pingGroup        singleflight.Group
	seqNoGroup       singleflight.Group
	pingCacheMu      sync.Mutex
	pingCacheErr     error
	pingCacheUntil   time.Time
	pingCacheTTL     time.Duration
	seqNoCacheMu     sync.Mutex
	seqNoCache       *wrapper.ConcurrentSwissMap[uint16, uint64]
	seqNoCacheUntil  time.Time
	seqNoCacheTTL    time.Duration
	resetInFlight    atomic.Bool
	inFlight         sync.WaitGroup
	membershipInfoMu sync.Mutex
	lifecycleMu      sync.Mutex
	shutdownCalled   bool
}

func (s *api) Listen() {
	s.lifecycleMu.Lock()
	if s.shutdownCalled {
		s.lifecycleMu.Unlock()
		logger.Log.Info("api stopped before listen")
		return
	}
	s.lifecycleMu.Unlock()

	if !s.server.ensureListening(s) {
		return
	}

	select {
	case <-s.doneCh:
	case <-s.server.serveDoneCh:
	}
}

func (s *api) Shutdown() {
	s.lifecycleMu.Lock()
	if s.shutdownCalled {
		s.lifecycleMu.Unlock()
		return
	}
	s.shutdownCalled = true
	close(s.doneCh)
	s.lifecycleMu.Unlock()

	if s.server != nil {
		s.server.detach(s)
	}
}

func (s *api) UnregisterMetricCollectors() {
	s.registerer.UnregisterAll()
}

func (s *api) isDebug() bool {
	return s.config != nil && s.config.Debug
}

func (s *api) isShuttingDown() bool {
	if s.doneCh == nil {
		return false
	}
	select {
	case <-s.doneCh:
		return true
	default:
		return false
	}
}

func (s *api) isDynamicMembership() bool {
	return s.config != nil && s.config.Dcp.Group.Membership.Type == membership.DynamicMembershipType
}

func (s *api) groupName() string {
	if s.config == nil {
		return ""
	}
	return s.config.Dcp.Group.Name
}

func (s *api) bucketName() string {
	if s.config == nil {
		return ""
	}
	return s.config.BucketName
}

type streamStatusProvider interface {
	ActiveStreamStatus() (open bool, active int32, expected int32)
}

type streamClosedProvider interface {
	IsClosed() bool
}

type streamStallProvider interface {
	OldestUnackedAge() time.Duration
}

type streamCheckpointResetter interface {
	ResetCheckpoints(ctx context.Context, req models.CheckpointResetRequest) (*models.CheckpointResetResult, error)
}

func (s *api) activeStreamStatus() (bool, int32, int32) {
	if s.stream == nil {
		return false, 0, 0
	}
	if provider, ok := s.stream.(streamStatusProvider); ok {
		return provider.ActiveStreamStatus()
	}
	if !s.stream.IsOpen() {
		return false, 0, 0
	}
	offsets, _, _ := s.stream.GetOffsets()
	if offsets == nil {
		return false, 0, 0
	}
	expected := int32(offsets.Count())
	_, active := s.stream.GetMetric()
	if !s.stream.IsOpen() {
		return false, 0, 0
	}
	return true, active, expected
}

var errPingFailed = errors.New("ping failed")

type pingWithContextClient interface {
	PingWithContext(ctx context.Context) (*models.PingResult, error)
}

type pingKVWithContextClient interface {
	PingKVWithContext(ctx context.Context) (*models.PingResult, error)
}

func (s *api) statusPingTimeout() time.Duration {
	if s.config != nil && s.config.HealthCheck.Timeout > 0 && s.config.HealthCheck.Timeout < defaultStatusPingTimeout {
		return s.config.HealthCheck.Timeout
	}
	return defaultStatusPingTimeout
}

func (s *api) cachedPingResult() (ok bool, err error) {
	s.pingCacheMu.Lock()
	defer s.pingCacheMu.Unlock()
	if s.pingCacheTTL > 0 && time.Now().Before(s.pingCacheUntil) {
		return true, s.pingCacheErr
	}
	return false, nil
}

func (s *api) storePingResult(err error) {
	if s.isShuttingDown() {
		return
	}
	s.pingCacheMu.Lock()
	if s.pingCacheTTL > 0 {
		s.pingCacheErr = err
		s.pingCacheUntil = time.Now().Add(s.pingCacheTTL)
	}
	s.pingCacheMu.Unlock()
}

func (s *api) executePingWithTimeout(fn func(ctx context.Context) (*models.PingResult, error)) error {
	ctx, cancel := context.WithTimeout(context.Background(), s.statusPingTimeout())
	defer cancel()
	done := make(chan struct{})
	defer close(done)
	if s.doneCh != nil {
		go func() {
			select {
			case <-s.doneCh:
				cancel()
			case <-done:
			}
		}()
	}
	_, err := fn(ctx)
	return err
}

func (s *api) pingForHealth() error {
	if s.isShuttingDown() {
		return context.Canceled
	}
	if ok, err := s.cachedPingResult(); ok {
		return err
	}

	_, err, _ := s.pingGroup.Do("ping", func() (any, error) {
		if s.isShuttingDown() {
			return nil, context.Canceled
		}
		if ok, cachedErr := s.cachedPingResult(); ok {
			return nil, cachedErr
		}

		var err error
		switch cli := s.client.(type) {
		case pingKVWithContextClient:
			err = s.executePingWithTimeout(cli.PingKVWithContext)
		case pingWithContextClient:
			err = s.executePingWithTimeout(cli.PingWithContext)
		default:
			_, err = s.client.Ping()
		}

		s.storePingResult(err)
		return nil, err
	})
	return err
}

func (s *api) checkLiveness() error {
	if s.isShuttingDown() {
		return fiber.NewError(fiber.StatusServiceUnavailable, "shutting down")
	}
	if cp, ok := s.stream.(streamClosedProvider); ok && cp.IsClosed() {
		return fiber.NewError(fiber.StatusServiceUnavailable, "stream is closed")
	}
	if s.config != nil && s.config.HealthCheck.MaxAckAge > 0 {
		if sp, ok := s.stream.(streamStallProvider); ok {
			if age := sp.OldestUnackedAge(); age > s.config.HealthCheck.MaxAckAge {
				logger.Log.Warn(
					"consumer stall detected",
					"instance", s.instanceID,
					"oldestUnackedAge", age.Round(time.Millisecond),
					"maxAckAge", s.config.HealthCheck.MaxAckAge,
				)
				return fiber.NewError(
					fiber.StatusServiceUnavailable,
					fmt.Sprintf(
						"consumer stalled: oldest unacked event age %s exceeds %s",
						age.Round(time.Millisecond), s.config.HealthCheck.MaxAckAge,
					),
				)
			}
		}
	}
	return nil
}

func (s *api) checkActiveStreams(requireOpen bool) error {
	open, activeStreams, expected := s.activeStreamStatus()
	if !open {
		if requireOpen {
			return fiber.NewError(fiber.StatusServiceUnavailable, "stream is not open")
		}
		return nil
	}
	// In finite mode, vBucket streams naturally finish one by one as they reach
	// their endSeqNo, so activeStreams < expected is normal progress, not unhealthy.
	if s.config != nil && s.config.IsDcpModeFinite() {
		return nil
	}
	if activeStreams < expected {
		return fiber.NewError(
			fiber.StatusServiceUnavailable,
			fmt.Sprintf("only %d/%d dcp streams are active", activeStreams, expected),
		)
	}
	return nil
}

func (s *api) checkReadiness() error {
	if err := s.checkLiveness(); err != nil {
		return err
	}
	if err := s.checkActiveStreams(true); err != nil {
		return err
	}
	if s.client != nil {
		if err := s.pingForHealth(); err != nil {
			logger.Log.Warn("readiness health check failed", "instance", s.instanceID, "error", err)
			return errPingFailed
		}
	}
	return nil
}

func (s *api) checkHealth() error {
	if err := s.checkLiveness(); err != nil {
		return err
	}
	if s.client != nil {
		if err := s.pingForHealth(); err != nil {
			logger.Log.Warn("status health check failed", "instance", s.instanceID, "error", err)
			return errPingFailed
		}
	}
	return s.checkActiveStreams(false)
}

func writeProbeResult(c *fiber.Ctx, instancePrefix string, err error) error {
	if err == nil {
		return c.SendString("OK")
	}
	var fiberErr *fiber.Error
	if errors.As(err, &fiberErr) {
		if instancePrefix != "" {
			return fiber.NewError(fiberErr.Code, fmt.Sprintf("%s: %s", instancePrefix, fiberErr.Message))
		}
		return fiberErr
	}
	return c.Status(fiber.StatusServiceUnavailable).SendString("unhealthy")
}

func (s *api) status(c *fiber.Ctx) error {
	return writeProbeResult(c, "", s.checkHealth())
}

func (s *api) livez(c *fiber.Ctx) error {
	return writeProbeResult(c, "", s.checkLiveness())
}

func (s *api) readyz(c *fiber.Ctx) error {
	return writeProbeResult(c, "", s.checkReadiness())
}

func (s *api) offset(c *fiber.Ctx) error {
	if s.stream == nil || !s.stream.IsOpen() {
		return c.SendString("offset could not get, stream is not open")
	}
	offsets, _, _ := s.stream.GetOffsets()
	return c.JSON(offsets)
}

func decodeStrictJSON(body []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var trailing struct{}
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return errors.New("unexpected trailing JSON content")
	}
	return nil
}

func (s *api) fetchHighSeqNos() (*wrapper.ConcurrentSwissMap[uint16, uint64], error) {
	if s.client == nil {
		return nil, nil
	}
	if s.isShuttingDown() {
		return nil, context.Canceled
	}
	ttl := s.seqNoCacheTTL
	if ttl > 0 {
		s.seqNoCacheMu.Lock()
		if s.seqNoCache != nil && time.Now().Before(s.seqNoCacheUntil) {
			cached := s.seqNoCache
			s.seqNoCacheMu.Unlock()
			return cached, nil
		}
		s.seqNoCacheMu.Unlock()
	}
	v, err, _ := s.seqNoGroup.Do("seqnos", func() (any, error) {
		if s.isShuttingDown() {
			return nil, context.Canceled
		}
		if ttl > 0 {
			s.seqNoCacheMu.Lock()
			if s.seqNoCache != nil && time.Now().Before(s.seqNoCacheUntil) {
				cached := s.seqNoCache
				s.seqNoCacheMu.Unlock()
				return cached, nil
			}
			s.seqNoCacheMu.Unlock()
		}
		var (
			m        *wrapper.ConcurrentSwissMap[uint16, uint64]
			fetchErr error
		)
		if ctxClient, ok := s.client.(couchbase.VBucketSeqNosContextClient); ok {
			ctx, cancel := context.WithTimeout(context.Background(), defaultLagSeqNoTimeout)
			defer cancel()
			if s.doneCh != nil {
				done := make(chan struct{})
				defer close(done)
				go func() {
					select {
					case <-s.doneCh:
						cancel()
					case <-done:
					}
				}()
			}
			m, fetchErr = ctxClient.GetVBucketSeqNosWithContext(ctx, true)
		} else {
			m, fetchErr = s.client.GetVBucketSeqNos(true)
		}
		if fetchErr != nil {
			return nil, fetchErr
		}
		if m != nil && ttl > 0 && !s.isShuttingDown() {
			s.seqNoCacheMu.Lock()
			s.seqNoCache = m
			s.seqNoCacheUntil = time.Now().Add(ttl)
			s.seqNoCacheMu.Unlock()
		}
		return m, nil
	})
	if err != nil {
		return nil, err
	}
	if m, ok := v.(*wrapper.ConcurrentSwissMap[uint16, uint64]); ok {
		return m, nil
	}
	return nil, nil
}

func (s *api) buildLagSnapshot() (*models.LagSnapshot, error) {
	open, active, expected := s.activeStreamStatus()
	snap := &models.LagSnapshot{
		Open:            open,
		ActiveStreams:   active,
		ExpectedStreams: expected,
		VBuckets:        []models.VBucketLagInfo{},
	}
	if s.stream != nil {
		if sm, _ := s.stream.GetMetric(); sm != nil {
			snap.UnackedEvents = sm.UnackedEvents
			snap.OldestUnackedAgeSeconds = sm.OldestUnackedAgeSeconds
		}
	}
	if !open || s.stream == nil {
		return snap, nil
	}
	offsets, _, _ := s.stream.GetOffsets()
	if offsets == nil || offsets.Count() == 0 {
		return snap, nil
	}
	highSeqNos, err := s.fetchHighSeqNos()
	if err != nil {
		return nil, err
	}

	items := make([]models.VBucketLagInfo, 0, offsets.Count())
	var totalLag uint64
	offsets.Range(func(vbID uint16, off *models.Offset) bool {
		if off == nil {
			return true
		}
		var high uint64
		if highSeqNos != nil {
			high, _ = highSeqNos.Load(vbID)
		}
		var lag uint64
		if high > off.SeqNo {
			lag = high - off.SeqNo
		}
		totalLag += lag
		items = append(items, models.VBucketLagInfo{
			VbID:      vbID,
			VbUUID:    uint64(off.VbUUID),
			SeqNo:     off.SeqNo,
			HighSeqNo: high,
			Lag:       lag,
		})
		return true
	})
	slices.SortFunc(items, func(a, b models.VBucketLagInfo) int {
		if a.VbID < b.VbID {
			return -1
		}
		if a.VbID > b.VbID {
			return 1
		}
		return 0
	})
	snap.VBuckets = items
	snap.TotalLag = totalLag
	return snap, nil
}

func (s *api) lag(c *fiber.Ctx) error {
	snap, err := s.buildLagSnapshot()
	if err != nil {
		logger.Log.Warn("failed to build lag snapshot", "instance", s.instanceID, "error", err)
		return c.Status(fiber.StatusServiceUnavailable).SendString("failed to fetch vbucket lag")
	}
	return c.JSON(snap)
}

func (s *api) checkpointResetTimeout() time.Duration {
	if s.config != nil && s.config.Checkpoint.Timeout > defaultCheckpointResetTimeout {
		return s.config.Checkpoint.Timeout
	}
	return defaultCheckpointResetTimeout
}

func (s *api) resetCheckpoints(c *fiber.Ctx) error {
	if s.isShuttingDown() {
		return c.Status(fiber.StatusServiceUnavailable).SendString("server is shutting down")
	}
	var req models.CheckpointResetRequest
	if err := decodeStrictJSON(c.Body(), &req); err != nil {
		return c.Status(fiber.StatusBadRequest).SendString("invalid request body: " + err.Error())
	}
	resetter, ok := s.stream.(streamCheckpointResetter)
	if !ok || resetter == nil {
		return c.Status(fiber.StatusNotImplemented).SendString("checkpoint reset not supported")
	}
	if !s.resetInFlight.CompareAndSwap(false, true) {
		return c.Status(fiber.StatusConflict).SendString("checkpoint reset already in progress")
	}
	defer s.resetInFlight.Store(false)

	ctx, cancel := context.WithTimeout(c.UserContext(), s.checkpointResetTimeout())
	defer cancel()
	if s.doneCh != nil {
		done := make(chan struct{})
		defer close(done)
		go func() {
			select {
			case <-s.doneCh:
				cancel()
			case <-done:
			}
		}()
	}
	res, err := resetter.ResetCheckpoints(ctx, req)
	if err != nil {
		if errors.Is(err, stream.ErrInvalidCheckpointReset) || errors.Is(err, stream.ErrReadOnlyMetadata) {
			return c.Status(fiber.StatusBadRequest).SendString(err.Error())
		}
		logger.Log.Warn("checkpoint reset failed", "instance", s.instanceID, "error", err)
		return c.Status(fiber.StatusServiceUnavailable).SendString("checkpoint reset failed")
	}
	return c.JSON(res)
}

func (s *api) rebalance(c *fiber.Ctx) error {
	if s.isShuttingDown() {
		return c.Status(fiber.StatusServiceUnavailable).SendString("server is shutting down")
	}
	if s.stream == nil || !s.stream.IsOpen() {
		return c.SendString("rebalance skipped, stream is not open")
	}
	s.stream.Rebalance()
	return c.SendString("OK")
}

func validateSetInfoRequest(req models.SetInfoRequest) error {
	if req.TotalMembers < 1 || req.TotalMembers > dcp.MaxTotalMembers ||
		req.MemberNumber < 1 || req.MemberNumber > req.TotalMembers {
		return errors.New("invalid memberNumber or totalMembers")
	}
	return nil
}

func (s *api) applyMembershipInfo(req models.SetInfoRequest) {
	newInfo := &membership.Model{
		MemberNumber: req.MemberNumber,
		TotalMembers: req.TotalMembers,
	}

	s.membershipInfoMu.Lock()
	defer s.membershipInfoMu.Unlock()

	if newInfo.IsChanged(s.membershipInfo) {
		s.membershipInfo = newInfo

		logger.Log.Debug("new info arrived for member", "memberNumber", newInfo.MemberNumber, "totalMembers", newInfo.TotalMembers)

		s.bus.Publish(helpers.MembershipChangedBusEventName, newInfo)
	}
}

func (s *api) info(c *fiber.Ctx) error {
	var req models.SetInfoRequest
	if err := decodeStrictJSON(c.Body(), &req); err != nil {
		return c.Status(fiber.StatusBadRequest).SendString("invalid request body: " + err.Error())
	}

	if err := validateSetInfoRequest(req); err != nil {
		return c.Status(fiber.StatusBadRequest).SendString(err.Error())
	}

	s.applyMembershipInfo(req)

	return c.SendString("OK")
}

func (s *api) followers(c *fiber.Ctx) error {
	if s.serviceDiscovery == nil {
		return c.SendString("service discovery is not enabled")
	}

	return c.JSON(s.serviceDiscovery.GetAll())
}

func NewAPI(config *dcp.Dcp,
	client couchbase.Client,
	stream stream.Stream,
	serviceDiscovery servicediscovery.ServiceDiscovery,
	collectors []prometheus.Collector,
	bus EventBus.Bus,
) API {
	registry := prometheus.NewRegistry()

	inst := &api{
		config:           config,
		client:           client,
		stream:           stream,
		serviceDiscovery: serviceDiscovery,
		registry:         registry,
		registerer:       metric.WrapWithRegisterer(registry),
		bus:              bus,
		doneCh:           make(chan struct{}),
		pingCacheTTL:     defaultStatusPingCacheTTL,
		seqNoCacheTTL:    defaultLagSeqNoCacheTTL,
	}

	if err := inst.registerer.RegisterAll(collectors); err != nil {
		logger.Log.Error("some metric collectors cannot be registered", "error", err)
	}

	srv := acquireServerForInstance(inst, config)
	inst.server = srv
	inst.app = srv.app

	return inst
}
