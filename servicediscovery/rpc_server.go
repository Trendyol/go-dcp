package servicediscovery

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/models"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

const (
	maxRPCConnections              = 1024
	maxRPCConnsPerRemoteIP         = 64
	maxRPCConcurrentStreamsPerConn = 8
	maxRPCMessageBytes             = 1 << 20
	rpcConnectionTimeout           = 10 * time.Second
	defaultRPCRegisterDeadline     = 15 * time.Second
	maxRegisterIdentityLen         = 253
	serverKeepaliveTime            = 30 * time.Second
	serverKeepaliveTimeout         = 10 * time.Second
	serverKeepaliveMinTime         = 5 * time.Second
	defaultStreamClientTimout      = 5 * time.Second
	errNotLeaderMsg                = "not leader"
)

var (
	errServerShutdown       = errors.New("grpc rpc server shutting down")
	errRegisterDeadline     = errors.New("rpc session registration deadline exceeded")
	errInboundRebalanceDeny = "inbound rebalance requests are disabled"
)

type Server interface {
	Listen()
	Shutdown()
}

type ServerOption func(*server)

func WithServerTLS(cfg config.RPCTLS) ServerOption {
	return func(s *server) {
		s.tlsOpts = cfg
	}
}

func WithServerTLSConfig(tlsCfg *tls.Config) ServerOption {
	return func(s *server) {
		s.tlsConfig = tlsCfg
	}
}

// WithAllowInboundRebalance opts in to legacy client-initiated RebalanceRequest
// frames sent to the RPC server. Disabled by default (fail-closed) because
// followers receive topology updates over their outbound bi-directional stream.
func WithAllowInboundRebalance(allow bool) ServerOption {
	return func(s *server) {
		s.allowInboundRebalance = allow
	}
}

// WithServerRegisterDeadline overrides how long a newly opened RPC Session may
// remain unregistered before the server closes it.
func WithServerRegisterDeadline(d time.Duration) ServerOption {
	return func(s *server) {
		s.registerDeadline = d
	}
}

type server struct {
	listener              net.Listener
	grpcServer            *grpc.Server
	handler               *Handler
	sessions              map[*bidiSession]struct{}
	conns                 map[string]net.Conn
	tlsConfig             *tls.Config
	tlsOpts               config.RPCTLS
	registerDeadline      time.Duration
	port                  int
	allowInboundRebalance bool
	mu                    sync.Mutex
	connsMu               sync.Mutex
	connSeq               atomic.Uint64
	wg                    sync.WaitGroup
	stopping              atomic.Bool
}

type connTrackingListener struct {
	net.Listener
	srv *server
}

type trackedConn struct {
	net.Conn
	srv       *server
	key       string
	closeOnce sync.Once
}

func (c *trackedConn) Close() error {
	var err error
	c.closeOnce.Do(func() {
		c.srv.untrackConn(c.key, c)
		err = c.Conn.Close()
	})
	return err
}

func (l *connTrackingListener) Accept() (net.Conn, error) {
	for {
		c, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		key := fmt.Sprintf("anon-%d", l.srv.connSeq.Add(1))
		if addr := c.RemoteAddr(); addr != nil {
			key = addr.String()
		}
		tc := &trackedConn{Conn: c, srv: l.srv, key: key}
		if !l.srv.trackConn(key, tc) {
			_ = c.Close()
			if l.srv.stopping.Load() {
				return nil, net.ErrClosed
			}
			logger.Log.Warn("rpc server connection limit reached, rejecting connection", "remote", key, "limit", maxRPCConnections)
			continue
		}
		return tc, nil
	}
}

func hostIPFromAddrKey(key string) string {
	host, _, err := net.SplitHostPort(key)
	if err == nil {
		return host
	}
	return key
}

func isLoopbackIPString(raw string) bool {
	ip := net.ParseIP(raw)
	return ip != nil && ip.IsLoopback()
}

func (s *server) trackConn(key string, c net.Conn) bool {
	s.connsMu.Lock()
	defer s.connsMu.Unlock()
	if s.stopping.Load() {
		return false
	}
	if s.conns == nil {
		s.conns = make(map[string]net.Conn)
	}
	if _, exists := s.conns[key]; !exists {
		if len(s.conns) >= maxRPCConnections {
			return false
		}
		if remoteIP := hostIPFromAddrKey(key); remoteIP != "" && !isLoopbackIPString(remoteIP) {
			sameIP := 0
			for existingKey := range s.conns {
				if hostIPFromAddrKey(existingKey) == remoteIP {
					sameIP++
					if sameIP >= maxRPCConnsPerRemoteIP {
						return false
					}
				}
			}
		}
	}
	s.conns[key] = c
	return true
}

func (s *server) untrackConn(key string, c net.Conn) {
	s.connsMu.Lock()
	if s.conns[key] == c {
		delete(s.conns, key)
	}
	s.connsMu.Unlock()
}

func (s *server) lookupConnCancel(ctx context.Context) context.CancelFunc {
	if ctx == nil {
		return nil
	}
	p, ok := peer.FromContext(ctx)
	if !ok || p == nil || p.Addr == nil {
		return nil
	}
	s.connsMu.Lock()
	conn := s.conns[p.Addr.String()]
	s.connsMu.Unlock()
	if conn == nil {
		return nil
	}
	return func() {
		_ = conn.Close()
	}
}

type Handler struct {
	serviceDiscovery ServiceDiscovery
	myIdentity       *models.Identity
	port             int
}

func (rh *Handler) Ping(_ Ping, reply *Pong) error {
	*reply = Pong{
		From: rh.myIdentity,
	}

	return nil
}

func isValidRegisterIdentity(myIdentity, target *models.Identity) error {
	if target == nil || target.IP == "" || target.Name == "" {
		return errors.New("invalid register payload: identity IP and Name are required")
	}
	if len(target.Name) > maxRegisterIdentityLen {
		return fmt.Errorf("invalid register payload: identity Name exceeds max length %d", maxRegisterIdentityLen)
	}
	if strings.ContainsRune(target.Name, '\x00') {
		return errors.New("invalid register payload: identity Name contains null byte")
	}

	ip := net.ParseIP(target.IP)
	if ip == nil {
		return fmt.Errorf("invalid register payload: malformed IP %q", target.IP)
	}

	if myIdentity != nil && (myIdentity.Equal(target) || (myIdentity.Name != "" && myIdentity.Name == target.Name)) {
		return errors.New("invalid register payload: cannot register self as follower")
	}

	// Block loopback registration in production pod networks where self IP is non-loopback.
	if myIdentity != nil && myIdentity.IP != "" {
		myIP := net.ParseIP(myIdentity.IP)
		if myIP != nil && !myIP.IsLoopback() && ip.IsLoopback() {
			return fmt.Errorf("invalid register payload: loopback IP %q rejected", target.IP)
		}
	}

	return nil
}

func validateRebalancePayload(memberNumber int, totalMembers int) error {
	if totalMembers < 1 || totalMembers > config.MaxTotalMembers ||
		memberNumber < 1 || memberNumber > totalMembers {
		return fmt.Errorf("invalid rebalance payload: memberNumber=%d totalMembers=%d", memberNumber, totalMembers)
	}
	return nil
}

func validateAssignmentStrategy(strategy string) error {
	switch strategy {
	case "", config.VBucketAssignmentRange, config.VBucketAssignmentConsistent:
		return nil
	default:
		return fmt.Errorf("invalid assignment strategy %q", strategy)
	}
}

func peerIPFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	p, ok := peer.FromContext(ctx)
	if !ok || p == nil || p.Addr == nil {
		return ""
	}
	if tcpAddr, ok := p.Addr.(*net.TCPAddr); ok && tcpAddr.IP != nil {
		return tcpAddr.IP.String()
	}
	host, _, err := net.SplitHostPort(p.Addr.String())
	if err == nil {
		return host
	}
	return p.Addr.String()
}

func validateRebalanceMessage(req *sessionMessage) error {
	if req == nil {
		return errors.New("invalid rebalance payload: nil request")
	}
	if err := validateRebalancePayload(int(req.MemberNumber), int(req.TotalMembers)); err != nil {
		return err
	}
	if len(req.MemberIDs) > config.MaxTotalMembers {
		return fmt.Errorf("invalid rebalance payload: memberIDs count=%d exceeds max %d", len(req.MemberIDs), config.MaxTotalMembers)
	}
	if err := validateAssignmentStrategy(req.AssignmentStrategy); err != nil {
		return fmt.Errorf("invalid rebalance payload: %w", err)
	}
	return nil
}

func (rh *Handler) Register(payload Register, reply *bool) error {
	if err := isValidRegisterIdentity(rh.myIdentity, payload.Identity); err != nil {
		*reply = false
		return err
	}

	followerClient, err := NewClient(rh.port, rh.myIdentity, payload.Identity)
	if err != nil {
		*reply = false
		return err
	}

	followerService := NewService(followerClient, payload.Identity.Name, payload.Identity.ClusterJoinTime)
	if rh.serviceDiscovery != nil {
		rh.serviceDiscovery.Add(followerService)
	}

	logger.Log.Debug("registered client", "client", payload.Identity.Name)

	*reply = true

	return nil
}

func (rh *Handler) Rebalance(payload Rebalance, reply *bool) error {
	if err := validateRebalancePayload(payload.MemberNumber, payload.TotalMembers); err != nil {
		*reply = false
		return err
	}

	if rh.serviceDiscovery != nil {
		rh.serviceDiscovery.SetInfo(payload.MemberNumber, payload.TotalMembers)
	}

	*reply = true

	return nil
}

func (s *server) trackSession(sess *bidiSession) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping.Load() || len(s.sessions) >= maxRPCConnections {
		return false
	}
	if s.sessions == nil {
		s.sessions = make(map[*bidiSession]struct{})
	}
	s.sessions[sess] = struct{}{}
	return true
}

func (s *server) untrackSession(sess *bidiSession) {
	s.mu.Lock()
	delete(s.sessions, sess)
	s.mu.Unlock()
}

func (s *server) resolveTLSConfig() (*tls.Config, error) {
	if s.tlsConfig != nil {
		cfg := s.tlsConfig.Clone()
		if cfg.MinVersion < tls.VersionTLS12 {
			cfg.MinVersion = tls.VersionTLS12
		}
		return cfg, nil
	}
	return BuildServerTLSConfig(s.tlsOpts)
}

func (s *server) handleStreamRequest(
	streamCtx context.Context,
	sess *bidiSession,
	req *sessionMessage,
	stateMu *sync.Mutex,
	registeredService **Service,
	onRegistered func(),
) *sessionMessage {
	switch req.Kind {
	case messageKindPingRequest:
		return &sessionMessage{
			Kind: messageKindPingResponse,
			From: s.handler.myIdentity,
			OK:   true,
		}
	case messageKindRegisterRequest:
		resp := s.handleRegisterRequestWithContext(streamCtx, sess, req, stateMu, registeredService)
		if resp != nil && resp.OK && onRegistered != nil {
			onRegistered()
		}
		return resp
	case messageKindRebalanceRequest:
		return s.handleRebalanceRequestWithContext(streamCtx, req)
	case messageKindReleasedReport:
		s.handleReleasedReport(sess, req, stateMu, registeredService)
		return nil
	case messageKindUnspecified, messageKindPingResponse, messageKindRegisterResponse,
		messageKindRebalanceResponse, messageKindClose, messageKindBarrierReady:
		return nil
	default:
		return nil
	}
}

func (s *server) handleRegisterRequest(
	sess *bidiSession,
	req *sessionMessage,
	stateMu *sync.Mutex,
	registeredService **Service,
) *sessionMessage {
	return s.handleRegisterRequestWithContext(context.Background(), sess, req, stateMu, registeredService)
}

func (s *server) validateRegisterRequest(streamCtx context.Context, req *sessionMessage) string {
	if err := isValidRegisterIdentity(s.handler.myIdentity, req.Identity); err != nil {
		return err.Error()
	}
	if peerIP := peerIPFromContext(streamCtx); peerIP != "" && !isLoopbackIPString(peerIP) && !ipMatches(req.Identity.IP, peerIP) {
		return fmt.Sprintf("invalid register payload: identity IP %q does not match peer IP %q", req.Identity.IP, peerIP)
	}
	if err := validateAssignmentStrategy(req.AssignmentStrategy); err != nil {
		return "invalid register payload: " + err.Error()
	}
	if sd, ok := s.handler.serviceDiscovery.(*serviceDiscovery); ok && !sd.amILeader.Load() {
		return errNotLeaderMsg
	}
	return ""
}

func (s *server) registerErrorResponse(msg string) *sessionMessage {
	return &sessionMessage{
		Kind:  messageKindRegisterResponse,
		From:  s.handler.myIdentity,
		OK:    false,
		Error: msg,
	}
}

func (s *server) handleRegisterRequestWithContext(
	streamCtx context.Context,
	sess *bidiSession,
	req *sessionMessage,
	stateMu *sync.Mutex,
	registeredService **Service,
) *sessionMessage {
	if errMsg := s.validateRegisterRequest(streamCtx, req); errMsg != "" {
		return s.registerErrorResponse(errMsg)
	}

	var replaced *Service
	stateMu.Lock()
	if sess.isClosed() {
		stateMu.Unlock()
		return &sessionMessage{
			Kind:  messageKindRegisterResponse,
			From:  s.handler.myIdentity,
			OK:    false,
			Error: errSessionClosed.Error(),
		}
	}
	existing := *registeredService
	if existing != nil && existing.Name != req.Identity.Name {
		stateMu.Unlock()
		return &sessionMessage{
			Kind:  messageKindRegisterResponse,
			From:  s.handler.myIdentity,
			OK:    false,
			Error: "cannot change identity name on an existing session",
		}
	}
	if existing == nil ||
		existing.ClusterJoinTime != req.Identity.ClusterJoinTime ||
		existing.AssignmentStrategy != req.AssignmentStrategy {
		sc := newStreamClient(sess, s.handler.myIdentity, req.Identity)
		svc := NewService(sc, req.Identity.Name, req.Identity.ClusterJoinTime)
		svc.AssignmentStrategy = req.AssignmentStrategy
		if s.handler.serviceDiscovery != nil {
			if sd, ok := s.handler.serviceDiscovery.(*serviceDiscovery); ok {
				var accepted bool
				var rejectMsg string
				replaced, accepted, rejectMsg = sd.addFromSessionIfLeaderBounded(svc, existing, maxRPCConnections)
				if !accepted {
					stateMu.Unlock()
					return &sessionMessage{
						Kind:  messageKindRegisterResponse,
						From:  s.handler.myIdentity,
						OK:    false,
						Error: rejectMsg,
					}
				}
			} else {
				s.handler.serviceDiscovery.Add(svc)
			}
		}
		*registeredService = svc
	} else if sd, ok := s.handler.serviceDiscovery.(*serviceDiscovery); ok && !sd.amILeader.Load() {
		stateMu.Unlock()
		return &sessionMessage{
			Kind:  messageKindRegisterResponse,
			From:  s.handler.myIdentity,
			OK:    false,
			Error: errNotLeaderMsg,
		}
	}
	stateMu.Unlock()

	if replaced != nil && replaced.Client != nil {
		_ = replaced.Client.Close()
	}

	logger.Log.Debug("registered client", "client", req.Identity.Name, "assignmentStrategy", req.AssignmentStrategy)
	return &sessionMessage{
		Kind: messageKindRegisterResponse,
		From: s.handler.myIdentity,
		OK:   true,
	}
}

func (s *server) handleRebalanceRequest(req *sessionMessage) *sessionMessage {
	return s.handleRebalanceRequestWithContext(context.Background(), req)
}

func (s *server) handleRebalanceRequestWithContext(streamCtx context.Context, req *sessionMessage) *sessionMessage {
	if !s.allowInboundRebalance {
		return &sessionMessage{
			Kind:  messageKindRebalanceResponse,
			From:  s.handler.myIdentity,
			OK:    false,
			Error: errInboundRebalanceDeny,
		}
	}
	if err := validateRebalanceMessage(req); err != nil {
		return &sessionMessage{
			Kind:  messageKindRebalanceResponse,
			From:  s.handler.myIdentity,
			OK:    false,
			Error: err.Error(),
		}
	}
	if s.handler.serviceDiscovery != nil {
		if sd, ok := s.handler.serviceDiscovery.(*serviceDiscovery); ok {
			if req.From == nil || req.From.Name == "" {
				return &sessionMessage{
					Kind:  messageKindRebalanceResponse,
					From:  s.handler.myIdentity,
					OK:    false,
					Error: "unauthorized rebalance sender: missing sender identity",
				}
			}
			strategy, selfID := resolveRebalanceStrategyAndSelf(s.handler.myIdentity, req)
			newInfo, _ := buildTopologyModel(
				int(req.MemberNumber),
				int(req.TotalMembers),
				selfID,
				req.MemberIDs,
				req.Epoch,
				strategy,
			)
			if !sd.setFollowerTopologyInfoFromLeader(req.From.Name, peerIPFromContext(streamCtx), newInfo) {
				return &sessionMessage{
					Kind:  messageKindRebalanceResponse,
					From:  s.handler.myIdentity,
					OK:    false,
					Error: "unauthorized rebalance sender",
				}
			}
		} else {
			applyIncomingRebalance(s.handler.serviceDiscovery, s.handler.myIdentity, req)
		}
	}
	return &sessionMessage{
		Kind: messageKindRebalanceResponse,
		From: s.handler.myIdentity,
		OK:   true,
	}
}

func (s *server) handleReleasedReport(
	sess *bidiSession,
	req *sessionMessage,
	stateMu *sync.Mutex,
	registeredService **Service,
) {
	if req.Epoch == 0 || s.handler.serviceDiscovery == nil {
		return
	}
	stateMu.Lock()
	if sess != nil && sess.isClosed() {
		stateMu.Unlock()
		return
	}
	svc := *registeredService
	stateMu.Unlock()

	if svc == nil || svc.Name == "" {
		return
	}
	if reporter, ok := s.handler.serviceDiscovery.(peerReleasedReporter); ok {
		reporter.onPeerReleased(svc.Name, req.Epoch)
	}
}

func (s *server) Session(stream grpc.ServerStream) error {
	var (
		stateMu           sync.Mutex
		registeredService *Service
		regTimer          *time.Timer
		regTimerMu        sync.Mutex
	)
	stopRegTimer := func() {
		regTimerMu.Lock()
		if regTimer != nil {
			regTimer.Stop()
			regTimer = nil
		}
		regTimerMu.Unlock()
	}

	streamCtx := stream.Context()
	sess := newBidiSession(
		stream,
		s.lookupConnCancel(streamCtx),
		func(cur *bidiSession, req *sessionMessage) *sessionMessage {
			return s.handleStreamRequest(streamCtx, cur, req, &stateMu, &registeredService, stopRegTimer)
		},
		func(_ *bidiSession) {
			stopRegTimer()
			var removed *Service
			stateMu.Lock()
			svc := registeredService
			registeredService = nil
			if svc != nil && s.handler.serviceDiscovery != nil {
				if sd, ok := s.handler.serviceDiscovery.(*serviceDiscovery); ok {
					removed = sd.removeIfSameWithoutClose(svc.Name, svc)
				}
			}
			stateMu.Unlock()

			if removed != nil && removed.Client != nil {
				_ = removed.Client.Close()
			}
		},
	)

	if !s.trackSession(sess) {
		return status.Error(codes.ResourceExhausted, "max rpc connections reached or server stopping")
	}
	defer s.untrackSession(sess)

	deadline := s.registerDeadline
	if deadline <= 0 {
		deadline = defaultRPCRegisterDeadline
	}
	regTimerMu.Lock()
	regTimer = time.AfterFunc(deadline, func() {
		stateMu.Lock()
		registered := registeredService != nil
		stateMu.Unlock()
		if !registered {
			sess.close(errRegisterDeadline)
		}
	})
	regTimerMu.Unlock()
	defer stopRegTimer()

	sess.runReadLoop()
	return nil
}

func (s *server) Listen() {
	tlsCfg, err := s.resolveTLSConfig()
	if err != nil {
		logger.Log.Error("error while configuring rpc server tls", "error", err)
		panic(err)
	}

	idleDeadline := s.registerDeadline
	if idleDeadline <= 0 {
		idleDeadline = defaultRPCRegisterDeadline
	}
	grpcOpts := []grpc.ServerOption{
		grpc.ForceServerCodecV2(sessionCodec{}),
		grpc.MaxConcurrentStreams(maxRPCConcurrentStreamsPerConn),
		grpc.MaxRecvMsgSize(maxRPCMessageBytes),
		grpc.MaxSendMsgSize(maxRPCMessageBytes),
		grpc.ConnectionTimeout(rpcConnectionTimeout),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			MaxConnectionIdle: idleDeadline,
			Time:              serverKeepaliveTime,
			Timeout:           serverKeepaliveTimeout,
		}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             serverKeepaliveMinTime,
			PermitWithoutStream: false,
		}),
	}
	if tlsCfg != nil {
		grpcOpts = append(grpcOpts, grpc.Creds(credentials.NewTLS(tlsCfg)))
	}

	grpcServer := grpc.NewServer(grpcOpts...)
	grpcServer.RegisterService(&serviceDiscoveryServiceDesc, s)

	rawListener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", fmt.Sprintf(":%d", s.port))
	if err != nil {
		logger.Log.Error("error while listening rpc server", "error", err)
		panic(err)
	}
	listener := &connTrackingListener{Listener: rawListener, srv: s}

	s.mu.Lock()
	if s.stopping.Load() {
		s.mu.Unlock()
		_ = listener.Close()
		grpcServer.Stop()
		return
	}
	s.listener = listener
	s.grpcServer = grpcServer
	s.wg.Add(1)
	s.mu.Unlock()

	logger.Log.Info("rpc server started", "port", s.port, "tls", tlsCfg != nil)

	go func() {
		defer s.wg.Done()
		if serveErr := grpcServer.Serve(listener); serveErr != nil && !s.stopping.Load() && !errors.Is(serveErr, grpc.ErrServerStopped) {
			logger.Log.Error("rpc server serve error", "error", serveErr)
		}
		logger.Log.Info("rpc server stopped")
	}()
}

func (s *server) Shutdown() {
	s.mu.Lock()
	s.stopping.Store(true)
	grpcServer := s.grpcServer
	s.grpcServer = nil
	s.listener = nil
	activeSessions := make([]*bidiSession, 0, len(s.sessions))
	for sess := range s.sessions {
		activeSessions = append(activeSessions, sess)
	}
	s.mu.Unlock()

	var closeWg sync.WaitGroup
	for _, sess := range activeSessions {
		closeWg.Add(1)
		go func(cur *bidiSession) {
			defer closeWg.Done()
			cur.closeWithNotify(errServerShutdown)
		}(sess)
	}
	closeWg.Wait()

	if grpcServer != nil {
		grpcServer.Stop()
	}

	s.wg.Wait()
}

func NewServer(port int, myIdentity *models.Identity, serviceDiscovery ServiceDiscovery, opts ...ServerOption) Server {
	s := &server{
		port:     port,
		sessions: make(map[*bidiSession]struct{}),
		conns:    make(map[string]net.Conn),
		handler: &Handler{
			port:             port,
			myIdentity:       myIdentity,
			serviceDiscovery: serviceDiscovery,
		},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s
}

// streamClient implements Client over an already-established server-side gRPC
// bi-directional stream so the leader can ping and rebalance followers without
// opening a second reverse connection.
type streamClient struct {
	session        *bidiSession
	myIdentity     *models.Identity
	targetIdentity *models.Identity
	callTimeout    time.Duration
	closed         atomic.Bool
}

func newStreamClient(session *bidiSession, myIdentity, targetIdentity *models.Identity) *streamClient {
	return &streamClient{
		session:        session,
		myIdentity:     myIdentity,
		targetIdentity: targetIdentity,
		callTimeout:    defaultStreamClientTimout,
	}
}

func (sc *streamClient) Close() error {
	sc.closed.Store(true)
	if sc.session != nil {
		sc.session.closeWithNotify(errSessionClosed)
	}
	return nil
}

func (sc *streamClient) IsConnected() bool {
	return !sc.closed.Load() && sc.session != nil && !sc.session.isClosed()
}

func (sc *streamClient) request(req *sessionMessage, opName string) error {
	return sc.requestContext(context.Background(), req, opName)
}

func (sc *streamClient) requestContext(baseCtx context.Context, req *sessionMessage, opName string) error {
	if !sc.IsConnected() {
		return errSessionClosed
	}
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	if err := baseCtx.Err(); err != nil {
		return err
	}
	timeout := sc.callTimeout
	if timeout <= 0 {
		timeout = defaultStreamClientTimout
	}
	ctx, cancel := context.WithTimeout(baseCtx, timeout)
	defer cancel()

	resp, err := sc.session.request(ctx, req, opName)
	if err != nil {
		if errors.Is(err, errRPCTimeout) {
			sc.session.closeWithNotify(err)
		}
		return err
	}
	if resp.Error != "" {
		return errors.New(resp.Error)
	}
	if !resp.OK {
		return fmt.Errorf("rpc %s rejected by peer", opName)
	}
	return nil
}

func (sc *streamClient) Ping() error {
	return sc.PingContext(context.Background())
}

func (sc *streamClient) PingContext(ctx context.Context) error {
	return sc.requestContext(ctx, &sessionMessage{
		Kind: messageKindPingRequest,
		From: sc.myIdentity,
	}, "Ping")
}

func (sc *streamClient) Register() error {
	return errors.New("register not supported on server-side stream client")
}

func (sc *streamClient) Reconnect() error {
	return errors.New("reconnect not supported on server-side stream client")
}

func (sc *streamClient) Rebalance(memberNumber int, totalMembers int) error {
	return sc.request(&sessionMessage{
		Kind:         messageKindRebalanceRequest,
		From:         sc.myIdentity,
		MemberNumber: int32(memberNumber),
		TotalMembers: int32(totalMembers),
	}, "Rebalance")
}

func (sc *streamClient) RebalanceTopology(
	memberNumber int,
	totalMembers int,
	memberIDs []string,
	epoch uint64,
	strategy string,
) error {
	return sc.RebalanceTopologyContext(context.Background(), memberNumber, totalMembers, memberIDs, epoch, strategy)
}

func (sc *streamClient) RebalanceTopologyContext(
	ctx context.Context,
	memberNumber int,
	totalMembers int,
	memberIDs []string,
	epoch uint64,
	strategy string,
) error {
	return sc.requestContext(ctx, &sessionMessage{
		Kind:               messageKindRebalanceRequest,
		From:               sc.myIdentity,
		MemberNumber:       int32(memberNumber),
		TotalMembers:       int32(totalMembers),
		MemberIDs:          memberIDs,
		Epoch:              epoch,
		AssignmentStrategy: strategy,
	}, "Rebalance")
}

func (sc *streamClient) NotifyBarrierReady(epoch uint64) error {
	timeout := sc.callTimeout
	if timeout <= 0 {
		timeout = defaultStreamClientTimout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return sc.NotifyBarrierReadyContext(ctx, epoch)
}

func (sc *streamClient) NotifyBarrierReadyContext(ctx context.Context, epoch uint64) error {
	if !sc.IsConnected() {
		return errSessionClosed
	}
	return sc.session.sendWithContext(ctx, &sessionMessage{
		Kind:  messageKindBarrierReady,
		From:  sc.myIdentity,
		Epoch: epoch,
	})
}
