package servicediscovery

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/models"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
)

const (
	defaultRPCDialTimeout  = 5 * time.Second
	defaultRPCCallTimeout  = 5 * time.Second
	clientKeepaliveTime    = 15 * time.Second
	clientKeepaliveTimeout = 5 * time.Second
)

var errRPCTimeout = errors.New("rpc call timed out")

type Client interface {
	Close() error
	Ping() error
	Register() error
	IsConnected() bool
	Reconnect() error
	Rebalance(memberNumber int, totalMembers int) error
}

type ClientOption func(*client)

func WithClientTLS(cfg config.RPCTLS) ClientOption {
	return func(c *client) {
		c.tlsOpts = cfg
	}
}

func WithClientTLSConfig(tlsCfg *tls.Config) ClientOption {
	return func(c *client) {
		c.tlsConfig = tlsCfg
	}
}

// WithClientServiceDiscovery wires the local ServiceDiscovery into the gRPC
// bi-directional stream client so server-initiated Rebalance requests pushed
// down the stream update this member's membership state directly.
func WithClientServiceDiscovery(sd ServiceDiscovery) ClientOption {
	return func(c *client) {
		c.serviceDiscovery = sd
	}
}

// WithClientAssignmentStrategy advertises this follower's configured vBucket
// assignment strategy during Register so the leader can negotiate a cluster-wide
// strategy across mixed-version rolling upgrades.
func WithClientAssignmentStrategy(strategy string) ClientOption {
	return func(c *client) {
		c.assignmentStrategy = strategy
	}
}

// WithClientDialContext binds the initial dial/connect lifecycle in NewClient
// to ctx so role changes or shutdown can abort unreachable-leader dials promptly.
func WithClientDialContext(ctx context.Context) ClientOption {
	return func(c *client) {
		c.dialCtx = ctx
	}
}

type client struct {
	conn               *grpc.ClientConn
	session            *bidiSession
	serviceDiscovery   ServiceDiscovery
	myIdentity         *models.Identity
	targetIdentity     *models.Identity
	tlsConfig          *tls.Config
	dialCtx            context.Context
	tlsOpts            config.RPCTLS
	assignmentStrategy string
	port               int
	dialTimeout        time.Duration
	callTimeout        time.Duration
	dialRetryDelay     time.Duration
	callRetryDelay     time.Duration
	mu                 sync.Mutex
	connected          bool
	closed             bool
}

func (c *client) resolveTransportCredentials() (credentials.TransportCredentials, error) {
	if c.tlsConfig != nil {
		cfg := c.tlsConfig.Clone()
		if cfg.MinVersion == 0 {
			cfg.MinVersion = tls.VersionTLS12
		}
		return credentials.NewTLS(cfg), nil
	}
	if c.tlsOpts.Enabled {
		tlsCfg, err := BuildClientTLSConfig(c.tlsOpts)
		if err != nil {
			return nil, err
		}
		return credentials.NewTLS(tlsCfg), nil
	}
	return insecure.NewCredentials(), nil
}

func waitForConnReady(ctx context.Context, conn *grpc.ClientConn) error {
	conn.Connect()
	for {
		state := conn.GetState()
		switch state {
		case connectivity.Ready:
			return nil
		case connectivity.TransientFailure, connectivity.Shutdown:
			return fmt.Errorf("grpc connection entered state %s", state)
		case connectivity.Idle, connectivity.Connecting:
			if !conn.WaitForStateChange(ctx, state) {
				if errors.Is(ctx.Err(), context.DeadlineExceeded) {
					return fmt.Errorf("%w: grpc dial", errRPCTimeout)
				}
				return ctx.Err()
			}
		}
	}
}

func (c *client) handleIncomingRequest(_ *bidiSession, req *sessionMessage) *sessionMessage {
	switch req.Kind {
	case messageKindPingRequest:
		return &sessionMessage{
			Kind: messageKindPingResponse,
			From: c.myIdentity,
			OK:   true,
		}
	case messageKindRebalanceRequest:
		if err := validateRebalancePayload(int(req.MemberNumber), int(req.TotalMembers)); err != nil {
			return &sessionMessage{
				Kind:  messageKindRebalanceResponse,
				From:  c.myIdentity,
				OK:    false,
				Error: err.Error(),
			}
		}
		if c.serviceDiscovery != nil {
			applyIncomingRebalanceFromClient(c.serviceDiscovery, c, c.myIdentity, req)
		}
		return &sessionMessage{
			Kind: messageKindRebalanceResponse,
			From: c.myIdentity,
			OK:   true,
		}
	case messageKindBarrierReady:
		if req.Epoch != 0 && c.serviceDiscovery != nil {
			if notifier, ok := c.serviceDiscovery.(clientBarrierReadyNotifier); ok {
				notifier.onClientBarrierReady(c, req.Epoch)
			} else if notifier, ok := c.serviceDiscovery.(barrierReadyNotifier); ok {
				notifier.onBarrierReady(req.Epoch)
			}
		}
		return nil
	case messageKindUnspecified, messageKindPingResponse, messageKindRegisterRequest,
		messageKindRegisterResponse, messageKindRebalanceResponse, messageKindClose,
		messageKindReleasedReport:
		return nil
	default:
		return nil
	}
}

func (c *client) onSessionClosed(sess *bidiSession) {
	c.mu.Lock()
	if c.session == sess {
		c.connected = false
	}
	c.mu.Unlock()
}

func (c *client) dialAndOpenStream(
	baseCtx context.Context,
	creds credentials.TransportCredentials,
	dialTimeout time.Duration,
) (*grpc.ClientConn, *bidiSession, error) {
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	connectAddress := net.JoinHostPort(c.targetIdentity.IP, strconv.Itoa(c.port))
	conn, err := grpc.NewClient(
		"passthrough:///"+connectAddress,
		grpc.WithTransportCredentials(creds),
		grpc.WithDefaultCallOptions(grpc.ForceCodecV2(sessionCodec{})),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                clientKeepaliveTime,
			Timeout:             clientKeepaliveTimeout,
			PermitWithoutStream: true,
		}),
	)
	if err != nil {
		return nil, nil, err
	}

	dialCtx, dialCancel := context.WithTimeout(baseCtx, dialTimeout)
	err = waitForConnReady(dialCtx, conn)
	dialCancel()
	if err != nil {
		_ = conn.Close()
		return nil, nil, err
	}
	if err := baseCtx.Err(); err != nil {
		_ = conn.Close()
		return nil, nil, err
	}

	streamCtx, streamCancel := context.WithCancel(context.Background())
	grpcStream, err := conn.NewStream(streamCtx, &sessionStreamDesc, sessionFullMethod)
	if err != nil {
		streamCancel()
		_ = conn.Close()
		return nil, nil, err
	}

	sess := newBidiSession(grpcStream, streamCancel, c.handleIncomingRequest, c.onSessionClosed)
	sess.start()
	return conn, sess, nil
}

func (c *client) connect() error {
	return c.connectWithContext(c.dialCtx)
}

func (c *client) connectWithContext(baseCtx context.Context) error {
	if c.targetIdentity == nil || c.targetIdentity.IP == "" {
		return errors.New("target identity IP is empty")
	}
	if baseCtx == nil {
		baseCtx = context.Background()
	}

	creds, err := c.resolveTransportCredentials()
	if err != nil {
		return err
	}

	retryDelay := c.dialRetryDelay
	if retryDelay <= 0 {
		retryDelay = time.Second
	}
	dialTimeout := c.dialTimeout
	if dialTimeout <= 0 {
		dialTimeout = defaultRPCDialTimeout
	}

	var lastErr error
	for attempt := range 3 {
		if err := baseCtx.Err(); err != nil {
			return err
		}
		if attempt > 0 {
			timer := time.NewTimer(retryDelay)
			select {
			case <-baseCtx.Done():
				timer.Stop()
				return baseCtx.Err()
			case <-timer.C:
			}
		}

		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return errors.New("rpc client is closed")
		}
		c.mu.Unlock()

		conn, sess, dialErr := c.dialAndOpenStream(baseCtx, creds, dialTimeout)
		if dialErr != nil {
			lastErr = dialErr
			if baseCtx.Err() != nil {
				return baseCtx.Err()
			}
			continue
		}

		c.mu.Lock()
		if c.closed || baseCtx.Err() != nil {
			c.mu.Unlock()
			sess.close(errors.New("rpc client is closed"))
			_ = conn.Close()
			if err := baseCtx.Err(); err != nil {
				return err
			}
			return errors.New("rpc client is closed")
		}
		oldConn := c.conn
		oldSess := c.session
		c.conn = conn
		c.session = sess
		c.connected = true
		c.mu.Unlock()

		if oldSess != nil {
			oldSess.closeWithNotify(errSessionClosed)
		}
		if oldConn != nil {
			_ = oldConn.Close()
		}

		logger.Log.Debug("connected as grpc bidi stream", "client", c.targetIdentity.Name)

		return nil
	}
	return lastErr
}

func (c *client) closeConn(markClosed bool) error {
	c.mu.Lock()
	if markClosed {
		c.closed = true
	}
	sess := c.session
	conn := c.conn
	wasActive := c.connected || sess != nil || conn != nil
	c.connected = false
	c.session = nil
	c.conn = nil
	c.mu.Unlock()

	if !wasActive {
		return nil
	}

	if c.targetIdentity != nil {
		logger.Log.Debug("closing rpc client", "client", c.targetIdentity.Name)
	}

	if sess != nil {
		sess.closeWithNotify(errSessionClosed)
	}
	if conn != nil {
		return conn.Close()
	}
	return nil
}

func (c *client) Close() error {
	return c.closeConn(true)
}

func (c *client) IsConnected() bool {
	c.mu.Lock()
	connected := c.connected && c.session != nil && !c.session.isClosed()
	c.mu.Unlock()
	return connected
}

func (c *client) Reconnect() error {
	logger.Log.Debug("reconnecting rpc client", "client", c.targetIdentity.Name)
	c.mu.Lock()
	c.closed = false
	c.mu.Unlock()
	return c.connectWithContext(context.Background())
}

func (c *client) callOnce(reqFactory func() *sessionMessage, opName string, timeout time.Duration) error {
	c.mu.Lock()
	sess := c.session
	c.mu.Unlock()
	if sess == nil || sess.isClosed() {
		return errors.New("rpc client is not connected")
	}

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	resp, err := sess.request(ctx, reqFactory(), opName)
	if err != nil {
		if errors.Is(err, errRPCTimeout) {
			_ = c.closeConn(false)
			return fmt.Errorf("%w: %s after %s", errRPCTimeout, opName, timeout)
		}
		return err
	}
	if resp.Error != "" {
		return errors.New(resp.Error)
	}
	if !resp.OK {
		return fmt.Errorf("rpc %s rejected by server", opName)
	}
	return nil
}

func (c *client) call(reqFactory func() *sessionMessage, opName string) error {
	retryDelay := c.callRetryDelay
	if retryDelay <= 0 {
		retryDelay = 100 * time.Millisecond
	}
	callTimeout := c.callTimeout
	if callTimeout <= 0 {
		callTimeout = defaultRPCCallTimeout
	}

	var lastErr error
	for attempt := range 3 {
		if attempt > 0 {
			time.Sleep(retryDelay)
		}
		err := c.callOnce(reqFactory, opName, callTimeout)
		if err == nil {
			return nil
		}
		lastErr = err
		// Do not retry against a closed/timed-out stream and overwrite the timeout error.
		if errors.Is(err, errRPCTimeout) {
			return err
		}
	}
	return lastErr
}

func (c *client) Ping() error {
	return c.call(func() *sessionMessage {
		return &sessionMessage{
			Kind: messageKindPingRequest,
			From: c.myIdentity,
		}
	}, "Ping")
}

func (c *client) Register() error {
	return c.call(func() *sessionMessage {
		return &sessionMessage{
			Kind:               messageKindRegisterRequest,
			From:               c.myIdentity,
			Identity:           c.myIdentity,
			AssignmentStrategy: c.assignmentStrategy,
		}
	}, "Register")
}

func (c *client) Rebalance(memberNumber int, totalMembers int) error {
	return c.call(func() *sessionMessage {
		return &sessionMessage{
			Kind:         messageKindRebalanceRequest,
			From:         c.myIdentity,
			MemberNumber: int32(memberNumber),
			TotalMembers: int32(totalMembers),
		}
	}, "Rebalance")
}

func (c *client) RebalanceTopology(
	memberNumber int,
	totalMembers int,
	memberIDs []string,
	epoch uint64,
	strategy string,
) error {
	return c.call(func() *sessionMessage {
		return &sessionMessage{
			Kind:               messageKindRebalanceRequest,
			From:               c.myIdentity,
			MemberNumber:       int32(memberNumber),
			TotalMembers:       int32(totalMembers),
			MemberIDs:          memberIDs,
			Epoch:              epoch,
			AssignmentStrategy: strategy,
		}
	}, "Rebalance")
}

func (c *client) ReportReleased(epoch uint64) error {
	c.mu.Lock()
	sess := c.session
	c.mu.Unlock()
	if sess == nil || sess.isClosed() {
		return errors.New("rpc client is not connected")
	}
	return sess.send(&sessionMessage{
		Kind:  messageKindReleasedReport,
		From:  c.myIdentity,
		Epoch: epoch,
	})
}

func NewClient(port int, myIdentity *models.Identity, targetIdentity *models.Identity, opts ...ClientOption) (Client, error) {
	c := &client{
		port:           port,
		myIdentity:     myIdentity,
		targetIdentity: targetIdentity,
		dialTimeout:    defaultRPCDialTimeout,
		callTimeout:    defaultRPCCallTimeout,
		dialRetryDelay: time.Second,
		callRetryDelay: 100 * time.Millisecond,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}

	if err := c.connect(); err != nil {
		return nil, err
	}

	return c, nil
}
