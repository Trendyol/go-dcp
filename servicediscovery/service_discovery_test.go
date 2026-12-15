package servicediscovery

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/membership"
	"github.com/Trendyol/go-dcp/models"
	"github.com/asaskevich/EventBus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/peer"
	"google.golang.org/protobuf/encoding/protowire"
)

type mockRPCClient struct {
	mu             sync.Mutex
	pingErr        error
	reconnectErr   error
	registerErr    error
	rebalanceErr   error
	connected      bool
	closed         bool
	pingCalls      int
	reconnectCalls int
	registerCalls  int
	rebalanceCalls []rebalanceCall
}

type rebalanceCall struct {
	memberNumber int
	totalMembers int
}

func (m *mockRPCClient) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	m.connected = false
	return nil
}

func (m *mockRPCClient) Ping() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pingCalls++
	return m.pingErr
}

func (m *mockRPCClient) Register() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.registerCalls++
	return m.registerErr
}

func (m *mockRPCClient) IsConnected() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.connected
}

func (m *mockRPCClient) Reconnect() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reconnectCalls++
	return m.reconnectErr
}

func (m *mockRPCClient) Rebalance(memberNumber int, totalMembers int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rebalanceCalls = append(m.rebalanceCalls, rebalanceCall{memberNumber, totalMembers})
	return m.rebalanceErr
}

func getFreePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func TestServiceSort(t *testing.T) {
	services := []Service{
		*NewService(nil, "pod-c", 300),
		*NewService(nil, "pod-a", 100),
		*NewService(nil, "pod-b", 200),
	}

	ServiceBy(func(s1, s2 *Service) bool {
		return s1.ClusterJoinTime < s2.ClusterJoinTime
	}).Sort(services)

	if services[0].Name != "pod-a" || services[1].Name != "pod-b" || services[2].Name != "pod-c" {
		t.Fatalf("unexpected sort order: %+v", services)
	}
}

func TestRPCServerAndClient(t *testing.T) {
	port := getFreePort(t)
	leaderBus := EventBus.New()
	leaderSD := NewServiceDiscovery(&config.Dcp{}, leaderBus).(*serviceDiscovery)

	followerBus := EventBus.New()
	followerSD := NewServiceDiscovery(&config.Dcp{}, followerBus)
	followerGotModel := make(chan *membership.Model, 1)
	if err := followerBus.Subscribe(helpers.MembershipChangedBusEventName, func(m *membership.Model) {
		followerGotModel <- m
	}); err != nil {
		t.Fatal(err)
	}

	leaderID := &models.Identity{IP: "127.0.0.1", Name: "leader", ClusterJoinTime: 1}
	followerID := &models.Identity{IP: "127.0.0.1", Name: "follower", ClusterJoinTime: 2}

	leaderSD.BeLeader()
	srv := NewServer(port, leaderID, leaderSD, WithAllowInboundRebalance(true))
	srv.Listen()
	defer srv.Shutdown()

	c, err := NewClient(port, followerID, leaderID, WithClientServiceDiscovery(followerSD))
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer func() { _ = c.Close() }()

	if !c.IsConnected() {
		t.Fatal("expected IsConnected() == true")
	}
	if err := c.Ping(); err != nil {
		t.Fatalf("Ping failed: %v", err)
	}
	if err := c.Register(); err != nil {
		t.Fatalf("Register failed: %v", err)
	}
	if all := leaderSD.GetAll(); len(all) != 1 || all[0] != "follower" {
		t.Fatalf("expected follower registered, got %v", all)
	}

	// Verify bi-directional stream: leader pings and rebalances follower over the
	// SAME stream without the follower running its own server.
	followerSvc, ok := leaderSD.services.Load("follower")
	if !ok || followerSvc == nil || followerSvc.Client == nil {
		t.Fatal("expected registered follower service on leader")
	}
	if err := followerSvc.Client.Ping(); err != nil {
		t.Fatalf("leader->follower bidi Ping failed: %v", err)
	}
	if err := followerSvc.Client.Rebalance(2, 4); err != nil {
		t.Fatalf("leader->follower bidi Rebalance failed: %v", err)
	}
	select {
	case m := <-followerGotModel:
		if m.MemberNumber != 2 || m.TotalMembers != 4 {
			t.Fatalf("unexpected follower rebalance model: %+v", m)
		}
	case <-time.After(time.Second):
		t.Fatal("expected follower MembershipChanged event over bidi stream")
	}

	// Step down leader and assign follower as the new leader before verifying opt-in
	// legacy server-side RebalanceRequest handling (requires matching assigned leader).
	leaderSD.DontBeLeader()
	newLeaderSvc := NewService(&mockRPCClient{connected: true}, followerID.Name, followerID.ClusterJoinTime)
	newLeaderSvc.IP = followerID.IP
	leaderSD.AssignLeader(newLeaderSvc)
	assertRPCRebalanceAndClose(t, leaderBus, c)
	leaderSD.RemoveAll()
}

func assertRPCRebalanceAndClose(t *testing.T, leaderBus EventBus.Bus, c Client) {
	t.Helper()
	gotModel := make(chan *membership.Model, 1)
	if err := leaderBus.Subscribe(helpers.MembershipChangedBusEventName, func(m *membership.Model) {
		gotModel <- m
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.Rebalance(2, 3); err != nil {
		t.Fatalf("Rebalance failed: %v", err)
	}
	select {
	case m := <-gotModel:
		if m.MemberNumber != 2 || m.TotalMembers != 3 {
			t.Fatalf("unexpected rebalance model: %+v", m)
		}
	case <-time.After(time.Second):
		t.Fatal("expected MembershipChanged event")
	}

	if err := c.Reconnect(); err != nil {
		t.Fatalf("Reconnect failed: %v", err)
	}
	if err := c.Close(); err != nil || c.IsConnected() {
		t.Fatalf("Close failed: err=%v connected=%v", err, c.IsConnected())
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second Close failed: %v", err)
	}

	c.(*client).callRetryDelay = time.Millisecond
	if err := c.Ping(); err == nil {
		t.Fatal("expected error calling Ping on closed client")
	}
}

func TestRPCClientAndServerErrors(t *testing.T) {
	closedPort := getFreePort(t)
	c := &client{
		port:           closedPort,
		myIdentity:     &models.Identity{IP: "127.0.0.1", Name: "me"},
		targetIdentity: &models.Identity{IP: "127.0.0.1", Name: "target"},
		dialRetryDelay: time.Millisecond,
	}
	if err := c.connect(); err == nil {
		t.Fatal("expected error connecting to closed port")
	}

	// Handler.Register error when target is unreachable
	h := &Handler{
		port:       closedPort,
		myIdentity: &models.Identity{IP: "127.0.0.1", Name: "leader"},
	}
	var reply bool
	err := h.Register(Register{
		From:     &models.Identity{IP: "127.0.0.1", Name: "bad"},
		Identity: &models.Identity{IP: "127.0.0.1", Name: "bad"},
	}, &reply)
	if err == nil || reply {
		t.Fatalf("expected Register error & reply=false, got err=%v reply=%v", err, reply)
	}

	// Shutdown on unstarted server is safe.
	s := NewServer(closedPort, &models.Identity{}, nil)
	s.Shutdown()

	// Validation on nil/malformed/self/loopback Identity in Register and unbounded Rebalance payload.
	if err := h.Register(Register{Identity: nil}, &reply); err == nil || reply {
		t.Fatal("expected error for nil Identity in Register")
	}
	if err := h.Register(Register{Identity: &models.Identity{IP: "not-an-ip", Name: "x"}}, &reply); err == nil {
		t.Fatal("expected error for malformed IP in Register")
	}
	if err := h.Register(Register{Identity: &models.Identity{IP: "127.0.0.1", Name: "leader"}}, &reply); err == nil {
		t.Fatal("expected error for self-registration")
	}
	podHandler := &Handler{port: closedPort, myIdentity: &models.Identity{IP: "10.0.0.1", Name: "leader"}}
	if err := podHandler.Register(Register{Identity: &models.Identity{IP: "127.0.0.1", Name: "spoof"}}, &reply); err == nil {
		t.Fatal("expected loopback IP rejected when leader IP is non-loopback")
	}
	if err := h.Rebalance(Rebalance{MemberNumber: 0, TotalMembers: 0}, &reply); err == nil || reply {
		t.Fatal("expected error for 0/0 Rebalance payload")
	}
	if err := h.Rebalance(Rebalance{MemberNumber: 5, TotalMembers: 2}, &reply); err == nil || reply {
		t.Fatal("expected error for memberNumber > totalMembers Rebalance payload")
	}
	if err := h.Rebalance(Rebalance{MemberNumber: 1, TotalMembers: 1000000000}, &reply); err == nil || reply {
		t.Fatal("expected error for unbounded totalMembers in Rebalance")
	}
}

type hungGRPCServer struct {
	blockCh chan struct{}
}

func (h *hungGRPCServer) Session(stream grpc.ServerStream) error {
	// Accept the bi-directional stream and read incoming messages without ever replying.
	for {
		msg := new(sessionMessage)
		if err := stream.RecvMsg(msg); err != nil {
			return err
		}
		select {
		case <-h.blockCh:
			return nil
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}
}

func TestRPCClient_CallTimeoutOnHungPeerE2E(t *testing.T) {
	// Case 1: raw TCP listener accepts connections and never sends HTTP/2 SETTINGS;
	// gRPC dial must time out promptly with errRPCTimeout.
	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rawLn.Close() }()

	accepted := make(chan net.Conn, 8)
	go func() {
		for {
			conn, aErr := rawLn.Accept()
			if aErr != nil {
				return
			}
			accepted <- conn
		}
	}()
	t.Cleanup(func() {
		for {
			select {
			case conn := <-accepted:
				_ = conn.Close()
			default:
				return
			}
		}
	})

	rawPort := rawLn.Addr().(*net.TCPAddr).Port
	dialClient := &client{
		port:           rawPort,
		myIdentity:     &models.Identity{IP: "127.0.0.1", Name: "me"},
		targetIdentity: &models.Identity{IP: "127.0.0.1", Name: "hung-tcp"},
		dialTimeout:    60 * time.Millisecond,
		callTimeout:    50 * time.Millisecond,
		dialRetryDelay: time.Millisecond,
		callRetryDelay: time.Millisecond,
	}
	dialStart := time.Now()
	if err := dialClient.connect(); !errors.Is(err, errRPCTimeout) {
		t.Fatalf("expected errRPCTimeout dialing hung TCP peer, got: %v", err)
	}
	if elapsed := time.Since(dialStart); elapsed > 2*time.Second {
		t.Fatalf("hung TCP dial took too long: %s", elapsed)
	}

	// Case 2: real gRPC server accepts the bidi stream and never responds to Ping;
	// Ping must time out with errRPCTimeout and tear down the broken stream.
	grpcLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	hung := &hungGRPCServer{blockCh: make(chan struct{})}
	gs := grpc.NewServer(grpc.ForceServerCodecV2(sessionCodec{}))
	gs.RegisterService(&serviceDiscoveryServiceDesc, hung)
	go func() { _ = gs.Serve(grpcLn) }()
	t.Cleanup(func() {
		close(hung.blockCh)
		gs.Stop()
	})

	grpcPort := grpcLn.Addr().(*net.TCPAddr).Port
	c := &client{
		port:           grpcPort,
		myIdentity:     &models.Identity{IP: "127.0.0.1", Name: "me"},
		targetIdentity: &models.Identity{IP: "127.0.0.1", Name: "hung-grpc-peer"},
		dialTimeout:    500 * time.Millisecond,
		callTimeout:    60 * time.Millisecond,
		dialRetryDelay: time.Millisecond,
		callRetryDelay: time.Millisecond,
	}
	if err := c.connect(); err != nil {
		t.Fatalf("connect to hung gRPC server failed: %v", err)
	}
	defer func() { _ = c.Close() }()

	start := time.Now()
	err = c.Ping()
	if !errors.Is(err, errRPCTimeout) {
		t.Fatalf("expected errRPCTimeout from hung gRPC server, got: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("hung gRPC Ping took too long: %s", elapsed)
	}
	if c.IsConnected() {
		t.Fatal("expected client to disconnect after Ping timeout")
	}
}

func TestServiceDiscovery_ReplaceClosesOldAndNoStaleEviction(t *testing.T) {
	sd := NewServiceDiscovery(&config.Dcp{}, EventBus.New()).(*serviceDiscovery)

	oldC := &mockRPCClient{connected: true}
	newC := &mockRPCClient{connected: true}
	sd.Add(NewService(oldC, "pod-1", 100))
	sd.Add(NewService(newC, "pod-1", 200))

	if !oldC.closed {
		t.Fatal("expected replaced service client to be closed")
	}

	// Removing with stale pointer does not evict newer service.
	sd.removeIfSame("pod-1", NewService(oldC, "pod-1", 100))
	if len(sd.GetAll()) != 1 || newC.closed {
		t.Fatal("stale removeIfSame evicted active replacement service")
	}

	// Resigned leader during Ping failure must NOT be reconnected or leaked.
	oldLeader := &mockRPCClient{connected: true, pingErr: errors.New("closed during handoff")}
	newLeader := &mockRPCClient{connected: true}
	sd.AssignLeader(NewService(oldLeader, "leader-a", 1))
	// Swap leader concurrently before reconnect runs.
	oldLeader.pingErr = errors.New("handoff")
	sd.AssignLeader(NewService(newLeader, "leader-b", 2))
	sd.checkLeaderAndServices()
	if oldLeader.reconnectCalls != 0 {
		t.Fatalf("resigned leader should not have been reconnected: calls=%d", oldLeader.reconnectCalls)
	}
}

func TestServiceDiscovery_CRUDAndLeaderOps(t *testing.T) {
	bus := EventBus.New()
	cfg := &config.Dcp{}
	sd := NewServiceDiscovery(cfg, bus)

	c1 := &mockRPCClient{connected: true}
	c2 := &mockRPCClient{connected: true}
	sd.Add(NewService(c2, "svc-2", 200))
	sd.Add(NewService(c1, "svc-1", 100))

	got := sd.GetAll()
	if len(got) != 2 || got[0] != "svc-1" || got[1] != "svc-2" {
		t.Fatalf("GetAll() = %v, want [svc-1 svc-2]", got)
	}

	sd.Remove("svc-1")
	if !c1.closed {
		t.Fatal("expected c1 to be closed on Remove")
	}
	sd.RemoveAll()
	if !c2.closed || len(sd.GetAll()) != 0 {
		t.Fatal("expected all services removed and closed")
	}

	if err := sd.ReassignLeader(); err == nil {
		t.Fatal("expected error when no leader assigned")
	}
	sd.RemoveLeader() // nil-safe

	leaderClient := &mockRPCClient{connected: true}
	sd.AssignLeader(NewService(leaderClient, "leader", 1))
	if err := sd.ReassignLeader(); err != nil {
		t.Fatalf("ReassignLeader failed: %v", err)
	}
	if leaderClient.reconnectCalls != 1 || leaderClient.registerCalls != 1 {
		t.Fatalf("expected reconnect=1 register=1, got %d/%d", leaderClient.reconnectCalls, leaderClient.registerCalls)
	}

	sd.RemoveLeader()
	if !leaderClient.closed {
		t.Fatal("expected leader client closed on RemoveLeader")
	}
}

func TestServiceDiscovery_HeartbeatAndMonitor(t *testing.T) {
	bus := EventBus.New()
	var events atomic.Int32
	if err := bus.Subscribe(helpers.MembershipChangedBusEventName, func(_ *membership.Model) {
		events.Add(1)
	}); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Dcp{}
	cfg.Dcp.Group.Membership.RebalanceDelay = 10 * time.Millisecond
	sd := NewServiceDiscovery(cfg, bus).(*serviceDiscovery)
	sd.heartbeatInterval = 15 * time.Millisecond
	sd.monitorInterval = 15 * time.Millisecond

	badLeader := &mockRPCClient{
		connected:    true,
		pingErr:      errors.New("down"),
		reconnectErr: errors.New("still down"),
	}
	sd.AssignLeader(NewService(badLeader, "old-leader", 1))

	deadFollower := &mockRPCClient{connected: true, pingErr: errors.New("dead")}
	goodFollower := &mockRPCClient{connected: true}
	errFollower := &mockRPCClient{connected: true, rebalanceErr: errors.New("rebalance err")}
	sd.Add(NewService(deadFollower, "dead", 1))
	sd.Add(NewService(goodFollower, "good", 2))
	sd.Add(NewService(errFollower, "errf", 3))

	sd.StartHeartbeat()
	sd.StartHeartbeat() // idempotent
	sd.BeLeader()
	sd.StartMonitor()
	sd.StartMonitor() // idempotent

	time.Sleep(100 * time.Millisecond)

	sd.DontBeLeader()
	sd.StopHeartbeat()
	sd.StopMonitor()
	sd.StopHeartbeat()
	sd.StopMonitor()

	if !badLeader.closed {
		t.Fatal("expected unreachable leader to be closed and removed")
	}
	if !deadFollower.closed {
		t.Fatal("expected dead follower to be closed and removed")
	}
	goodFollower.mu.Lock()
	rebalCount := len(goodFollower.rebalanceCalls)
	goodFollower.mu.Unlock()
	if rebalCount == 0 {
		t.Fatal("expected monitor to send Rebalance to healthy follower")
	}
	if events.Load() == 0 {
		t.Fatal("expected monitor to publish membership change event")
	}
}

func TestServiceDiscovery_ConcurrentAccess(t *testing.T) {
	bus := EventBus.New()
	cfg := &config.Dcp{}
	cfg.Dcp.Group.Membership.RebalanceDelay = 5 * time.Millisecond
	sd := NewServiceDiscovery(cfg, bus).(*serviceDiscovery)
	sd.heartbeatInterval = 10 * time.Millisecond
	sd.monitorInterval = 10 * time.Millisecond

	sd.StartHeartbeat()
	sd.StartMonitor()

	var wg sync.WaitGroup
	for i := range 6 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for j := range 20 {
				if (idx+j)%2 == 0 {
					sd.BeLeader()
				} else {
					sd.DontBeLeader()
				}
				sd.AssignLeader(NewService(&mockRPCClient{connected: true}, "l", int64(j)))
				sd.SetInfo(1, idx+1)
				_ = sd.GetAll()
				if j%5 == 0 {
					sd.RemoveLeader()
				}
			}
		}(i)
	}

	wg.Wait()
	sd.StopHeartbeat()
	sd.StopMonitor()
}

func TestServiceDiscovery_KubernetesHARollingUpgradeAndBarrier(t *testing.T) {
	port := getFreePort(t)

	leaderBus := EventBus.New()
	leaderModels := make(chan *membership.Model, 8)
	_ = leaderBus.Subscribe(helpers.MembershipChangedBusEventName, func(m *membership.Model) {
		leaderModels <- m
	})
	leaderCfg := &config.Dcp{}
	leaderCfg.ApplyDefaults()
	leaderCfg.Dcp.Group.Membership.AssignmentStrategy = config.VBucketAssignmentConsistent
	leaderCfg.Dcp.Group.Membership.RebalanceDelay = 100 * time.Millisecond
	leaderSD := NewServiceDiscovery(leaderCfg, leaderBus).(*serviceDiscovery)
	leaderSD.SetSelfIdentity("pod-leader")
	leaderSD.BeLeader()

	leaderID := &models.Identity{IP: "127.0.0.1", Name: "pod-leader", ClusterJoinTime: 1}
	srv := NewServer(port, leaderID, leaderSD)
	srv.Listen()
	defer srv.Shutdown()

	// 1. Register a legacy follower (empty strategy) and a new follower ("consistent").
	legacyBus := EventBus.New()
	legacyModels := make(chan *membership.Model, 8)
	_ = legacyBus.Subscribe(helpers.MembershipChangedBusEventName, func(m *membership.Model) {
		legacyModels <- m
	})
	legacySD := NewServiceDiscovery(&config.Dcp{}, legacyBus).(*serviceDiscovery)
	legacyID := &models.Identity{IP: "127.0.0.1", Name: "pod-legacy", ClusterJoinTime: 2}
	legacyClient, err := NewClient(port, legacyID, leaderID, WithClientServiceDiscovery(legacySD))
	if err != nil {
		t.Fatalf("legacy NewClient failed: %v", err)
	}
	legacySD.AssignLeader(NewService(legacyClient, leaderID.Name, leaderID.ClusterJoinTime))
	if err := legacyClient.Register(); err != nil {
		t.Fatalf("legacy Register failed: %v", err)
	}

	f1Bus := EventBus.New()
	f1Models := make(chan *membership.Model, 8)
	_ = f1Bus.Subscribe(helpers.MembershipChangedBusEventName, func(m *membership.Model) {
		f1Models <- m
	})
	f1Cfg := &config.Dcp{}
	f1Cfg.ApplyDefaults()
	f1SD := NewServiceDiscovery(f1Cfg, f1Bus).(*serviceDiscovery)
	f1ID := &models.Identity{IP: "127.0.0.1", Name: "pod-f1", ClusterJoinTime: 3}
	f1Client, err := NewClient(
		port, f1ID, leaderID,
		WithClientServiceDiscovery(f1SD),
		WithClientAssignmentStrategy(config.VBucketAssignmentConsistent),
	)
	if err != nil {
		t.Fatalf("f1 NewClient failed: %v", err)
	}
	defer func() { _ = f1Client.Close() }()
	f1SD.AssignLeader(NewService(f1Client, leaderID.Name, leaderID.ClusterJoinTime))
	if err := f1Client.Register(); err != nil {
		t.Fatalf("f1 Register failed: %v", err)
	}

	leaderSD.monitorStep()

	var mLeader, mF1 *membership.Model
	select {
	case mLeader = <-leaderModels:
	case <-time.After(time.Second):
		t.Fatal("leader did not publish mixed-version model")
	}
	select {
	case mF1 = <-f1Models:
	case <-time.After(time.Second):
		t.Fatal("f1 did not receive mixed-version model")
	}
	if mLeader.AssignmentStrategy != config.VBucketAssignmentRange || mF1.AssignmentStrategy != config.VBucketAssignmentRange {
		t.Fatalf("mixed cluster must negotiate range: leader=%+v f1=%+v", mLeader, mF1)
	}
	if !slices.Equal(mLeader.MemberIDs, []string{"pod-f1", "pod-leader", "pod-legacy"}) {
		t.Fatalf("unexpected mixed MemberIDs: %v", mLeader.MemberIDs)
	}

	// Barrier must NOT early-clear while legacy follower is present.
	_ = leaderSD.MarkReleased(context.Background(), mLeader.Epoch)
	_ = f1SD.MarkReleased(context.Background(), mF1.Epoch)
	shortCtx, shortCancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	if leaderSD.WaitAllReleased(shortCtx, mLeader.Epoch) {
		shortCancel()
		t.Fatal("leader barrier must not clear early when legacy peer is present")
	}
	shortCancel()

	// 2. Replace legacy follower with upgraded follower pod-f2 ("consistent").
	_ = legacyClient.Close()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if !slices.Contains(leaderSD.GetAll(), "pod-legacy") {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	// Run monitorStep at 2 members [pod-leader, pod-f1] and allow its departure window
	// (RebalanceDelay=100ms) to elapse so the next step is a pure scale-up -> 3 members.
	leaderSD.monitorStep()
	<-leaderModels
	<-f1Models
	time.Sleep(110 * time.Millisecond)

	f2Bus := EventBus.New()
	f2Models := make(chan *membership.Model, 8)
	_ = f2Bus.Subscribe(helpers.MembershipChangedBusEventName, func(m *membership.Model) {
		f2Models <- m
	})
	f2Cfg := &config.Dcp{}
	f2Cfg.ApplyDefaults()
	f2SD := NewServiceDiscovery(f2Cfg, f2Bus).(*serviceDiscovery)
	f2ID := &models.Identity{IP: "127.0.0.1", Name: "pod-f2", ClusterJoinTime: 4}
	f2Client, err := NewClient(
		port, f2ID, leaderID,
		WithClientServiceDiscovery(f2SD),
		WithClientAssignmentStrategy(config.VBucketAssignmentConsistent),
	)
	if err != nil {
		t.Fatalf("f2 NewClient failed: %v", err)
	}
	defer func() { _ = f2Client.Close() }()
	f2SD.AssignLeader(NewService(f2Client, leaderID.Name, leaderID.ClusterJoinTime))
	if err := f2Client.Register(); err != nil {
		t.Fatalf("f2 Register failed: %v", err)
	}

	leaderSD.monitorStep()

	var mL3, mF13, mF23 *membership.Model
	select {
	case mL3 = <-leaderModels:
	case <-time.After(time.Second):
		t.Fatal("leader did not publish consistent 3-member model")
	}
	select {
	case mF13 = <-f1Models:
	case <-time.After(time.Second):
		t.Fatal("f1 did not receive consistent 3-member model")
	}
	select {
	case mF23 = <-f2Models:
	case <-time.After(time.Second):
		t.Fatal("f2 did not receive consistent 3-member model")
	}
	wantIDs := []string{"pod-f1", "pod-f2", "pod-leader"}
	for name, m := range map[string]*membership.Model{"leader": mL3, "f1": mF13, "f2": mF23} {
		if m.AssignmentStrategy != config.VBucketAssignmentConsistent || m.Epoch == 0 || !slices.Equal(m.MemberIDs, wantIDs) {
			t.Fatalf("%s received unexpected model: %+v", name, m)
		}
	}
	if mL3.Epoch != mF13.Epoch || mL3.Epoch != mF23.Epoch {
		t.Fatalf("epoch mismatch across cluster: leader=%d f1=%d f2=%d", mL3.Epoch, mF13.Epoch, mF23.Epoch)
	}

	// All 3 peers mark released and wait on barrier -> must clear in milliseconds!
	start := time.Now()
	var wg sync.WaitGroup
	results := make([]bool, 3)
	for i, sd := range []*serviceDiscovery{leaderSD, f1SD, f2SD} {
		wg.Add(1)
		go func(idx int, s *serviceDiscovery) {
			defer wg.Done()
			if idx == 2 {
				time.Sleep(20 * time.Millisecond)
			}
			_ = s.MarkReleased(context.Background(), mL3.Epoch)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			results[idx] = s.WaitAllReleased(ctx, mL3.Epoch)
		}(i, sd)
	}
	wg.Wait()
	for i, ok := range results {
		if !ok {
			t.Fatalf("member %d did not clear gRPC release barrier", i)
		}
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("gRPC release barrier took too long: %s", elapsed)
	}

	// 3. Departure [leader, f1, f2] -> [leader, f1]: barrier must hold delay ceiling.
	_ = f2Client.Close()
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if !slices.Contains(leaderSD.GetAll(), "pod-f2") {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	leaderSD.monitorStep()
	mDep := <-leaderModels
	<-f1Models
	_ = leaderSD.MarkReleased(context.Background(), mDep.Epoch)
	_ = f1SD.MarkReleased(context.Background(), mDep.Epoch)
	depCtx, depCancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	if leaderSD.WaitAllReleased(depCtx, mDep.Epoch) {
		depCancel()
		t.Fatal("leader barrier must hold delay ceiling on peer departure")
	}
	depCancel()

	// 4. Legacy leader sending Rebalance without strategy -> new follower falls back to "range".
	f1Svc, _ := leaderSD.services.Load("pod-f1")
	if err := f1Svc.Client.Rebalance(2, 4); err != nil {
		t.Fatalf("legacy Rebalance RPC failed: %v", err)
	}
	select {
	case mLegacy := <-f1Models:
		if mLegacy.AssignmentStrategy != config.VBucketAssignmentRange || mLegacy.Epoch != 0 {
			t.Fatalf("expected fallback to range from legacy leader, got %+v", mLegacy)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for legacy leader Rebalance model")
	}

	leaderSD.RemoveAll()
}

type blockingMessageStream struct {
	sendEntered chan struct{}
	unblockSend chan struct{}
	unblockRecv chan struct{}
	enterOnce   sync.Once
}

func (b *blockingMessageStream) SendMsg(any) error {
	b.enterOnce.Do(func() {
		if b.sendEntered != nil {
			close(b.sendEntered)
		}
	})
	<-b.unblockSend
	return errors.New("stream canceled")
}

func (b *blockingMessageStream) RecvMsg(any) error {
	<-b.unblockRecv
	return errors.New("stream closed")
}

func TestServiceDiscovery_RoleFencingAndSelfNameValidation(t *testing.T) {
	port := getFreePort(t)
	leaderBus := EventBus.New()
	leaderModels := make(chan *membership.Model, 8)
	_ = leaderBus.Subscribe(helpers.MembershipChangedBusEventName, func(m *membership.Model) {
		leaderModels <- m
	})

	leaderSD := NewServiceDiscovery(&config.Dcp{}, leaderBus).(*serviceDiscovery)
	leaderSD.SetSelfIdentity("pod-leader")
	leaderID := &models.Identity{IP: "127.0.0.1", Name: "pod-leader", ClusterJoinTime: 1}
	srv := NewServer(port, leaderID, leaderSD)
	srv.Listen()
	defer srv.Shutdown()

	// 1. Non-leader server must reject Register() so followers do not split-brain against a stale leader.
	followerBus := EventBus.New()
	followerSD := NewServiceDiscovery(&config.Dcp{}, followerBus).(*serviceDiscovery)
	followerID := &models.Identity{IP: "127.0.0.1", Name: "pod-f1", ClusterJoinTime: 2}
	c, err := NewClient(port, followerID, leaderID, WithClientServiceDiscovery(followerSD))
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer func() { _ = c.Close() }()

	if err := c.Register(); err == nil || !strings.Contains(err.Error(), "not leader") {
		t.Fatalf("expected non-leader Register rejection, got %v", err)
	}
	if len(leaderSD.GetAll()) != 0 {
		t.Fatalf("non-leader must not retain follower registrations, got %v", leaderSD.GetAll())
	}

	// 2. Promote leader: Register succeeds, but same-name identity with different IP/joinTime must be rejected.
	leaderSD.BeLeader()
	if err := isValidRegisterIdentity(leaderID, &models.Identity{IP: "10.0.0.99", Name: "pod-leader", ClusterJoinTime: 99}); err == nil {
		t.Fatal("expected same-name identity to be rejected by isValidRegisterIdentity")
	}
	if err := c.Register(); err != nil {
		t.Fatalf("Register after BeLeader failed: %v", err)
	}

	// 3. Leader must reject incoming RebalanceRequest from peers.
	if err := c.Rebalance(2, 5); err == nil {
		t.Fatal("expected leader to reject incoming RebalanceRequest")
	}
	select {
	case m := <-leaderModels:
		t.Fatalf("leader must ignore incoming RebalanceRequest, got %+v", m)
	case <-time.After(50 * time.Millisecond):
	}

	// 4. Stepped-down leader monitorStep must be fenced and publish nothing.
	leaderSD.DontBeLeader()
	leaderSD.monitorStep()
	select {
	case m := <-leaderModels:
		t.Fatalf("stepped-down leader must not publish topology, got %+v", m)
	case <-time.After(50 * time.Millisecond):
	}
	leaderSD.RemoveAll()
}

func TestServiceDiscovery_BidiSessionStalledSendDoesNotDeadlock(t *testing.T) {
	st := &blockingMessageStream{
		sendEntered: make(chan struct{}),
		unblockSend: make(chan struct{}),
		unblockRecv: make(chan struct{}),
	}
	var canceled atomic.Bool
	cancel := func() {
		if canceled.CompareAndSwap(false, true) {
			close(st.unblockSend)
			close(st.unblockRecv)
		}
	}

	sess := newBidiSession(st, cancel, nil, nil)
	sess.start()

	// Request with a short context timeout must return DeadlineExceeded even while SendMsg blocks.
	ctx, ctxCancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer ctxCancel()
	start := time.Now()
	_, err := sess.request(ctx, &sessionMessage{Kind: messageKindPingRequest}, "Ping")
	if err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("expected timeout error on stalled SendMsg, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("stalled request took too long to honor ctx deadline: %s", elapsed)
	}

	// closeWithNotify must not deadlock even while sendMu is already held by the blocked SendMsg.
	<-st.sendEntered
	closeStart := time.Now()
	sess.closeWithNotify(errors.New("shutdown"))
	if elapsed := time.Since(closeStart); elapsed > 500*time.Millisecond {
		t.Fatalf("closeWithNotify blocked on stalled SendMsg for %s", elapsed)
	}
	if !canceled.Load() || !sess.isClosed() {
		t.Fatal("expected closeWithNotify to cancel stream and mark session closed")
	}
}

func TestServiceDiscovery_FollowerReconnectRetentionAndInfoReset(t *testing.T) {
	bus := EventBus.New()
	modelsCh := make(chan *membership.Model, 8)
	_ = bus.Subscribe(helpers.MembershipChangedBusEventName, func(m *membership.Model) {
		modelsCh <- m
	})

	sd := NewServiceDiscovery(&config.Dcp{}, bus).(*serviceDiscovery)
	sd.setTopologyInfo(2, 2, "pod-f1", []string{"pod-f1", "pod-leader"}, 42, config.VBucketAssignmentConsistent)
	<-modelsCh

	cli := &mockRPCClient{
		connected:    true,
		pingErr:      errors.New("transient disconnect"),
		reconnectErr: errors.New("leader restarting"),
	}
	sd.AssignLeader(NewService(cli, "pod-leader", 1))

	// Tick 1: Reconnect fails transiently -> leaderService must be retained for retry!
	sd.checkLeaderAndServices()
	if sd.getLeader() == nil {
		t.Fatal("follower orphaned itself after single transient reconnect failure")
	}

	// Tick 2: Reconnect + Register succeed -> cached info reset so identical topology triggers rebalance.
	cli.mu.Lock()
	cli.reconnectErr = nil
	cli.mu.Unlock()

	sd.checkLeaderAndServices()
	if sd.getLeader() == nil {
		t.Fatal("expected leaderService to remain assigned after successful reconnect")
	}
	sd.setTopologyInfo(2, 2, "pod-f1", []string{"pod-f1", "pod-leader"}, 42, config.VBucketAssignmentConsistent)
	select {
	case m := <-modelsCh:
		if m.Epoch != 42 || m.TotalMembers != 2 {
			t.Fatalf("unexpected re-published model after reconnect: %+v", m)
		}
	case <-time.After(time.Second):
		t.Fatal("expected MembershipChanged to re-publish after follower reconnect")
	}
}

func TestServiceDiscovery_DepartureWindowPreservedAcrossRapidScaleUp(t *testing.T) {
	port := getFreePort(t)
	leaderBus := EventBus.New()
	leaderModels := make(chan *membership.Model, 8)
	_ = leaderBus.Subscribe(helpers.MembershipChangedBusEventName, func(m *membership.Model) {
		leaderModels <- m
	})
	leaderCfg := &config.Dcp{}
	leaderCfg.ApplyDefaults()
	leaderCfg.Dcp.Group.Membership.RebalanceDelay = 300 * time.Millisecond

	leaderSD := NewServiceDiscovery(leaderCfg, leaderBus).(*serviceDiscovery)
	leaderSD.SetSelfIdentity("pod-leader")
	leaderSD.BeLeader()

	leaderID := &models.Identity{IP: "127.0.0.1", Name: "pod-leader", ClusterJoinTime: 1}
	srv := NewServer(port, leaderID, leaderSD)
	srv.Listen()
	defer srv.Shutdown()

	connectFollower := func(name string, joinTime int64) (*serviceDiscovery, Client) {
		fCfg := &config.Dcp{}
		fCfg.ApplyDefaults()
		fSD := NewServiceDiscovery(fCfg, EventBus.New()).(*serviceDiscovery)
		fID := &models.Identity{IP: "127.0.0.1", Name: name, ClusterJoinTime: joinTime}
		cli, err := NewClient(
			port, fID, leaderID,
			WithClientServiceDiscovery(fSD),
			WithClientAssignmentStrategy(config.VBucketAssignmentConsistent),
		)
		if err != nil {
			t.Fatalf("%s NewClient failed: %v", name, err)
		}
		fSD.AssignLeader(NewService(cli, leaderID.Name, leaderID.ClusterJoinTime))
		if err := cli.Register(); err != nil {
			t.Fatalf("%s Register failed: %v", name, err)
		}
		return fSD, cli
	}

	f1SD, f1Cli := connectFollower("pod-f1", 2)
	defer func() { _ = f1Cli.Close() }()
	_, f2Cli := connectFollower("pod-f2", 3)

	leaderSD.monitorStep()
	<-leaderModels

	// f2 departs -> departure window opens for 300ms.
	_ = f2Cli.Close()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && slices.Contains(leaderSD.GetAll(), "pod-f2") {
		time.Sleep(5 * time.Millisecond)
	}
	leaderSD.monitorStep()
	<-leaderModels

	// f3 joins immediately while f2's departure window is still active.
	f3SD, f3Cli := connectFollower("pod-f3", 4)
	defer func() { _ = f3Cli.Close() }()
	leaderSD.monitorStep()
	m3 := <-leaderModels

	_ = leaderSD.MarkReleased(context.Background(), m3.Epoch)
	_ = f1SD.MarkReleased(context.Background(), m3.Epoch)
	_ = f3SD.MarkReleased(context.Background(), m3.Epoch)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	if leaderSD.WaitAllReleased(ctx, m3.Epoch) {
		t.Fatal("barrier must not clear early while recent departure window is still active")
	}
	leaderSD.RemoveAll()
}

func TestServiceDiscovery_ReconnectRegisterErrorClosesStream(t *testing.T) {
	sd := NewServiceDiscovery(&config.Dcp{}, EventBus.New()).(*serviceDiscovery)
	cli := &mockRPCClient{
		connected:   true,
		pingErr:     errors.New("broken stream"),
		registerErr: errors.New("not leader"),
	}
	sd.AssignLeader(NewService(cli, "pod-leader", 1))

	sd.checkLeaderAndServices()

	cli.mu.Lock()
	closed := cli.closed
	reconnects := cli.reconnectCalls
	registers := cli.registerCalls
	cli.mu.Unlock()
	if reconnects != 1 || registers != 1 || !closed {
		t.Fatalf("expected Reconnect=1 Register=1 Close=true after Register failure, got reconnect=%d register=%d closed=%v",
			reconnects, registers, closed)
	}
	if sd.getLeader() == nil {
		t.Fatal("expected leaderService retained for next heartbeat retry")
	}
}

func TestServiceDiscovery_StaleLeaderAndDeposedMonitorFencing(t *testing.T) {
	bus := EventBus.New()
	modelsCh := make(chan *membership.Model, 8)
	_ = bus.Subscribe(helpers.MembershipChangedBusEventName, func(m *membership.Model) {
		modelsCh <- m
	})
	sd := NewServiceDiscovery(&config.Dcp{}, bus).(*serviceDiscovery)

	cli1 := &mockRPCClient{connected: true}
	cli2 := &mockRPCClient{connected: true}
	sd.AssignLeader(NewService(cli1, "leader-1", 1))
	sd.AssignLeader(NewService(cli2, "leader-2", 2))

	// Active leader2 pushes epoch 200.
	sd.setFollowerTopologyInfo(cli2, &membership.Model{
		MemberNumber:       2,
		TotalMembers:       2,
		MemberID:           "pod-f1",
		MemberIDs:          []string{"leader-2", "pod-f1"},
		Epoch:              200,
		AssignmentStrategy: config.VBucketAssignmentConsistent,
	})
	m := <-modelsCh
	if m.Epoch != 200 {
		t.Fatalf("expected epoch 200 from active leader2, got %d", m.Epoch)
	}

	// Late RebalanceRequest and BarrierReady from superseded leader1 must be ignored.
	sd.setFollowerTopologyInfo(cli1, &membership.Model{
		MemberNumber:       2,
		TotalMembers:       2,
		MemberID:           "pod-f1",
		MemberIDs:          []string{"leader-1", "pod-f1"},
		Epoch:              100,
		AssignmentStrategy: config.VBucketAssignmentConsistent,
	})
	sd.onClientBarrierReady(cli1, 200)
	select {
	case stale := <-modelsCh:
		t.Fatalf("stale leader1 client overwrote topology: %+v", stale)
	case <-time.After(30 * time.Millisecond):
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if sd.WaitAllReleased(ctx, 200) {
		t.Fatal("stale leader1 BarrierReady must not satisfy active leader2 barrier")
	}

	// Deposed leader's updateLeaderTopology and setLeaderTopologyInfo with old term must be ignored.
	sd.BeLeader()
	oldTerm := sd.leaderTerm.Load()
	sd.DontBeLeader()
	sd.AssignLeader(NewService(cli2, "leader-2", 2))
	if _, applied := sd.updateLeaderTopology(oldTerm, 999, []string{"pod-f1"}, nil); applied {
		t.Fatal("deposed leader updateLeaderTopology must be rejected")
	}
	if sd.setLeaderTopologyInfo(oldTerm, 1, 1, "pod-f1", []string{"pod-f1"}, 999, config.VBucketAssignmentConsistent) {
		t.Fatal("deposed leader setLeaderTopologyInfo must be rejected")
	}

	// Atomic leader-only registration rejects inserts when not leader.
	if _, accepted := sd.addFromSessionIfLeader(NewService(&mockRPCClient{}, "late-f", 10), nil); accepted {
		t.Fatal("addFromSessionIfLeader must reject follower registration when not leader")
	}
	if len(sd.GetAll()) != 0 {
		t.Fatalf("expected no services registered on non-leader, got %v", sd.GetAll())
	}
}

func TestServiceDiscovery_FollowerReconnectNonABAEpochAndBarrierOrder(t *testing.T) {
	// 1. Evicted follower re-registering with identical Name + ClusterJoinTime gets distinct non-ABA epoch.
	leaderBus := EventBus.New()
	leaderModels := make(chan *membership.Model, 8)
	_ = leaderBus.Subscribe(helpers.MembershipChangedBusEventName, func(m *membership.Model) {
		leaderModels <- m
	})
	leaderSD := NewServiceDiscovery(&config.Dcp{}, leaderBus).(*serviceDiscovery)
	leaderSD.SetSelfIdentity("pod-leader")
	leaderSD.BeLeader()

	svc1 := NewService(&mockRPCClient{connected: true}, "pod-f1", 100)
	svc1.AssignmentStrategy = config.VBucketAssignmentConsistent
	leaderSD.Add(svc1)
	leaderSD.monitorStep()
	m1 := <-leaderModels

	leaderSD.Remove("pod-f1")
	svc2 := NewService(&mockRPCClient{connected: true}, "pod-f1", 100)
	svc2.AssignmentStrategy = config.VBucketAssignmentConsistent
	leaderSD.Add(svc2)
	leaderSD.monitorStep()
	m2 := <-leaderModels
	if m2.Epoch == m1.Epoch {
		t.Fatalf("expected distinct non-ABA epoch after follower re-registration, got identical %d", m2.Epoch)
	}

	// 2. Late out-of-order onPeerReleased(E1) and MarkReleased(E1) must NOT clobber E2 barrier!
	leaderSD.onPeerReleased("pod-f1", m2.Epoch)
	leaderSD.onPeerReleased("pod-f1", m1.Epoch) // stale E1 arrives after E2
	_ = leaderSD.MarkReleased(context.Background(), m2.Epoch)
	_ = leaderSD.MarkReleased(context.Background(), m1.Epoch) // stale E1 arrives after E2

	leaderSD.barrierMu.Lock()
	peerEp := leaderSD.peerReleasedEpochs["pod-f1"]
	selfEp := leaderSD.selfReleasedEpoch
	readyEp := leaderSD.barrierReadyEpoch
	leaderSD.barrierMu.Unlock()
	if peerEp != m2.Epoch || selfEp != m2.Epoch || readyEp != m2.Epoch {
		t.Fatalf("stale E1 release report clobbered E2 state: peer=%d self=%d ready=%d want=%d",
			peerEp, selfEp, readyEp, m2.Epoch)
	}

	// 3. WaitAllReleased(E1) waking on transition to E2 must observe E2 already published to subscriber!
	fBus := EventBus.New()
	var publishedEpoch atomic.Uint64
	_ = fBus.Subscribe(helpers.MembershipChangedBusEventName, func(m *membership.Model) {
		publishedEpoch.Store(m.Epoch)
	})
	fSD := NewServiceDiscovery(&config.Dcp{}, fBus).(*serviceDiscovery)
	leaderCli := &mockRPCClient{connected: true, pingErr: errors.New("drop")}
	fSD.AssignLeader(NewService(leaderCli, "pod-leader", 1))
	fSD.setFollowerTopologyInfo(leaderCli, &membership.Model{
		MemberNumber:       2,
		TotalMembers:       2,
		MemberID:           "pod-f1",
		MemberIDs:          []string{"pod-f1", "pod-leader"},
		Epoch:              1000,
		AssignmentStrategy: config.VBucketAssignmentConsistent,
	})

	// Reconnect resets stale barrierReadyEpoch from prior session.
	fSD.onClientBarrierReady(leaderCli, 1000)
	fSD.checkLeaderAndServices()
	shortCtx, shortCancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	if fSD.WaitAllReleased(shortCtx, 1000) {
		shortCancel()
		t.Fatal("stale barrierReadyEpoch survived follower reconnect")
	}
	shortCancel()

	// Verify publication ordering: WaitAllReleased(1000) wakes only AFTER bus.Publish updated publishedEpoch to 2000.
	fSD.setFollowerTopologyInfo(leaderCli, &membership.Model{
		MemberNumber:       2,
		TotalMembers:       2,
		MemberID:           "pod-f1",
		MemberIDs:          []string{"pod-f1", "pod-leader"},
		Epoch:              1000,
		AssignmentStrategy: config.VBucketAssignmentConsistent,
	})
	wokeEpoch := make(chan uint64, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = fSD.WaitAllReleased(ctx, 1000)
		wokeEpoch <- publishedEpoch.Load()
	}()
	time.Sleep(20 * time.Millisecond)
	fSD.setFollowerTopologyInfo(leaderCli, &membership.Model{
		MemberNumber:       2,
		TotalMembers:       3,
		MemberID:           "pod-f1",
		MemberIDs:          []string{"pod-f1", "pod-f2", "pod-leader"},
		Epoch:              2000,
		AssignmentStrategy: config.VBucketAssignmentConsistent,
	})

	select {
	case seen := <-wokeEpoch:
		if seen != 2000 {
			t.Fatalf("WaitAllReleased(1000) woke before MembershipChanged(2000) was published: saw epoch %d", seen)
		}
	case <-time.After(time.Second):
		t.Fatal("WaitAllReleased(1000) did not wake on epoch 2000 transition")
	}
	leaderSD.RemoveAll()
}

type minimalSetInfoSD struct {
	ServiceDiscovery
	memberNum int
	totalMem  int
}

func (m *minimalSetInfoSD) SetInfo(memberNumber, totalMembers int) {
	m.memberNum = memberNumber
	m.totalMem = totalMembers
}

func TestServiceDiscovery_CodecSessionRPCAndTLSConfigBranches(t *testing.T) {
	// 1. grpc_codec.go edge & error branches.
	if messageKind(999).isResponse() {
		t.Fatal("unknown messageKind must not be a response")
	}
	if err := sessionStreamHandler("not-a-server", nil); err == nil {
		t.Fatal("expected error from sessionStreamHandler for invalid server type")
	}
	if marshalSessionMessage(nil) != nil {
		t.Fatal("expected nil bytes from marshalSessionMessage(nil)")
	}
	var codec sessionCodec
	if _, err := codec.Marshal("wrong-type"); err == nil {
		t.Fatal("expected Marshal error for wrong type")
	}
	if err := codec.Unmarshal(mem.BufferSlice{}, "wrong-type"); err == nil {
		t.Fatal("expected Unmarshal error for wrong type")
	}
	// unmarshalIdentityProto error branches: bad tag, wrong wire type for fields 1/2/3, unknown field skip.
	badIDCases := [][]byte{
		{0xff}, // truncated tag
		protowire.AppendTag(nil, 1, protowire.VarintType),                   // field 1 wrong wire type
		protowire.AppendTag(nil, 2, protowire.VarintType),                   // field 2 wrong wire type
		protowire.AppendTag(nil, 3, protowire.BytesType),                    // field 3 wrong wire type
		append(protowire.AppendTag(nil, 1, protowire.BytesType), 0x10, 'a'), // field 1 truncated string
		append(protowire.AppendTag(nil, 2, protowire.BytesType), 0x10, 'a'), // field 2 truncated string
		append(protowire.AppendTag(nil, 3, protowire.VarintType), 0xff),     // field 3 truncated varint
		append(protowire.AppendTag(nil, 99, protowire.BytesType), 0x10),     // unknown field truncated
	}
	for i, raw := range badIDCases {
		if _, err := unmarshalIdentityProto(raw); err == nil {
			t.Fatalf("case %d: expected unmarshalIdentityProto error", i)
		}
	}
	// Unknown valid identity field is skipped cleanly.
	withUnknown := protowire.AppendTag(nil, 99, protowire.VarintType)
	withUnknown = protowire.AppendVarint(withUnknown, 42)
	if id, err := unmarshalIdentityProto(withUnknown); err != nil || id == nil {
		t.Fatalf("expected unknown identity field skipped cleanly, got (%+v, %v)", id, err)
	}
	// Unknown valid session field is skipped cleanly; invalid session bytes return error.
	var dstMsg sessionMessage
	if err := unmarshalSessionMessage(withUnknown, &dstMsg); err != nil {
		t.Fatalf("expected unknown session field skipped cleanly, got %v", err)
	}
	if err := unmarshalSessionMessage([]byte{0xff}, &dstMsg); err == nil {
		t.Fatal("expected unmarshalSessionMessage error for truncated tag")
	}
	badFrom := append(protowire.AppendTag(nil, 3, protowire.BytesType), 0x01, 0xff)
	if err := unmarshalSessionMessage(badFrom, &dstMsg); err == nil {
		t.Fatal("expected unmarshalSessionMessage error for invalid embedded identity")
	}

	// 2. stream_session.go: getCloseErr default/custom, closed request/send, canceled ctx, streamClient unsupported ops.
	sess := newBidiSession(nil, nil, nil, nil)
	if !errors.Is(sess.getCloseErr(), errSessionClosed) {
		t.Fatalf("expected default errSessionClosed, got %v", sess.getCloseErr())
	}
	customErr := errors.New("custom close")
	sess.close(customErr)
	if !errors.Is(sess.getCloseErr(), customErr) {
		t.Fatalf("expected custom close err, got %v", sess.getCloseErr())
	}
	if err := sess.send(&sessionMessage{}); !errors.Is(err, customErr) {
		t.Fatalf("expected send on closed session to return customErr, got %v", err)
	}
	if _, err := sess.request(context.Background(), &sessionMessage{}, "Ping"); !errors.Is(err, customErr) {
		t.Fatalf("expected request on closed session to return customErr, got %v", err)
	}
	sess.closeWithNotify(nil) // already closed -> safe no-op

	sc := newStreamClient(sess, &models.Identity{Name: "l"}, &models.Identity{Name: "f"})
	if err := sc.Register(); err == nil {
		t.Fatal("expected streamClient.Register unsupported error")
	}
	if err := sc.Reconnect(); err == nil {
		t.Fatal("expected streamClient.Reconnect unsupported error")
	}
	if err := sc.NotifyBarrierReady(1); !errors.Is(err, errSessionClosed) {
		t.Fatalf("expected errSessionClosed from NotifyBarrierReady on closed streamClient, got %v", err)
	}
	if err := sc.Ping(); !errors.Is(err, errSessionClosed) {
		t.Fatalf("expected errSessionClosed from Ping on closed streamClient, got %v", err)
	}

	// 3. Handler.Ping, Handler.Rebalance, applyIncomingRebalance fallback, onBarrierReady, and WithClientDialContext.
	h := &Handler{myIdentity: &models.Identity{Name: "leader", IP: "127.0.0.1"}, serviceDiscovery: &minimalSetInfoSD{}}
	var pong Pong
	if err := h.Ping(Ping{}, &pong); err != nil || pong.From.Name != "leader" {
		t.Fatalf("Handler.Ping = (%+v, %v)", pong, err)
	}
	var rebalReply bool
	if err := h.Rebalance(Rebalance{MemberNumber: 1, TotalMembers: 2}, &rebalReply); err != nil || !rebalReply {
		t.Fatalf("Handler.Rebalance = (%v, %v)", rebalReply, err)
	}
	minSD := &minimalSetInfoSD{}
	applyIncomingRebalanceFromClient(minSD, nil, nil, &sessionMessage{MemberNumber: 2, TotalMembers: 3})
	if minSD.memberNum != 2 || minSD.totalMem != 3 {
		t.Fatalf("minimalSetInfoSD fallback failed: %+v", minSD)
	}
	applyIncomingRebalance(nil, nil, nil)
	applyIncomingRebalanceFromClient(nil, nil, nil, nil)

	sd := NewServiceDiscovery(&config.Dcp{}, EventBus.New()).(*serviceDiscovery)
	sd.onBarrierReady(0)
	sd.onBarrierReady(55)
	if !sd.WaitAllReleased(context.Background(), 55) {
		t.Fatal("expected onBarrierReady(55) to satisfy WaitAllReleased(55)")
	}
	sd.BeLeader()
	sd.onBarrierReady(56) // leader ignores onBarrierReady

	// WithClientDialContext with pre-canceled context fails immediately without dialing.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := NewClient(
		getFreePort(t),
		&models.Identity{IP: "127.0.0.1", Name: "f"},
		&models.Identity{IP: "127.0.0.1", Name: "l"},
		WithClientDialContext(canceledCtx),
	); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from WithClientDialContext, got %v", err)
	}

	// 4. WithServerTLSConfig, WithClientTLSConfig, and client.RebalanceTopology over real TLS gRPC server.
	pki := generateTestPKI(t)
	srvCert, err := tls.LoadX509KeyPair(pki.serverCertPath, pki.serverKeyPath)
	if err != nil {
		t.Fatal(err)
	}
	tlsPort := getFreePort(t)
	leaderSD := NewServiceDiscovery(&config.Dcp{}, EventBus.New()).(*serviceDiscovery)
	leaderID := &models.Identity{IP: "127.0.0.1", Name: "tls-leader", ClusterJoinTime: 1}
	followerID := &models.Identity{IP: "127.0.0.1", Name: "tls-follower", ClusterJoinTime: 2}

	srv := NewServer(tlsPort, leaderID, leaderSD,
		WithServerTLSConfig(&tls.Config{
			Certificates: []tls.Certificate{srvCert},
		}),
		WithAllowInboundRebalance(true),
	)
	assigned := NewService(&mockRPCClient{connected: true}, followerID.Name, followerID.ClusterJoinTime)
	assigned.IP = followerID.IP
	leaderSD.AssignLeader(assigned)
	srv.Listen()
	defer srv.Shutdown()

	cli, err := NewClient(
		tlsPort, followerID, leaderID,
		WithClientTLSConfig(&tls.Config{InsecureSkipVerify: true}),
	)
	if err != nil {
		t.Fatalf("NewClient with WithClientTLSConfig failed: %v", err)
	}
	defer func() { _ = cli.Close() }()

	if err := cli.(*client).RebalanceTopology(1, 2, []string{"tls-follower", "tls-leader"}, 77, config.VBucketAssignmentConsistent); err != nil {
		t.Fatalf("client.RebalanceTopology failed: %v", err)
	}
}

type plainBarrierSD struct {
	ServiceDiscovery
	lastEpoch atomic.Uint64
}

func (p *plainBarrierSD) onBarrierReady(epoch uint64) {
	p.lastEpoch.Store(epoch)
}

func TestRPCServerAndClient_EdgeHandlerAndGuardBranches(t *testing.T) {
	myID := &models.Identity{IP: "127.0.0.1", Name: "node-a", ClusterJoinTime: 1}
	otherID := &models.Identity{IP: "127.0.0.1", Name: "node-b", ClusterJoinTime: 2}

	// 1. server.trackSession when stopping and when at maxRPCConnections.
	s := &server{handler: &Handler{myIdentity: myID}}
	s.stopping.Store(true)
	if s.trackSession(&bidiSession{}) {
		t.Fatal("expected trackSession false while stopping")
	}
	s.stopping.Store(false)
	s.sessions = make(map[*bidiSession]struct{}, maxRPCConnections)
	for range maxRPCConnections {
		s.sessions[&bidiSession{}] = struct{}{}
	}
	if s.trackSession(&bidiSession{}) {
		t.Fatal("expected trackSession false at maxRPCConnections")
	}

	// 2. server.handleStreamRequest switch branches: ping, invalid rebalance, non-leader register, closed session, unknown kinds.
	sd := NewServiceDiscovery(&config.Dcp{}, EventBus.New()).(*serviceDiscovery)
	s.handler.serviceDiscovery = sd
	var stateMu sync.Mutex
	var regSvc *Service
	sess := newBidiSession(nil, nil, nil, nil)

	if resp := s.handleStreamRequest(context.Background(), sess, &sessionMessage{Kind: messageKindPingRequest}, &stateMu, &regSvc, nil); resp == nil || !resp.OK {
		t.Fatalf("expected OK ping response, got %+v", resp)
	}
	if resp := s.handleStreamRequest(
		context.Background(), sess, &sessionMessage{Kind: messageKindRebalanceRequest, MemberNumber: 0, TotalMembers: 0}, &stateMu, &regSvc, nil,
	); resp == nil || resp.OK {
		t.Fatalf("expected invalid rebalance error response, got %+v", resp)
	}
	if resp := s.handleStreamRequest(
		context.Background(), sess, &sessionMessage{Kind: messageKindRegisterRequest, Identity: otherID}, &stateMu, &regSvc, nil,
	); resp == nil || resp.OK || resp.Error != errNotLeaderMsg {
		t.Fatalf("expected not leader error when not leader, got %+v", resp)
	}
	if resp := s.handleStreamRequest(context.Background(), sess, &sessionMessage{Kind: messageKindPingResponse}, &stateMu, &regSvc, nil); resp != nil {
		t.Fatalf("expected nil response for non-request kind, got %+v", resp)
	}
	if resp := s.handleStreamRequest(context.Background(), sess, &sessionMessage{Kind: 99}, &stateMu, &regSvc, nil); resp != nil {
		t.Fatalf("expected nil response for unknown kind, got %+v", resp)
	}

	// Register when leader, then re-register same identity while leader, then closed session rejection.
	sd.BeLeader()
	if resp := s.handleStreamRequest(
		context.Background(), sess, &sessionMessage{Kind: messageKindRegisterRequest, Identity: otherID}, &stateMu, &regSvc, nil,
	); resp == nil || !resp.OK {
		t.Fatalf("expected OK register while leader, got %+v", resp)
	}
	// Duplicate identical register while still leader keeps existing registration.
	if resp := s.handleStreamRequest(
		context.Background(), sess, &sessionMessage{Kind: messageKindRegisterRequest, Identity: otherID}, &stateMu, &regSvc, nil,
	); resp == nil || !resp.OK {
		t.Fatalf("expected OK idempotent register while leader, got %+v", resp)
	}
	sess.close(errors.New("closed"))
	if resp := s.handleStreamRequest(
		context.Background(), sess, &sessionMessage{Kind: messageKindRegisterRequest, Identity: otherID}, &stateMu, &regSvc, nil,
	); resp == nil || resp.OK {
		t.Fatalf("expected closed session register failure, got %+v", resp)
	}

	// Non-concrete ServiceDiscovery branch in handleRegisterRequest.
	pSD := &plainBarrierSD{ServiceDiscovery: NewServiceDiscovery(&config.Dcp{}, EventBus.New())}
	s2 := &server{handler: &Handler{myIdentity: myID, serviceDiscovery: pSD}}
	var regSvc2 *Service
	sess2 := newBidiSession(nil, nil, nil, nil)
	if resp := s2.handleRegisterRequest(sess2, &sessionMessage{Kind: messageKindRegisterRequest, Identity: otherID}, &stateMu, &regSvc2); resp == nil || !resp.OK {
		t.Fatalf("expected OK register with non-concrete SD, got %+v", resp)
	}

	// 3. client.handleIncomingRequest & connectWithContext/TLS error branches.
	c := &client{myIdentity: myID, serviceDiscovery: pSD}
	if resp := c.handleIncomingRequest(nil, &sessionMessage{Kind: messageKindPingRequest}); resp == nil || !resp.OK {
		t.Fatalf("expected OK ping from client handler, got %+v", resp)
	}
	if resp := c.handleIncomingRequest(
		nil, &sessionMessage{Kind: messageKindRebalanceRequest, MemberNumber: 5, TotalMembers: 2},
	); resp == nil || resp.OK {
		t.Fatalf("expected invalid rebalance error from client handler, got %+v", resp)
	}
	if resp := c.handleIncomingRequest(nil, &sessionMessage{Kind: messageKindBarrierReady, Epoch: 42}); resp != nil {
		t.Fatalf("expected nil response for barrier ready, got %+v", resp)
	}
	if pSD.lastEpoch.Load() != 42 {
		t.Fatalf("expected plainBarrierSD.onBarrierReady(42), got %d", pSD.lastEpoch.Load())
	}
	if resp := c.handleIncomingRequest(nil, &sessionMessage{Kind: messageKindClose}); resp != nil {
		t.Fatalf("expected nil for close kind, got %+v", resp)
	}
	if resp := c.handleIncomingRequest(nil, &sessionMessage{Kind: 99}); resp != nil {
		t.Fatalf("expected nil for unknown kind, got %+v", resp)
	}

	// Empty target IP, bad TLS config, and closed client errors.
	if err := (&client{}).connectWithContext(context.Background()); err == nil {
		t.Fatal("expected error for empty target identity IP")
	}
	badTLSC := &client{
		targetIdentity: otherID,
		tlsOpts:        config.RPCTLS{Enabled: true, CertPath: "/nonexistent/cert.pem", KeyPath: "/nonexistent/key.pem"},
	}
	if err := badTLSC.connectWithContext(context.Background()); err == nil {
		t.Fatal("expected error for invalid client TLS files")
	}
	closedC := &client{targetIdentity: otherID, closed: true}
	if err := closedC.connectWithContext(context.Background()); err == nil {
		t.Fatal("expected error for closed rpc client")
	}
}

type blockingRebalanceClient struct {
	mockRPCClient
	onRebalanceCtx func(ctx context.Context) error
	onBarrierCtx   func(ctx context.Context, epoch uint64) error
	onReleaseCtx   func(ctx context.Context, epoch uint64) error
	onRegister     func() error
}

func (b *blockingRebalanceClient) RebalanceTopologyContext(
	ctx context.Context, _, _ int, _ []string, _ uint64, _ string,
) error {
	if b.onRebalanceCtx != nil {
		return b.onRebalanceCtx(ctx)
	}
	return nil
}

func (b *blockingRebalanceClient) NotifyBarrierReadyContext(ctx context.Context, epoch uint64) error {
	if b.onBarrierCtx != nil {
		return b.onBarrierCtx(ctx, epoch)
	}
	return nil
}

func (b *blockingRebalanceClient) ReportReleasedContext(ctx context.Context, epoch uint64) error {
	if b.onReleaseCtx != nil {
		return b.onReleaseCtx(ctx, epoch)
	}
	return nil
}

func (b *blockingRebalanceClient) Register() error {
	if b.onRegister != nil {
		return b.onRegister()
	}
	return b.mockRPCClient.Register()
}

type stalledSendStream struct {
	sendEntered chan struct{}
	releaseSend chan struct{}
	once        sync.Once
}

func (s *stalledSendStream) SendMsg(_ any) error {
	s.once.Do(func() { close(s.sendEntered) })
	<-s.releaseSend
	return nil
}

func (s *stalledSendStream) RecvMsg(_ any) error {
	<-s.releaseSend
	return errors.New("closed")
}

func TestServiceDiscovery_ConcurrentTopologyBroadcastDoesNotBlockHealthyPeers(t *testing.T) {
	bus := EventBus.New()
	sd := NewServiceDiscovery(&config.Dcp{}, bus).(*serviceDiscovery)
	sd.SetSelfIdentity("leader-0")
	sd.BeLeader()

	stalledStarted := make(chan struct{})
	stalledCanceled := make(chan struct{})
	healthyDone := make(chan struct{})

	stalledCli := &blockingRebalanceClient{
		mockRPCClient: mockRPCClient{connected: true},
		onRebalanceCtx: func(ctx context.Context) error {
			close(stalledStarted)
			<-ctx.Done()
			close(stalledCanceled)
			return ctx.Err()
		},
	}
	healthyCli := &blockingRebalanceClient{
		mockRPCClient: mockRPCClient{connected: true},
		onRebalanceCtx: func(_ context.Context) error {
			close(healthyDone)
			return nil
		},
	}

	svc1 := NewService(stalledCli, "follower-1", 1)
	svc1.AssignmentStrategy = config.VBucketAssignmentConsistent
	svc2 := NewService(healthyCli, "follower-2", 2)
	svc2.AssignmentStrategy = config.VBucketAssignmentConsistent
	sd.Add(svc1)
	sd.Add(svc2)

	stepDone := make(chan struct{})
	go func() {
		defer close(stepDone)
		sd.monitorStep()
	}()

	<-stalledStarted
	select {
	case <-healthyDone:
	case <-time.After(time.Second):
		t.Fatal("stalled follower-1 blocked healthy follower-2 from receiving RebalanceTopology")
	}

	// DontBeLeader must immediately cancel in-flight stalled follower RPCs.
	sd.DontBeLeader()
	select {
	case <-stalledCanceled:
	case <-time.After(time.Second):
		t.Fatal("DontBeLeader did not cancel in-flight RebalanceTopologyContext")
	}
	select {
	case <-stepDone:
	case <-time.After(time.Second):
		t.Fatal("monitorStep hung after DontBeLeader")
	}
}

func TestServiceDiscovery_MarkReleasedAndBroadcastBarrierHonorContext(t *testing.T) {
	// 1. bidiSession.sendWithContext unblocks promptly on ctx deadline and closes stalled session.
	releaseSend := make(chan struct{})
	defer close(releaseSend)
	stalled := &stalledSendStream{sendEntered: make(chan struct{}), releaseSend: releaseSend}
	sess := newBidiSession(stalled, nil, nil, nil)

	c := &client{myIdentity: &models.Identity{Name: "f1"}, session: sess, connected: true}
	sd := NewServiceDiscovery(&config.Dcp{}, EventBus.New()).(*serviceDiscovery)
	sd.AssignLeader(NewService(c, "leader-0", 1))

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	err := sd.MarkReleased(ctx, 99)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded from MarkReleased on stalled send, got %v", err)
	}
	if !sess.isClosed() {
		t.Fatal("expected stalled session to be closed after sendWithContext timeout")
	}

	// 2. Leader broadcastBarrierReady fans out concurrently and doesn't block healthy peers on a stalled peer.
	leaderSD := NewServiceDiscovery(&config.Dcp{}, EventBus.New()).(*serviceDiscovery)
	leaderSD.BeLeader()
	healthyNotified := make(chan struct{})
	stalledBarrierCli := &blockingRebalanceClient{
		mockRPCClient: mockRPCClient{connected: true},
		onBarrierCtx: func(ctx context.Context, _ uint64) error {
			<-ctx.Done()
			return ctx.Err()
		},
	}
	healthyBarrierCli := &blockingRebalanceClient{
		mockRPCClient: mockRPCClient{connected: true},
		onBarrierCtx: func(_ context.Context, _ uint64) error {
			close(healthyNotified)
			return nil
		},
	}
	leaderSD.Add(NewService(stalledBarrierCli, "f-stalled", 1))
	leaderSD.Add(NewService(healthyBarrierCli, "f-healthy", 2))

	doneBroadcast := make(chan struct{})
	go func() {
		defer close(doneBroadcast)
		leaderSD.broadcastBarrierReady(777)
	}()
	select {
	case <-healthyNotified:
	case <-time.After(time.Second):
		t.Fatal("stalled follower blocked healthy follower in broadcastBarrierReady")
	}
	leaderSD.DontBeLeader()
	select {
	case <-doneBroadcast:
	case <-time.After(time.Second):
		t.Fatal("broadcastBarrierReady did not abort promptly on DontBeLeader")
	}
}

func TestServiceDiscovery_ReconnectFenceResetBeforeRegisterAndNoResurrectClosedClient(t *testing.T) {
	// 1. Stale session incoming rebalance is ignored once client has moved to a new session.
	bus := EventBus.New()
	modelsCh := make(chan *membership.Model, 4)
	_ = bus.Subscribe(helpers.MembershipChangedBusEventName, func(m *membership.Model) { modelsCh <- m })
	sd := NewServiceDiscovery(&config.Dcp{}, bus).(*serviceDiscovery)
	oldSess := newBidiSession(nil, nil, nil, nil)
	newSess := newBidiSession(nil, nil, nil, nil)
	cli := &client{myIdentity: &models.Identity{Name: "f1"}, serviceDiscovery: sd, session: newSess, connected: true}
	sd.AssignLeader(NewService(cli, "leader-0", 1))

	if resp := cli.handleIncomingRequest(oldSess, &sessionMessage{
		Kind: messageKindRebalanceRequest, MemberNumber: 2, TotalMembers: 2,
	}); resp != nil {
		t.Fatalf("expected stale session rebalance request to be ignored, got %+v", resp)
	}
	select {
	case m := <-modelsCh:
		t.Fatalf("stale session published membership model: %+v", m)
	default:
	}

	// 2. reassignLeaderService resets s.info & barrier BEFORE Register, and sets ForceFullRebalance.
	fBus := EventBus.New()
	fModels := make(chan *membership.Model, 4)
	_ = fBus.Subscribe(helpers.MembershipChangedBusEventName, func(m *membership.Model) { fModels <- m })
	fSD := NewServiceDiscovery(&config.Dcp{}, fBus).(*serviceDiscovery)

	var rCli *blockingRebalanceClient
	rCli = &blockingRebalanceClient{
		mockRPCClient: mockRPCClient{connected: true, pingErr: errors.New("drop")},
		onRegister: func() error {
			// Leader pushes topology immediately during/after Register; must NOT be wiped!
			fSD.setFollowerTopologyInfo(rCli, &membership.Model{
				MemberNumber:       2,
				TotalMembers:       2,
				MemberID:           "f1",
				MemberIDs:          []string{"f1", "leader-0"},
				Epoch:              555,
				AssignmentStrategy: config.VBucketAssignmentConsistent,
			})
			return nil
		},
	}
	fSD.AssignLeader(NewService(rCli, "leader-0", 1))
	fSD.checkLeaderAndServices()

	select {
	case m := <-fModels:
		if m.Epoch != 555 || !m.ForceFullRebalance {
			t.Fatalf("expected post-reconnect model Epoch=555 ForceFullRebalance=true, got %+v", m)
		}
	case <-time.After(time.Second):
		t.Fatal("expected topology pushed during Register to survive reconnect")
	}
	fSD.infoMu.Lock()
	savedInfo := fSD.info
	fSD.infoMu.Unlock()
	if savedInfo == nil || savedInfo.Epoch != 555 {
		t.Fatalf("expected fSD.info to retain topology pushed during Register, got %+v", savedInfo)
	}

	// 3. Permanently closed client refuses Reconnect and Close aborts in-flight ReconnectContext.
	cClosed := &client{
		targetIdentity: &models.Identity{IP: "192.0.2.1", Name: "unreachable"},
		port:           1,
		dialTimeout:    5 * time.Second,
		dialRetryDelay: 5 * time.Second,
	}
	_ = cClosed.Close()
	if err := cClosed.Reconnect(); err == nil || !strings.Contains(err.Error(), "closed") {
		t.Fatalf("expected closed error from Reconnect after Close, got %v", err)
	}

	cAbort := &client{
		targetIdentity: &models.Identity{IP: "192.0.2.1", Name: "unreachable"},
		port:           1,
		dialTimeout:    5 * time.Second,
		dialRetryDelay: 5 * time.Second,
	}
	doneReconn := make(chan error, 1)
	go func() {
		doneReconn <- cAbort.ReconnectContext(context.Background())
	}()
	time.Sleep(25 * time.Millisecond)
	_ = cAbort.Close()
	select {
	case err := <-doneReconn:
		if err == nil {
			t.Fatal("expected error when Close aborts in-flight ReconnectContext")
		}
	case <-time.After(time.Second):
		t.Fatal("Close() did not abort in-flight ReconnectContext promptly")
	}
}

func TestServiceDiscovery_ServerFencingInstanceEpochAndCodecValidation(t *testing.T) {
	// 1. handleReleasedReport ignores unregistered or closed sessions (no req.From spoofing).
	sd := NewServiceDiscovery(&config.Dcp{}, EventBus.New()).(*serviceDiscovery)
	sd.SetSelfIdentity("leader-0")
	sd.BeLeader()
	sd.updateLeaderTopology(sd.leaderTerm.Load(), 100, []string{"f1", "leader-0"}, []string{"f1"})

	s := &server{handler: &Handler{myIdentity: &models.Identity{Name: "leader-0"}, serviceDiscovery: sd}}
	var stateMu sync.Mutex
	var regSvc *Service
	sess := newBidiSession(nil, nil, nil, nil)
	s.handleReleasedReport(sess, &sessionMessage{
		Kind:  messageKindReleasedReport,
		From:  &models.Identity{Name: "f1"},
		Epoch: 100,
	}, &stateMu, &regSvc)
	sd.barrierMu.Lock()
	gotEpoch := sd.peerReleasedEpochs["f1"]
	sd.barrierMu.Unlock()
	if gotEpoch != 0 {
		t.Fatalf("unregistered session must not record peer release, got epoch=%d", gotEpoch)
	}

	// 2. handleRebalanceRequest rejects requests when leaderEverAssigned && leader == nil or empty From.
	fBus := EventBus.New()
	fModels := make(chan *membership.Model, 4)
	_ = fBus.Subscribe(helpers.MembershipChangedBusEventName, func(m *membership.Model) { fModels <- m })
	fSD := NewServiceDiscovery(&config.Dcp{}, fBus).(*serviceDiscovery)
	fSD.AssignLeader(NewService(&mockRPCClient{connected: true}, "leader-1", 1))
	fSD.RemoveLeader()

	fs := &server{allowInboundRebalance: true, handler: &Handler{myIdentity: &models.Identity{Name: "f1"}, serviceDiscovery: fSD}}
	if resp := fs.handleRebalanceRequest(&sessionMessage{
		Kind:         messageKindRebalanceRequest,
		From:         &models.Identity{Name: "leader-1"},
		MemberNumber: 1,
		TotalMembers: 2,
	}); resp.OK {
		t.Fatalf("expected post-RemoveLeader rebalance rejected, got %+v", resp)
	}
	if resp := fs.handleRebalanceRequest(&sessionMessage{
		Kind:         messageKindRebalanceRequest,
		MemberNumber: 1,
		TotalMembers: 2,
	}); resp.OK {
		t.Fatalf("expected empty-From rebalance rejected, got %+v", resp)
	}
	select {
	case m := <-fModels:
		t.Fatalf("expected post-RemoveLeader/empty-From rebalance requests to be ignored, got %+v", m)
	default:
	}

	// 3. Two leader instances with identical pod name and term produce distinct non-ABA epochs.
	sdA := NewServiceDiscovery(&config.Dcp{}, EventBus.New()).(*serviceDiscovery)
	sdB := NewServiceDiscovery(&config.Dcp{}, EventBus.New()).(*serviceDiscovery)
	_, keysA, _ := sdA.buildLeaderTopologyKeys("dcp-0", 1, nil)
	_, keysB, _ := sdB.buildLeaderTopologyKeys("dcp-0", 1, nil)
	epochA := membership.ComputeTopologyEpoch(config.VBucketAssignmentConsistent, keysA)
	epochB := membership.ComputeTopologyEpoch(config.VBucketAssignmentConsistent, keysB)
	if epochA == epochB {
		t.Fatalf("restarted StatefulSet leader with same name+term produced identical ABA epoch %d", epochA)
	}

	// 4. Codec validates wire types, rejects int32/uint32 overflow truncation, and caps MemberIDs.
	var msg sessionMessage
	badWire := protowire.AppendTag(nil, 1, protowire.BytesType)
	badWire = protowire.AppendString(badWire, "not-a-varint")
	if err := unmarshalSessionMessage(badWire, &msg); err == nil {
		t.Fatal("expected error for mismatched wire type on varint field")
	}

	badMemberOverflow := protowire.AppendTag(nil, 5, protowire.VarintType)
	badMemberOverflow = protowire.AppendVarint(badMemberOverflow, (uint64(1)<<32)+1)
	if err := unmarshalSessionMessage(badMemberOverflow, &msg); err == nil {
		t.Fatal("expected error for int32 overflow truncation on MemberNumber")
	}

	badKindOverflow := protowire.AppendTag(nil, 2, protowire.VarintType)
	badKindOverflow = protowire.AppendVarint(badKindOverflow, (uint64(1)<<32)+1)
	if err := unmarshalSessionMessage(badKindOverflow, &msg); err == nil {
		t.Fatal("expected error for uint32 overflow on Kind")
	}

	var tooManyMembers []byte
	for range config.MaxTotalMembers + 1 {
		tooManyMembers = protowire.AppendTag(tooManyMembers, 9, protowire.BytesType)
		tooManyMembers = protowire.AppendString(tooManyMembers, "p")
	}
	if err := unmarshalSessionMessage(tooManyMembers, &msg); err == nil {
		t.Fatal("expected error when MemberIDs exceeds config.MaxTotalMembers")
	}
}

type blockingHeartbeatClient struct {
	mockRPCClient
	pingStarted    chan struct{}
	pingDelay      time.Duration
	reconnectCalls atomic.Int32
	registerCalls  atomic.Int32
}

func (c *blockingHeartbeatClient) PingContext(ctx context.Context) error {
	if c.pingStarted != nil {
		select {
		case c.pingStarted <- struct{}{}:
		default:
		}
	}
	if c.pingDelay > 0 {
		t := time.NewTimer(c.pingDelay)
		defer t.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
			return nil
		}
	}
	<-ctx.Done()
	return ctx.Err()
}

func (c *blockingHeartbeatClient) ReconnectContext(ctx context.Context) error {
	c.reconnectCalls.Add(1)
	return ctx.Err()
}

func (c *blockingHeartbeatClient) RegisterContext(ctx context.Context) error {
	c.registerCalls.Add(1)
	return ctx.Err()
}

type blockingSendStream struct {
	blockCh chan struct{}
}

func (b *blockingSendStream) SendMsg(_ any) error {
	<-b.blockCh
	return errors.New("closed")
}

func (b *blockingSendStream) RecvMsg(_ any) error {
	<-b.blockCh
	return errors.New("closed")
}

func TestServiceDiscovery_HeartbeatCancelParallelPingDepartureAndConnCancel(t *testing.T) {
	t.Run("StopHeartbeat cancels in-flight PingContext and skips reconnect/register", func(t *testing.T) {
		sd := NewServiceDiscovery(&config.Dcp{}, EventBus.New()).(*serviceDiscovery)
		sd.heartbeatInterval = 15 * time.Millisecond
		cli := &blockingHeartbeatClient{pingStarted: make(chan struct{}, 1)}
		sd.AssignLeader(&Service{Name: "leader-0", Client: cli})
		sd.StartHeartbeat()

		select {
		case <-cli.pingStarted:
		case <-time.After(time.Second):
			t.Fatal("expected heartbeat PingContext to start")
		}

		stopDone := make(chan struct{})
		go func() {
			sd.StopHeartbeat()
			close(stopDone)
		}()
		select {
		case <-stopDone:
		case <-time.After(500 * time.Millisecond):
			t.Fatal("StopHeartbeat hung waiting for in-flight PingContext")
		}
		if cli.reconnectCalls.Load() != 0 || cli.registerCalls.Load() != 0 {
			t.Fatalf("StopHeartbeat should skip reconnect/register, got reconnect=%d register=%d",
				cli.reconnectCalls.Load(), cli.registerCalls.Load())
		}
	})

	t.Run("leader pings followers concurrently", func(t *testing.T) {
		sd := NewServiceDiscovery(&config.Dcp{}, EventBus.New()).(*serviceDiscovery)
		for _, name := range []string{"f1", "f2", "f3", "f4"} {
			sd.Add(&Service{Name: name, Client: &blockingHeartbeatClient{pingDelay: 80 * time.Millisecond}})
		}
		start := time.Now()
		sd.checkLeaderAndServicesCtx(context.Background())
		if elapsed := time.Since(start); elapsed >= 220*time.Millisecond {
			t.Fatalf("expected parallel follower pings (<220ms), took %v", elapsed)
		}
	})

	t.Run("resetFollowerSessionState preserves barrierMemberIDs and detects same-name pod replacement", func(t *testing.T) {
		cfg := &config.Dcp{}
		cfg.Dcp.Group.Membership.RebalanceDelay = 5 * time.Second
		sd := NewServiceDiscovery(cfg, EventBus.New()).(*serviceDiscovery)
		sd.SetSelfIdentity("pod-1")

		// Follower previously saw [pod-0, pod-1, pod-2].
		sd.setTopologyInfo(2, 3, "pod-1", []string{"pod-0", "pod-1", "pod-2"}, 10, config.VBucketAssignmentConsistent)
		// Leader switch / reconnect resets follower session state, MUST NOT wipe barrierMemberIDs.
		sd.resetFollowerSessionState(true)

		// pod-1 becomes leader with only pod-2 registered (pod-0 departed!).
		sd.BeLeader()
		term := sd.leaderTerm.Load()
		sd.updateLeaderTopologyWithKeys(
			term, 11,
			[]string{"pod-1", "pod-2"},
			[]string{"pod-1", "pod-2@100"},
			[]string{"pod-2"},
			false,
		)
		sd.barrierMu.Lock()
		hasDep := sd.barrierHasDeparture
		sd.barrierMu.Unlock()
		if !hasDep {
			t.Fatal("expected barrierHasDeparture=true after failover when pod-0 disappeared")
		}

		// Clear departure flag, then replace pod-2 with a new ClusterJoinTime (200).
		sd.barrierMu.Lock()
		sd.barrierHasDeparture = false
		sd.barrierMu.Unlock()

		sd.updateLeaderTopologyWithKeys(
			term, 12,
			[]string{"pod-1", "pod-2"},
			[]string{"pod-1", "pod-2@200"},
			[]string{"pod-2"},
			false,
		)
		sd.barrierMu.Lock()
		replacedDep := sd.barrierHasDeparture
		sd.barrierMu.Unlock()
		if !replacedDep {
			t.Fatal("expected barrierHasDeparture=true when same-name pod-2 rejoined with new ClusterJoinTime")
		}
	})

	t.Run("server tracks accepted conn for session cancel and shuts down stalled sessions concurrently", func(t *testing.T) {
		srv := NewServer(0, &models.Identity{Name: "leader"}, nil).(*server)
		c1, c2 := net.Pipe()
		defer func() { _ = c2.Close() }()
		tc := &trackedConn{Conn: c1, srv: srv, key: "10.0.0.9:12345"}
		srv.trackConn(tc.key, tc)

		ctx := peer.NewContext(context.Background(), &peer.Peer{
			Addr: &net.TCPAddr{IP: net.ParseIP("10.0.0.9"), Port: 12345},
		})
		cancel := srv.lookupConnCancel(ctx)
		if cancel == nil {
			t.Fatal("expected non-nil conn cancel function for tracked peer")
		}
		cancel()
		if _, err := c2.Read(make([]byte, 1)); err == nil {
			t.Fatal("expected peer pipe read to fail after server session cancel closed conn")
		}
		if srv.lookupConnCancel(ctx) != nil {
			t.Fatal("expected closed conn to be untracked")
		}

		blockCh := make(chan struct{})
		defer close(blockCh)
		for range 4 {
			sess := newBidiSession(&blockingSendStream{blockCh: blockCh}, nil, nil, nil)
			srv.sessions[sess] = struct{}{}
		}
		start := time.Now()
		srv.Shutdown()
		if elapsed := time.Since(start); elapsed >= 300*time.Millisecond {
			t.Fatalf("expected concurrent closeWithNotify on Shutdown (<300ms for 4 stalled sessions), took %v", elapsed)
		}
	})
}

func TestServiceDiscovery_IdentityRenameLengthMTLSAndStaleSessionGuards(t *testing.T) {
	// 1. BuildServerTLSConfig fails closed when ClientAuth=true without CAPath.
	if _, err := BuildServerTLSConfig(config.RPCTLS{Enabled: true, CertPath: "nonexistent", KeyPath: "nonexistent", ClientAuth: true}); err == nil {
		t.Fatal("expected BuildServerTLSConfig to fail with missing cert/caPath")
	}

	// 2. Identity Name bounds & null byte rejection.
	longName := string(make([]byte, maxRegisterIdentityLen+1))
	if err := isValidRegisterIdentity(nil, &models.Identity{IP: "10.0.0.2", Name: longName}); err == nil {
		t.Fatal("expected oversized identity Name rejected")
	}
	if err := isValidRegisterIdentity(nil, &models.Identity{IP: "10.0.0.2", Name: "pod\x00evil"}); err == nil {
		t.Fatal("expected null byte in identity Name rejected")
	}

	// 3. Re-registering a different Identity.Name on the same session is rejected without orphaning prior entry.
	sd := NewServiceDiscovery(&config.Dcp{}, EventBus.New()).(*serviceDiscovery)
	sd.BeLeader()
	srv := &server{handler: &Handler{myIdentity: &models.Identity{IP: "10.0.0.1", Name: "leader"}, serviceDiscovery: sd}}
	sess := newBidiSession(nil, nil, nil, nil)
	var stateMu sync.Mutex
	var regSvc *Service
	r1 := srv.handleRegisterRequest(sess, &sessionMessage{
		Kind:     messageKindRegisterRequest,
		Identity: &models.Identity{IP: "10.0.0.2", Name: "f-1"},
	}, &stateMu, &regSvc)
	if !r1.OK {
		t.Fatalf("first register failed: %+v", r1)
	}
	r2 := srv.handleRegisterRequest(sess, &sessionMessage{
		Kind:     messageKindRegisterRequest,
		Identity: &models.Identity{IP: "10.0.0.2", Name: "f-2"},
	}, &stateMu, &regSvc)
	if r2.OK {
		t.Fatal("expected rename on existing session rejected")
	}
	if len(sd.GetAll()) != 1 {
		t.Fatalf("expected exactly 1 registered service, got %d", len(sd.GetAll()))
	}

	// 4. Stale pre-reconnect session predicate blocks delayed setFollowerSessionTopologyInfo.
	fSD := NewServiceDiscovery(&config.Dcp{}, EventBus.New()).(*serviceDiscovery)
	cli := &mockRPCClient{connected: true}
	fSD.AssignLeader(NewService(cli, "leader", 1))
	fSD.setFollowerSessionTopologyInfo(cli, func() bool { return false }, &membership.Model{
		MemberNumber: 1, TotalMembers: 2, MemberID: "f-1", Epoch: 55,
	})
	fSD.infoMu.Lock()
	gotInfo := fSD.info
	fSD.infoMu.Unlock()
	if gotInfo != nil {
		t.Fatalf("expected stale session topology ignored, got %+v", gotInfo)
	}
}

type slowCloseClient struct {
	mockRPCClient
	delay time.Duration
}

func (s *slowCloseClient) Close() error {
	time.Sleep(s.delay)
	return nil
}

type ctxRecordingBarrierClient struct {
	mockRPCClient
	entered  chan struct{}
	canceled chan struct{}
}

func (c *ctxRecordingBarrierClient) NotifyBarrierReadyContext(ctx context.Context, _ uint64) error {
	select {
	case c.entered <- struct{}{}:
	default:
	}
	<-ctx.Done()
	select {
	case c.canceled <- struct{}{}:
	default:
	}
	return ctx.Err()
}

func TestServiceDiscovery_Iteration3Hardening(t *testing.T) {
	t.Run("inbound rebalance fails closed by default and verifies leader IP when opted in", func(t *testing.T) {
		bus := EventBus.New()
		fSD := NewServiceDiscovery(&config.Dcp{}, bus).(*serviceDiscovery)
		leaderSvc := NewService(&mockRPCClient{connected: true}, "leader-1", 1)
		leaderSvc.IP = "10.0.0.10"
		fSD.AssignLeader(leaderSvc)

		srvDefault := NewServer(0, &models.Identity{IP: "10.0.0.11", Name: "f1"}, fSD).(*server)
		resp := srvDefault.handleRebalanceRequest(&sessionMessage{
			Kind:         messageKindRebalanceRequest,
			From:         &models.Identity{Name: "leader-1"},
			MemberNumber: 1,
			TotalMembers: 2,
		})
		if resp.OK || !strings.Contains(resp.Error, "disabled") {
			t.Fatalf("expected default-deny inbound rebalance, got %+v", resp)
		}

		// Opted in, no leader ever assigned -> MUST fail closed (no !everAssigned bypass).
		unassignedSD := NewServiceDiscovery(&config.Dcp{}, EventBus.New()).(*serviceDiscovery)
		srvOptIn := NewServer(0, &models.Identity{IP: "10.0.0.11", Name: "f1"}, unassignedSD, WithAllowInboundRebalance(true)).(*server)
		if r := srvOptIn.handleRebalanceRequest(&sessionMessage{
			Kind:         messageKindRebalanceRequest,
			From:         &models.Identity{Name: "spoofed"},
			MemberNumber: 1,
			TotalMembers: 2,
		}); r.OK {
			t.Fatalf("expected unassigned follower to reject inbound rebalance, got %+v", r)
		}

		// Opted in, matching leader name but wrong TCP peer IP -> rejected.
		srvIP := NewServer(0, &models.Identity{IP: "10.0.0.11", Name: "f1"}, fSD, WithAllowInboundRebalance(true)).(*server)
		if r := srvIP.handleRebalanceRequestWithContext(context.Background(), &sessionMessage{
			Kind:         messageKindRebalanceRequest,
			From:         &models.Identity{Name: "leader-1"},
			MemberNumber: 1,
			TotalMembers: 2,
		}); r.OK {
			t.Fatalf("expected missing peer IP mismatch rejected, got %+v", r)
		}
		if !ipMatches("10.0.0.10", "10.0.0.10") || ipMatches("10.0.0.10", "10.0.0.99") {
			t.Fatal("ipMatches check failed")
		}
	})

	t.Run("invalid assignmentStrategy rejected in register and rebalance", func(t *testing.T) {
		sd := NewServiceDiscovery(&config.Dcp{}, EventBus.New()).(*serviceDiscovery)
		sd.BeLeader()
		srv := NewServer(0, &models.Identity{IP: "10.0.0.1", Name: "leader"}, sd, WithAllowInboundRebalance(true)).(*server)
		var stateMu sync.Mutex
		var regSvc *Service
		sess := newBidiSession(nil, nil, nil, nil)
		r := srv.handleRegisterRequest(sess, &sessionMessage{
			Kind:               messageKindRegisterRequest,
			Identity:           &models.Identity{IP: "10.0.0.2", Name: "f1"},
			AssignmentStrategy: "bogus",
		}, &stateMu, &regSvc)
		if r.OK {
			t.Fatalf("expected invalid register assignmentStrategy rejected, got %+v", r)
		}
		if err := validateRebalanceMessage(&sessionMessage{
			MemberNumber:       1,
			TotalMembers:       2,
			AssignmentStrategy: "bogus",
		}); err == nil {
			t.Fatal("expected invalid rebalance assignmentStrategy rejected")
		}
	})

	t.Run("unregistered idle session closed after registerDeadline", func(t *testing.T) {
		port := getFreePort(t)
		leaderSD := NewServiceDiscovery(&config.Dcp{}, EventBus.New()).(*serviceDiscovery)
		leaderSD.BeLeader()
		leaderID := &models.Identity{IP: "127.0.0.1", Name: "leader-dl", ClusterJoinTime: 1}
		followerID := &models.Identity{IP: "127.0.0.1", Name: "follower-dl", ClusterJoinTime: 2}
		srv := NewServer(port, leaderID, leaderSD, WithServerRegisterDeadline(80*time.Millisecond))
		srv.Listen()
		defer srv.Shutdown()

		cli, err := NewClient(port, followerID, leaderID)
		if err != nil {
			t.Fatalf("NewClient failed: %v", err)
		}
		defer func() { _ = cli.Close() }()

		deadline := time.Now().Add(2 * time.Second)
		for cli.IsConnected() && time.Now().Before(deadline) {
			time.Sleep(15 * time.Millisecond)
		}
		if cli.IsConnected() {
			t.Fatal("expected idle unregistered session to be closed after registerDeadline")
		}
	})

	t.Run("connTrackingListener enforces maxRPCConnections cap", func(t *testing.T) {
		s := &server{conns: make(map[string]net.Conn, maxRPCConnections)}
		for i := range maxRPCConnections {
			s.conns[fmt.Sprintf("peer-%d", i)] = nil
		}
		if s.trackConn("overflow-peer", nil) {
			t.Fatal("expected trackConn to reject connection beyond maxRPCConnections")
		}
	})

	t.Run("TLS MinVersion clamped to TLS 1.2 for custom configs", func(t *testing.T) {
		srv := &server{tlsConfig: &tls.Config{MinVersion: tls.VersionTLS10}}
		got, err := srv.resolveTLSConfig()
		if err != nil || got.MinVersion != tls.VersionTLS12 {
			t.Fatalf("expected server MinVersion TLS 1.2, got %v err=%v", got.MinVersion, err)
		}
		cli := &client{tlsConfig: &tls.Config{MinVersion: tls.VersionTLS11}}
		if _, err := cli.resolveTransportCredentials(); err != nil {
			t.Fatalf("resolveTransportCredentials failed: %v", err)
		}
	})

	t.Run("DontBeLeader and sustained leader health failure publish fence event", func(t *testing.T) {
		bus := EventBus.New()
		var fenced atomic.Int32
		_ = bus.Subscribe(helpers.MembershipFenceBusEventName, func() {
			fenced.Add(1)
		})
		cfg := &config.Dcp{}
		cfg.Dcp.Group.Membership.RebalanceDelay = 100 * time.Millisecond
		sd := NewServiceDiscovery(cfg, bus).(*serviceDiscovery)
		sd.monitorInterval = 100 * time.Millisecond
		curTime := time.Now()
		sd.nowFn = func() time.Time { return curTime }

		sd.BeLeader()
		sd.DontBeLeader()
		if got := fenced.Load(); got != 1 {
			t.Fatalf("expected 1 fence event on leader resignation, got %d", got)
		}

		// Follower losing leader beyond monitorInterval+RebalanceDelay fences once until recovery.
		badCli := &mockRPCClient{connected: true, pingErr: errors.New("down"), reconnectErr: errors.New("still down")}
		leaderSvc := NewService(badCli, "leader-x", 1)
		sd.AssignLeader(leaderSvc)
		sd.MarkLeaderRegistered(leaderSvc)
		sd.checkLeaderHealthCtx(context.Background())
		if got := fenced.Load(); got != 1 {
			t.Fatalf("should not fence before threshold elapsed, got %d", got)
		}
		curTime = curTime.Add(250 * time.Millisecond)
		sd.checkLeaderHealthCtx(context.Background())
		sd.checkLeaderHealthCtx(context.Background())
		if got := fenced.Load(); got != 2 {
			t.Fatalf("expected single fence event once threshold exceeded, got %d", got)
		}

		// Follower orphaned across failover (RemoveLeader -> leader==nil) also fences past threshold.
		sd.MarkLeaderRegistered(leaderSvc)
		sd.RemoveLeader()
		curTime = curTime.Add(250 * time.Millisecond)
		sd.checkLeaderHealthCtx(context.Background())
		if got := fenced.Load(); got != 3 {
			t.Fatalf("expected leaderless follower fence after failover threshold, got %d", got)
		}

		// Ping OK against an assigned-but-unregistered leader must NOT clear fence or extend health.
		okPingCli := &mockRPCClient{connected: true}
		unregSvc := NewService(okPingCli, "leader-unreg", 2)
		sd.AssignLeader(unregSvc)
		sd.checkLeaderHealthCtx(context.Background())
		sd.mu.RLock()
		stillFenced := sd.leaderFenced
		sd.mu.RUnlock()
		if !stillFenced {
			t.Fatal("Ping OK before Register succeeded must not clear leaderFenced")
		}
	})

	t.Run("non-loopback RegisterRequest rejects mismatched peer IP and enforces per-IP cap", func(t *testing.T) {
		sd := NewServiceDiscovery(&config.Dcp{}, EventBus.New()).(*serviceDiscovery)
		sd.BeLeader()
		srv := NewServer(0, &models.Identity{IP: "10.0.0.1", Name: "leader"}, sd).(*server)
		var stateMu sync.Mutex
		var regSvc *Service
		sess := newBidiSession(nil, nil, nil, nil)
		peerCtx := peer.NewContext(context.Background(), &peer.Peer{Addr: &net.TCPAddr{IP: net.ParseIP("10.0.0.99"), Port: 50000}})
		r := srv.handleRegisterRequestWithContext(peerCtx, sess, &sessionMessage{
			Kind:     messageKindRegisterRequest,
			Identity: &models.Identity{IP: "10.0.0.2", Name: "spoofed"},
		}, &stateMu, &regSvc)
		if r.OK || !strings.Contains(r.Error, "does not match peer IP") {
			t.Fatalf("expected mismatched non-loopback peer IP rejected, got %+v", r)
		}
		sCap := &server{conns: make(map[string]net.Conn)}
		for i := range maxRPCConnsPerRemoteIP {
			if !sCap.trackConn(fmt.Sprintf("10.1.2.3:%d", 10000+i), nil) {
				t.Fatalf("unexpected reject at %d", i)
			}
		}
		if sCap.trackConn("10.1.2.3:20000", nil) {
			t.Fatal("expected per-IP connection limit to reject excess non-loopback conn")
		}
	})

	t.Run("RemoveAll closes clients concurrently", func(t *testing.T) {
		sd := NewServiceDiscovery(&config.Dcp{}, EventBus.New()).(*serviceDiscovery)
		for i := range 8 {
			sd.Add(NewService(&slowCloseClient{delay: 50 * time.Millisecond}, fmt.Sprintf("f-%d", i), int64(i)))
		}
		start := time.Now()
		sd.RemoveAll()
		if elapsed := time.Since(start); elapsed >= 250*time.Millisecond {
			t.Fatalf("expected concurrent RemoveAll (<250ms), took %v", elapsed)
		}
		if len(sd.GetAll()) != 0 {
			t.Fatalf("expected empty services after RemoveAll, got %v", sd.GetAll())
		}
	})

	t.Run("MarkReleased honors caller ctx and onPeerReleased broadcasts asynchronously", func(t *testing.T) {
		sd := NewServiceDiscovery(&config.Dcp{}, EventBus.New()).(*serviceDiscovery)
		sd.BeLeader()
		bc := &ctxRecordingBarrierClient{
			entered:  make(chan struct{}, 1),
			canceled: make(chan struct{}, 1),
		}
		sd.Add(NewService(bc, "f-1", 1))
		term := sd.leaderTerm.Load()
		sd.updateLeaderTopology(term, 42, []string{"leader", "f-1"}, []string{"f-1"})
		sd.peerReleasedEpochs = map[string]uint64{"f-1": 42}

		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		defer cancel()
		start := time.Now()
		_ = sd.MarkReleased(ctx, 42)
		if elapsed := time.Since(start); elapsed >= 500*time.Millisecond {
			t.Fatalf("expected MarkReleased to abort on caller ctx, took %v", elapsed)
		}

		// Async broadcast in onPeerReleased must return immediately even when peer blocks.
		sd.updateLeaderTopology(term, 43, []string{"leader", "f-1"}, []string{"f-1"})
		sd.selfReleasedEpoch = 43
		start = time.Now()
		sd.onPeerReleased("f-1", 43)
		if elapsed := time.Since(start); elapsed >= 150*time.Millisecond {
			t.Fatalf("expected onPeerReleased to dispatch broadcast async, took %v", elapsed)
		}
		sd.DontBeLeader() // cancel termCtx to terminate async goroutine cleanly
	})
}
