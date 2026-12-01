package servicediscovery

import (
	"errors"
	"net"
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

	srv := NewServer(port, leaderID, leaderSD)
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
