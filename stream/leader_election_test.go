package stream

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/servicediscovery"
	"github.com/asaskevich/EventBus"
)

type fakeSD struct {
	servicediscovery.ServiceDiscovery
	mu                sync.Mutex
	beLeaderCalls     atomic.Int32
	dontBeLeaderCalls atomic.Int32
	removeLeaderCalls atomic.Int32
	removeAllCalls    atomic.Int32
	assignLeaderCalls atomic.Int32
	assignedLeader    *servicediscovery.Service
}

func (f *fakeSD) BeLeader()     { f.beLeaderCalls.Add(1) }
func (f *fakeSD) DontBeLeader() { f.dontBeLeaderCalls.Add(1) }
func (f *fakeSD) RemoveLeader() { f.removeLeaderCalls.Add(1) }
func (f *fakeSD) RemoveAll()    { f.removeAllCalls.Add(1) }
func (f *fakeSD) AssignLeader(s *servicediscovery.Service) {
	f.mu.Lock()
	f.assignedLeader = s
	f.mu.Unlock()
	f.assignLeaderCalls.Add(1)
}

func (f *fakeSD) getAssignedLeader() *servicediscovery.Service {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.assignedLeader
}

type fakeElector struct {
	closed atomic.Bool
}

func (f *fakeElector) Run(context.Context) {}
func (f *fakeElector) Close()              { f.closed.Store(true) }

type fakeRPCServer struct {
	shutdown atomic.Bool
}

func (f *fakeRPCServer) Listen()   {}
func (f *fakeRPCServer) Shutdown() { f.shutdown.Store(true) }

func TestLeaderElection_CallbacksAndStop(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	cfg := &config.Dcp{
		LeaderElection: config.LeaderElection{
			Type: KubernetesLeaderElectionType,
			RPC:  config.RPC{Port: port},
		},
	}

	sd := &fakeSD{}
	le := NewLeaderElection(cfg, sd, EventBus.New()).(*leaderElection)
	le.myIdentity = &models.Identity{IP: "127.0.0.1", Name: "me", ClusterJoinTime: 1}

	le.OnBecomeLeader()
	if sd.beLeaderCalls.Load() != 1 || sd.removeLeaderCalls.Load() != 1 {
		t.Fatal("OnBecomeLeader did not call BeLeader and RemoveLeader")
	}

	le.OnResignLeader()
	if sd.dontBeLeaderCalls.Load() != 1 || sd.removeAllCalls.Load() != 1 {
		t.Fatal("OnResignLeader did not call DontBeLeader and RemoveAll")
	}

	// Start a real RPC server so OnBecomeFollower dials and registers successfully.
	leaderID := &models.Identity{IP: "127.0.0.1", Name: "leader", ClusterJoinTime: 1}
	leaderSD := servicediscovery.NewServiceDiscovery(cfg, EventBus.New())
	leaderSD.BeLeader()
	srv := servicediscovery.NewServer(port, leaderID, leaderSD)
	srv.Listen()
	defer srv.Shutdown()

	le.OnBecomeFollower(leaderID)
	assignDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(assignDeadline) && sd.assignLeaderCalls.Load() < 1 {
		time.Sleep(10 * time.Millisecond)
	}
	assigned := sd.getAssignedLeader()
	if sd.assignLeaderCalls.Load() != 1 || assigned == nil {
		t.Fatal("OnBecomeFollower did not assign leader")
	}
	_ = assigned.Client.Close()
	leaderSD.RemoveAll()

	// Unreachable leader returns immediately without blocking and does not assign a leader.
	unreachablePort := func() int {
		l, e := net.Listen("tcp", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		p := l.Addr().(*net.TCPAddr).Port
		_ = l.Close()
		return p
	}()
	le.config.LeaderElection.RPC.Port = unreachablePort
	prevAssigns := sd.assignLeaderCalls.Load()
	le.OnBecomeFollower(&models.Identity{IP: "127.0.0.1", Name: "down-leader"})
	if sd.assignLeaderCalls.Load() != prevAssigns {
		t.Fatal("expected AssignLeader not to be called when leader is unreachable")
	}

	// Stop delegates to elector, cancels ctx, and shuts down rpcServer.
	ctx, cancel := context.WithCancel(context.Background())
	fe := &fakeElector{}
	fs := &fakeRPCServer{}
	le.cancel = cancel
	le.elector = fe
	le.rpcServer = fs
	le.Stop()
	if ctx.Err() == nil || !fe.closed.Load() || !fs.shutdown.Load() {
		t.Fatal("Stop did not cancel ctx, close elector, and shutdown rpcServer")
	}
}

func TestLeaderElection_UnsupportedTypePanics(t *testing.T) {
	cfg := &config.Dcp{LeaderElection: config.LeaderElection{Type: "unsupported"}}
	le := NewLeaderElection(cfg, &fakeSD{}, EventBus.New())
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic for unsupported leader election type")
		}
	}()
	le.Start()
}

func TestLeaderElection_FollowerBackgroundRetryAndCleanStop(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	cfg := &config.Dcp{
		LeaderElection: config.LeaderElection{
			Type: KubernetesLeaderElectionType,
			RPC:  config.RPC{Port: port},
		},
	}

	sd := &fakeSD{}
	le := NewLeaderElection(cfg, sd, EventBus.New()).(*leaderElection)
	le.myIdentity = &models.Identity{IP: "127.0.0.1", Name: "me", ClusterJoinTime: 2}
	le.retryBaseDelay = 20 * time.Millisecond

	leaderID := &models.Identity{IP: "127.0.0.1", Name: "leader", ClusterJoinTime: 1}
	// Server is not listening yet -> initial OnBecomeFollower fails and schedules background retry.
	le.OnBecomeFollower(leaderID)
	if sd.assignLeaderCalls.Load() != 0 {
		t.Fatalf("expected 0 immediate AssignLeader calls, got %d", sd.assignLeaderCalls.Load())
	}

	// Bring leader RPC server online; background retry must connect and register automatically.
	leaderSD := servicediscovery.NewServiceDiscovery(cfg, EventBus.New())
	leaderSD.BeLeader()
	srv := servicediscovery.NewServer(port, leaderID, leaderSD)
	srv.Listen()
	defer srv.Shutdown()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if sd.assignLeaderCalls.Load() >= 1 && len(leaderSD.GetAll()) == 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if sd.assignLeaderCalls.Load() < 1 || len(leaderSD.GetAll()) != 1 {
		t.Fatalf("background follower retry did not recover: assigns=%d registered=%v",
			sd.assignLeaderCalls.Load(), leaderSD.GetAll())
	}

	le.Stop()
	if assigned := sd.getAssignedLeader(); assigned != nil && assigned.Client != nil {
		_ = assigned.Client.Close()
	}
	leaderSD.RemoveAll()
}

func TestLeaderElection_HungLeaderDialDoesNotBlockCallbackOrStop(t *testing.T) {
	// Raw TCP listener accepts connections and never speaks HTTP/2 (simulates dead/blackholed leader).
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
			case c := <-accepted:
				_ = c.Close()
			default:
				return
			}
		}
	})

	port := rawLn.Addr().(*net.TCPAddr).Port
	cfg := &config.Dcp{
		LeaderElection: config.LeaderElection{
			Type: KubernetesLeaderElectionType,
			RPC:  config.RPC{Port: port},
		},
	}

	sd := &fakeSD{}
	le := NewLeaderElection(cfg, sd, EventBus.New()).(*leaderElection)
	le.myIdentity = &models.Identity{IP: "127.0.0.1", Name: "me", ClusterJoinTime: 2}
	le.retryBaseDelay = 20 * time.Millisecond

	start := time.Now()
	le.OnBecomeFollower(&models.Identity{IP: "127.0.0.1", Name: "hung-leader", ClusterJoinTime: 1})
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("OnBecomeFollower blocked on hung leader dial for %s", elapsed)
	}

	// Wait until the dial has actually reached the hung TCP listener.
	select {
	case c := <-accepted:
		accepted <- c
	case <-time.After(time.Second):
		t.Fatal("expected background follower retry to dial hung leader")
	}

	// Stop must cancel the in-flight dial context immediately instead of waiting for 17s dial retries.
	stopStart := time.Now()
	le.Stop()
	if elapsed := time.Since(stopStart); elapsed > time.Second {
		t.Fatalf("Stop blocked on hung leader dial for %s", elapsed)
	}
}

type failingSDClient struct {
	registerErr error
	registerFn  func() error
	closed      atomic.Bool
}

func (f *failingSDClient) Close() error {
	f.closed.Store(true)
	return nil
}

func (f *failingSDClient) Ping() error { return nil }
func (f *failingSDClient) Register() error {
	if f.registerFn != nil {
		return f.registerFn()
	}
	return f.registerErr
}
func (f *failingSDClient) IsConnected() bool        { return !f.closed.Load() }
func (f *failingSDClient) Reconnect() error         { return nil }
func (f *failingSDClient) Rebalance(int, int) error { return nil }

func TestLeaderElection_GuardAndRegisterErrorBranches(t *testing.T) {
	sd := &fakeSD{}
	le := NewLeaderElection(&config.Dcp{}, sd, EventBus.New()).(*leaderElection)
	le.myIdentity = &models.Identity{IP: "127.0.0.1", Name: "me", ClusterJoinTime: 1}

	// Nil leader identity is a no-op.
	le.OnBecomeFollower(nil)
	if sd.dontBeLeaderCalls.Load() != 0 {
		t.Fatal("expected OnBecomeFollower(nil) to be ignored")
	}

	// connectAndRegisterFollower with pre-canceled context returns true immediately.
	cxlCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if !le.connectAndRegisterFollower(cxlCtx, &models.Identity{IP: "127.0.0.1", Name: "l"}, le.generation.Load()) {
		t.Fatal("expected canceled connectAndRegisterFollower to return true")
	}

	// registerAssignedLeader: error from Register() logs, closes client, and removes leader for matching gen.
	gen := le.generation.Load()
	failCli := &failingSDClient{registerErr: errors.New("register refused")}
	if le.registerAssignedLeader(context.Background(), nil, failCli, &models.Identity{Name: "l"}, gen) {
		t.Fatal("expected registerAssignedLeader to return false on non-canceled Register error")
	}
	if !failCli.closed.Load() || sd.removeLeaderCalls.Load() != 1 {
		t.Fatalf("expected failed register client closed & RemoveLeader called, closed=%v removes=%d",
			failCli.closed.Load(), sd.removeLeaderCalls.Load())
	}

	// registerAssignedLeader: canceled during Register() closes client and returns true.
	ctx2, cancel2 := context.WithCancel(context.Background())
	cxlCli := &failingSDClient{
		registerFn: func() error {
			cancel2()
			return errors.New("canceled")
		},
	}
	if !le.registerAssignedLeader(ctx2, nil, cxlCli, &models.Identity{Name: "l"}, gen) {
		t.Fatal("expected registerAssignedLeader to return true when canceled during Register")
	}
	if !cxlCli.closed.Load() {
		t.Fatal("expected canceled register client to be closed")
	}

	// Once stopped, OnBecomeLeader and OnBecomeFollower are ignored.
	le.Stop()
	le.OnBecomeLeader()
	le.OnBecomeFollower(&models.Identity{IP: "127.0.0.1", Name: "l"})
	if sd.beLeaderCalls.Load() != 0 || sd.dontBeLeaderCalls.Load() != 0 {
		t.Fatal("expected OnBecomeLeader/OnBecomeFollower to be no-ops after Stop")
	}
}
