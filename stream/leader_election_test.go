package stream

import (
	"context"
	"net"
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
	f.assignLeaderCalls.Add(1)
	f.assignedLeader = s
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
	if sd.assignLeaderCalls.Load() != 1 || sd.assignedLeader == nil {
		t.Fatal("OnBecomeFollower did not assign leader")
	}
	_ = sd.assignedLeader.Client.Close()
	leaderSD.RemoveAll()

	// Unreachable leader returns early without assigning a leader.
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
	if sd.assignedLeader != nil && sd.assignedLeader.Client != nil {
		_ = sd.assignedLeader.Client.Close()
	}
	leaderSD.RemoveAll()
}
