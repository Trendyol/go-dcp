package stream

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/kubernetes"
	"github.com/Trendyol/go-dcp/leaderelector"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/servicediscovery"
	"github.com/asaskevich/EventBus"
)

const (
	KubernetesLeaderElectionType = "kubernetes"
)

type LeaderElection interface {
	Start()
	Stop()
}

type leaderElection struct {
	rpcServer        servicediscovery.Server
	serviceDiscovery servicediscovery.ServiceDiscovery
	bus              EventBus.Bus
	myIdentity       *models.Identity
	config           *config.Dcp
	newLeaderLock    *sync.Mutex
	elector          leaderelector.LeaderElector
	cancel           context.CancelFunc
	generation       atomic.Uint64
	stopped          atomic.Bool
}

func (l *leaderElection) OnBecomeLeader() {
	if l.stopped.Load() {
		return
	}
	l.generation.Add(1)
	l.newLeaderLock.Lock()
	defer l.newLeaderLock.Unlock()
	if l.stopped.Load() {
		return
	}

	l.serviceDiscovery.BeLeader()
	l.serviceDiscovery.RemoveLeader()
}

func (l *leaderElection) OnResignLeader() {
	l.generation.Add(1)
	l.newLeaderLock.Lock()
	defer l.newLeaderLock.Unlock()

	l.serviceDiscovery.DontBeLeader()
	l.serviceDiscovery.RemoveAll()
}

func (l *leaderElection) OnBecomeFollower(leaderIdentity *models.Identity) {
	if leaderIdentity == nil || l.stopped.Load() {
		return
	}

	gen := l.generation.Add(1)

	l.newLeaderLock.Lock()
	if l.stopped.Load() || l.generation.Load() != gen {
		l.newLeaderLock.Unlock()
		return
	}
	l.serviceDiscovery.DontBeLeader()
	l.serviceDiscovery.RemoveAll()
	l.serviceDiscovery.RemoveLeader()
	l.newLeaderLock.Unlock()

	leaderClient, err := servicediscovery.NewClient(
		l.config.LeaderElection.RPC.Port,
		l.myIdentity,
		leaderIdentity,
		servicediscovery.WithClientTLS(l.config.LeaderElection.RPC.TLS),
		servicediscovery.WithClientServiceDiscovery(l.serviceDiscovery),
		servicediscovery.WithClientAssignmentStrategy(l.config.EffectiveAssignmentStrategy()),
	)
	if err != nil {
		logger.Log.Error("error while connecting to leader rpc", "leader", leaderIdentity.Name, "error", err)
		return
	}

	if l.stopped.Load() || l.generation.Load() != gen {
		_ = leaderClient.Close()
		return
	}

	leaderService := servicediscovery.NewService(leaderClient, leaderIdentity.Name, leaderIdentity.ClusterJoinTime)

	l.newLeaderLock.Lock()
	if l.stopped.Load() || l.generation.Load() != gen {
		l.newLeaderLock.Unlock()
		_ = leaderClient.Close()
		return
	}
	l.serviceDiscovery.AssignLeader(leaderService)
	l.newLeaderLock.Unlock()

	err = leaderClient.Register()
	if err != nil {
		logger.Log.Error("error while registering leader client", "leader", leaderIdentity.Name, "error", err)
		l.newLeaderLock.Lock()
		if l.generation.Load() == gen {
			l.serviceDiscovery.RemoveLeader()
		}
		l.newLeaderLock.Unlock()
	}
}

func (l *leaderElection) Start() {
	var kubernetesClient kubernetes.Client

	if l.config.LeaderElection.Type == KubernetesLeaderElectionType {
		kubernetesClient = kubernetes.NewClient()
		l.myIdentity = kubernetesClient.GetIdentity()
	} else {
		err := errors.New("leader election type is not supported")
		logger.Log.Error("error while leader election", "type", l.config.LeaderElection.Type, "error", err)
		panic(err)
	}

	if aware, ok := l.serviceDiscovery.(servicediscovery.IdentityAware); ok && l.myIdentity != nil {
		aware.SetSelfIdentity(l.myIdentity.Name)
	}

	l.rpcServer = servicediscovery.NewServer(
		l.config.LeaderElection.RPC.Port,
		l.myIdentity,
		l.serviceDiscovery,
		servicediscovery.WithServerTLS(l.config.LeaderElection.RPC.TLS),
	)
	l.rpcServer.Listen()

	if l.config.LeaderElection.Type == KubernetesLeaderElectionType {
		l.elector = kubernetes.NewLeaderElector(kubernetesClient, l.config, l.myIdentity, l, l.bus)
	}

	ctx, cancel := context.WithCancel(context.Background())
	l.cancel = cancel
	l.elector.Run(ctx)
}

func (l *leaderElection) Stop() {
	l.stopped.Store(true)
	l.generation.Add(1)
	if l.cancel != nil {
		l.cancel()
	}
	if l.elector != nil {
		l.elector.Close()
	}
	if l.rpcServer != nil {
		l.rpcServer.Shutdown()
	}
}

func NewLeaderElection(
	config *config.Dcp,
	serviceDiscovery servicediscovery.ServiceDiscovery,
	bus EventBus.Bus,
) LeaderElection {
	return &leaderElection{
		config:           config,
		serviceDiscovery: serviceDiscovery,
		newLeaderLock:    &sync.Mutex{},
		bus:              bus,
	}
}
