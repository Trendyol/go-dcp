package stream

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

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
	followerRetryInitialDelay    = 500 * time.Millisecond
	followerRetryMaxDelay        = 5 * time.Second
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
	retryCancelMu    sync.Mutex
	retryCancel      context.CancelFunc
	retryWg          sync.WaitGroup
	retryBaseDelay   time.Duration
	generation       atomic.Uint64
	stopped          atomic.Bool
}

func (l *leaderElection) cancelFollowerRetry() {
	l.retryCancelMu.Lock()
	cancel := l.retryCancel
	l.retryCancel = nil
	l.retryCancelMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (l *leaderElection) OnBecomeLeader() {
	if l.stopped.Load() {
		return
	}
	gen := l.generation.Add(1)
	l.cancelFollowerRetry()

	l.newLeaderLock.Lock()
	defer l.newLeaderLock.Unlock()
	if l.stopped.Load() || l.generation.Load() != gen {
		return
	}

	l.serviceDiscovery.BeLeader()
	l.serviceDiscovery.RemoveLeader()
}

func (l *leaderElection) OnResignLeader() {
	gen := l.generation.Add(1)
	l.cancelFollowerRetry()

	l.newLeaderLock.Lock()
	defer l.newLeaderLock.Unlock()
	if l.generation.Load() != gen {
		return
	}

	l.serviceDiscovery.DontBeLeader()
	l.serviceDiscovery.RemoveAll()
}

func (l *leaderElection) isFollowerAttemptCanceled(ctx context.Context, gen uint64) bool {
	return l.stopped.Load() || l.generation.Load() != gen || ctx.Err() != nil
}

type leaderRegistrationMarker interface {
	MarkLeaderRegistered(expected *servicediscovery.Service)
}

func (l *leaderElection) registerAssignedLeader(
	ctx context.Context,
	leaderService *servicediscovery.Service,
	leaderClient servicediscovery.Client,
	leaderIdentity *models.Identity,
	gen uint64,
) bool {
	stopClose := context.AfterFunc(ctx, func() {
		_ = leaderClient.Close()
	})
	err := leaderClient.Register()
	canceledDuringRegister := !stopClose()
	if err == nil && !canceledDuringRegister && !l.isFollowerAttemptCanceled(ctx, gen) {
		if marker, ok := l.serviceDiscovery.(leaderRegistrationMarker); ok {
			marker.MarkLeaderRegistered(leaderService)
		}
		return true
	}

	if err != nil && !canceledDuringRegister && ctx.Err() == nil {
		logger.Log.Error("error while registering leader client", "leader", leaderIdentity.Name, "error", err)
	}
	_ = leaderClient.Close()
	l.newLeaderLock.Lock()
	if l.generation.Load() == gen {
		l.serviceDiscovery.RemoveLeader()
	}
	l.newLeaderLock.Unlock()
	return canceledDuringRegister || l.isFollowerAttemptCanceled(ctx, gen)
}

func (l *leaderElection) connectAndRegisterFollower(ctx context.Context, leaderIdentity *models.Identity, gen uint64) bool {
	if l.isFollowerAttemptCanceled(ctx, gen) {
		return true
	}

	leaderClient, err := servicediscovery.NewClient(
		l.config.LeaderElection.RPC.Port,
		l.myIdentity,
		leaderIdentity,
		servicediscovery.WithClientTLS(l.config.LeaderElection.RPC.TLS),
		servicediscovery.WithClientServiceDiscovery(l.serviceDiscovery),
		servicediscovery.WithClientAssignmentStrategy(l.config.EffectiveAssignmentStrategy()),
		servicediscovery.WithClientDialContext(ctx),
	)
	if err != nil {
		if ctx.Err() == nil {
			logger.Log.Error("error while connecting to leader rpc", "leader", leaderIdentity.Name, "error", err)
		}
		return l.isFollowerAttemptCanceled(ctx, gen)
	}

	if l.isFollowerAttemptCanceled(ctx, gen) {
		_ = leaderClient.Close()
		return true
	}

	leaderService := servicediscovery.NewService(leaderClient, leaderIdentity.Name, leaderIdentity.ClusterJoinTime)
	leaderService.IP = leaderIdentity.IP

	l.newLeaderLock.Lock()
	if l.isFollowerAttemptCanceled(ctx, gen) {
		l.newLeaderLock.Unlock()
		_ = leaderClient.Close()
		return true
	}
	l.serviceDiscovery.AssignLeader(leaderService)
	l.newLeaderLock.Unlock()

	return l.registerAssignedLeader(ctx, leaderService, leaderClient, leaderIdentity, gen)
}

func (l *leaderElection) OnBecomeFollower(leaderIdentity *models.Identity) {
	if leaderIdentity == nil || l.stopped.Load() {
		return
	}

	gen := l.generation.Add(1)
	l.cancelFollowerRetry()

	l.newLeaderLock.Lock()
	if l.stopped.Load() || l.generation.Load() != gen {
		l.newLeaderLock.Unlock()
		return
	}
	l.serviceDiscovery.DontBeLeader()
	l.serviceDiscovery.RemoveAll()
	l.serviceDiscovery.RemoveLeader()
	l.newLeaderLock.Unlock()

	// Run follower dial/register asynchronously on a cancellable context so
	// OnBecomeFollower never holds the leader-elector role mutex across network
	// timeouts and Stop()/OnBecomeLeader() abort unreachable-leader dials promptly.
	retryCtx, retryCancel := context.WithCancel(context.Background())
	l.retryCancelMu.Lock()
	if l.stopped.Load() || l.generation.Load() != gen {
		l.retryCancelMu.Unlock()
		retryCancel()
		return
	}
	l.retryCancel = retryCancel
	l.retryWg.Add(1)
	l.retryCancelMu.Unlock()

	delay := l.retryBaseDelay
	if delay <= 0 {
		delay = followerRetryInitialDelay
	}

	go func() {
		defer l.retryWg.Done()
		defer retryCancel()
		curDelay := delay
		for {
			if l.stopped.Load() || l.generation.Load() != gen || retryCtx.Err() != nil {
				return
			}
			if l.connectAndRegisterFollower(retryCtx, leaderIdentity, gen) {
				return
			}
			timer := time.NewTimer(curDelay)
			select {
			case <-retryCtx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			curDelay = min(curDelay*2, followerRetryMaxDelay)
		}
	}()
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
	l.cancelFollowerRetry()
	if l.cancel != nil {
		l.cancel()
	}
	if l.elector != nil {
		l.elector.Close()
	}
	l.retryWg.Wait()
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
