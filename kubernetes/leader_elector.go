package kubernetes

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/leaderelector"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/membership"
	"github.com/Trendyol/go-dcp/models"
	"github.com/asaskevich/EventBus"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

type leaderElector struct {
	client              Client
	handler             leaderelector.Handler
	bus                 EventBus.Bus
	myIdentity          *models.Identity
	leaderElectorConfig *config.KubernetesLeaderElector
	cancel              context.CancelFunc
	mu                  sync.Mutex
	wg                  sync.WaitGroup
	closed              bool
}

func (le *leaderElector) buildCallbacks(runCtx context.Context) leaderelection.LeaderCallbacks {
	return leaderelection.LeaderCallbacks{
		OnStartedLeading: func(leaseCtx context.Context) {
			if leaseCtx.Err() != nil || runCtx.Err() != nil {
				return
			}
			logger.Log.Debug("granted to leader")
			le.handler.OnBecomeLeader()
			if leaseCtx.Err() == nil && runCtx.Err() == nil {
				le.client.AddLabel("role", "leader")
			}
		},
		OnStoppedLeading: func() {
			logger.Log.Debug("revoked from leader")
			le.handler.OnResignLeader()
			le.client.RemoveLabel("role")
		},
		OnNewLeader: func(leaderIdentityStr string) {
			if runCtx.Err() != nil {
				return
			}
			if leaderIdentityStr == "" {
				logger.Log.Debug("leader lease released, waiting for new leader")
				return
			}

			leaderIdentity, err := models.ParseIdentityFromStr(leaderIdentityStr)
			if err != nil {
				logger.Log.Warn("failed to parse leader identity", "identity", leaderIdentityStr, "error", err)
				return
			}
			if le.myIdentity.Equal(leaderIdentity) {
				return
			}

			logger.Log.Debug("granted to follower", "leader", leaderIdentity.Name)
			le.client.AddLabel("role", "follower")
			if runCtx.Err() == nil {
				le.handler.OnBecomeFollower(leaderIdentity)
			}
		},
	}
}

func (le *leaderElector) runElectionLoop(runCtx context.Context, callbacks leaderelection.LeaderCallbacks) {
	defer le.wg.Done()

	for runCtx.Err() == nil {
		elector, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
			Lock: &resourcelock.LeaseLock{
				LeaseMeta: metav1.ObjectMeta{
					Name:      le.leaderElectorConfig.LeaseLockName,
					Namespace: le.leaderElectorConfig.LeaseLockNamespace,
				},
				Client: le.client.CoordinationV1(),
				LockConfig: resourcelock.ResourceLockConfig{
					Identity: le.myIdentity.String(),
				},
			},
			ReleaseOnCancel: true,
			LeaseDuration:   le.leaderElectorConfig.LeaseDuration,
			RenewDeadline:   le.leaderElectorConfig.RenewDeadline,
			RetryPeriod:     le.leaderElectorConfig.RetryPeriod,
			Callbacks:       callbacks,
		})
		if err != nil {
			logger.Log.Error("error while creating kubernetes leader elector", "error", err)
			return
		}

		elector.Run(runCtx)
		if runCtx.Err() != nil {
			return
		}

		logger.Log.Warn("leader election exited while context active, re-entering election")
		timer := time.NewTimer(le.leaderElectorConfig.RetryPeriod)
		select {
		case <-runCtx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (le *leaderElector) Run(ctx context.Context) {
	le.mu.Lock()
	if le.closed {
		le.mu.Unlock()
		return
	}
	runCtx, cancel := context.WithCancel(ctx)
	le.cancel = cancel
	le.wg.Add(1)
	le.mu.Unlock()

	callbacks := le.buildCallbacks(runCtx)
	go le.runElectionLoop(runCtx, callbacks)
}

func (le *leaderElector) Close() {
	err := le.bus.Unsubscribe(helpers.MembershipChangedBusEventName, le.membershipChangedListener)
	if err != nil {
		logger.Log.Error("error while unsubscribe", "error", err)
	}

	le.mu.Lock()
	le.closed = true
	cancel := le.cancel
	le.cancel = nil
	le.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	le.wg.Wait()
}

func (le *leaderElector) membershipChangedListener(model *membership.Model) {
	if model == nil || model.MemberNumber < 1 || model.TotalMembers < 1 {
		return
	}
	le.client.AddLabel(
		"member",
		fmt.Sprintf("%d_%d", model.MemberNumber, model.TotalMembers),
	)
}

func NewLeaderElector(
	client Client,
	config *config.Dcp,
	myIdentity *models.Identity,
	handler leaderelector.Handler,
	bus EventBus.Bus,
) leaderelector.LeaderElector {
	le := &leaderElector{
		client:              client,
		myIdentity:          myIdentity,
		handler:             handler,
		leaderElectorConfig: config.GetKubernetesLeaderElector(),
		bus:                 bus,
	}

	err := bus.SubscribeAsync(helpers.MembershipChangedBusEventName, le.membershipChangedListener, true)
	if err != nil {
		logger.Log.Error("error while subscribe to membership changed event", "error", err)
		panic(err)
	}

	return le
}
