package kubernetes

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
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
	memberLabelCh       chan string
	labelStopCh         chan struct{}
	labelDoneCh         chan struct{}
	mu                  sync.Mutex
	roleMu              sync.Mutex
	wg                  sync.WaitGroup
	roleSeq             atomic.Uint64
	leading             bool
	closed              bool
}

func (le *leaderElector) buildCallbacks(runCtx context.Context) leaderelection.LeaderCallbacks {
	return leaderelection.LeaderCallbacks{
		OnStartedLeading: func(leaseCtx context.Context) {
			seq := le.roleSeq.Add(1)
			le.roleMu.Lock()
			if leaseCtx.Err() != nil || runCtx.Err() != nil || le.roleSeq.Load() != seq {
				le.roleMu.Unlock()
				return
			}
			le.leading = true
			logger.Log.Debug("granted to leader")
			le.handler.OnBecomeLeader()
			le.roleMu.Unlock()

			if leaseCtx.Err() == nil && runCtx.Err() == nil && le.roleSeq.Load() == seq {
				le.client.AddLabel("role", "leader")
			}
		},
		OnStoppedLeading: func() {
			seq := le.roleSeq.Add(1)
			le.roleMu.Lock()
			le.leading = false
			logger.Log.Debug("revoked from leader")
			le.handler.OnResignLeader()
			le.roleMu.Unlock()

			if le.roleSeq.Load() == seq {
				le.client.RemoveLabel("role")
			}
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

			seq := le.roleSeq.Add(1)
			le.roleMu.Lock()
			if runCtx.Err() != nil || le.leading || le.roleSeq.Load() != seq {
				le.roleMu.Unlock()
				return
			}
			le.roleMu.Unlock()

			logger.Log.Debug("granted to follower", "leader", leaderIdentity.Name)
			le.client.AddLabel("role", "follower")

			// Re-verify leadership/sequence after the network label patch and hold roleMu
			// across OnBecomeFollower so a delayed OnNewLeader goroutine can never demote
			// a newly elected leader or race ahead of OnBecomeLeader.
			le.roleMu.Lock()
			if runCtx.Err() == nil && !le.leading && le.roleSeq.Load() == seq {
				le.handler.OnBecomeFollower(leaderIdentity)
				le.roleMu.Unlock()
				return
			}
			becameLeader := le.leading
			le.roleMu.Unlock()

			if becameLeader && runCtx.Err() == nil {
				le.client.AddLabel("role", "leader")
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
	labelStop := le.labelStopCh
	labelDone := le.labelDoneCh
	le.labelStopCh = nil
	le.labelDoneCh = nil
	le.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if labelStop != nil {
		close(labelStop)
		<-labelDone
	}
	le.wg.Wait()
}

func (le *leaderElector) runMemberLabelWorker(stopCh <-chan struct{}, doneCh chan<- struct{}) {
	defer close(doneCh)
	for {
		select {
		case <-stopCh:
			return
		case label := <-le.memberLabelCh:
			le.client.AddLabel("member", label)
		}
	}
}

func (le *leaderElector) membershipChangedListener(model *membership.Model) {
	if model == nil || model.MemberNumber < 1 || model.TotalMembers < 1 {
		return
	}
	label := fmt.Sprintf("%d_%d", model.MemberNumber, model.TotalMembers)
	if le.memberLabelCh == nil {
		le.client.AddLabel("member", label)
		return
	}
	// Non-blocking conflation: replace any queued older label so EventBus.Publish
	// never blocks on Kubernetes API PATCH latency.
	for {
		select {
		case le.memberLabelCh <- label:
			return
		default:
			select {
			case <-le.memberLabelCh:
			default:
			}
		}
	}
}

func NewLeaderElector(
	client Client,
	config *config.Dcp,
	myIdentity *models.Identity,
	handler leaderelector.Handler,
	bus EventBus.Bus,
) leaderelector.LeaderElector {
	labelStop := make(chan struct{})
	labelDone := make(chan struct{})
	le := &leaderElector{
		client:              client,
		myIdentity:          myIdentity,
		handler:             handler,
		leaderElectorConfig: config.GetKubernetesLeaderElector(),
		bus:                 bus,
		memberLabelCh:       make(chan string, 1),
		labelStopCh:         labelStop,
		labelDoneCh:         labelDone,
	}
	go le.runMemberLabelWorker(labelStop, labelDone)

	// Subscribe synchronously so rapid membership transitions enqueue into the
	// 1-slot conflating channel in strict publication order without blocking Publish
	// on Kubernetes API PATCH latency.
	err := bus.Subscribe(helpers.MembershipChangedBusEventName, le.membershipChangedListener)
	if err != nil {
		close(labelStop)
		<-labelDone
		logger.Log.Error("error while subscribe to membership changed event", "error", err)
		panic(err)
	}

	return le
}
