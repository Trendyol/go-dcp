package kubernetes

import (
	"context"
	"errors"
	"fmt"
	"math"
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
	labelCtx            context.Context
	labelCancel         context.CancelFunc
	memberLabelCh       chan string
	labelStopCh         chan struct{}
	labelDoneCh         chan struct{}
	mu                  sync.Mutex
	roleMu              sync.Mutex
	wg                  sync.WaitGroup
	labelWg             sync.WaitGroup
	activeLock          resourcelock.Interface
	curIter             uint64
	roleSeq             atomic.Uint64
	leading             bool
	releaseLeaseOnClose bool
	closed              bool
}

func (le *leaderElector) addLabelCtx(ctx context.Context, key, value string) {
	if ctx != nil && ctx.Err() != nil {
		return
	}
	if clc, ok := le.client.(contextLabelClient); ok {
		clc.AddLabelWithContext(ctx, key, value)
		return
	}
	le.client.AddLabel(key, value)
}

func (le *leaderElector) removeLabelCtx(ctx context.Context, key string) {
	if ctx != nil && ctx.Err() != nil {
		return
	}
	if clc, ok := le.client.(contextLabelClient); ok {
		clc.RemoveLabelWithContext(ctx, key)
		return
	}
	le.client.RemoveLabel(key)
}

func (le *leaderElector) buildCallbacks(runCtx context.Context) leaderelection.LeaderCallbacks {
	return le.buildCallbacksForIteration(runCtx, 0, nil)
}

func (le *leaderElector) removeRoleLabelAsync(seq uint64) {
	le.mu.Lock()
	labelCtx := le.labelCtx
	if le.closed || labelCtx == nil || labelCtx.Err() != nil {
		le.mu.Unlock()
		return
	}
	le.labelWg.Add(1)
	le.mu.Unlock()

	go func() {
		defer le.labelWg.Done()
		removeCtx, cancel := context.WithTimeout(labelCtx, 2*time.Second)
		defer cancel()
		if le.roleSeq.Load() == seq {
			le.removeLabelCtx(removeCtx, "role")
		}
	}()
}

func (le *leaderElector) releaseLease(lock resourcelock.Interface) {
	if lock == nil || le.myIdentity == nil {
		return
	}
	timeout := 2 * time.Second
	if le.leaderElectorConfig != nil && le.leaderElectorConfig.RetryPeriod > 0 && le.leaderElectorConfig.RetryPeriod < timeout {
		timeout = le.leaderElectorConfig.RetryPeriod
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	record, _, err := lock.Get(ctx)
	if err != nil || record == nil || record.HolderIdentity != le.myIdentity.String() {
		return
	}
	now := metav1.Now()
	released := resourcelock.LeaderElectionRecord{
		HolderIdentity:       "",
		LeaseDurationSeconds: 1,
		AcquireTime:          now,
		RenewTime:            now,
		LeaderTransitions:    record.LeaderTransitions,
	}
	if err := lock.Update(ctx, released); err != nil {
		logger.Log.Warn("failed to release leader lease on close", "error", err)
	}
}

func (le *leaderElector) buildCallbacksForIteration(
	runCtx context.Context,
	iter uint64,
	getLeader func() string,
) leaderelection.LeaderCallbacks {
	return leaderelection.LeaderCallbacks{
		OnStartedLeading: func(leaseCtx context.Context) {
			le.roleMu.Lock()
			if leaseCtx.Err() != nil || runCtx.Err() != nil {
				le.roleMu.Unlock()
				return
			}
			seq := le.roleSeq.Add(1)
			le.leading = true
			le.releaseLeaseOnClose = false
			logger.Log.Debug("granted to leader")
			le.handler.OnBecomeLeader()
			le.roleMu.Unlock()

			if leaseCtx.Err() == nil && runCtx.Err() == nil && le.roleSeq.Load() == seq {
				le.addLabelCtx(leaseCtx, "role", "leader")
			}
		},
		OnStoppedLeading: func() {
			le.roleMu.Lock()
			seq := le.roleSeq.Add(1)
			wasLeading := le.leading
			le.leading = false
			heldLease := wasLeading || (getLeader != nil && le.myIdentity != nil && getLeader() == le.myIdentity.String())
			if heldLease && runCtx.Err() != nil {
				le.releaseLeaseOnClose = true
			}
			logger.Log.Debug("revoked from leader")
			le.handler.OnResignLeader()
			le.roleMu.Unlock()

			if le.roleSeq.Load() == seq {
				le.removeRoleLabelAsync(seq)
			}
		},
		OnNewLeader: func(leaderIdentityStr string) {
			le.handleNewLeader(runCtx, iter, getLeader, leaderIdentityStr)
		},
	}
}

func (le *leaderElector) handleNewLeader(
	runCtx context.Context,
	iter uint64,
	getLeader func() string,
	leaderIdentityStr string,
) {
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

	// Trigger follower handoff immediately under roleMu BEFORE patching Pod
	// labels so slow/throttled Kubernetes API PATCH calls never delay follower
	// RPC registration past the leader's promotion grace period.
	le.roleMu.Lock()
	if runCtx.Err() != nil || le.leading || (getLeader != nil && (iter != le.curIter || getLeader() != leaderIdentityStr)) {
		le.roleMu.Unlock()
		return
	}
	seq := le.roleSeq.Add(1)
	logger.Log.Debug("granted to follower", "leader", leaderIdentity.Name)
	le.handler.OnBecomeFollower(leaderIdentity)
	le.roleMu.Unlock()

	le.addLabelCtx(runCtx, "role", "follower")

	// If this pod won leadership while the follower label PATCH was in flight,
	// restore the leader label so pod metadata stays consistent.
	le.roleMu.Lock()
	becameLeader := le.leading && le.roleSeq.Load() != seq
	le.roleMu.Unlock()

	if becameLeader && runCtx.Err() == nil {
		le.addLabelCtx(runCtx, "role", "leader")
	}
}

func (le *leaderElector) runElectionLoop(runCtx context.Context) {
	defer le.wg.Done()

	for runCtx.Err() == nil {
		lock := &resourcelock.LeaseLock{
			LeaseMeta: metav1.ObjectMeta{
				Name:      le.leaderElectorConfig.LeaseLockName,
				Namespace: le.leaderElectorConfig.LeaseLockNamespace,
			},
			Client: le.client.CoordinationV1(),
			LockConfig: resourcelock.ResourceLockConfig{
				Identity: le.myIdentity.String(),
			},
		}

		le.roleMu.Lock()
		le.curIter++
		iter := le.curIter
		le.activeLock = lock
		le.roleMu.Unlock()

		var electorPtr atomic.Pointer[leaderelection.LeaderElector]
		callbacks := le.buildCallbacksForIteration(runCtx, iter, func() string {
			if cur := electorPtr.Load(); cur != nil {
				return cur.GetLeader()
			}
			return ""
		})

		elector, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
			Lock:            lock,
			ReleaseOnCancel: false,
			LeaseDuration:   le.leaderElectorConfig.LeaseDuration,
			RenewDeadline:   le.leaderElectorConfig.RenewDeadline,
			RetryPeriod:     le.leaderElectorConfig.RetryPeriod,
			Callbacks:       callbacks,
		})
		if err != nil {
			logger.Log.Error("error while creating kubernetes leader elector", "error", err)
			return
		}
		electorPtr.Store(elector)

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
	if le.closed || le.cancel != nil {
		le.mu.Unlock()
		return
	}
	runCtx, cancel := context.WithCancel(ctx)
	le.cancel = cancel
	le.wg.Add(1)
	le.mu.Unlock()

	go le.runElectionLoop(runCtx)
}

func (le *leaderElector) Close() {
	le.mu.Lock()
	wasClosed := le.closed
	le.closed = true
	cancel := le.cancel
	le.cancel = nil
	labelCancel := le.labelCancel
	le.labelCancel = nil
	labelStop := le.labelStopCh
	labelDone := le.labelDoneCh
	le.labelStopCh = nil
	le.labelDoneCh = nil
	le.mu.Unlock()

	if !wasClosed {
		if err := le.bus.Unsubscribe(helpers.MembershipChangedBusEventName, le.membershipChangedListener); err != nil {
			logger.Log.Debug("leader elector unsubscribe skipped", "error", err)
		}
	}

	if cancel != nil {
		cancel()
	}
	if labelCancel != nil {
		labelCancel()
	}
	if labelStop != nil {
		close(labelStop)
		<-labelDone
	}
	le.wg.Wait()
	le.labelWg.Wait()

	le.roleMu.Lock()
	shouldRelease := le.releaseLeaseOnClose
	le.releaseLeaseOnClose = false
	lock := le.activeLock
	le.roleMu.Unlock()
	if shouldRelease && lock != nil {
		le.releaseLease(lock)
	}
}

func (le *leaderElector) runMemberLabelWorker(ctx context.Context, stopCh <-chan struct{}, doneCh chan<- struct{}) {
	defer close(doneCh)
	for {
		select {
		case <-stopCh:
			return
		case label := <-le.memberLabelCh:
			le.addLabelCtx(ctx, "member", label)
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

func validateLeaderElectorConfig(cfg *config.KubernetesLeaderElector) error {
	if cfg == nil {
		return errors.New("kubernetes leader elector config is nil")
	}
	if cfg.LeaseDuration <= 0 || cfg.RenewDeadline <= 0 || cfg.RetryPeriod <= 0 {
		return errors.New("leaseDuration, renewDeadline, and retryPeriod must be positive")
	}
	if cfg.LeaseDuration >= time.Duration(math.MaxInt32)*time.Second {
		return fmt.Errorf("leaseDuration (%s) exceeds int32 seconds limit", cfg.LeaseDuration)
	}
	if cfg.LeaseDuration <= cfg.RenewDeadline {
		return fmt.Errorf("leaseDuration (%s) must be greater than renewDeadline (%s)", cfg.LeaseDuration, cfg.RenewDeadline)
	}
	if float64(cfg.RenewDeadline) <= leaderelection.JitterFactor*float64(cfg.RetryPeriod) {
		return fmt.Errorf(
			"renewDeadline (%s) must be greater than retryPeriod*%.1f (%s)",
			cfg.RenewDeadline, leaderelection.JitterFactor, cfg.RetryPeriod,
		)
	}
	return nil
}

func NewLeaderElector(
	client Client,
	config *config.Dcp,
	myIdentity *models.Identity,
	handler leaderelector.Handler,
	bus EventBus.Bus,
) leaderelector.LeaderElector {
	leCfg := config.GetKubernetesLeaderElector()
	if err := validateLeaderElectorConfig(leCfg); err != nil {
		logger.Log.Error("invalid kubernetes leader elector config", "error", err)
		panic(err)
	}
	labelCtx, labelCancel := context.WithCancel(context.Background())
	labelStop := make(chan struct{})
	labelDone := make(chan struct{})
	le := &leaderElector{
		client:              client,
		myIdentity:          myIdentity,
		handler:             handler,
		leaderElectorConfig: leCfg,
		bus:                 bus,
		labelCtx:            labelCtx,
		labelCancel:         labelCancel,
		memberLabelCh:       make(chan string, 1),
		labelStopCh:         labelStop,
		labelDoneCh:         labelDone,
	}
	go le.runMemberLabelWorker(labelCtx, labelStop, labelDone)

	// Subscribe synchronously so rapid membership transitions enqueue into the
	// 1-slot conflating channel in strict publication order without blocking Publish
	// on Kubernetes API PATCH latency.
	err := bus.Subscribe(helpers.MembershipChangedBusEventName, le.membershipChangedListener)
	if err != nil {
		labelCancel()
		close(labelStop)
		<-labelDone
		logger.Log.Error("error while subscribe to membership changed event", "error", err)
		panic(err)
	}

	return le
}
