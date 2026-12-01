package couchbase

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/wrapper"
	"github.com/couchbase/gocbcore/v10"
)

const (
	rollbackMitigationObserveTimeout     = 5 * time.Second
	rollbackMitigationFailoverLogTimeout = 5 * time.Second
	rollbackMitigationMaxFailoverLogConc = 64
	rollbackMitigationMaxObserveConc     = 128
)

type RollbackMitigation interface {
	Start()
	Stop()
}

type vbUUIDAndSeqNo struct {
	mu     sync.RWMutex
	vbUUID gocbcore.VbUUID
	seqNo  gocbcore.SeqNo
	absent bool
}

func (v *vbUUIDAndSeqNo) SetAbsent() {
	v.mu.Lock()
	v.absent = true
	v.mu.Unlock()
}

func (v *vbUUIDAndSeqNo) IsAbsent() bool {
	v.mu.RLock()
	absent := v.absent
	v.mu.RUnlock()
	return absent
}

func (v *vbUUIDAndSeqNo) SetSeqNo(seqNo gocbcore.SeqNo) {
	v.mu.Lock()
	v.seqNo = seqNo
	v.mu.Unlock()
}

func (v *vbUUIDAndSeqNo) SetVbUUID(vbUUID gocbcore.VbUUID) {
	v.mu.Lock()
	v.vbUUID = vbUUID
	v.mu.Unlock()
}

func (v *vbUUIDAndSeqNo) updateIfOutdated(last *gocbcore.ObserveVbResult) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.absent {
		return false
	}
	if v.vbUUID != last.VbUUID || v.seqNo != last.PersistSeqNo {
		v.vbUUID = last.VbUUID
		v.seqNo = last.PersistSeqNo
		return true
	}
	return false
}

func (v *vbUUIDAndSeqNo) snapshot() (gocbcore.VbUUID, gocbcore.SeqNo, bool) {
	v.mu.RLock()
	vbUUID, seqNo, absent := v.vbUUID, v.seqNo, v.absent
	v.mu.RUnlock()
	return vbUUID, seqNo, absent
}

// IsOutdated verify if a known state is outdated comparing to lastly received from couchbase
func (v *vbUUIDAndSeqNo) IsOutdated(last *gocbcore.ObserveVbResult) bool {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if !v.absent {
		return v.vbUUID != last.VbUUID || v.seqNo != last.PersistSeqNo
	}
	return false
}

type rollbackMitigation struct {
	client                 Client
	configSnapshot         *gocbcore.ConfigSnapshot
	persistedSeqNos        atomic.Pointer[wrapper.ConcurrentSwissMap[uint16, []*vbUUIDAndSeqNo]]
	observeCount           *atomic.Uint32
	config                 *config.Dcp
	vbUUIDMap              atomic.Pointer[wrapper.ConcurrentSwissMap[uint16, gocbcore.VbUUID]]
	observeStopCh          chan struct{}
	observeDoneCh          chan struct{}
	configWatchStopCh      chan struct{}
	configWatchDoneCh      chan struct{}
	persistSeqNoDispatcher models.PersistSeqNoDispatcher
	observeVbFn            func(vbID uint16, replica int, vbUUID gocbcore.VbUUID, callback func(*gocbcore.ObserveVbResult, error))
	vbIds                  []uint16
	lifecycleMu            sync.Mutex
	activeGroupID          atomic.Int64
	closed                 atomic.Bool
}

func (r *rollbackMitigation) getRevEpochAndID(snapshot *gocbcore.ConfigSnapshot) (int64, int64) {
	if snapshot == nil {
		return 0, 0
	}

	rv := reflect.ValueOf(snapshot)
	if rv.Kind() != reflect.Ptr || rv.IsNil() {
		return 0, snapshot.RevID()
	}

	state := rv.Elem().FieldByName("state")
	if !state.IsValid() || state.Kind() != reflect.Ptr || state.IsNil() {
		return 0, snapshot.RevID()
	}

	routeCfg := state.Elem().FieldByName("routeCfg")
	if !routeCfg.IsValid() || routeCfg.Kind() != reflect.Struct {
		return 0, snapshot.RevID()
	}

	revEpochField := routeCfg.FieldByName("revEpoch")
	revIDField := routeCfg.FieldByName("revID")
	if !revEpochField.IsValid() || !revEpochField.CanInt() || !revIDField.IsValid() || !revIDField.CanInt() {
		return 0, snapshot.RevID()
	}

	return revEpochField.Int(), revIDField.Int()
}

func (r *rollbackMitigation) isObserving() bool {
	r.lifecycleMu.Lock()
	active := r.observeStopCh != nil
	r.lifecycleMu.Unlock()
	return active
}

func (r *rollbackMitigation) configWatch() {
	snapshot, err := r.client.GetAgentConfigSnapshot()
	if err != nil || snapshot == nil {
		snapshot, err = r.client.GetDcpAgentConfigSnapshot()
	}

	if err == nil && snapshot != nil && (r.configSnapshot == nil || !r.isObserving() || r.isConfigSnapshotNewerThan(snapshot)) {
		if r.reconfigureWithSnapshot(snapshot) {
			r.configSnapshot = snapshot
		}
	}
}

func isRevisionNewer(oldEpoch, oldRevID, newEpoch, newRevID int64) bool {
	if newEpoch < oldEpoch {
		return false
	} else if newEpoch == oldEpoch {
		if newRevID <= oldRevID {
			return false
		}
	}

	return true
}

func (r *rollbackMitigation) isConfigSnapshotNewerThan(newConfigSnapshot *gocbcore.ConfigSnapshot) bool {
	oldEpoch, oldRevID := r.getRevEpochAndID(r.configSnapshot)
	newEpoch, newRevID := r.getRevEpochAndID(newConfigSnapshot)

	return isRevisionNewer(oldEpoch, oldRevID, newEpoch, newRevID)
}

func (r *rollbackMitigation) observeVbIDContext(
	ctx context.Context,
	vbID uint16,
	replica int,
	vbUUID gocbcore.VbUUID,
	callback func(*gocbcore.ObserveVbResult, error),
) {
	agent := r.client.GetAgent()
	if agent == nil {
		callback(nil, errNilAgent)
		return
	}

	if ctx.Err() != nil {
		callback(nil, ctx.Err())
		return
	}

	deadline := time.Now().Add(rollbackMitigationObserveTimeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}

	var (
		mu         sync.Mutex
		stopCancel func() bool
		completed  bool
	)

	op, err := agent.ObserveVb(gocbcore.ObserveVbOptions{
		VbID:          vbID,
		ReplicaIdx:    replica,
		VbUUID:        vbUUID,
		Deadline:      deadline,
		RetryStrategy: gocbcore.NewBestEffortRetryStrategy(nil),
	}, func(res *gocbcore.ObserveVbResult, cbErr error) {
		mu.Lock()
		completed = true
		stop := stopCancel
		mu.Unlock()
		if stop != nil {
			stop()
		}
		callback(res, cbErr)
	})
	if err != nil {
		logger.Log.Error("observe vbID failed", "vbID", vbID, "replica", replica, "vbUUID", vbUUID, "error", err)
		callback(nil, err)
		return
	}

	mu.Lock()
	if !completed && op != nil {
		stopCancel = context.AfterFunc(ctx, op.Cancel)
	}
	mu.Unlock()
}

func (r *rollbackMitigation) getMinSeqNoAndVbUUID(vbID uint16) (gocbcore.SeqNo, gocbcore.VbUUID) {
	startIndex := -1
	persisted := r.persistedSeqNos.Load()
	if persisted == nil {
		return 0, 0
	}
	replicas, _ := persisted.Load(vbID)

	var vbUUID gocbcore.VbUUID
	var minSeqNo gocbcore.SeqNo

	for idx, replica := range replicas {
		u, seq, absent := replica.snapshot()
		if !absent {
			startIndex = idx
			vbUUID = u
			minSeqNo = seq
			break
		}
	}

	if startIndex == -1 {
		logger.Log.Error("all replicas absent")
		return 0, 0
	}

	for idx := startIndex + 1; idx < len(replicas); idx++ {
		replicaVbUUID, replicaSeqNo, absent := replicas[idx].snapshot()
		if absent {
			continue
		}

		if vbUUID != replicaVbUUID {
			logger.Log.Trace(
				"vbUUID mismatch",
				"vbUUID", vbUUID,
				"replicaVbUUID", replicaVbUUID,
				"index", idx,
				"replicas", len(replicas),
			)
			return 0, 0
		}

		if minSeqNo > replicaSeqNo {
			minSeqNo = replicaSeqNo
		}
	}

	return minSeqNo, vbUUID
}

func (r *rollbackMitigation) getMinSeqNo(vbID uint16) gocbcore.SeqNo { //nolint:unused
	minSeqNo, _ := r.getMinSeqNoAndVbUUID(vbID)
	return minSeqNo
}

func (r *rollbackMitigation) markAbsentInstances() error { //nolint:unused
	return r.markAbsentInstancesWithSnapshot(r.configSnapshot)
}

func (r *rollbackMitigation) markAbsentInstancesWithSnapshot(snapshot *gocbcore.ConfigSnapshot) error {
	var outerError error

	r.persistedSeqNos.Load().Range(func(vbID uint16, replicas []*vbUUIDAndSeqNo) bool {
		for idx, replica := range replicas {
			serverIndex, err := snapshot.VbucketToServer(vbID, uint32(idx))
			if err != nil {
				if errors.Is(err, gocbcore.ErrInvalidReplica) {
					logger.Log.Debug("invalid replica", "vbID", vbID, "replica", idx, "error", err)
					replica.SetAbsent()
				} else {
					outerError = err
					return false
				}
			} else if serverIndex < 0 {
				logger.Log.Debug("invalid server index", "vbID", vbID, "replica", idx, "serverIndex", serverIndex)
				replica.SetAbsent()
			}
		}

		return true
	})

	return outerError
}

func newStopContext(stopCh <-chan struct{}) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	if stopCh == nil {
		return ctx, cancel
	}
	select {
	case <-stopCh:
		cancel()
		return ctx, cancel
	default:
	}
	go func() {
		select {
		case <-stopCh:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

func (r *rollbackMitigation) runObserveSweep(ctx context.Context, groupID int, stopCh <-chan struct{}) {
	persisted := r.persistedSeqNos.Load()
	vbUUIDMap := r.vbUUIDMap.Load()
	if persisted == nil || vbUUIDMap == nil {
		return
	}

	sweepCtx, sweepCancel := context.WithTimeout(ctx, rollbackMitigationObserveTimeout)
	defer sweepCancel()

	wg := &sync.WaitGroup{}
	sem := make(chan struct{}, rollbackMitigationMaxObserveConc)

	persisted.Range(func(vbID uint16, replicas []*vbUUIDAndSeqNo) bool {
		vbUUID, loaded := vbUUIDMap.Load(vbID)
		if !loaded {
			return true
		}

		for idx, replica := range replicas {
			if replica.IsAbsent() {
				continue
			}

			if r.closed.Load() || int(r.activeGroupID.Load()) != groupID {
				logger.Log.Debug(
					"closed or groupID changed on startObserve",
					"closed", r.closed.Load(),
					"activeGroupID", r.activeGroupID.Load(),
					"groupID", groupID,
				)
				return false
			}

			select {
			case sem <- struct{}{}:
			case <-sweepCtx.Done():
				return false
			case <-stopCh:
				return false
			}

			wg.Add(1)
			r.observeWithContext(sweepCtx, vbID, idx, groupID, vbUUID, func() {
				<-sem
				wg.Done()
			})
		}

		return true
	})

	wg.Wait()
}

func (r *rollbackMitigation) startObserve(groupID int, stopCh <-chan struct{}, doneCh chan<- struct{}) {
	defer close(doneCh)

	ctx, cancel := newStopContext(stopCh)
	defer cancel()

	// Preserve any previously known vbUUIDs across topology reconfigurations so
	// ObserveVb can still observe and self-heal vBuckets even if a transient
	// GetFailOverLogs call fails during failover or rebalance.
	if r.vbUUIDMap.Load() == nil {
		vBuckets := r.client.GetNumVBuckets()
		r.vbUUIDMap.Store(wrapper.CreateConcurrentSwissMap[uint16, gocbcore.VbUUID](uint64(vBuckets)))
	}

	vbUUIDLoaded := r.loadVbUUIDsWithContext(ctx, false) == nil
	lastVbUUIDRetry := time.Now()
	select {
	case <-stopCh:
		logger.Log.Debug("observe close trigger received")
		return
	default:
	}

	r.runObserveSweep(ctx, groupID, stopCh)

	interval := r.config.RollbackMitigation.Interval
	if interval <= 0 {
		interval = time.Second
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if !vbUUIDLoaded && time.Since(lastVbUUIDRetry) >= rollbackMitigationFailoverLogTimeout {
				lastVbUUIDRetry = time.Now()
				if err := r.loadVbUUIDsWithContext(ctx, true); err == nil {
					vbUUIDLoaded = true
				}
			}

			r.runObserveSweep(ctx, groupID, stopCh)
		case <-stopCh:
			logger.Log.Debug("observe close trigger received")
			return
		}
	}
}

func (r *rollbackMitigation) loadVbUUID(vbID uint16) error {
	return r.loadVbUUIDWithContext(context.Background(), vbID)
}

func (r *rollbackMitigation) loadVbUUIDWithContext(ctx context.Context, vbID uint16) error {
	var (
		failOverLogs []gocbcore.FailoverEntry
		err          error
	)
	if ctxClient, ok := r.client.(FailoverLogContextClient); ok {
		callCtx, cancel := context.WithTimeout(ctx, rollbackMitigationFailoverLogTimeout)
		failOverLogs, err = ctxClient.GetFailOverLogsWithContext(callCtx, vbID)
		cancel()
	} else {
		failOverLogs, err = r.client.GetFailOverLogs(vbID)
	}
	if err != nil {
		return err
	}
	if len(failOverLogs) == 0 {
		return fmt.Errorf("empty failover logs for vbID %d", vbID)
	}

	if vbUUIDMap := r.vbUUIDMap.Load(); vbUUIDMap != nil {
		vbUUIDMap.Store(vbID, failOverLogs[0].VbUUID)
	}

	logger.Log.Trace(
		"observing vb",
		"vbID", vbID,
		"vbUUID", failOverLogs[0].VbUUID,
		"failovers", failOverLogs,
	)

	return nil
}

func (r *rollbackMitigation) loadVbUUIDMap(stopCh <-chan struct{}) error {
	ctx, cancel := newStopContext(stopCh)
	defer cancel()
	return r.loadVbUUIDsWithContext(ctx, false)
}

func (r *rollbackMitigation) loadVbUUIDsWithContext(ctx context.Context, onlyMissing bool) error {
	persisted := r.persistedSeqNos.Load()
	if persisted == nil {
		return nil
	}

	vbUUIDMap := r.vbUUIDMap.Load()
	if vbUUIDMap == nil {
		vBuckets := r.client.GetNumVBuckets()
		vbUUIDMap = wrapper.CreateConcurrentSwissMap[uint16, gocbcore.VbUUID](uint64(vBuckets))
		r.vbUUIDMap.Store(vbUUIDMap)
	}

	// Bound the entire failover-log load pass so a blackholed node cannot delay
	// healthy vBucket observation across sequential per-vBucket timeout batches.
	passCtx, passCancel := context.WithTimeout(ctx, rollbackMitigationFailoverLogTimeout)
	defer passCancel()

	var (
		wg      sync.WaitGroup
		errMu   sync.Mutex
		loadErr error
		sem     = make(chan struct{}, rollbackMitigationMaxFailoverLogConc)
	)

	persisted.Range(func(vbID uint16, _ []*vbUUIDAndSeqNo) bool {
		if onlyMissing && vbUUIDMap != nil {
			if _, ok := vbUUIDMap.Load(vbID); ok {
				return true
			}
		}

		select {
		case sem <- struct{}{}:
		case <-passCtx.Done():
			errMu.Lock()
			if loadErr == nil {
				loadErr = passCtx.Err()
			}
			errMu.Unlock()
			return false
		}

		wg.Add(1)
		go func(vb uint16) {
			defer wg.Done()
			defer func() { <-sem }()

			if passCtx.Err() != nil {
				errMu.Lock()
				if loadErr == nil {
					loadErr = passCtx.Err()
				}
				errMu.Unlock()
				return
			}
			if err := r.loadVbUUIDWithContext(passCtx, vb); err != nil {
				errMu.Lock()
				if loadErr == nil {
					loadErr = err
				}
				errMu.Unlock()
			}
		}(vbID)

		return true
	})

	wg.Wait()
	if loadErr != nil && !errors.Is(loadErr, context.Canceled) {
		logger.Log.Error("error while load vbuuid map", "error", loadErr)
	}
	return loadErr
}

func (r *rollbackMitigation) stopObserve() {
	r.lifecycleMu.Lock()
	stopCh := r.observeStopCh
	doneCh := r.observeDoneCh
	r.observeStopCh = nil
	r.observeDoneCh = nil
	r.lifecycleMu.Unlock()

	if stopCh != nil {
		logger.Log.Debug("observe close triggered")
		close(stopCh)
		<-doneCh
		logger.Log.Debug("observe close done")
	}
}

func (r *rollbackMitigation) reconfigureWithSnapshot(snapshot *gocbcore.ConfigSnapshot) bool {
	logger.Log.Debug("reconfigure triggerred")

	r.stopObserve()

	groupID := int(r.activeGroupID.Add(1))
	logger.Log.Info("new cluster config received", "groupID", groupID)

	if err := r.resetWithSnapshot(snapshot); err != nil {
		logger.Log.Error("error while reset rollback mitigation", "error", err)
		return false
	}
	if err := r.markAbsentInstancesWithSnapshot(snapshot); err != nil {
		logger.Log.Error("error while mark absent instances", "error", err)
		return false
	}

	r.lifecycleMu.Lock()
	if r.closed.Load() {
		r.lifecycleMu.Unlock()
		return false
	}
	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	r.observeStopCh = stopCh
	r.observeDoneCh = doneCh
	r.lifecycleMu.Unlock()

	go r.startObserve(groupID, stopCh, doneCh)
	return true
}

func (r *rollbackMitigation) observe(vbID uint16, replica int, groupID int, vbUUID gocbcore.VbUUID, wg *sync.WaitGroup) {
	r.observeWithContext(context.Background(), vbID, replica, groupID, vbUUID, wg.Done)
}

func (r *rollbackMitigation) handleObserveResult(
	vbID uint16,
	replica int,
	vbUUID gocbcore.VbUUID,
	result *gocbcore.ObserveVbResult,
) {
	persisted := r.persistedSeqNos.Load()
	if persisted == nil {
		return
	}
	replicas, ok := persisted.Load(vbID)
	if !ok {
		logger.Log.Error("replicas not found", "vbID", vbID)
		return
	}

	if len(replicas) <= replica {
		logger.Log.Error("replica not found", "replica", replica)
		return
	}

	// Atomically update (vbUUID, seqNo) under one lock so getMinSeqNo never observes torn state.
	// Always re-dispatch a valid (minVbUUID, minSeqNo) even when the cached replica value did
	// not change, so an observer that reset persistSeqNo on stream reopen heals on the next tick.
	updated := replicas[replica].updateIfOutdated(result)
	minSeqNo, minVbUUID := r.getMinSeqNoAndVbUUID(vbID)
	if updated || minVbUUID != 0 {
		r.persistSeqNoDispatcher(&models.PersistSeqNo{
			VbID:   vbID,
			VbUUID: minVbUUID,
			SeqNo:  minSeqNo,
		})
	}

	// Only update vbUUIDMap from the active vBucket (replica 0) to avoid lagging-replica ping-pong.
	if replica == 0 && vbUUID != result.VbUUID {
		if vbUUIDMap := r.vbUUIDMap.Load(); vbUUIDMap != nil {
			vbUUIDMap.Store(vbID, result.VbUUID)
		}
	}
}

func (r *rollbackMitigation) observeWithContext(
	ctx context.Context,
	vbID uint16,
	replica int,
	groupID int,
	vbUUID gocbcore.VbUUID,
	onDone func(),
) {
	cb := func(result *gocbcore.ObserveVbResult, err error) {
		defer onDone()

		if r.closed.Load() || int(r.activeGroupID.Load()) != groupID {
			logger.Log.Debug(
				"closed or groupID changed on observe",
				"closed", r.closed.Load(),
				"activeGroupID", r.activeGroupID.Load(),
				"groupID", groupID,
			)
			return
		}

		if err != nil {
			if errors.Is(err, gocbcore.ErrUnambiguousTimeout) ||
				errors.Is(err, gocbcore.ErrRequestCanceled) ||
				errors.Is(err, context.Canceled) {
				logger.Log.Debug("timeout or canceled while observe", "error", err)
				return
			}

			logger.Log.Warn("error while observe", "vbID", vbID, "replica", replica, "error", err)
			return
		}

		if result == nil {
			return
		}

		r.handleObserveResult(vbID, replica, vbUUID, result)
	}

	if r.observeVbFn != nil {
		r.observeVbFn(vbID, replica, vbUUID, cb)
		return
	}
	r.observeVbIDContext(ctx, vbID, replica, vbUUID, cb)
}

func (r *rollbackMitigation) reset() error { //nolint:unused
	return r.resetWithSnapshot(r.configSnapshot)
}

func (r *rollbackMitigation) resetWithSnapshot(snapshot *gocbcore.ConfigSnapshot) error {
	vBuckets := r.client.GetNumVBuckets()
	replicas, err := snapshot.NumReplicas()
	if err != nil {
		return err
	}

	persisted := wrapper.CreateConcurrentSwissMap[uint16, []*vbUUIDAndSeqNo](uint64(vBuckets))

	var observeCount int
	for _, vbID := range r.vbIds {
		arrLen := replicas + 1
		replicaArr := make([]*vbUUIDAndSeqNo, arrLen)
		for j := 0; j <= replicas; j++ {
			replicaArr[j] = &vbUUIDAndSeqNo{}
		}

		observeCount += arrLen
		persisted.Store(vbID, replicaArr)
	}

	r.persistedSeqNos.Store(persisted)
	r.observeCount.Swap(uint32(observeCount))
	return nil
}

func (r *rollbackMitigation) waitFirstConfig() error {
	agent := r.client.GetAgent()
	if agent == nil {
		return errNilAgent
	}

	opm := NewAsyncOp(context.Background())

	type snapOutcome struct {
		snapshot *gocbcore.ConfigSnapshot
		err      error
	}
	ch := make(chan snapOutcome, 1)

	op, err := agent.WaitForConfigSnapshot(
		time.Now().Add(r.config.ConnectionTimeout),
		gocbcore.WaitForConfigSnapshotOptions{},
		func(result *gocbcore.WaitForConfigSnapshotResult, err error) {
			var snap *gocbcore.ConfigSnapshot
			if result != nil {
				snap = result.Snapshot
			}
			ch <- snapOutcome{snapshot: snap, err: err}
			opm.Resolve()
		},
	)

	err = opm.Wait(op, err)
	if err != nil {
		return err
	}

	outcome := <-ch
	if outcome.err != nil {
		return outcome.err
	}
	r.configSnapshot = outcome.snapshot
	return nil
}

func (r *rollbackMitigation) Start() {
	logger.Log.Info("rollback mitigation will start", "interval", r.config.RollbackMitigation.Interval)

	err := r.waitFirstConfig()
	if err != nil {
		logger.Log.Error("error while get first config", "error", err)
		panic(err)
	}

	if !r.reconfigureWithSnapshot(r.configSnapshot) {
		r.configSnapshot = nil
	}

	r.lifecycleMu.Lock()
	if r.closed.Load() {
		r.lifecycleMu.Unlock()
		return
	}
	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	r.configWatchStopCh = stopCh
	r.configWatchDoneCh = doneCh
	r.lifecycleMu.Unlock()

	watchInterval := r.config.RollbackMitigation.ConfigWatchInterval
	if watchInterval <= 0 {
		watchInterval = 10 * time.Second
	}

	go func() {
		defer close(doneCh)
		ticker := time.NewTicker(watchInterval)
		defer ticker.Stop()

		for {
			select {
			case <-stopCh:
				return
			case <-ticker.C:
				r.configWatch()
			}
		}
	}()
}

func (r *rollbackMitigation) Stop() {
	r.closed.Store(true)

	r.lifecycleMu.Lock()
	cwStop := r.configWatchStopCh
	cwDone := r.configWatchDoneCh
	r.configWatchStopCh = nil
	r.configWatchDoneCh = nil
	r.lifecycleMu.Unlock()

	if cwStop != nil {
		close(cwStop)
		<-cwDone
	}

	r.stopObserve()

	logger.Log.Info("rollback mitigation stopped")
}

func NewRollbackMitigation(client Client,
	config *config.Dcp,
	vbIds []uint16,
	persistSeqNoDispatcher models.PersistSeqNoDispatcher,
) RollbackMitigation {
	return &rollbackMitigation{
		client:                 client,
		config:                 config,
		vbIds:                  vbIds,
		observeCount:           &atomic.Uint32{},
		persistSeqNoDispatcher: persistSeqNoDispatcher,
	}
}
