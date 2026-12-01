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

var (
	defaultBestEffortRetryStrategy = gocbcore.NewBestEffortRetryStrategy(nil)
	observeOpPool                  sync.Pool
)

type PersistSeqNoValueDispatcher func(vbID uint16, vbUUID gocbcore.VbUUID, seqNo gocbcore.SeqNo)

type PersistSeqNoValueDispatcherSetter interface {
	SetPersistSeqNoValueDispatcher(fn PersistSeqNoValueDispatcher)
}

type observeOp struct {
	r               *rollbackMitigation
	wg              *sync.WaitGroup
	sem             chan struct{}
	onDone          func()
	op              gocbcore.PendingOp
	stopCxl         func() bool
	agentCB         func(*gocbcore.ObserveVbResult, error)
	resultCB        func(*gocbcore.ObserveVbResult, error)
	cancelFn        func()
	vbUUID          gocbcore.VbUUID
	replica         int
	groupID         int
	mu              sync.Mutex
	vbID            uint16
	done            bool
	finished        bool
	waitingRegister bool
	poolable        bool
}

func acquireObserveOp() *observeOp {
	st, _ := observeOpPool.Get().(*observeOp)
	if st == nil {
		st = &observeOp{}
		st.agentCB = st.onAgentResult
		st.resultCB = st.onObserveResult
		st.cancelFn = st.cancelOp
	}
	return st
}

func (st *observeOp) cancelOp() {
	st.mu.Lock()
	op := st.op
	st.mu.Unlock()
	if op != nil {
		op.Cancel()
	}
}

func (st *observeOp) recycle() {
	st.r = nil
	st.wg = nil
	st.sem = nil
	st.onDone = nil
	st.op = nil
	st.stopCxl = nil
	st.done = false
	st.finished = false
	st.waitingRegister = false
	st.poolable = false
	observeOpPool.Put(st)
}

func (st *observeOp) onAgentResult(res *gocbcore.ObserveVbResult, cbErr error) {
	st.mu.Lock()
	st.done = true
	stop := st.stopCxl
	st.stopCxl = nil
	st.mu.Unlock()
	if stop != nil && !stop() {
		// Context cancellation callback already started; do not recycle st.
		st.mu.Lock()
		st.poolable = false
		st.mu.Unlock()
	}
	st.onObserveResult(res, cbErr)
}

func (st *observeOp) finish() {
	sem := st.sem
	wg := st.wg
	onDone := st.onDone

	st.mu.Lock()
	st.finished = true
	recycleNow := !st.waitingRegister && st.poolable
	st.mu.Unlock()

	if recycleNow {
		st.recycle()
	}

	if sem != nil {
		<-sem
	}
	if wg != nil {
		wg.Done()
	}
	if onDone != nil {
		onDone()
	}
}

func (st *observeOp) onObserveResult(result *gocbcore.ObserveVbResult, err error) {
	r := st.r
	vbID := st.vbID
	replica := st.replica
	groupID := st.groupID
	vbUUID := st.vbUUID

	defer st.finish()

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
	client                      Client
	configSnapshot              *gocbcore.ConfigSnapshot
	persistedSeqNos             atomic.Pointer[wrapper.ConcurrentSwissMap[uint16, []*vbUUIDAndSeqNo]]
	observeCount                *atomic.Uint32
	config                      *config.Dcp
	vbUUIDMap                   atomic.Pointer[wrapper.ConcurrentSwissMap[uint16, gocbcore.VbUUID]]
	observeStopCh               chan struct{}
	observeDoneCh               chan struct{}
	configWatchStopCh           chan struct{}
	configWatchDoneCh           chan struct{}
	observeSem                  chan struct{}
	persistSeqNoDispatcher      models.PersistSeqNoDispatcher
	persistSeqNoValueDispatcher PersistSeqNoValueDispatcher
	observeVbFn                 func(vbID uint16, replica int, vbUUID gocbcore.VbUUID, callback func(*gocbcore.ObserveVbResult, error))
	vbIds                       []uint16
	lifecycleMu                 sync.Mutex
	activeGroupID               atomic.Int64
	closed                      atomic.Bool
}

func (r *rollbackMitigation) SetPersistSeqNoValueDispatcher(fn PersistSeqNoValueDispatcher) {
	r.persistSeqNoValueDispatcher = fn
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

func (r *rollbackMitigation) startObserveOp(ctx context.Context, st *observeOp) {
	if r.observeVbFn != nil {
		r.observeVbFn(st.vbID, st.replica, st.vbUUID, st.resultCB)
		return
	}

	agent := r.client.GetAgent()
	if agent == nil {
		st.onObserveResult(nil, errNilAgent)
		return
	}

	if ctx.Err() != nil {
		st.onObserveResult(nil, ctx.Err())
		return
	}

	deadline := time.Now().Add(rollbackMitigationObserveTimeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}

	st.waitingRegister = true
	op, err := agent.ObserveVb(gocbcore.ObserveVbOptions{
		VbID:          st.vbID,
		ReplicaIdx:    st.replica,
		VbUUID:        st.vbUUID,
		Deadline:      deadline,
		RetryStrategy: defaultBestEffortRetryStrategy,
	}, st.agentCB)
	if err != nil {
		st.waitingRegister = false
		logger.Log.Error("observe vbID failed", "vbID", st.vbID, "replica", st.replica, "vbUUID", st.vbUUID, "error", err)
		st.onObserveResult(nil, err)
		return
	}

	st.mu.Lock()
	st.waitingRegister = false
	if !st.done && op != nil {
		st.op = op
		st.stopCxl = context.AfterFunc(ctx, st.cancelFn)
	}
	recycleNow := st.finished && st.poolable
	st.mu.Unlock()
	if recycleNow {
		st.recycle()
	}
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

func (r *rollbackMitigation) getMinSeqNo(vbID uint16) gocbcore.SeqNo {
	minSeqNo, _ := r.getMinSeqNoAndVbUUID(vbID)
	return minSeqNo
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

func (r *rollbackMitigation) observeVBReplicas(
	sweepCtx context.Context,
	stopCh <-chan struct{},
	sem chan struct{},
	wg *sync.WaitGroup,
	groupID int,
	vbID uint16,
	vbUUID gocbcore.VbUUID,
	replicas []*vbUUIDAndSeqNo,
) bool {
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
		st := acquireObserveOp()
		st.r = r
		st.wg = wg
		st.sem = sem
		st.onDone = nil
		st.vbID = vbID
		st.replica = idx
		st.groupID = groupID
		st.vbUUID = vbUUID
		st.op = nil
		st.stopCxl = nil
		st.done = false
		st.finished = false
		st.waitingRegister = false
		st.poolable = true
		r.startObserveOp(sweepCtx, st)
	}
	return true
}

func (r *rollbackMitigation) runObserveSweep(ctx context.Context, groupID int, stopCh <-chan struct{}) {
	persisted := r.persistedSeqNos.Load()
	vbUUIDMap := r.vbUUIDMap.Load()
	if persisted == nil || vbUUIDMap == nil {
		return
	}

	sweepCtx, sweepCancel := context.WithTimeout(ctx, rollbackMitigationObserveTimeout)
	defer sweepCancel()

	var wg sync.WaitGroup
	sem := r.observeSem
	if sem == nil {
		sem = make(chan struct{}, rollbackMitigationMaxObserveConc)
	}

	if len(r.vbIds) > 0 {
		for _, vbID := range r.vbIds {
			replicas, ok := persisted.Load(vbID)
			if !ok {
				continue
			}
			vbUUID, loaded := vbUUIDMap.Load(vbID)
			if !loaded {
				continue
			}
			if !r.observeVBReplicas(sweepCtx, stopCh, sem, &wg, groupID, vbID, vbUUID, replicas) {
				break
			}
		}
	} else {
		persisted.Range(func(vbID uint16, replicas []*vbUUIDAndSeqNo) bool {
			vbUUID, loaded := vbUUIDMap.Load(vbID)
			if !loaded {
				return true
			}
			return r.observeVBReplicas(sweepCtx, stopCh, sem, &wg, groupID, vbID, vbUUID, replicas)
		})
	}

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
		if r.persistSeqNoValueDispatcher != nil {
			r.persistSeqNoValueDispatcher(vbID, minVbUUID, minSeqNo)
		} else if r.persistSeqNoDispatcher != nil {
			r.persistSeqNoDispatcher(&models.PersistSeqNo{
				VbID:   vbID,
				VbUUID: minVbUUID,
				SeqNo:  minSeqNo,
			})
		}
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
	st := acquireObserveOp()
	st.r = r
	st.wg = nil
	st.sem = nil
	st.onDone = onDone
	st.vbID = vbID
	st.replica = replica
	st.groupID = groupID
	st.vbUUID = vbUUID
	st.op = nil
	st.stopCxl = nil
	st.done = false
	st.finished = false
	st.waitingRegister = false
	st.poolable = true
	r.startObserveOp(ctx, st)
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
		observeSem:             make(chan struct{}, rollbackMitigationMaxObserveConc),
		persistSeqNoDispatcher: persistSeqNoDispatcher,
	}
}
