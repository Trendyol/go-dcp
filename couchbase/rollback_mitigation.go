package couchbase

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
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
		if errors.Is(err, gocbcore.ErrUnambiguousTimeout) {
			logger.Log.Debug("timeout while observe, triggering config watch", "vbID", vbID, "replica", replica, "error", err)
			// An absent replica after hard failover routes to gocbcore's deadPipe and times out
			// rather than returning ErrInvalidReplica; trigger an immediate config refresh.
			r.triggerConfigWatch()
			return
		}
		if errors.Is(err, gocbcore.ErrRequestCanceled) ||
			errors.Is(err, context.Canceled) {
			logger.Log.Debug("canceled while observe", "error", err)
			return
		}
		if isTopologyObserveErr(err) {
			logger.Log.Debug("observe skipped due to topology change", "vbID", vbID, "replica", replica, "error", err)
			r.triggerConfigWatch()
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

type vbTopology struct {
	chains      map[uint16][]string
	numReplicas int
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
	lifecycleStopCh             chan struct{}
	lifecycleStopOnce           sync.Once
	startOnce                   sync.Once
	configWatchStopCh           chan struct{}
	configWatchDoneCh           chan struct{}
	configWatchNotifyCh         chan struct{}
	observeSem                  chan struct{}
	serverBusyMu                sync.Mutex
	serverBusy                  map[string]bool
	persistSeqNoDispatcher      models.PersistSeqNoDispatcher
	persistSeqNoValueDispatcher PersistSeqNoValueDispatcher
	observeVbFn                 func(vbID uint16, replica int, vbUUID gocbcore.VbUUID, callback func(*gocbcore.ObserveVbResult, error))
	extractTopoFn               func(snapshot *gocbcore.ConfigSnapshot, vbIDs []uint16) (*vbTopology, bool, error)
	topologyChains              map[uint16][]string
	topologyChainsAtomic        atomic.Pointer[map[uint16][]string]
	vbIds                       []uint16
	topologyReplicas            int
	lifecycleMu                 sync.Mutex
	activeGroupID               atomic.Int64
	sweepCursor                 atomic.Uint64
	failoverLogCursor           atomic.Uint64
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
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return 0, snapshot.RevID()
	}

	state := rv.Elem().FieldByName("state")
	if !state.IsValid() || state.Kind() != reflect.Pointer {
		return 0, snapshot.RevID()
	}
	if state.IsNil() {
		return 0, 0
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
	if (err != nil || snapshot == nil) && r.configSnapshot == nil {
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
	if r.configSnapshot != nil && newConfigSnapshot != nil {
		oldUUID := r.configSnapshot.BucketUUID()
		newUUID := newConfigSnapshot.BucketUUID()
		if oldUUID != "" && newUUID != "" && oldUUID != newUUID {
			return true
		}
	}
	oldEpoch, oldRevID := r.getRevEpochAndID(r.configSnapshot)
	newEpoch, newRevID := r.getRevEpochAndID(newConfigSnapshot)

	return isRevisionNewer(oldEpoch, oldRevID, newEpoch, newRevID)
}

func isTopologyObserveErr(err error) bool {
	return errors.Is(err, gocbcore.ErrInvalidReplica) || errors.Is(err, gocbcore.ErrInvalidServer)
}

func (r *rollbackMitigation) triggerConfigWatch() {
	if r.configWatchNotifyCh == nil {
		return
	}
	select {
	case r.configWatchNotifyCh <- struct{}{}:
	default:
	}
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
		if isTopologyObserveErr(err) {
			logger.Log.Debug("observe vbID rejected by updated cluster topology", "vbID", st.vbID, "replica", st.replica, "error", err)
			r.triggerConfigWatch()
		} else {
			logger.Log.Error("observe vbID failed", "vbID", st.vbID, "replica", st.replica, "vbUUID", st.vbUUID, "error", err)
		}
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

type observeTask struct {
	vbUUID  gocbcore.VbUUID
	replica int
	vbID    uint16
}

func (r *rollbackMitigation) serverKeyFor(chains map[uint16][]string, vbID uint16, replicaIdx int) string {
	if chains != nil {
		if chain := chains[vbID]; replicaIdx >= 0 && replicaIdx < len(chain) && chain[replicaIdx] != "" {
			return chain[replicaIdx]
		}
	}
	return fmt.Sprintf("replica:%d", replicaIdx)
}

func (r *rollbackMitigation) dispatchObserveTask(
	sweepCtx context.Context,
	stopCh <-chan struct{},
	sem chan struct{},
	wg *sync.WaitGroup,
	groupID int,
	task observeTask,
) bool {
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
	st.vbID = task.vbID
	st.replica = task.replica
	st.groupID = groupID
	st.vbUUID = task.vbUUID
	st.op = nil
	st.stopCxl = nil
	st.done = false
	st.finished = false
	st.waitingRegister = false
	st.poolable = true
	r.startObserveOp(sweepCtx, st)
	return true
}

func (r *rollbackMitigation) runObserveSweep(ctx context.Context, groupID int, stopCh <-chan struct{}) {
	persisted := r.persistedSeqNos.Load()
	vbUUIDMap := r.vbUUIDMap.Load()
	if persisted == nil || vbUUIDMap == nil {
		return
	}

	var chains map[uint16][]string
	if cp := r.topologyChainsAtomic.Load(); cp != nil {
		chains = *cp
	}

	byServer := make(map[string][]observeTask)
	collectVB := func(vbID uint16, replicas []*vbUUIDAndSeqNo) {
		vbUUID, loaded := vbUUIDMap.Load(vbID)
		if !loaded {
			return
		}
		for idx, replica := range replicas {
			if replica.IsAbsent() {
				continue
			}
			key := r.serverKeyFor(chains, vbID, idx)
			byServer[key] = append(byServer[key], observeTask{
				vbID:    vbID,
				replica: idx,
				vbUUID:  vbUUID,
			})
		}
	}

	if len(r.vbIds) > 0 {
		for _, vbID := range r.vbIds {
			replicas, ok := persisted.Load(vbID)
			if !ok {
				continue
			}
			collectVB(vbID, replicas)
		}
	} else {
		persisted.Range(func(vbID uint16, replicas []*vbUUIDAndSeqNo) bool {
			collectVB(vbID, replicas)
			return true
		})
	}

	if len(byServer) == 0 {
		return
	}

	sweepCtx, sweepCancel := context.WithTimeout(ctx, rollbackMitigationObserveTimeout+250*time.Millisecond)
	defer sweepCancel()

	maxTotalConc := rollbackMitigationMaxObserveConc
	if r.observeSem != nil && cap(r.observeSem) > 0 {
		maxTotalConc = cap(r.observeSem)
	}
	perServerConc := max(maxTotalConc/len(byServer), 1)
	if len(byServer) > 1 && perServerConc > 32 {
		perServerConc = 32
	}

	cursor := r.sweepCursor.Add(1) - 1
	var serverWG sync.WaitGroup
	for _, tasks := range byServer {
		serverWG.Add(1)
		go func(serverTasks []observeTask) {
			defer serverWG.Done()
			var wg sync.WaitGroup
			sem := make(chan struct{}, perServerConc)
			n := len(serverTasks)
			start := int(cursor % uint64(n))
			for i := range n {
				task := serverTasks[(start+i)%n]
				if !r.dispatchObserveTask(sweepCtx, stopCh, sem, &wg, groupID, task) {
					break
				}
			}
			wg.Wait()
		}(tasks)
	}
	serverWG.Wait()
	if errors.Is(sweepCtx.Err(), context.DeadlineExceeded) && !r.closed.Load() {
		r.triggerConfigWatch()
	}
}

func (r *rollbackMitigation) startObserve(groupID int, stopCh <-chan struct{}, doneCh chan<- struct{}) {
	r.startObserveWithRefresh(groupID, stopCh, doneCh, r.vbIds)
}

func (r *rollbackMitigation) launchObserveSweepAsync(
	ctx context.Context,
	groupID int,
	stopCh <-chan struct{},
	inFlightWG *sync.WaitGroup,
) {
	persisted := r.persistedSeqNos.Load()
	vbUUIDMap := r.vbUUIDMap.Load()
	if persisted == nil || vbUUIDMap == nil {
		return
	}
	var chains map[uint16][]string
	if ptr := r.topologyChainsAtomic.Load(); ptr != nil {
		chains = *ptr
	}
	byServer := r.groupObserveTasksByServer(persisted, vbUUIDMap, chains)
	if len(byServer) == 0 {
		return
	}

	perServerConc := r.perServerObserveConc(len(byServer))
	cursor := r.sweepCursor.Add(1) - 1
	for serverKey, tasks := range byServer {
		if !r.tryMarkServerBusy(serverKey) {
			continue
		}
		inFlightWG.Add(1)
		go func(key string, serverTasks []observeTask) {
			defer inFlightWG.Done()
			defer r.unmarkServerBusy(key)
			sweepCtx, sweepCancel := context.WithTimeout(ctx, rollbackMitigationObserveTimeout+250*time.Millisecond)
			defer sweepCancel()
			r.runServerObserveTasks(sweepCtx, stopCh, groupID, perServerConc, cursor, serverTasks)
			if errors.Is(sweepCtx.Err(), context.DeadlineExceeded) && !r.closed.Load() {
				r.triggerConfigWatch()
			}
		}(serverKey, tasks)
	}
}

func (r *rollbackMitigation) tryMarkServerBusy(key string) bool {
	r.serverBusyMu.Lock()
	if r.serverBusy == nil {
		r.serverBusy = make(map[string]bool)
	}
	if r.serverBusy[key] {
		r.serverBusyMu.Unlock()
		return false
	}
	r.serverBusy[key] = true
	r.serverBusyMu.Unlock()
	return true
}

func (r *rollbackMitigation) unmarkServerBusy(key string) {
	r.serverBusyMu.Lock()
	delete(r.serverBusy, key)
	r.serverBusyMu.Unlock()
}

func (r *rollbackMitigation) perServerObserveConc(numServers int) int {
	maxTotalConc := rollbackMitigationMaxObserveConc
	if r.observeSem != nil && cap(r.observeSem) > 0 {
		maxTotalConc = cap(r.observeSem)
	}
	perServerConc := max(maxTotalConc/numServers, 1)
	if numServers > 1 && perServerConc > 32 {
		perServerConc = 32
	}
	return perServerConc
}

func (r *rollbackMitigation) groupObserveTasksByServer(
	persisted *wrapper.ConcurrentSwissMap[uint16, []*vbUUIDAndSeqNo],
	vbUUIDMap *wrapper.ConcurrentSwissMap[uint16, gocbcore.VbUUID],
	chains map[uint16][]string,
) map[string][]observeTask {
	byServer := make(map[string][]observeTask)
	collectVB := func(vbID uint16, replicas []*vbUUIDAndSeqNo) {
		vbUUID, loaded := vbUUIDMap.Load(vbID)
		if !loaded {
			return
		}
		for idx, replica := range replicas {
			if replica.IsAbsent() {
				continue
			}
			key := r.serverKeyFor(chains, vbID, idx)
			byServer[key] = append(byServer[key], observeTask{
				vbID:    vbID,
				replica: idx,
				vbUUID:  vbUUID,
			})
		}
	}
	if len(r.vbIds) > 0 {
		for _, vbID := range r.vbIds {
			if replicas, ok := persisted.Load(vbID); ok {
				collectVB(vbID, replicas)
			}
		}
	} else {
		persisted.Range(func(vbID uint16, replicas []*vbUUIDAndSeqNo) bool {
			collectVB(vbID, replicas)
			return true
		})
	}
	return byServer
}

func (r *rollbackMitigation) runServerObserveTasks(
	sweepCtx context.Context,
	stopCh <-chan struct{},
	groupID int,
	perServerConc int,
	cursor uint64,
	serverTasks []observeTask,
) {
	var wg sync.WaitGroup
	sem := make(chan struct{}, perServerConc)
	n := len(serverTasks)
	start := int(cursor % uint64(n))
	for i := range n {
		task := serverTasks[(start+i)%n]
		if !r.dispatchObserveTask(sweepCtx, stopCh, sem, &wg, groupID, task) {
			break
		}
	}
	wg.Wait()
}

func (r *rollbackMitigation) startObserveWithRefresh(
	groupID int,
	stopCh <-chan struct{},
	doneCh chan<- struct{},
	refreshVBs []uint16,
) {
	var inFlightWG sync.WaitGroup
	defer func() {
		inFlightWG.Wait()
		close(doneCh)
	}()

	ctx, cancel := newStopContext(stopCh)
	defer cancel()

	// Preserve any previously known vbUUIDs across topology reconfigurations so
	// ObserveVb can still observe and self-heal vBuckets even if a transient
	// GetFailOverLogs call fails during failover or rebalance.
	if r.vbUUIDMap.Load() == nil {
		r.vbUUIDMap.Store(wrapper.CreateConcurrentSwissMap[uint16, gocbcore.VbUUID](uint64(len(r.vbIds))))
	}

	vbUUIDLoaded := r.loadVbUUIDsFor(ctx, refreshVBs, false) == nil
	lastVbUUIDRetry := time.Now()
	select {
	case <-stopCh:
		logger.Log.Debug("observe close trigger received")
		return
	default:
	}

	// Dispatch per-server sweeps asynchronously so one blackholed KV node does
	// not stall healthy KV nodes behind a full observe timeout.
	r.launchObserveSweepAsync(ctx, groupID, stopCh, &inFlightWG)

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
				if err := r.loadVbUUIDsFor(ctx, refreshVBs, false); err == nil {
					vbUUIDLoaded = true
				}
			}

			r.launchObserveSweepAsync(ctx, groupID, stopCh, &inFlightWG)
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
	if onlyMissing {
		return r.loadVbUUIDsFor(ctx, nil, true)
	}
	return r.loadVbUUIDsFor(ctx, r.vbIds, false)
}

func (r *rollbackMitigation) collectTargetFailoverLogVBs(
	persisted *wrapper.ConcurrentSwissMap[uint16, []*vbUUIDAndSeqNo],
	vbUUIDMap *wrapper.ConcurrentSwissMap[uint16, gocbcore.VbUUID],
	refreshVBs []uint16,
	onlyMissing bool,
) []uint16 {
	var refreshSet map[uint16]struct{}
	if !onlyMissing && len(refreshVBs) > 0 {
		refreshSet = make(map[uint16]struct{}, len(refreshVBs))
		for _, vb := range refreshVBs {
			refreshSet[vb] = struct{}{}
		}
	}

	var targets []uint16
	persisted.Range(func(vbID uint16, _ []*vbUUIDAndSeqNo) bool {
		_, cached := vbUUIDMap.Load(vbID)
		if onlyMissing {
			if !cached {
				targets = append(targets, vbID)
			}
			return true
		}
		if !cached {
			targets = append(targets, vbID)
			return true
		}
		if _, forceRefresh := refreshSet[vbID]; forceRefresh {
			targets = append(targets, vbID)
		}
		return true
	})
	return targets
}

func (r *rollbackMitigation) loadVbUUIDsFor(ctx context.Context, refreshVBs []uint16, onlyMissing bool) error {
	persisted := r.persistedSeqNos.Load()
	if persisted == nil {
		return nil
	}

	vbUUIDMap := r.vbUUIDMap.Load()
	if vbUUIDMap == nil {
		vbUUIDMap = wrapper.CreateConcurrentSwissMap[uint16, gocbcore.VbUUID](uint64(len(r.vbIds)))
		r.vbUUIDMap.Store(vbUUIDMap)
	}

	targets := r.collectTargetFailoverLogVBs(persisted, vbUUIDMap, refreshVBs, onlyMissing)
	if len(targets) == 0 {
		return nil
	}

	// Bound the entire failover-log load pass and isolate per-server concurrency
	// with a rotating cursor so a blackholed KV node cannot starve healthy nodes.
	passCtx, passCancel := context.WithTimeout(ctx, rollbackMitigationFailoverLogTimeout)
	defer passCancel()

	var chains map[uint16][]string
	if cp := r.topologyChainsAtomic.Load(); cp != nil {
		chains = *cp
	}

	byServer := make(map[string][]uint16)
	for _, vbID := range targets {
		key := r.serverKeyFor(chains, vbID, 0)
		byServer[key] = append(byServer[key], vbID)
	}

	perServerConc := max(rollbackMitigationMaxFailoverLogConc/len(byServer), 1)
	if len(byServer) > 1 && perServerConc > 16 {
		perServerConc = 16
	}

	cursor := r.failoverLogCursor.Add(1) - 1
	var (
		serverWG sync.WaitGroup
		errMu    sync.Mutex
		loadErr  error
	)
	recordErr := func(err error) {
		errMu.Lock()
		if loadErr == nil {
			loadErr = err
		}
		errMu.Unlock()
	}

	for _, serverTargets := range byServer {
		serverWG.Add(1)
		go func(vbs []uint16) {
			defer serverWG.Done()
			var wg sync.WaitGroup
			sem := make(chan struct{}, perServerConc)
			n := len(vbs)
			start := int(cursor % uint64(n))

		loop:
			for i := range n {
				vbID := vbs[(start+i)%n]
				select {
				case sem <- struct{}{}:
				case <-passCtx.Done():
					recordErr(passCtx.Err())
					break loop
				}

				wg.Add(1)
				go func(vb uint16) {
					defer wg.Done()
					defer func() { <-sem }()

					if passCtx.Err() != nil {
						recordErr(passCtx.Err())
						return
					}
					if err := r.loadVbUUIDWithContext(passCtx, vb); err != nil {
						recordErr(err)
					}
				}(vbID)
			}

			wg.Wait()
		}(serverTargets)
	}

	serverWG.Wait()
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

func extractSnapshotServerAddresses(snapshot *gocbcore.ConfigSnapshot) ([]string, bool) {
	if snapshot == nil {
		return nil, false
	}
	rv := reflect.ValueOf(snapshot)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return nil, false
	}
	state := rv.Elem().FieldByName("state")
	if !state.IsValid() || state.Kind() != reflect.Pointer || state.IsNil() {
		return nil, false
	}
	numServers, err := snapshot.NumServers()
	if err != nil || numServers < 0 {
		return nil, false
	}
	pipelines := state.Elem().FieldByName("pipelines")
	if !pipelines.IsValid() || pipelines.Kind() != reflect.Slice || pipelines.Len() != numServers {
		return nil, false
	}

	addrs := make([]string, numServers)
	for i := range numServers {
		p := pipelines.Index(i)
		if p.Kind() != reflect.Pointer || p.IsNil() {
			return nil, false
		}
		addrField := p.Elem().FieldByName("address")
		if !addrField.IsValid() || addrField.Kind() != reflect.String || addrField.String() == "" {
			return nil, false
		}
		addrs[i] = addrField.String()
	}
	return addrs, true
}

func extractTopologyFromSnapshot(snapshot *gocbcore.ConfigSnapshot, vbIDs []uint16) (*vbTopology, bool, error) {
	if snapshot == nil {
		return nil, false, errors.New("nil config snapshot")
	}
	replicas, err := snapshot.NumReplicas()
	if err != nil {
		return nil, false, err
	}

	addrs, exact := extractSnapshotServerAddresses(snapshot)
	chains := make(map[uint16][]string, len(vbIDs))
	arrLen := replicas + 1

	for _, vbID := range vbIDs {
		chain := make([]string, arrLen)
		for idx := range arrLen {
			serverIndex, vbErr := snapshot.VbucketToServer(vbID, uint32(idx))
			if vbErr != nil {
				if errors.Is(vbErr, gocbcore.ErrInvalidReplica) {
					logger.Log.Debug("invalid replica", "vbID", vbID, "replica", idx, "error", vbErr)
					continue
				}
				return nil, false, vbErr
			}
			if serverIndex < 0 {
				logger.Log.Debug("invalid server index", "vbID", vbID, "replica", idx, "serverIndex", serverIndex)
				continue
			}
			if exact && serverIndex < len(addrs) {
				chain[idx] = addrs[serverIndex]
			} else {
				exact = false
				chain[idx] = fmt.Sprintf("idx:%d", serverIndex)
			}
		}
		chains[vbID] = chain
	}

	return &vbTopology{
		numReplicas: replicas,
		chains:      chains,
	}, exact, nil
}

func (r *rollbackMitigation) extractTopology(snapshot *gocbcore.ConfigSnapshot) (*vbTopology, bool, error) {
	if r.extractTopoFn != nil {
		return r.extractTopoFn(snapshot, r.vbIds)
	}
	return extractTopologyFromSnapshot(snapshot, r.vbIds)
}

func (r *rollbackMitigation) isTopologyUnchanged(topo *vbTopology) bool {
	if r.topologyChains == nil || r.topologyReplicas != topo.numReplicas {
		return false
	}
	for _, vbID := range r.vbIds {
		if !slices.Equal(r.topologyChains[vbID], topo.chains[vbID]) {
			return false
		}
	}
	return true
}

func (r *rollbackMitigation) applyTopology(topo *vbTopology, exact bool) []uint16 {
	oldPersisted := r.persistedSeqNos.Load()
	newPersisted := wrapper.CreateConcurrentSwissMap[uint16, []*vbUUIDAndSeqNo](uint64(len(r.vbIds)))

	var (
		observeCount int
		refreshVBs   []uint16
	)

	for _, vbID := range r.vbIds {
		newChain := topo.chains[vbID]
		oldChain := r.topologyChains[vbID]

		var oldReplicas []*vbUUIDAndSeqNo
		if oldPersisted != nil {
			oldReplicas, _ = oldPersisted.Load(vbID)
		}

		replicaArr := make([]*vbUUIDAndSeqNo, len(newChain))
		for idx, addr := range newChain {
			if addr == "" {
				replicaArr[idx] = &vbUUIDAndSeqNo{absent: true}
				continue
			}
			if exact && idx < len(oldChain) && idx < len(oldReplicas) &&
				oldChain[idx] == addr && !oldReplicas[idx].IsAbsent() {
				u, seq, _ := oldReplicas[idx].snapshot()
				replicaArr[idx] = &vbUUIDAndSeqNo{vbUUID: u, seqNo: seq}
				continue
			}
			replicaArr[idx] = &vbUUIDAndSeqNo{}
		}

		if !exact || len(oldChain) == 0 || len(newChain) == 0 || oldChain[0] != newChain[0] {
			refreshVBs = append(refreshVBs, vbID)
		}

		observeCount += len(replicaArr)
		newPersisted.Store(vbID, replicaArr)
	}

	r.persistedSeqNos.Store(newPersisted)
	r.observeCount.Swap(uint32(observeCount))
	chainsSnapshot := topo.chains
	r.topologyChainsAtomic.Store(&chainsSnapshot)
	if exact {
		r.topologyChains = topo.chains
		r.topologyReplicas = topo.numReplicas
	} else {
		r.topologyChains = nil
		r.topologyReplicas = -1
	}

	return refreshVBs
}

func (r *rollbackMitigation) reconfigureWithSnapshot(snapshot *gocbcore.ConfigSnapshot) bool {
	logger.Log.Debug("reconfigure triggerred")

	topo, exact, err := r.extractTopology(snapshot)
	if err != nil {
		logger.Log.Error("error while extract rollback mitigation topology", "error", err)
		return false
	}

	if exact && r.persistedSeqNos.Load() != nil && r.isObserving() && r.isTopologyUnchanged(topo) {
		logger.Log.Debug("cluster config revision updated without vBucket topology change")
		return true
	}

	r.stopObserve()

	groupID := int(r.activeGroupID.Add(1))
	refreshVBs := r.applyTopology(topo, exact)
	logger.Log.Info(
		"new cluster config received",
		"groupID", groupID,
		"replicas", topo.numReplicas,
		"refreshVBs", len(refreshVBs),
	)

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

	go r.startObserveWithRefresh(groupID, stopCh, doneCh, refreshVBs)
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
	dispatchUUID, dispatchSeq := minVbUUID, minSeqNo
	// On active vBucket failover, invalidate a stale observer branch immediately even
	// while lagging/absent replicas have not converged to the new vbUUID (seqNo=0 so
	// no unpersisted mutations leak on the new branch).
	if replica == 0 && (vbUUID != result.VbUUID || result.DidFailover) && result.VbUUID != 0 && minVbUUID == 0 {
		dispatchUUID = result.VbUUID
		dispatchSeq = 0
	}
	if updated || dispatchUUID != 0 {
		if r.persistSeqNoValueDispatcher != nil {
			r.persistSeqNoValueDispatcher(vbID, dispatchUUID, dispatchSeq)
		} else if r.persistSeqNoDispatcher != nil {
			r.persistSeqNoDispatcher(&models.PersistSeqNo{
				VbID:   vbID,
				VbUUID: dispatchUUID,
				SeqNo:  dispatchSeq,
			})
		}
	}

	// Only update vbUUIDMap from the active vBucket (replica 0) to avoid lagging-replica ping-pong.
	if replica == 0 && vbUUID != result.VbUUID {
		if vbUUIDMap := r.vbUUIDMap.Load(); vbUUIDMap != nil {
			vbUUIDMap.Store(vbID, result.VbUUID)
		}
		r.triggerConfigWatch()
	} else if result.DidFailover {
		r.triggerConfigWatch()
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

func (r *rollbackMitigation) waitFirstConfig() error {
	if r.closed.Load() {
		return context.Canceled
	}
	agent := r.client.GetAgent()
	if agent == nil {
		return errNilAgent
	}

	waitCtx := context.Background()
	var waitCancel context.CancelFunc
	if r.lifecycleStopCh != nil {
		waitCtx, waitCancel = newStopContext(r.lifecycleStopCh)
		defer waitCancel()
	}

	timeout := r.config.ConnectionTimeout
	if timeout <= 0 {
		timeout = time.Minute
	}

	opm := NewAsyncOp(waitCtx)

	type snapOutcome struct {
		snapshot *gocbcore.ConfigSnapshot
		err      error
	}
	ch := make(chan snapOutcome, 1)

	op, err := agent.WaitForConfigSnapshot(
		time.Now().Add(timeout),
		gocbcore.WaitForConfigSnapshotOptions{},
		func(result *gocbcore.WaitForConfigSnapshotResult, err error) {
			var snap *gocbcore.ConfigSnapshot
			if result != nil {
				snap = result.Snapshot
			}
			select {
			case ch <- snapOutcome{snapshot: snap, err: err}:
			default:
			}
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

const configWatchNotifyCooldown = 250 * time.Millisecond

func (r *rollbackMitigation) Start() {
	r.startOnce.Do(func() {
		if r.closed.Load() {
			return
		}
		logger.Log.Info("rollback mitigation will start", "interval", r.config.RollbackMitigation.Interval)

		err := r.waitFirstConfig()
		if err != nil {
			if r.closed.Load() || errors.Is(err, context.Canceled) {
				return
			}
			if errors.Is(err, errNilAgent) {
				logger.Log.Error("error while get first config", "error", err)
				panic(err)
			}
			logger.Log.Warn("failed to get initial config snapshot, deferring to configWatch loop", "error", err)
		} else if !r.reconfigureWithSnapshot(r.configSnapshot) {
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

		go r.runConfigWatchLoop(stopCh, doneCh, watchInterval)
	})
}

func (r *rollbackMitigation) runConfigWatchLoop(stopCh <-chan struct{}, doneCh chan<- struct{}, watchInterval time.Duration) {
	defer close(doneCh)
	ticker := time.NewTicker(watchInterval)
	defer ticker.Stop()

	var (
		lastNotifyRun time.Time
		cooldownTimer *time.Timer
		cooldownCh    <-chan time.Time
	)
	defer func() {
		if cooldownTimer != nil {
			cooldownTimer.Stop()
		}
	}()

	for {
		select {
		case <-stopCh:
			return
		case <-ticker.C:
			r.configWatch()
		case <-cooldownCh:
			cooldownCh = nil
			lastNotifyRun = time.Now()
			r.configWatch()
		case <-r.configWatchNotifyCh:
			elapsed := time.Since(lastNotifyRun)
			if lastNotifyRun.IsZero() || elapsed >= configWatchNotifyCooldown {
				lastNotifyRun = time.Now()
				r.configWatch()
			} else if cooldownCh == nil {
				wait := configWatchNotifyCooldown - elapsed
				if cooldownTimer == nil {
					cooldownTimer = time.NewTimer(wait)
				} else {
					cooldownTimer.Reset(wait)
				}
				cooldownCh = cooldownTimer.C
			}
		}
	}
}

func (r *rollbackMitigation) Stop() {
	r.closed.Store(true)
	r.lifecycleStopOnce.Do(func() {
		if r.lifecycleStopCh != nil {
			close(r.lifecycleStopCh)
		}
	})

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
		lifecycleStopCh:        make(chan struct{}),
		configWatchNotifyCh:    make(chan struct{}, 1),
		persistSeqNoDispatcher: persistSeqNoDispatcher,
		topologyReplicas:       -1,
	}
}
