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
	"golang.org/x/sync/errgroup"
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

func (r *rollbackMitigation) configWatch() {
	snapshot, err := r.client.GetAgentConfigSnapshot()
	if err != nil || snapshot == nil {
		snapshot, err = r.client.GetDcpAgentConfigSnapshot()
	}

	if err == nil && snapshot != nil && (r.configSnapshot == nil || r.isConfigSnapshotNewerThan(snapshot)) {
		r.configSnapshot = snapshot
		r.reconfigure()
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

func (r *rollbackMitigation) observeVbID(
	vbID uint16,
	replica int,
	vbUUID gocbcore.VbUUID,
	callback func(*gocbcore.ObserveVbResult, error),
) { //nolint:unused
	agent := r.client.GetAgent()
	if agent == nil {
		callback(nil, errNilAgent)
		return
	}

	_, err := agent.ObserveVb(gocbcore.ObserveVbOptions{
		VbID:          vbID,
		ReplicaIdx:    replica,
		VbUUID:        vbUUID,
		Deadline:      time.Now().Add(time.Second * 5),
		RetryStrategy: gocbcore.NewBestEffortRetryStrategy(nil),
	}, callback)
	if err != nil {
		logger.Log.Error("observe vbID failed", "vbID", vbID, "replica", replica, "vbUUID", vbUUID, "error", err)
		callback(nil, err)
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

func (r *rollbackMitigation) getMinSeqNo(vbID uint16) gocbcore.SeqNo { //nolint:unused
	minSeqNo, _ := r.getMinSeqNoAndVbUUID(vbID)
	return minSeqNo
}

func (r *rollbackMitigation) markAbsentInstances() error { //nolint:unused
	var outerError error

	r.persistedSeqNos.Load().Range(func(vbID uint16, replicas []*vbUUIDAndSeqNo) bool {
		for idx, replica := range replicas {
			serverIndex, err := r.configSnapshot.VbucketToServer(vbID, uint32(idx))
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

func (r *rollbackMitigation) startObserve(groupID int, stopCh <-chan struct{}, doneCh chan<- struct{}) {
	defer close(doneCh)

	vBuckets := r.client.GetNumVBuckets()
	r.vbUUIDMap.Store(wrapper.CreateConcurrentSwissMap[uint16, gocbcore.VbUUID](uint64(vBuckets)))

	vbUUIDLoaded := r.loadVbUUIDMap(stopCh) == nil

	interval := r.config.RollbackMitigation.Interval
	if interval <= 0 {
		interval = time.Second
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if !vbUUIDLoaded {
				if err := r.loadVbUUIDMap(stopCh); err != nil {
					continue
				}
				vbUUIDLoaded = true
			}

			wg := &sync.WaitGroup{}
			persisted := r.persistedSeqNos.Load()
			vbUUIDMap := r.vbUUIDMap.Load()
			if persisted == nil || vbUUIDMap == nil {
				continue
			}

			persisted.Range(func(vbID uint16, replicas []*vbUUIDAndSeqNo) bool {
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

					vbUUID, _ := vbUUIDMap.Load(vbID)
					wg.Add(1)
					r.observe(vbID, idx, groupID, vbUUID, wg)
				}

				return true
			})

			wg.Wait()
		case <-stopCh:
			logger.Log.Debug("observe close trigger received")
			return
		}
	}
}

func (r *rollbackMitigation) loadVbUUID(vbID uint16) error {
	failOverLogs, err := r.client.GetFailOverLogs(vbID)
	if err != nil {
		return err
	}
	if len(failOverLogs) == 0 {
		return fmt.Errorf("empty failover logs for vbID %d", vbID)
	}

	r.vbUUIDMap.Load().Store(vbID, failOverLogs[0].VbUUID)

	logger.Log.Trace(
		"observing vb",
		"vbID", vbID,
		"vbUUID", failOverLogs[0].VbUUID,
		"failovers", failOverLogs,
	)

	return nil
}

func (r *rollbackMitigation) loadVbUUIDMap(stopCh <-chan struct{}) error {
	eg, ctx := errgroup.WithContext(context.Background())

	persisted := r.persistedSeqNos.Load()
	if persisted == nil {
		return nil
	}

	persisted.Range(func(vbID uint16, _ []*vbUUIDAndSeqNo) bool {
		select {
		case <-stopCh:
			return false
		case <-ctx.Done():
			return false
		default:
		}

		eg.Go(func() error {
			select {
			case <-stopCh:
				return context.Canceled
			default:
			}
			return r.loadVbUUID(vbID)
		})

		return true
	})

	err := eg.Wait()
	if err != nil && !errors.Is(err, context.Canceled) {
		logger.Log.Error("error while load vbuuid map", "error", err)
	}
	return err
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

func (r *rollbackMitigation) reconfigure() {
	logger.Log.Debug("reconfigure triggerred")

	r.stopObserve()

	groupID := int(r.activeGroupID.Add(1))
	logger.Log.Info("new cluster config received", "groupID", groupID)

	if err := r.reset(); err != nil {
		logger.Log.Error("error while reset rollback mitigation", "error", err)
		return
	}
	if err := r.markAbsentInstances(); err != nil {
		logger.Log.Error("error while mark absent instances", "error", err)
		return
	}

	r.lifecycleMu.Lock()
	if r.closed.Load() {
		r.lifecycleMu.Unlock()
		return
	}
	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	r.observeStopCh = stopCh
	r.observeDoneCh = doneCh
	r.lifecycleMu.Unlock()

	go r.startObserve(groupID, stopCh, doneCh)
}

func (r *rollbackMitigation) observe(vbID uint16, replica int, groupID int, vbUUID gocbcore.VbUUID, wg *sync.WaitGroup) {
	observeFn := r.observeVbFn
	if observeFn == nil {
		observeFn = r.observeVbID
	}

	observeFn(vbID, replica, vbUUID, func(result *gocbcore.ObserveVbResult, err error) {
		defer wg.Done()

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
				logger.Log.Debug("timeout while observe", "error", err)
				return
			}

			logger.Log.Warn("error while observe", "vbID", vbID, "replica", replica, "error", err)
			return
		}

		if result == nil {
			return
		}

		persisted := r.persistedSeqNos.Load()
		if persisted == nil {
			return
		}
		replicas, ok := persisted.Load(vbID)
		if !ok {
			logger.Log.Error("replicas not found", "vbID", vbID)
			return
		}

		if len(replicas) > replica {
			// Atomically update (vbUUID, seqNo) under one lock so getMinSeqNo never observes torn state.
			if replicas[replica].updateIfOutdated(result) {
				minSeqNo, minVbUUID := r.getMinSeqNoAndVbUUID(vbID)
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
		} else {
			logger.Log.Error("replica not found", "replica", replica)
		}
	})
}

func (r *rollbackMitigation) reset() error {
	vBuckets := r.client.GetNumVBuckets()
	replicas, err := r.configSnapshot.NumReplicas()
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

	r.reconfigure()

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
