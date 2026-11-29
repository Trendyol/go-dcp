package couchbase

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/couchbase/gocbcore/v10"

	"github.com/Trendyol/go-dcp/wrapper"

	"github.com/Trendyol/go-dcp/models"

	"github.com/Trendyol/go-dcp/config"

	"github.com/Trendyol/go-dcp/logger"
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
	state := reflect.ValueOf(snapshot).Elem().FieldByName("state")
	routeCfg := state.Elem().FieldByName("routeCfg")

	revEpoch := routeCfg.FieldByName("revEpoch").Int()
	revID := routeCfg.FieldByName("revID").Int()

	return revEpoch, revID
}

func (r *rollbackMitigation) configWatch() {
	snapshot, err := r.client.GetDcpAgentConfigSnapshot()

	if err == nil && (r.configSnapshot == nil || r.isConfigSnapshotNewerThan(snapshot)) {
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
	_, err := r.client.GetAgent().ObserveVb(gocbcore.ObserveVbOptions{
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

func (r *rollbackMitigation) getMinSeqNo(vbID uint16) gocbcore.SeqNo { //nolint:unused
	startIndex := -1
	persisted := r.persistedSeqNos.Load()
	if persisted == nil {
		return 0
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
		return 0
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
			return 0
		}

		if minSeqNo > replicaSeqNo {
			minSeqNo = replicaSeqNo
		}
	}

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
			} else {
				if serverIndex < 0 {
					logger.Log.Debug("invalid server index", "vbID", vbID, "replica", idx, "serverIndex", serverIndex)
					replica.SetAbsent()
				}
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
	r.loadVbUUIDMap()

	ticker := time.NewTicker(r.config.RollbackMitigation.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			wg := &sync.WaitGroup{}
			wg.Add(int(r.observeCount.Load()))
			persisted := r.persistedSeqNos.Load()
			vbUUIDMap := r.vbUUIDMap.Load()
			persisted.Range(func(vbID uint16, replicas []*vbUUIDAndSeqNo) bool {
				for idx, replica := range replicas {
					if replica.IsAbsent() {
						wg.Done()
						continue
					}

					if r.closed.Load() || int(r.activeGroupID.Load()) != groupID {
						logger.Log.Debug(
							"closed or groupID changed on startObserve",
							"closed", r.closed.Load(),
							"activeGroupID", r.activeGroupID.Load(),
							"groupID", groupID,
						)
						wg.Done()
					} else {
						vbUUID, _ := vbUUIDMap.Load(vbID)
						r.observe(vbID, idx, groupID, vbUUID, wg)
					}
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

	r.vbUUIDMap.Load().Store(vbID, failOverLogs[0].VbUUID)

	logger.Log.Trace(
		"observing vb",
		"vbID", vbID,
		"vbUUID", failOverLogs[0].VbUUID,
		"failovers", failOverLogs,
	)

	return nil
}

func (r *rollbackMitigation) loadVbUUIDMap() {
	eg, _ := errgroup.WithContext(context.Background())

	r.persistedSeqNos.Load().Range(func(vbID uint16, _ []*vbUUIDAndSeqNo) bool {
		eg.Go(func() error {
			return r.loadVbUUID(vbID)
		})

		return true
	})

	err := eg.Wait()
	if err != nil {
		logger.Log.Error("error while get load vbuuid map", "error", err)
		panic(err)
	}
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

	r.reset()
	err := r.markAbsentInstances()
	if err != nil {
		logger.Log.Error("error while mark absent instances", "error", err)
		panic(err)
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

			logger.Log.Error("error while observe", "error", err)

			if errors.Is(err, gocbcore.ErrTemporaryFailure) ||
				errors.Is(err, gocbcore.ErrBusy) {
				return
			} else {
				panic(err)
			}
		}

		persisted := r.persistedSeqNos.Load()
		replicas, ok := persisted.Load(vbID)
		if !ok {
			logger.Log.Error("replicas not found", "vbID", vbID)
		}

		if len(replicas) > replica {
			// publish events only if the state is outdated, to not generate unnecessary events
			if replicas[replica].IsOutdated(result) {
				replicas[replica].SetSeqNo(result.PersistSeqNo)
				replicas[replica].SetVbUUID(result.VbUUID)

				r.persistSeqNoDispatcher(&models.PersistSeqNo{
					VbID:  vbID,
					SeqNo: r.getMinSeqNo(vbID),
				})
			}

			if vbUUID != result.VbUUID {
				if vbUUIDMap := r.vbUUIDMap.Load(); vbUUIDMap != nil {
					vbUUIDMap.Store(vbID, result.VbUUID)
				}
			}
		} else {
			logger.Log.Error("replica not found", "replica", replica)
		}
	})
}

func (r *rollbackMitigation) reset() {
	vBuckets := r.client.GetNumVBuckets()
	replicas, err := r.configSnapshot.NumReplicas()
	if err != nil {
		logger.Log.Error("error while reset rollback mitigation", "error", err)
		panic(err)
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
}

func (r *rollbackMitigation) waitFirstConfig() error {
	opm := NewAsyncOp(context.Background())

	ch := make(chan error, 1)

	op, err := r.client.GetAgent().WaitForConfigSnapshot(
		time.Now().Add(r.config.ConnectionTimeout),
		gocbcore.WaitForConfigSnapshotOptions{},
		func(result *gocbcore.WaitForConfigSnapshotResult, err error) {
			if result != nil {
				r.configSnapshot = result.Snapshot
			}

			opm.Resolve()

			ch <- err
		},
	)

	err = opm.Wait(op, err)
	if err != nil {
		return err
	}

	return <-ch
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

	go func() {
		defer close(doneCh)
		ticker := time.NewTicker(r.config.RollbackMitigation.ConfigWatchInterval)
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
