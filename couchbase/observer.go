package couchbase

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	dcp "github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/tracing"
	"github.com/couchbase/gocbcore/v10"
)

type Observer interface {
	SnapshotMarker(marker models.DcpSnapshotMarker)
	Mutation(mutation gocbcore.DcpMutation)
	Deletion(deletion gocbcore.DcpDeletion)
	Expiration(expiration gocbcore.DcpExpiration)
	End(dcpEnd models.DcpStreamEnd, err error)
	CreateCollection(creation gocbcore.DcpCollectionCreation)
	DeleteCollection(deletion gocbcore.DcpCollectionDeletion)
	FlushCollection(flush gocbcore.DcpCollectionFlush)
	CreateScope(creation gocbcore.DcpScopeCreation)
	DeleteScope(deletion gocbcore.DcpScopeDeletion)
	ModifyCollection(modification gocbcore.DcpCollectionModification)
	OSOSnapshot(snapshot models.DcpOSOSnapshot)
	SeqNoAdvanced(advanced gocbcore.DcpSeqNoAdvanced)
	GetMetrics() *ObserverMetric
	GetPersistSeqNo() gocbcore.SeqNo
	SetPersistSeqNo(gocbcore.SeqNo)
	Close()
	CloseEnd()
	SetCatchup(seqNo gocbcore.SeqNo)
	SetVbUUID(vbUUID gocbcore.VbUUID)
}

const DefaultCollectionName = "_default"

type ObserverMetric struct {
	TotalMutations   float64
	TotalDeletions   float64
	TotalExpirations float64
}

func (om *ObserverMetric) AddMutation() {
	om.TotalMutations++
}

func (om *ObserverMetric) AddDeletion() {
	om.TotalDeletions++
}

func (om *ObserverMetric) AddExpiration() {
	om.TotalExpirations++
}

type observer struct {
	config           *dcp.Dcp
	currentSnapshot  *models.SnapshotMarker
	collectionIDs    map[uint32]string
	tracer           *tracing.TracerComponent
	listener         func(args models.ListenerArgs)
	endListener      func(context models.DcpStreamEndContext)
	vbUUID           atomic.Uint64
	persistSeqNo     atomic.Uint64
	totalMutations   atomic.Uint64
	totalDeletions   atomic.Uint64
	totalExpirations atomic.Uint64
	catchupSeqNo     uint64
	latestSeqNo      uint64
	catchupMu        sync.Mutex
	vbID             uint16
	isCatchupNeed    bool
	closed           atomic.Bool
	endClosed        atomic.Bool
}

func (so *observer) SetCatchup(seqNo gocbcore.SeqNo) {
	so.catchupMu.Lock()
	so.catchupSeqNo = uint64(seqNo)
	so.isCatchupNeed = true
	so.catchupMu.Unlock()
}

func (so *observer) checkPersistSeqNo(seqNo uint64) bool {
	return seqNo <= so.persistSeqNo.Load() || so.closed.Load()
}

func (so *observer) needCatchup(seqNo uint64) bool {
	so.catchupMu.Lock()
	defer so.catchupMu.Unlock()

	if !so.isCatchupNeed {
		return false
	}

	if seqNo >= so.catchupSeqNo {
		so.isCatchupNeed = false
		logger.Log.Info("catchup completed", "vbID", so.vbID)
		return seqNo == so.catchupSeqNo
	}

	return true
}

func (so *observer) waitRollbackMitigation(seqNo uint64) {
	sleepInterval := so.config.RollbackMitigation.Interval / 5
	if sleepInterval <= 0 {
		sleepInterval = time.Millisecond
	}
	for !so.checkPersistSeqNo(seqNo) {
		time.Sleep(sleepInterval)
	}
}

func (so *observer) canForward(seqNo uint64, isControl bool) bool {
	if !so.config.RollbackMitigation.Disabled {
		so.waitRollbackMitigation(seqNo)
	}

	return isControl || !so.needCatchup(seqNo)
}

func (so *observer) isBeforeSkipWindow(eventTime time.Time) bool {
	if so.config.Dcp.Listener.SkipUntil == nil {
		return false
	}
	return so.config.Dcp.Listener.SkipUntil.After(eventTime)
}

func (so *observer) convertToCollectionName(collectionID uint32) string {
	if name, ok := so.collectionIDs[collectionID]; ok {
		return name
	}

	return DefaultCollectionName
}

// nolint:staticcheck
func (so *observer) sendOrSkip(args models.ListenerArgs) {
	if so.closed.Load() {
		return
	}

	opTrace := so.tracer.StartOpTelemeteryHandler(
		"go-dcp-observer",
		reflect.TypeOf(args.Event).Name(),
		tracing.RequestSpanContext{RefCtx: context.Background(), Value: args.Event},
		tracing.NewObserverLabels(so.vbID, so.collectionIDs),
	)

	tracingContextAwareListenerArgs := models.ListenerArgs{Event: args.Event, TraceContext: opTrace.RootContext()}

	so.listener(tracingContextAwareListenerArgs)

	opTrace.Finish()
}

func (so *observer) SnapshotMarker(event models.DcpSnapshotMarker) {
	if !so.canForward(event.StartSeqNo, true) {
		return
	}

	so.currentSnapshot = &models.SnapshotMarker{
		StartSeqNo: event.StartSeqNo,
		EndSeqNo:   event.EndSeqNo,
	}

	so.sendOrSkip(models.ListenerArgs{
		Event: event,
	})
}

func (so *observer) IsInSnapshotMarker(seqNo uint64) bool {
	isIn := so.currentSnapshot != nil &&
		seqNo >= so.currentSnapshot.StartSeqNo && seqNo <= so.currentSnapshot.EndSeqNo

	if !isIn {
		err := errors.New("seqNo not in snapshot")
		logger.Log.Error("seqNo not in snapshot", "seqNo", seqNo, "vbID", so.vbID)
		panic(err)
	}

	return isIn
}

func (so *observer) Mutation(event gocbcore.DcpMutation) { //nolint:dupl
	if !so.canForward(event.SeqNo, false) {
		return
	}

	eventTime := time.Unix(int64(event.Cas/1000000000), 0)
	if so.isBeforeSkipWindow(eventTime) {
		return
	}

	if so.IsInSnapshotMarker(event.SeqNo) {
		so.sendOrSkip(models.ListenerArgs{
			Event: models.InternalDcpMutation{
				DcpMutation: &event,
				Offset: &models.Offset{
					SnapshotMarker: so.currentSnapshot,
					VbUUID:         gocbcore.VbUUID(so.vbUUID.Load()),
					SeqNo:          event.SeqNo,
					LatestSeqNo:    so.latestSeqNo,
				},
				CollectionName: so.convertToCollectionName(event.CollectionID),
				EventTime:      eventTime,
			},
		})

		so.totalMutations.Add(1)
	}
}

func (so *observer) Deletion(event gocbcore.DcpDeletion) { //nolint:dupl
	if !so.canForward(event.SeqNo, false) {
		return
	}

	eventTime := time.Unix(int64(event.Cas/1000000000), 0)
	if so.isBeforeSkipWindow(eventTime) {
		return
	}

	if so.IsInSnapshotMarker(event.SeqNo) {
		so.sendOrSkip(models.ListenerArgs{
			Event: models.InternalDcpDeletion{
				DcpDeletion: &event,
				Offset: &models.Offset{
					SnapshotMarker: so.currentSnapshot,
					VbUUID:         gocbcore.VbUUID(so.vbUUID.Load()),
					SeqNo:          event.SeqNo,
					LatestSeqNo:    so.latestSeqNo,
				},
				CollectionName: so.convertToCollectionName(event.CollectionID),
				EventTime:      eventTime,
			},
		})

		so.totalDeletions.Add(1)
	}
}

func (so *observer) Expiration(event gocbcore.DcpExpiration) { //nolint:dupl
	if !so.canForward(event.SeqNo, false) {
		return
	}

	eventTime := time.Unix(int64(event.Cas/1000000000), 0)
	if so.isBeforeSkipWindow(eventTime) {
		return
	}

	if so.IsInSnapshotMarker(event.SeqNo) {
		so.sendOrSkip(models.ListenerArgs{
			Event: models.InternalDcpExpiration{
				DcpExpiration: &event,
				Offset: &models.Offset{
					SnapshotMarker: so.currentSnapshot,
					VbUUID:         gocbcore.VbUUID(so.vbUUID.Load()),
					SeqNo:          event.SeqNo,
					LatestSeqNo:    so.latestSeqNo,
				},
				CollectionName: so.convertToCollectionName(event.CollectionID),
				EventTime:      eventTime,
			},
		})

		so.totalExpirations.Add(1)
	}
}

// nolint:staticcheck
func (so *observer) End(event models.DcpStreamEnd, err error) {
	if so.endClosed.Load() {
		return
	}

	so.endListener(models.DcpStreamEndContext{
		Event: event,
		Err:   err,
	})
}

func (so *observer) CreateCollection(event gocbcore.DcpCollectionCreation) {
	if !so.canForward(event.SeqNo, false) {
		return
	}

	if so.IsInSnapshotMarker(event.SeqNo) {
		so.sendOrSkip(models.ListenerArgs{
			Event: models.InternalDcpCollectionCreation{
				DcpCollectionCreation: &event,
				Offset: &models.Offset{
					SnapshotMarker: so.currentSnapshot,
					VbUUID:         gocbcore.VbUUID(so.vbUUID.Load()),
					SeqNo:          event.SeqNo,
					LatestSeqNo:    so.latestSeqNo,
				},
				CollectionName: so.convertToCollectionName(event.CollectionID),
			},
		})
	}
}

func (so *observer) DeleteCollection(event gocbcore.DcpCollectionDeletion) {
	if !so.canForward(event.SeqNo, false) {
		return
	}

	if so.IsInSnapshotMarker(event.SeqNo) {
		so.sendOrSkip(models.ListenerArgs{
			Event: models.InternalDcpCollectionDeletion{
				DcpCollectionDeletion: &event,
				Offset: &models.Offset{
					SnapshotMarker: so.currentSnapshot,
					VbUUID:         gocbcore.VbUUID(so.vbUUID.Load()),
					SeqNo:          event.SeqNo,
					LatestSeqNo:    so.latestSeqNo,
				},
				CollectionName: so.convertToCollectionName(event.CollectionID),
			},
		})
	}
}

func (so *observer) FlushCollection(event gocbcore.DcpCollectionFlush) {
	if !so.canForward(event.SeqNo, false) {
		return
	}

	if so.IsInSnapshotMarker(event.SeqNo) {
		so.sendOrSkip(models.ListenerArgs{
			Event: models.InternalDcpCollectionFlush{
				DcpCollectionFlush: &event,
				Offset: &models.Offset{
					SnapshotMarker: so.currentSnapshot,
					VbUUID:         gocbcore.VbUUID(so.vbUUID.Load()),
					SeqNo:          event.SeqNo,
					LatestSeqNo:    so.latestSeqNo,
				},
				CollectionName: so.convertToCollectionName(event.CollectionID),
			},
		})
	}
}

func (so *observer) CreateScope(event gocbcore.DcpScopeCreation) {
	if !so.canForward(event.SeqNo, false) {
		return
	}

	if so.IsInSnapshotMarker(event.SeqNo) {
		so.sendOrSkip(models.ListenerArgs{
			Event: models.InternalDcpScopeCreation{
				DcpScopeCreation: &event,
				Offset: &models.Offset{
					SnapshotMarker: so.currentSnapshot,
					VbUUID:         gocbcore.VbUUID(so.vbUUID.Load()),
					SeqNo:          event.SeqNo,
					LatestSeqNo:    so.latestSeqNo,
				},
			},
		})
	}
}

func (so *observer) DeleteScope(event gocbcore.DcpScopeDeletion) {
	if !so.canForward(event.SeqNo, false) {
		return
	}

	if so.IsInSnapshotMarker(event.SeqNo) {
		so.sendOrSkip(models.ListenerArgs{
			Event: models.InternalDcpScopeDeletion{
				DcpScopeDeletion: &event,
				Offset: &models.Offset{
					SnapshotMarker: so.currentSnapshot,
					VbUUID:         gocbcore.VbUUID(so.vbUUID.Load()),
					SeqNo:          event.SeqNo,
					LatestSeqNo:    so.latestSeqNo,
				},
			},
		})
	}
}

func (so *observer) ModifyCollection(event gocbcore.DcpCollectionModification) {
	if !so.canForward(event.SeqNo, false) {
		return
	}

	if so.IsInSnapshotMarker(event.SeqNo) {
		so.sendOrSkip(models.ListenerArgs{
			Event: models.InternalDcpCollectionModification{
				DcpCollectionModification: &event,
				Offset: &models.Offset{
					SnapshotMarker: so.currentSnapshot,
					VbUUID:         gocbcore.VbUUID(so.vbUUID.Load()),
					SeqNo:          event.SeqNo,
					LatestSeqNo:    so.latestSeqNo,
				},
				CollectionName: so.convertToCollectionName(event.CollectionID),
			},
		})
	}
}

func (so *observer) OSOSnapshot(event gocbcore.DcpOSOSnapshot) {
	so.sendOrSkip(models.ListenerArgs{
		Event: event,
	})
}

func (so *observer) SeqNoAdvanced(advanced gocbcore.DcpSeqNoAdvanced) {
	if !so.canForward(advanced.SeqNo, true) {
		return
	}

	snapshot := &models.SnapshotMarker{
		StartSeqNo: advanced.SeqNo,
		EndSeqNo:   advanced.SeqNo,
	}

	so.currentSnapshot = snapshot

	so.sendOrSkip(models.ListenerArgs{
		Event: models.InternalDcpSeqNoAdvance{
			DcpSeqNoAdvanced: &advanced,
			Offset: &models.Offset{
				SnapshotMarker: snapshot,
				VbUUID:         gocbcore.VbUUID(so.vbUUID.Load()),
				SeqNo:          advanced.SeqNo,
				LatestSeqNo:    so.latestSeqNo,
			},
		},
	})
}

func (so *observer) GetMetrics() *ObserverMetric {
	return &ObserverMetric{
		TotalMutations:   float64(so.totalMutations.Load()),
		TotalDeletions:   float64(so.totalDeletions.Load()),
		TotalExpirations: float64(so.totalExpirations.Load()),
	}
}

func (so *observer) GetPersistSeqNo() gocbcore.SeqNo {
	return gocbcore.SeqNo(so.persistSeqNo.Load())
}

func (so *observer) SetPersistSeqNo(persistSeqNo gocbcore.SeqNo) {
	if persistSeqNo == 0 {
		logger.Log.Trace("persist seqNo", "persistSeqNo", persistSeqNo, "vbID", so.vbID)
		return
	}

	for {
		current := so.persistSeqNo.Load()
		if uint64(persistSeqNo) <= current {
			return
		}
		if so.persistSeqNo.CompareAndSwap(current, uint64(persistSeqNo)) {
			return
		}
	}
}

// nolint:staticcheck
func (so *observer) Close() {
	logger.Log.Debug("observer closing")
	so.closed.Store(true)
	logger.Log.Debug("observer closed")
}

func (so *observer) SetVbUUID(vbUUID gocbcore.VbUUID) {
	so.vbUUID.Store(uint64(vbUUID))
}

// nolint:staticcheck
func (so *observer) CloseEnd() {
	so.endClosed.Store(true)
}

func NewObserver(
	config *dcp.Dcp,
	vbID uint16,
	latestSeqNo uint64,
	listener func(args models.ListenerArgs),
	endListener func(context models.DcpStreamEndContext),
	collectionIDs map[uint32]string,
	tc *tracing.TracerComponent,
) Observer {
	return &observer{
		vbID:          vbID,
		latestSeqNo:   latestSeqNo,
		tracer:        tc,
		collectionIDs: collectionIDs,
		listener:      listener,
		endListener:   endListener,
		config:        config,
	}
}
