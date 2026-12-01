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

type ObserverMetricBaseSetter interface {
	SetMetricBase(mutations, deletions, expirations uint64)
}

type StreamOpenHandlerSetter interface {
	SetStreamOpenHandler(handler func(StreamOpenResult))
}

type BranchInvalidationHandlerSetter interface {
	SetBranchInvalidatedHandler(handler func(vbID uint16, streamGen uint64))
}

type BranchInvalidationChecker interface {
	IsBranchInvalidatedAt(streamGen uint64) bool
}

type OffsetOrderChecker interface {
	IsStaleOffset(currentVbUUID gocbcore.VbUUID, currentSeqNo uint64, candidateVbUUID gocbcore.VbUUID, candidateSeqNo uint64) bool
}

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
	config                   *dcp.Dcp
	currentSnapshot          *models.SnapshotMarker
	collectionIDs            map[uint32]string
	collectionRegistry       *CollectionRegistry
	retiredVbUUIDs           map[gocbcore.VbUUID]struct{}
	tracer                   *tracing.TracerComponent
	listener                 func(args models.ListenerArgs)
	endListener              func(context models.DcpStreamEndContext)
	streamOpenHandler        func(StreamOpenResult)
	branchInvalidatedHandler func(vbID uint16, streamGen uint64)
	closeCh                  chan struct{}
	persistNotifyCh          chan struct{}
	failoverLog              atomic.Pointer[[]gocbcore.FailoverEntry]
	vbUUID                   atomic.Uint64
	totalMutations           atomic.Uint64
	totalDeletions           atomic.Uint64
	totalExpirations         atomic.Uint64
	persistSeqNo             gocbcore.SeqNo
	persistVbUUID            gocbcore.VbUUID
	streamGen                uint64
	catchupSeqNo             uint64
	latestSeqNo              uint64
	osoMaxSeqNo              uint64
	persistMu                sync.RWMutex
	catchupMu                sync.Mutex
	closeOnce                sync.Once
	vbID                     uint16
	isCatchupNeed            bool
	branchInvalidated        bool
	inOSOSnapshot            bool
	closed                   atomic.Bool
	endClosed                atomic.Bool
}

func (so *observer) SetCollectionRegistry(registry *CollectionRegistry) {
	so.collectionRegistry = registry
}

func (so *observer) SetStreamOpenHandler(handler func(StreamOpenResult)) {
	so.streamOpenHandler = handler
}

func (so *observer) SetBranchInvalidatedHandler(handler func(vbID uint16, streamGen uint64)) {
	so.persistMu.Lock()
	so.branchInvalidatedHandler = handler
	so.persistMu.Unlock()
}

func (so *observer) IsBranchInvalidatedAt(streamGen uint64) bool {
	so.persistMu.RLock()
	invalidated := so.branchInvalidated && so.streamGen == streamGen
	so.persistMu.RUnlock()
	return invalidated
}

func (so *observer) OnStreamOpen(result StreamOpenResult) {
	if so.streamOpenHandler != nil {
		so.streamOpenHandler(result)
	}
}

func (so *observer) SetFailoverLog(entries []gocbcore.FailoverEntry) {
	if len(entries) == 0 {
		so.failoverLog.Store(nil)
		return
	}
	copied := make([]gocbcore.FailoverEntry, len(entries))
	copy(copied, entries)
	so.failoverLog.Store(&copied)
}

func (so *observer) buildOffset(seqNo uint64) *models.Offset {
	return &models.Offset{
		SnapshotMarker: so.cloneCurrentSnapshot(),
		VbUUID:         gocbcore.VbUUID(so.vbUUID.Load()),
		SeqNo:          seqNo,
		LatestSeqNo:    so.latestSeqNo,
	}
}

func (so *observer) IsStaleOffset(
	currentVbUUID gocbcore.VbUUID,
	currentSeqNo uint64,
	candidateVbUUID gocbcore.VbUUID,
	candidateSeqNo uint64,
) bool {
	if currentVbUUID == candidateVbUUID {
		return currentSeqNo > candidateSeqNo
	}
	if currentSeqNo <= candidateSeqNo {
		return false
	}
	logPtr := so.failoverLog.Load()
	if logPtr == nil || len(*logPtr) < 2 {
		return false
	}
	entries := *logPtr
	curIdx, candIdx := -1, -1
	for i, e := range entries {
		if e.VbUUID == currentVbUUID && curIdx == -1 {
			curIdx = i
		}
		if e.VbUUID == candidateVbUUID && candIdx == -1 {
			candIdx = i
		}
	}
	// Failover log is newest-first: smaller index means a newer epoch on the same history.
	return curIdx != -1 && candIdx != -1 && curIdx < candIdx
}

func (so *observer) notifyPersist() {
	select {
	case so.persistNotifyCh <- struct{}{}:
	default:
	}
}

func (so *observer) cloneCurrentSnapshot() *models.SnapshotMarker {
	if so.currentSnapshot == nil {
		return &models.SnapshotMarker{}
	}
	return &models.SnapshotMarker{
		StartSeqNo: so.currentSnapshot.StartSeqNo,
		EndSeqNo:   so.currentSnapshot.EndSeqNo,
	}
}

func (so *observer) SetCatchup(seqNo gocbcore.SeqNo) {
	so.catchupMu.Lock()
	so.catchupSeqNo = uint64(seqNo)
	so.isCatchupNeed = true
	so.catchupMu.Unlock()
}

func (so *observer) checkPersistSeqNo(seqNo uint64) (ready bool, drop bool) {
	if so.closed.Load() {
		return true, true
	}

	so.persistMu.RLock()
	pSeq := uint64(so.persistSeqNo)
	invalidated := so.branchInvalidated
	so.persistMu.RUnlock()

	if invalidated {
		return true, true
	}
	return seqNo <= pSeq, false
}

func (so *observer) needCatchup(seqNo uint64) bool {
	so.catchupMu.Lock()
	defer so.catchupMu.Unlock()

	if !so.isCatchupNeed {
		return false
	}

	// During an OSO snapshot items arrive out of seqNo order, so seeing a high
	// seqNo does not imply lower seqNos have passed; keep catchup active until
	// the OSO snapshot completes.
	if so.inOSOSnapshot {
		return seqNo <= so.catchupSeqNo
	}

	if seqNo >= so.catchupSeqNo {
		so.isCatchupNeed = false
		logger.Log.Info("catchup completed", "vbID", so.vbID)
		return seqNo == so.catchupSeqNo
	}

	return true
}

func (so *observer) completeCatchupIfReached(seqNo uint64) {
	so.catchupMu.Lock()
	defer so.catchupMu.Unlock()

	if so.isCatchupNeed && seqNo >= so.catchupSeqNo {
		so.isCatchupNeed = false
		logger.Log.Info("catchup completed", "vbID", so.vbID)
	}
}

func (so *observer) waitRollbackMitigation(seqNo uint64) bool {
	if ready, drop := so.checkPersistSeqNo(seqNo); ready {
		return !drop
	}

	sleepInterval := so.config.RollbackMitigation.Interval / 5
	if sleepInterval <= 0 {
		sleepInterval = time.Millisecond
	}

	timer := time.NewTimer(sleepInterval)
	defer timer.Stop()

	for {
		if ready, drop := so.checkPersistSeqNo(seqNo); ready {
			return !drop
		}

		select {
		case <-so.closeCh:
			return false
		case <-so.persistNotifyCh:
		case <-timer.C:
			timer.Reset(sleepInterval)
		}
	}
}

func (so *observer) isActiveForSeqNo(seqNo uint64) bool {
	if so.closed.Load() {
		return false
	}

	if !so.config.RollbackMitigation.Disabled {
		if !so.waitRollbackMitigation(seqNo) {
			return false
		}
		if so.closed.Load() {
			return false
		}
	}

	return true
}

func (so *observer) recordOSOSeqNo(seqNo uint64) {
	if so.inOSOSnapshot && seqNo > so.osoMaxSeqNo {
		so.osoMaxSeqNo = seqNo
	}
}

func (so *observer) canForward(seqNo uint64, isControl bool) bool {
	if !so.isActiveForSeqNo(seqNo) {
		return false
	}

	so.recordOSOSeqNo(seqNo)

	return isControl || !so.needCatchup(seqNo)
}

func (so *observer) isBeforeSkipWindow(eventTime time.Time) bool {
	if so.config.Dcp.Listener.SkipUntil == nil {
		return false
	}
	return so.config.Dcp.Listener.SkipUntil.After(eventTime)
}

func (so *observer) convertToCollectionName(collectionID uint32) string {
	if so.collectionRegistry != nil {
		_, name := so.collectionRegistry.ResolveCollection(collectionID)
		return name
	}
	if name, ok := so.collectionIDs[collectionID]; ok {
		return name
	}

	return DefaultCollectionName
}

func (so *observer) resolveScopeAndCollection(collectionID uint32) (string, string) {
	if so.collectionRegistry != nil {
		return so.collectionRegistry.ResolveCollection(collectionID)
	}
	scopeName := dcp.DefaultScopeName
	if so.config != nil && so.config.ScopeName != "" && !so.config.IsAllScopes() {
		scopeName = so.config.ScopeName
	}
	return scopeName, so.convertToCollectionName(collectionID)
}

func (so *observer) resolveScopeName(scopeID uint32) string {
	if so.collectionRegistry != nil {
		return so.collectionRegistry.ResolveScope(scopeID)
	}
	if so.config != nil && so.config.ScopeName != "" && !so.config.IsAllScopes() {
		return so.config.ScopeName
	}
	return dcp.DefaultScopeName
}

// nolint:staticcheck
func (so *observer) sendOrSkip(args models.ListenerArgs) bool {
	if so.closed.Load() {
		return false
	}

	var eventName string
	if args.Event != nil {
		eventName = reflect.TypeOf(args.Event).Name()
	}

	if so.tracer == nil {
		so.listener(args)
		return true
	}

	opTrace := so.tracer.StartOpTelemeteryHandler(
		"go-dcp-observer",
		eventName,
		tracing.RequestSpanContext{RefCtx: context.Background(), Value: eventName},
		tracing.NewObserverLabels(so.vbID, so.collectionIDs),
	)

	args.TraceContext = opTrace.RootContext()

	so.listener(args)

	opTrace.Finish()
	return true
}

func (so *observer) SnapshotMarker(event models.DcpSnapshotMarker) {
	if !so.canForward(event.StartSeqNo, true) {
		return
	}

	so.inOSOSnapshot = false
	so.osoMaxSeqNo = 0
	so.currentSnapshot = &models.SnapshotMarker{
		StartSeqNo: event.StartSeqNo,
		EndSeqNo:   event.EndSeqNo,
	}

	so.sendOrSkip(models.ListenerArgs{
		Event: event,
	})
}

func (so *observer) IsInSnapshotMarker(seqNo uint64) bool {
	if so.inOSOSnapshot {
		return true
	}

	isIn := so.currentSnapshot != nil &&
		seqNo >= so.currentSnapshot.StartSeqNo && seqNo <= so.currentSnapshot.EndSeqNo

	if !isIn {
		err := errors.New("seqNo not in snapshot")
		logger.Log.Error("seqNo not in snapshot", "seqNo", seqNo, "vbID", so.vbID)
		panic(err)
	}

	return isIn
}

func (so *observer) decodeEventPayload(seqNo uint64, value []byte, datatype uint8) ([]byte, map[string][]byte, uint8) {
	body, xattrs, outDatatype, err := decodeDcpPayload(value, datatype)
	if err != nil {
		logger.Log.Error(
			"error while decoding dcp payload",
			"vbID", so.vbID,
			"seqNo", seqNo,
			"datatype", datatype,
			"error", err,
		)
		return value, nil, datatype
	}
	return body, xattrs, outDatatype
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
		body, xattrs, outDatatype := so.decodeEventPayload(event.SeqNo, event.Value, event.Datatype)
		event.Value = body
		event.Datatype = outDatatype
		scopeName, colName := so.resolveScopeAndCollection(event.CollectionID)

		if so.sendOrSkip(models.ListenerArgs{
			Event: models.InternalDcpMutation{
				DcpMutation:    &event,
				Offset:         so.buildOffset(event.SeqNo),
				Xattrs:         xattrs,
				ScopeName:      scopeName,
				CollectionName: colName,
				EventTime:      eventTime,
			},
			InOSOSnapshot: so.inOSOSnapshot,
		}) {
			so.totalMutations.Add(1)
		}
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
		body, xattrs, outDatatype := so.decodeEventPayload(event.SeqNo, event.Value, event.Datatype)
		event.Value = body
		event.Datatype = outDatatype
		scopeName, colName := so.resolveScopeAndCollection(event.CollectionID)

		if so.sendOrSkip(models.ListenerArgs{
			Event: models.InternalDcpDeletion{
				DcpDeletion:    &event,
				Offset:         so.buildOffset(event.SeqNo),
				Xattrs:         xattrs,
				ScopeName:      scopeName,
				CollectionName: colName,
				EventTime:      eventTime,
			},
			InOSOSnapshot: so.inOSOSnapshot,
		}) {
			so.totalDeletions.Add(1)
		}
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
		scopeName, colName := so.resolveScopeAndCollection(event.CollectionID)

		if so.sendOrSkip(models.ListenerArgs{
			Event: models.InternalDcpExpiration{
				DcpExpiration:  &event,
				Offset:         so.buildOffset(event.SeqNo),
				ScopeName:      scopeName,
				CollectionName: colName,
				EventTime:      eventTime,
			},
			InOSOSnapshot: so.inOSOSnapshot,
		}) {
			so.totalExpirations.Add(1)
		}
	}
}

// nolint:staticcheck
func (so *observer) End(event models.DcpStreamEnd, err error) {
	so.inOSOSnapshot = false
	so.osoMaxSeqNo = 0

	if so.endClosed.Load() {
		return
	}

	so.endListener(models.DcpStreamEndContext{
		Event: event,
		Err:   err,
	})
}

func (so *observer) CreateCollection(event gocbcore.DcpCollectionCreation) {
	if !so.canForward(event.SeqNo, true) {
		return
	}

	if so.IsInSnapshotMarker(event.SeqNo) {
		colName := string(event.Key)
		if colName == "" {
			colName = so.convertToCollectionName(event.CollectionID)
		}
		so.sendOrSkip(models.ListenerArgs{
			Event: models.InternalDcpCollectionCreation{
				DcpCollectionCreation: &event,
				Offset:                so.buildOffset(event.SeqNo),
				ScopeName:             so.resolveScopeName(event.ScopeID),
				CollectionName:        colName,
			},
			InOSOSnapshot: so.inOSOSnapshot,
		})
	}
}

func (so *observer) DeleteCollection(event gocbcore.DcpCollectionDeletion) {
	if !so.canForward(event.SeqNo, true) {
		return
	}

	if so.IsInSnapshotMarker(event.SeqNo) {
		scopeName, colName := so.resolveScopeAndCollection(event.CollectionID)
		so.sendOrSkip(models.ListenerArgs{
			Event: models.InternalDcpCollectionDeletion{
				DcpCollectionDeletion: &event,
				Offset:                so.buildOffset(event.SeqNo),
				ScopeName:             scopeName,
				CollectionName:        colName,
			},
			InOSOSnapshot: so.inOSOSnapshot,
		})
	}
}

func (so *observer) FlushCollection(event gocbcore.DcpCollectionFlush) {
	if !so.canForward(event.SeqNo, true) {
		return
	}

	if so.IsInSnapshotMarker(event.SeqNo) {
		scopeName, colName := so.resolveScopeAndCollection(event.CollectionID)
		so.sendOrSkip(models.ListenerArgs{
			Event: models.InternalDcpCollectionFlush{
				DcpCollectionFlush: &event,
				Offset:             so.buildOffset(event.SeqNo),
				ScopeName:          scopeName,
				CollectionName:     colName,
			},
			InOSOSnapshot: so.inOSOSnapshot,
		})
	}
}

func (so *observer) CreateScope(event gocbcore.DcpScopeCreation) {
	if !so.canForward(event.SeqNo, true) {
		return
	}

	if so.IsInSnapshotMarker(event.SeqNo) {
		scopeName := string(event.Key)
		if scopeName == "" {
			scopeName = so.resolveScopeName(event.ScopeID)
		}
		so.sendOrSkip(models.ListenerArgs{
			Event: models.InternalDcpScopeCreation{
				DcpScopeCreation: &event,
				Offset:           so.buildOffset(event.SeqNo),
				ScopeName:        scopeName,
			},
			InOSOSnapshot: so.inOSOSnapshot,
		})
	}
}

func (so *observer) DeleteScope(event gocbcore.DcpScopeDeletion) {
	if !so.canForward(event.SeqNo, true) {
		return
	}

	if so.IsInSnapshotMarker(event.SeqNo) {
		so.sendOrSkip(models.ListenerArgs{
			Event: models.InternalDcpScopeDeletion{
				DcpScopeDeletion: &event,
				Offset:           so.buildOffset(event.SeqNo),
				ScopeName:        so.resolveScopeName(event.ScopeID),
			},
			InOSOSnapshot: so.inOSOSnapshot,
		})
	}
}

func (so *observer) ModifyCollection(event gocbcore.DcpCollectionModification) {
	if !so.canForward(event.SeqNo, true) {
		return
	}

	if so.IsInSnapshotMarker(event.SeqNo) {
		scopeName, colName := so.resolveScopeAndCollection(event.CollectionID)
		so.sendOrSkip(models.ListenerArgs{
			Event: models.InternalDcpCollectionModification{
				DcpCollectionModification: &event,
				Offset:                    so.buildOffset(event.SeqNo),
				ScopeName:                 scopeName,
				CollectionName:            colName,
			},
			InOSOSnapshot: so.inOSOSnapshot,
		})
	}
}

func (so *observer) OSOSnapshot(event gocbcore.DcpOSOSnapshot) {
	if so.closed.Load() {
		return
	}

	switch event.SnapshotType {
	case models.OSOSnapshotStart:
		so.inOSOSnapshot = true
		so.osoMaxSeqNo = 0
		so.currentSnapshot = nil
		logger.Log.Debug("oso snapshot started", "vbID", so.vbID)
		so.sendOrSkip(models.ListenerArgs{
			Event: models.InternalDcpOSOSnapshot{
				DcpOSOSnapshot: &event,
			},
			InOSOSnapshot: true,
		})
	case models.OSOSnapshotEnd:
		maxSeq := so.osoMaxSeqNo
		so.inOSOSnapshot = false
		so.osoMaxSeqNo = 0

		var endOffset *models.Offset
		if maxSeq > 0 {
			if !so.isActiveForSeqNo(maxSeq) {
				return
			}
			so.completeCatchupIfReached(maxSeq)
			so.currentSnapshot = &models.SnapshotMarker{
				StartSeqNo: maxSeq,
				EndSeqNo:   maxSeq,
			}
			endOffset = so.buildOffset(maxSeq)
		}

		logger.Log.Debug("oso snapshot ended", "vbID", so.vbID, "maxSeqNo", maxSeq)
		so.sendOrSkip(models.ListenerArgs{
			Event: models.InternalDcpOSOSnapshot{
				DcpOSOSnapshot: &event,
				Offset:         endOffset,
			},
		})
	default:
		logger.Log.Warn("unknown oso snapshot type", "vbID", so.vbID, "snapshotType", event.SnapshotType)
		so.sendOrSkip(models.ListenerArgs{
			Event: models.InternalDcpOSOSnapshot{
				DcpOSOSnapshot: &event,
			},
		})
	}
}

func (so *observer) SeqNoAdvanced(advanced gocbcore.DcpSeqNoAdvanced) {
	if so.inOSOSnapshot {
		if !so.canForward(advanced.SeqNo, true) {
			return
		}
		so.sendOrSkip(models.ListenerArgs{
			Event: models.InternalDcpSeqNoAdvance{
				DcpSeqNoAdvanced: &advanced,
				Offset:           so.buildOffset(advanced.SeqNo),
			},
			InOSOSnapshot: true,
		})
		return
	}

	if !so.canForward(advanced.SeqNo, false) {
		return
	}

	so.currentSnapshot = &models.SnapshotMarker{
		StartSeqNo: advanced.SeqNo,
		EndSeqNo:   advanced.SeqNo,
	}

	so.sendOrSkip(models.ListenerArgs{
		Event: models.InternalDcpSeqNoAdvance{
			DcpSeqNoAdvanced: &advanced,
			Offset:           so.buildOffset(advanced.SeqNo),
		},
	})
}

func (so *observer) SetMetricBase(mutations, deletions, expirations uint64) {
	if mutations > 0 {
		so.totalMutations.Add(mutations)
	}
	if deletions > 0 {
		so.totalDeletions.Add(deletions)
	}
	if expirations > 0 {
		so.totalExpirations.Add(expirations)
	}
}

func (so *observer) GetMetrics() *ObserverMetric {
	return &ObserverMetric{
		TotalMutations:   float64(so.totalMutations.Load()),
		TotalDeletions:   float64(so.totalDeletions.Load()),
		TotalExpirations: float64(so.totalExpirations.Load()),
	}
}

func (so *observer) GetPersistSeqNo() gocbcore.SeqNo {
	so.persistMu.RLock()
	seq := so.persistSeqNo
	so.persistMu.RUnlock()
	return seq
}

func (so *observer) SetPersistSeqNo(persistSeqNo gocbcore.SeqNo) {
	so.SetPersistSeqNoWithUUID(0, persistSeqNo)
}

// SetPersistSeqNoWithUUID updates the persisted seqNo watermark while tracking the
// failover branch vbUUID. Reports from retired branches are ignored so stale ObserveVb
// callbacks can never invalidate a freshly reopened stream; reports from a genuinely new
// branch wake and drop events from the old branch so dcpBufferQ never deadlocks.
func (so *observer) SetPersistSeqNoWithUUID(vbUUID gocbcore.VbUUID, persistSeqNo gocbcore.SeqNo) {
	if persistSeqNo == 0 && vbUUID == 0 {
		logger.Log.Trace("persist seqNo", "persistSeqNo", persistSeqNo, "vbID", so.vbID)
		return
	}

	so.persistMu.Lock()
	streamVbUUID := gocbcore.VbUUID(so.vbUUID.Load())

	if vbUUID != 0 {
		if _, retired := so.retiredVbUUIDs[vbUUID]; retired {
			so.persistMu.Unlock()
			return
		}
	}

	if vbUUID != 0 && streamVbUUID != 0 && vbUUID != streamVbUUID {
		so.branchInvalidated = true
		if vbUUID != so.persistVbUUID || persistSeqNo > so.persistSeqNo {
			so.persistVbUUID = vbUUID
			so.persistSeqNo = persistSeqNo
		}
		gen := so.streamGen
		handler := so.branchInvalidatedHandler
		so.persistMu.Unlock()
		so.notifyPersist()
		if handler != nil {
			handler(so.vbID, gen)
		}
		return
	}

	// Once the active stream branch has been invalidated by a newer failover branch,
	// never un-invalidate it or clobber the newer branch's watermark with a late report
	// for the old stream branch; SetVbUUID will clear invalidation when the stream reopens.
	if so.branchInvalidated {
		so.persistMu.Unlock()
		return
	}

	if vbUUID != 0 && vbUUID != so.persistVbUUID {
		so.persistVbUUID = vbUUID
		so.persistSeqNo = persistSeqNo
		so.persistMu.Unlock()
		so.notifyPersist()
		return
	}

	if persistSeqNo > so.persistSeqNo {
		so.persistSeqNo = persistSeqNo
		so.persistMu.Unlock()
		so.notifyPersist()
		return
	}
	so.persistMu.Unlock()
}

func (so *observer) retireFailoverAncestors(ancestors []gocbcore.FailoverEntry) {
	so.persistMu.Lock()
	if so.retiredVbUUIDs == nil {
		so.retiredVbUUIDs = make(map[gocbcore.VbUUID]struct{}, len(ancestors))
	}
	for _, entry := range ancestors {
		if entry.VbUUID != 0 {
			so.retiredVbUUIDs[entry.VbUUID] = struct{}{}
		}
	}
	so.persistMu.Unlock()
}

// nolint:staticcheck
func (so *observer) Close() {
	logger.Log.Debug("observer closing")
	so.closed.Store(true)
	so.closeOnce.Do(func() {
		close(so.closeCh)
	})
	logger.Log.Debug("observer closed")
}

func (so *observer) SetVbUUID(vbUUID gocbcore.VbUUID) {
	so.persistMu.Lock()
	so.streamGen++
	prev := gocbcore.VbUUID(so.vbUUID.Swap(uint64(vbUUID)))
	if prev != vbUUID {
		so.failoverLog.Store(nil)
	}
	if so.retiredVbUUIDs == nil {
		so.retiredVbUUIDs = make(map[gocbcore.VbUUID]struct{})
	}
	if prev != 0 && prev != vbUUID {
		so.retiredVbUUIDs[prev] = struct{}{}
	}
	if prev == 0 && so.persistVbUUID != 0 && so.persistVbUUID != vbUUID {
		so.retiredVbUUIDs[so.persistVbUUID] = struct{}{}
	}
	delete(so.retiredVbUUIDs, vbUUID)
	so.branchInvalidated = false
	// Always validate any previously cached watermark against the active stream branch,
	// including initial startup (prev == 0), while preserving watermarks already observed for vbUUID.
	if (prev != 0 && prev != vbUUID && so.persistVbUUID != vbUUID) ||
		(so.persistVbUUID != 0 && so.persistVbUUID != vbUUID) {
		so.persistSeqNo = 0
		so.persistVbUUID = vbUUID
	}
	so.persistMu.Unlock()
	so.notifyPersist()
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
		vbID:            vbID,
		latestSeqNo:     latestSeqNo,
		tracer:          tc,
		collectionIDs:   collectionIDs,
		listener:        listener,
		endListener:     endListener,
		config:          config,
		closeCh:         make(chan struct{}),
		persistNotifyCh: make(chan struct{}, 1),
	}
}
