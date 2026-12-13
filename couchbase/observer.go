package couchbase

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	dcp "github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/tracing"
	"github.com/couchbase/gocbcore/v10"
	"github.com/couchbase/gocbcore/v10/memd"
	"github.com/golang/snappy"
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

const (
	DefaultCollectionName = "_default"
	offsetSlabSize        = 64

	eventNameSnapshotMarker         = "DcpSnapshotMarker"
	eventNameMutation               = "InternalDcpMutation"
	eventNameDeletion               = "InternalDcpDeletion"
	eventNameExpiration             = "InternalDcpExpiration"
	eventNameCollectionCreation     = "InternalDcpCollectionCreation"
	eventNameCollectionDeletion     = "InternalDcpCollectionDeletion"
	eventNameCollectionFlush        = "InternalDcpCollectionFlush"
	eventNameScopeCreation          = "InternalDcpScopeCreation"
	eventNameScopeDeletion          = "InternalDcpScopeDeletion"
	eventNameCollectionModification = "InternalDcpCollectionModification"
	eventNameOSOSnapshot            = "InternalDcpOSOSnapshot"
	eventNameSeqNoAdvance           = "InternalDcpSeqNoAdvance"
)

type offsetEntry struct {
	offset models.Offset
	snap   models.SnapshotMarker
}

type ObserverMetricBaseSetter interface {
	SetMetricBase(mutations, deletions, expirations uint64)
}

type StreamOpenHandlerSetter interface {
	SetStreamOpenHandler(handler func(StreamOpenResult))
}

type BranchInvalidationHandlerSetter interface {
	SetBranchInvalidatedHandler(handler func(vbID uint16, streamGen uint64))
}

type EndTimeReachedHandlerSetter interface {
	SetEndTimeReachedHandler(handler func(vbID uint16))
}

type BranchInvalidationChecker interface {
	IsBranchInvalidatedAt(streamGen uint64) bool
}

type OffsetOrderChecker interface {
	IsStaleOffset(currentVbUUID gocbcore.VbUUID, currentSeqNo uint64, candidateVbUUID gocbcore.VbUUID, candidateSeqNo uint64) bool
}

// InFlightWaiter waits until any in-flight DCP observer callback that entered
// before Close() has exited its critical section.
type InFlightWaiter interface {
	WaitInFlight()
}

type streamAttemptBinder interface {
	bindStreamAttempt() (gocbcore.StreamObserver, uint64)
	setVbUUIDForAttempt(attemptGen uint64, vbUUID gocbcore.VbUUID) bool
	applyStreamOpenForAttempt(attemptGen uint64, entries []gocbcore.FailoverEntry, result StreamOpenResult) bool
	invalidateStreamAttempt(attemptGen uint64) bool
}

// TypedEventHandlers receives zero-allocation typed data events directly from
// an Observer without interface boxing or ListenerContext construction.
type TypedEventHandlers struct {
	OnMutation   func(ev *models.MutationEvent, inOSOSnapshot bool, snappyBuf *[]byte)
	OnDeletion   func(ev *models.DeletionEvent, inOSOSnapshot bool, snappyBuf *[]byte)
	OnExpiration func(ev *models.ExpirationEvent, inOSOSnapshot bool)
	PoolSnappy   bool
}

type TypedEventHandlersSetter interface {
	SetTypedEventHandlers(handlers TypedEventHandlers)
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
	observerLabels           *tracing.ObserverLabels
	listener                 func(args models.ListenerArgs)
	endListener              func(context models.DcpStreamEndContext)
	typedHandlers            TypedEventHandlers
	streamOpenHandler        func(StreamOpenResult)
	branchInvalidatedHandler func(vbID uint16, streamGen uint64)
	endTimeReachedHandler    func(vbID uint16)
	closeCh                  chan struct{}
	persistNotifyCh          chan struct{}
	offsetSlab               []offsetEntry
	offsetSlabIdx            int
	snappyBuf                []byte
	reusableMutation         models.MutationEvent
	reusableDeletion         models.DeletionEvent
	reusableExpiration       models.ExpirationEvent
	failoverLog              atomic.Pointer[[]gocbcore.FailoverEntry]
	vbUUID                   atomic.Uint64
	streamGenAtomic          atomic.Uint64
	persistSeqNoAtomic       atomic.Uint64
	latestSeqNo              atomic.Uint64
	totalMutations           atomic.Uint64
	totalDeletions           atomic.Uint64
	totalExpirations         atomic.Uint64
	persistSeqNo             gocbcore.SeqNo
	persistVbUUID            gocbcore.VbUUID
	activeEventVbUUID        gocbcore.VbUUID
	streamGen                uint64
	lastEventGen             uint64
	catchupSeqNo             uint64
	osoMaxSeqNo              uint64
	osoMinSkippedSeqNo       uint64
	persistMu                sync.RWMutex
	eventMu                  sync.Mutex
	catchupMu                sync.Mutex
	closeOnce                sync.Once
	vbID                     uint16
	isCatchupNeed            atomic.Bool
	branchInvalidated        bool
	branchInvalidatedAtomic  atomic.Bool
	inEvent                  bool
	inOSOSnapshot            bool
	osoEndTimeExceeded       bool
	hasTypedHandlers         bool
	closed                   atomic.Bool
	endClosed                atomic.Bool
	endTimeReached           atomic.Bool
}

func (so *observer) SetTypedEventHandlers(handlers TypedEventHandlers) {
	so.typedHandlers = handlers
	so.hasTypedHandlers = handlers.OnMutation != nil || handlers.OnDeletion != nil || handlers.OnExpiration != nil
}

func (so *observer) SetCollectionRegistry(registry *CollectionRegistry) {
	so.collectionRegistry = registry
}

func (so *observer) SetStreamOpenHandler(handler func(StreamOpenResult)) {
	so.persistMu.Lock()
	so.streamOpenHandler = handler
	so.persistMu.Unlock()
}

func (so *observer) SetBranchInvalidatedHandler(handler func(vbID uint16, streamGen uint64)) {
	so.persistMu.Lock()
	so.branchInvalidatedHandler = handler
	so.persistMu.Unlock()
}

func (so *observer) SetEndTimeReachedHandler(handler func(vbID uint16)) {
	so.persistMu.Lock()
	so.endTimeReachedHandler = handler
	so.persistMu.Unlock()
}

func (so *observer) IsBranchInvalidatedAt(streamGen uint64) bool {
	so.persistMu.RLock()
	invalidated := so.branchInvalidated && so.streamGen == streamGen
	so.persistMu.RUnlock()
	return invalidated
}

func (so *observer) OnStreamOpen(result StreamOpenResult) {
	if result.RolledBack && (result.LatestSeqNo != 0 || result.SeqNo == 0) {
		so.latestSeqNo.Store(uint64(result.LatestSeqNo))
	}
	so.persistMu.RLock()
	handler := so.streamOpenHandler
	so.persistMu.RUnlock()
	if handler != nil {
		handler(result)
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

func (so *observer) currentEventVbUUID() gocbcore.VbUUID {
	if so.inEvent {
		return so.activeEventVbUUID
	}
	return gocbcore.VbUUID(so.vbUUID.Load())
}

func (so *observer) isCurrentEventStale() bool {
	return so.closed.Load() || (so.inEvent && so.streamGenAtomic.Load() != so.lastEventGen)
}

func (so *observer) syncEventGenLocked(expectedGen uint64) bool {
	if so.lastEventGen != expectedGen {
		so.resetOSOStateLocked()
		so.currentSnapshot = nil
		so.lastEventGen = expectedGen
	}
	vbUUID := gocbcore.VbUUID(so.vbUUID.Load())
	if so.streamGenAtomic.Load() != expectedGen {
		return false
	}
	so.activeEventVbUUID = vbUUID
	so.inEvent = true
	return true
}

func (so *observer) leaveEvent() {
	so.inEvent = false
	so.eventMu.Unlock()
}

func (so *observer) buildOffset(seqNo uint64) *models.Offset {
	if so.offsetSlabIdx >= len(so.offsetSlab) {
		so.offsetSlab = make([]offsetEntry, offsetSlabSize)
		so.offsetSlabIdx = 0
	}
	entry := &so.offsetSlab[so.offsetSlabIdx]
	so.offsetSlabIdx++

	if so.currentSnapshot != nil {
		entry.snap = *so.currentSnapshot
	} else {
		entry.snap = models.SnapshotMarker{}
	}
	entry.offset = models.Offset{
		SnapshotMarker: &entry.snap,
		VbUUID:         so.currentEventVbUUID(),
		SeqNo:          seqNo,
		LatestSeqNo:    so.latestSeqNo.Load(),
	}
	return &entry.offset
}

func (so *observer) IsStaleOffset(
	currentVbUUID gocbcore.VbUUID,
	currentSeqNo uint64,
	candidateVbUUID gocbcore.VbUUID,
	candidateSeqNo uint64,
) bool {
	if candidateVbUUID != 0 {
		activeVbUUID := gocbcore.VbUUID(so.vbUUID.Load())
		if candidateVbUUID != activeVbUUID {
			so.persistMu.RLock()
			_, candRetired := so.retiredVbUUIDs[candidateVbUUID]
			so.persistMu.RUnlock()
			if candRetired {
				return true
			}
		}
	}
	if currentVbUUID == candidateVbUUID {
		return currentSeqNo > candidateSeqNo
	}
	if logPtr := so.failoverLog.Load(); logPtr != nil && len(*logPtr) >= 2 {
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
		if curIdx != -1 && candIdx != -1 {
			return curIdx < candIdx
		}
	}
	if candidateVbUUID != 0 {
		so.persistMu.RLock()
		_, candRetired := so.retiredVbUUIDs[candidateVbUUID]
		_, curRetired := so.retiredVbUUIDs[currentVbUUID]
		so.persistMu.RUnlock()
		if candRetired && !curRetired {
			return true
		}
	}
	return false
}

func (so *observer) notifyPersist() {
	select {
	case so.persistNotifyCh <- struct{}{}:
	default:
	}
}

func (so *observer) SetCatchup(seqNo gocbcore.SeqNo) {
	so.catchupMu.Lock()
	so.catchupSeqNo = uint64(seqNo)
	so.isCatchupNeed.Store(true)
	so.catchupMu.Unlock()
}

func (so *observer) checkPersistSeqNoAt(seqNo uint64, expectedGen uint64) (ready bool, drop bool) {
	if so.closed.Load() || so.endTimeReached.Load() || so.branchInvalidatedAtomic.Load() || so.streamGenAtomic.Load() != expectedGen {
		return true, true
	}

	pSeq := so.persistSeqNoAtomic.Load()
	if so.endTimeReached.Load() || so.branchInvalidatedAtomic.Load() || so.streamGenAtomic.Load() != expectedGen {
		return true, true
	}
	return seqNo <= pSeq, false
}

func (so *observer) needCatchup(seqNo uint64) bool {
	if !so.isCatchupNeed.Load() {
		return false
	}

	so.catchupMu.Lock()
	defer so.catchupMu.Unlock()

	if !so.isCatchupNeed.Load() {
		return false
	}

	// During an OSO snapshot items arrive out of seqNo order, so seeing a high
	// seqNo does not imply lower seqNos have passed; keep catchup active until
	// the OSO snapshot completes.
	if so.inOSOSnapshot {
		return seqNo <= so.catchupSeqNo
	}

	if seqNo >= so.catchupSeqNo {
		so.isCatchupNeed.Store(false)
		logger.Log.Info("catchup completed", "vbID", so.vbID)
		return seqNo == so.catchupSeqNo
	}

	return true
}

func (so *observer) completeCatchupIfReached(seqNo uint64) {
	if !so.isCatchupNeed.Load() {
		return
	}

	so.catchupMu.Lock()
	defer so.catchupMu.Unlock()

	if so.isCatchupNeed.Load() && seqNo >= so.catchupSeqNo {
		so.isCatchupNeed.Store(false)
		logger.Log.Info("catchup completed", "vbID", so.vbID)
	}
}

func (so *observer) waitRollbackMitigation(seqNo uint64, expectedGen uint64) bool {
	if ready, drop := so.checkPersistSeqNoAt(seqNo, expectedGen); ready {
		return !drop
	}

	sleepInterval := so.config.RollbackMitigation.Interval / 5
	if sleepInterval <= 0 {
		sleepInterval = time.Millisecond
	}

	timer := time.NewTimer(sleepInterval)
	defer timer.Stop()

	for {
		if ready, drop := so.checkPersistSeqNoAt(seqNo, expectedGen); ready {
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

func (so *observer) isActiveForSeqNoAt(seqNo uint64, expectedGen uint64) bool {
	if so.closed.Load() || so.endTimeReached.Load() || so.streamGenAtomic.Load() != expectedGen {
		return false
	}

	if !so.config.RollbackMitigation.Disabled {
		if !so.waitRollbackMitigation(seqNo, expectedGen) {
			return false
		}
		if so.closed.Load() || so.endTimeReached.Load() || so.streamGenAtomic.Load() != expectedGen {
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

func (so *observer) recordOSOSkippedSeqNo(seqNo uint64) {
	if so.inOSOSnapshot && seqNo > 0 && (so.osoMinSkippedSeqNo == 0 || seqNo < so.osoMinSkippedSeqNo) {
		so.osoMinSkippedSeqNo = seqNo
	}
}

func (so *observer) resetOSOStateLocked() {
	so.inOSOSnapshot = false
	so.osoMaxSeqNo = 0
	so.osoMinSkippedSeqNo = 0
	so.osoEndTimeExceeded = false
}

// enterEventAt acquires eventMu after rollback mitigation wait completes and
// verifies the bound stream generation is unchanged, returning false if the event
// must be dropped (closed, invalidated, or superseded by End/SetVbUUID/reopen).
func (so *observer) enterEventAt(seqNo uint64, isControl bool, expectedGen uint64) bool {
	if !so.isActiveForSeqNoAt(seqNo, expectedGen) {
		return false
	}

	so.eventMu.Lock()
	if so.closed.Load() || so.branchInvalidatedAtomic.Load() || so.streamGenAtomic.Load() != expectedGen {
		so.eventMu.Unlock()
		return false
	}
	if so.endTimeReached.Load() {
		so.recordOSOSkippedSeqNo(seqNo)
		so.eventMu.Unlock()
		return false
	}
	if !so.syncEventGenLocked(expectedGen) {
		so.eventMu.Unlock()
		return false
	}

	if isControl {
		so.recordOSOSeqNo(seqNo)
	} else if so.needCatchup(seqNo) {
		so.recordOSOSeqNo(seqNo)
		so.leaveEvent()
		return false
	}
	return true
}

func (so *observer) notifyEndTimeReached() {
	if so.closed.Load() {
		return
	}
	if so.endTimeReached.CompareAndSwap(false, true) {
		so.notifyPersist()
		if so.closed.Load() {
			return
		}
		so.persistMu.RLock()
		handler := so.endTimeReachedHandler
		so.persistMu.RUnlock()
		if handler != nil {
			handler(so.vbID)
		}
	}
}

func (so *observer) isBeforeSkipWindow(eventTime time.Time) bool {
	if so.config.Dcp.Listener.SkipUntil == nil {
		return false
	}
	return so.config.Dcp.Listener.SkipUntil.After(eventTime)
}

func (so *observer) shouldFilterEventByTime(seqNo uint64, eventTime time.Time) bool {
	if so.endTimeReached.Load() {
		so.recordOSOSkippedSeqNo(seqNo)
		return true
	}

	if so.isBeforeSkipWindow(eventTime) {
		if so.inOSOSnapshot {
			so.recordOSOSeqNo(seqNo)
		}
		return true
	}

	if so.config.Checkpoint.StartTime != nil && so.config.Checkpoint.StartTime.After(eventTime) {
		if so.inOSOSnapshot {
			so.recordOSOSeqNo(seqNo)
		} else if so.currentSnapshot != nil {
			so.sendOrSkip(models.ListenerArgs{
				Event: models.DcpSeqNoAdvanced{
					DcpSeqNoAdvanced: &gocbcore.DcpSeqNoAdvanced{
						VbID:  so.vbID,
						SeqNo: seqNo,
					},
					Offset: so.buildOffset(seqNo),
				},
				InOSOSnapshot: false,
			}, eventNameSeqNoAdvance)
		}
		return true
	}

	if so.config.Dcp.EndTime != nil && eventTime.After(*so.config.Dcp.EndTime) {
		if so.inOSOSnapshot {
			so.recordOSOSkippedSeqNo(seqNo)
			so.osoEndTimeExceeded = true
		} else {
			so.notifyEndTimeReached()
		}
		return true
	}

	return false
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

func (so *observer) sendOrSkip(args models.ListenerArgs, eventName string) bool {
	if so.isCurrentEventStale() {
		return false
	}

	if so.tracer == nil || so.tracer.IsNoop() {
		so.listener(args)
		return true
	}

	labels := so.observerLabels
	if labels == nil {
		labels = tracing.NewObserverLabels(so.vbID, so.collectionIDs)
		so.observerLabels = labels
	}

	opTrace := so.tracer.StartOpTelemeteryHandler(
		"go-dcp-observer",
		eventName,
		tracing.RequestSpanContext{RefCtx: context.Background(), Value: eventName},
		labels,
	)

	args.TraceContext = opTrace.RootContext()

	so.listener(args)

	opTrace.Finish()
	return true
}

func (so *observer) SnapshotMarker(event models.DcpSnapshotMarker) {
	so.snapshotMarkerAt(event, so.streamGenAtomic.Load())
}

func (so *observer) snapshotMarkerAt(event models.DcpSnapshotMarker, expectedGen uint64) {
	if !so.enterEventAt(event.StartSeqNo, true, expectedGen) {
		return
	}
	defer so.leaveEvent()

	so.resetOSOStateLocked()
	so.currentSnapshot = &models.SnapshotMarker{
		StartSeqNo: event.StartSeqNo,
		EndSeqNo:   event.EndSeqNo,
	}

	so.sendOrSkip(models.ListenerArgs{
		Event: event,
	}, eventNameSnapshotMarker)
}

func (so *observer) IsInSnapshotMarker(seqNo uint64) bool {
	if so.inOSOSnapshot {
		return true
	}

	isIn := so.currentSnapshot != nil &&
		seqNo >= so.currentSnapshot.StartSeqNo && seqNo <= so.currentSnapshot.EndSeqNo

	if !isIn {
		logger.Log.Error("seqNo not in snapshot, invalidating stream branch for reopen", "seqNo", seqNo, "vbID", so.vbID)
		so.persistMu.Lock()
		so.branchInvalidated = true
		so.branchInvalidatedAtomic.Store(true)
		so.persistSeqNoAtomic.Store(0)
		gen := so.streamGen
		handler := so.branchInvalidatedHandler
		so.persistMu.Unlock()
		so.notifyPersist()
		if handler != nil && !so.closed.Load() {
			handler(so.vbID, gen)
		}
		return false
	}

	return true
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

func (so *observer) buildEventOffset(seqNo uint64) models.EventOffset {
	var startSeqNo, endSeqNo uint64
	if so.currentSnapshot != nil {
		startSeqNo = so.currentSnapshot.StartSeqNo
		endSeqNo = so.currentSnapshot.EndSeqNo
	}
	return models.EventOffset{
		StartSeqNo:  startSeqNo,
		EndSeqNo:    endSeqNo,
		VbUUID:      so.currentEventVbUUID(),
		SeqNo:       seqNo,
		LatestSeqNo: so.latestSeqNo.Load(),
	}
}

func (so *observer) decodeTypedPayload(seqNo uint64, value []byte, datatype uint8) ([]byte, []byte, uint8, *[]byte) {
	if so.typedHandlers.PoolSnappy {
		var pooledBuf *[]byte
		var dst []byte
		if (datatype&uint8(memd.DatatypeFlagCompressed)) != 0 && len(value) > 0 {
			sizeHint := 4 * 1024
			if decLen, lErr := snappy.DecodedLen(value); lErr == nil && decLen > 0 && decLen <= maxDecodedDcpPayloadSize {
				sizeHint = decLen
			}
			pooledBuf = AcquireSnappyBufferForSize(sizeHint)
			dst = *pooledBuf
		}
		body, xattrRaw, outDT, usedBuf, usedComp, err := decodeDcpPayloadZeroCopy(value, datatype, dst)
		if err != nil {
			ReleaseSnappyBuffer(pooledBuf)
			logger.Log.Error(
				"error while decoding dcp payload",
				"vbID", so.vbID,
				"seqNo", seqNo,
				"datatype", datatype,
				"error", err,
			)
			return value, nil, datatype, nil
		}
		if usedComp && pooledBuf != nil {
			*pooledBuf = usedBuf
			return body, xattrRaw, outDT, pooledBuf
		}
		ReleaseSnappyBuffer(pooledBuf)
		return body, xattrRaw, outDT, nil
	}

	body, xattrRaw, outDT, usedBuf, usedComp, err := decodeDcpPayloadZeroCopy(value, datatype, so.snappyBuf)
	if err != nil {
		logger.Log.Error(
			"error while decoding dcp payload",
			"vbID", so.vbID,
			"seqNo", seqNo,
			"datatype", datatype,
			"error", err,
		)
		return value, nil, datatype, nil
	}
	if usedComp && cap(usedBuf) <= maxPooledSnappyBufCap {
		so.snappyBuf = usedBuf
	}
	return body, xattrRaw, outDT, nil
}

func (so *observer) startActiveTrace(eventName string) func() {
	if so.tracer == nil || so.tracer.IsNoop() {
		return nil
	}
	labels := so.observerLabels
	if labels == nil {
		labels = tracing.NewObserverLabels(so.vbID, so.collectionIDs)
		so.observerLabels = labels
	}
	opTrace := so.tracer.StartOpTelemeteryHandler(
		"go-dcp-observer",
		eventName,
		tracing.RequestSpanContext{RefCtx: context.Background(), Value: eventName},
		labels,
	)
	return opTrace.Finish
}

type preparedTypedPayload struct {
	body      []byte
	xattrRaw  []byte
	pooledBuf *[]byte
	offset    models.EventOffset
	scopeName string
	colName   string
	datatype  uint8
	ok        bool
}

func (so *observer) prepareTypedPayload(seqNo uint64, value []byte, datatype uint8, collectionID uint32) preparedTypedPayload {
	if so.closed.Load() {
		return preparedTypedPayload{}
	}
	body, xattrRaw, outDT, pooledBuf := so.decodeTypedPayload(seqNo, value, datatype)
	if so.isCurrentEventStale() {
		ReleaseSnappyBuffer(pooledBuf)
		return preparedTypedPayload{}
	}
	scope, col := so.resolveScopeAndCollection(collectionID)
	return preparedTypedPayload{
		body:      body,
		xattrRaw:  xattrRaw,
		pooledBuf: pooledBuf,
		offset:    so.buildEventOffset(seqNo),
		scopeName: scope,
		colName:   col,
		datatype:  outDT,
		ok:        true,
	}
}

//nolint:dupl // mutation and deletion operate on distinct concrete types to stay zero-alloc
func (so *observer) handleTypedMutation(event gocbcore.DcpMutation, eventTime time.Time) {
	p := so.prepareTypedPayload(event.SeqNo, event.Value, event.Datatype, event.CollectionID)
	if !p.ok {
		return
	}
	event.Value, event.Datatype = p.body, p.datatype
	m := &so.reusableMutation
	*m = models.MutationEvent{DcpMutation: event, EventTime: eventTime, Offset: p.offset, ScopeName: p.scopeName, CollectionName: p.colName}
	m.SetRawXattrs(p.xattrRaw)
	m.SetInOSOSnapshot(so.inOSOSnapshot)

	finish := so.startActiveTrace(eventNameMutation)
	so.typedHandlers.OnMutation(m, so.inOSOSnapshot, p.pooledBuf)
	if finish != nil {
		finish()
	}
	m.Key, m.Value = nil, nil
	m.SetRawXattrs(nil)
	so.totalMutations.Add(1)
}

//nolint:dupl // mutation and deletion operate on distinct concrete types to stay zero-alloc
func (so *observer) handleTypedDeletion(event gocbcore.DcpDeletion, eventTime time.Time) {
	p := so.prepareTypedPayload(event.SeqNo, event.Value, event.Datatype, event.CollectionID)
	if !p.ok {
		return
	}
	event.Value, event.Datatype = p.body, p.datatype
	d := &so.reusableDeletion
	*d = models.DeletionEvent{DcpDeletion: event, EventTime: eventTime, Offset: p.offset, ScopeName: p.scopeName, CollectionName: p.colName}
	d.SetRawXattrs(p.xattrRaw)
	d.SetInOSOSnapshot(so.inOSOSnapshot)

	finish := so.startActiveTrace(eventNameDeletion)
	so.typedHandlers.OnDeletion(d, so.inOSOSnapshot, p.pooledBuf)
	if finish != nil {
		finish()
	}
	d.Key, d.Value = nil, nil
	d.SetRawXattrs(nil)
	so.totalDeletions.Add(1)
}

func (so *observer) handleTypedExpiration(event gocbcore.DcpExpiration, eventTime time.Time) {
	if so.isCurrentEventStale() {
		return
	}
	scopeName, colName := so.resolveScopeAndCollection(event.CollectionID)

	so.reusableExpiration = models.ExpirationEvent{
		DcpExpiration:  event,
		EventTime:      eventTime,
		Offset:         so.buildEventOffset(event.SeqNo),
		ScopeName:      scopeName,
		CollectionName: colName,
	}
	so.reusableExpiration.SetInOSOSnapshot(so.inOSOSnapshot)

	finishTrace := so.startActiveTrace(eventNameExpiration)
	so.typedHandlers.OnExpiration(&so.reusableExpiration, so.inOSOSnapshot)
	if finishTrace != nil {
		finishTrace()
	}

	so.reusableExpiration.Key = nil
	so.totalExpirations.Add(1)
}

//go:noinline
func (so *observer) handleLegacyMutation(event gocbcore.DcpMutation, eventTime time.Time) {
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
	}, eventNameMutation) {
		so.totalMutations.Add(1)
	}
}

//go:noinline
func (so *observer) handleLegacyDeletion(event gocbcore.DcpDeletion, eventTime time.Time) {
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
	}, eventNameDeletion) {
		so.totalDeletions.Add(1)
	}
}

//go:noinline
func (so *observer) handleLegacyExpiration(event gocbcore.DcpExpiration, eventTime time.Time) {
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
	}, eventNameExpiration) {
		so.totalExpirations.Add(1)
	}
}

func casToEventTime(cas uint64) time.Time {
	return time.Unix(int64(cas/1_000_000_000), int64(cas%1_000_000_000))
}

func (so *observer) Mutation(event gocbcore.DcpMutation) {
	so.mutationAt(event, so.streamGenAtomic.Load())
}

func (so *observer) skipMetadataEvent(seqNo uint64) {
	if so.inOSOSnapshot {
		so.recordOSOSeqNo(seqNo)
		return
	}
	if so.IsInSnapshotMarker(seqNo) {
		so.sendOrSkip(models.ListenerArgs{
			Event: models.DcpSeqNoAdvanced{
				DcpSeqNoAdvanced: &gocbcore.DcpSeqNoAdvanced{
					VbID:  so.vbID,
					SeqNo: seqNo,
				},
				Offset:   so.buildOffset(seqNo),
				NonDirty: true,
			},
			InOSOSnapshot: false,
		}, eventNameSeqNoAdvance)
	}
}

func (so *observer) mutationAt(event gocbcore.DcpMutation, expectedGen uint64) {
	if !so.enterEventAt(event.SeqNo, false, expectedGen) {
		return
	}
	defer so.leaveEvent()

	if helpers.HasMetadataPrefix(event.Key) {
		so.skipMetadataEvent(event.SeqNo)
		return
	}

	eventTime := casToEventTime(event.Cas)
	if so.shouldFilterEventByTime(event.SeqNo, eventTime) {
		return
	}
	so.recordOSOSeqNo(event.SeqNo)

	if so.IsInSnapshotMarker(event.SeqNo) {
		if so.hasTypedHandlers && so.typedHandlers.OnMutation != nil {
			so.handleTypedMutation(event, eventTime)
			return
		}
		so.handleLegacyMutation(event, eventTime)
	}
}

func (so *observer) Deletion(event gocbcore.DcpDeletion) {
	so.deletionAt(event, so.streamGenAtomic.Load())
}

func (so *observer) deletionAt(event gocbcore.DcpDeletion, expectedGen uint64) {
	if !so.enterEventAt(event.SeqNo, false, expectedGen) {
		return
	}
	defer so.leaveEvent()

	if helpers.HasMetadataPrefix(event.Key) {
		so.skipMetadataEvent(event.SeqNo)
		return
	}

	eventTime := casToEventTime(event.Cas)
	if so.shouldFilterEventByTime(event.SeqNo, eventTime) {
		return
	}
	so.recordOSOSeqNo(event.SeqNo)

	if so.IsInSnapshotMarker(event.SeqNo) {
		if so.hasTypedHandlers && so.typedHandlers.OnDeletion != nil {
			so.handleTypedDeletion(event, eventTime)
			return
		}
		so.handleLegacyDeletion(event, eventTime)
	}
}

func (so *observer) Expiration(event gocbcore.DcpExpiration) {
	so.expirationAt(event, so.streamGenAtomic.Load())
}

func (so *observer) expirationAt(event gocbcore.DcpExpiration, expectedGen uint64) {
	if !so.enterEventAt(event.SeqNo, false, expectedGen) {
		return
	}
	defer so.leaveEvent()

	if helpers.HasMetadataPrefix(event.Key) {
		so.skipMetadataEvent(event.SeqNo)
		return
	}

	eventTime := casToEventTime(event.Cas)
	if so.shouldFilterEventByTime(event.SeqNo, eventTime) {
		return
	}
	so.recordOSOSeqNo(event.SeqNo)

	if so.IsInSnapshotMarker(event.SeqNo) {
		if so.hasTypedHandlers && so.typedHandlers.OnExpiration != nil {
			so.handleTypedExpiration(event, eventTime)
			return
		}
		so.handleLegacyExpiration(event, eventTime)
	}
}

func (so *observer) End(event models.DcpStreamEnd, err error) {
	so.endAt(event, err, 0)
}

func (so *observer) endAt(event models.DcpStreamEnd, err error, expectedGen uint64) {
	// Invalidate the ended stream generation before clearing per-stream state so
	// any concurrent dcpProc callback wakes from waitRollbackMitigation and drops
	// instead of panicking on OSO state or emitting stale events under a reopened VbUUID.
	// If expectedGen is non-zero and already superseded by a newer stream attempt, drop
	// this stale End completely so it cannot disrupt the active stream.
	so.persistMu.Lock()
	if expectedGen != 0 && so.streamGen != expectedGen {
		so.persistMu.Unlock()
		return
	}
	so.streamGen++
	endedGen := so.streamGen
	so.streamGenAtomic.Store(endedGen)
	so.branchInvalidated = true
	so.branchInvalidatedAtomic.Store(true)
	so.persistMu.Unlock()
	so.notifyPersist()

	so.eventMu.Lock()
	if so.streamGenAtomic.Load() == endedGen {
		so.resetOSOStateLocked()
		so.currentSnapshot = nil
	}
	so.eventMu.Unlock()

	if so.endClosed.Load() || so.streamGenAtomic.Load() != endedGen {
		return
	}

	so.endListener(models.DcpStreamEndContext{
		Event: event,
		Err:   err,
	})
}

func (so *observer) CreateCollection(event gocbcore.DcpCollectionCreation) {
	so.createCollectionAt(event, so.streamGenAtomic.Load())
}

func (so *observer) createCollectionAt(event gocbcore.DcpCollectionCreation, expectedGen uint64) {
	if !so.enterEventAt(event.SeqNo, true, expectedGen) {
		return
	}
	defer so.leaveEvent()

	if so.IsInSnapshotMarker(event.SeqNo) {
		colName := string(event.Key)
		if colName == "" {
			colName = so.convertToCollectionName(event.CollectionID)
		}
		if so.collectionRegistry != nil {
			so.collectionRegistry.RegisterCollectionMeta(event.ScopeID, event.CollectionID, colName, event.Ttl, event.ManifestUID)
		}
		so.sendOrSkip(models.ListenerArgs{
			Event: models.InternalDcpCollectionCreation{
				DcpCollectionCreation: &event,
				Offset:                so.buildOffset(event.SeqNo),
				ScopeName:             so.resolveScopeName(event.ScopeID),
				CollectionName:        colName,
			},
			InOSOSnapshot: so.inOSOSnapshot,
		}, eventNameCollectionCreation)
	}
}

func (so *observer) DeleteCollection(event gocbcore.DcpCollectionDeletion) {
	so.deleteCollectionAt(event, so.streamGenAtomic.Load())
}

func (so *observer) deleteCollectionAt(event gocbcore.DcpCollectionDeletion, expectedGen uint64) {
	if !so.enterEventAt(event.SeqNo, true, expectedGen) {
		return
	}
	defer so.leaveEvent()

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
		}, eventNameCollectionDeletion)
	}
}

func (so *observer) FlushCollection(event gocbcore.DcpCollectionFlush) {
	so.flushCollectionAt(event, so.streamGenAtomic.Load())
}

func (so *observer) flushCollectionAt(event gocbcore.DcpCollectionFlush, expectedGen uint64) {
	if !so.enterEventAt(event.SeqNo, true, expectedGen) {
		return
	}
	defer so.leaveEvent()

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
		}, eventNameCollectionFlush)
	}
}

func (so *observer) CreateScope(event gocbcore.DcpScopeCreation) {
	so.createScopeAt(event, so.streamGenAtomic.Load())
}

func (so *observer) createScopeAt(event gocbcore.DcpScopeCreation, expectedGen uint64) {
	if !so.enterEventAt(event.SeqNo, true, expectedGen) {
		return
	}
	defer so.leaveEvent()

	if so.IsInSnapshotMarker(event.SeqNo) {
		scopeName := string(event.Key)
		if scopeName == "" {
			scopeName = so.resolveScopeName(event.ScopeID)
		}
		if so.collectionRegistry != nil {
			so.collectionRegistry.RegisterScopeName(event.ScopeID, scopeName, event.ManifestUID)
		}
		so.sendOrSkip(models.ListenerArgs{
			Event: models.InternalDcpScopeCreation{
				DcpScopeCreation: &event,
				Offset:           so.buildOffset(event.SeqNo),
				ScopeName:        scopeName,
			},
			InOSOSnapshot: so.inOSOSnapshot,
		}, eventNameScopeCreation)
	}
}

func (so *observer) DeleteScope(event gocbcore.DcpScopeDeletion) {
	so.deleteScopeAt(event, so.streamGenAtomic.Load())
}

func (so *observer) deleteScopeAt(event gocbcore.DcpScopeDeletion, expectedGen uint64) {
	if !so.enterEventAt(event.SeqNo, true, expectedGen) {
		return
	}
	defer so.leaveEvent()

	if so.IsInSnapshotMarker(event.SeqNo) {
		so.sendOrSkip(models.ListenerArgs{
			Event: models.InternalDcpScopeDeletion{
				DcpScopeDeletion: &event,
				Offset:           so.buildOffset(event.SeqNo),
				ScopeName:        so.resolveScopeName(event.ScopeID),
			},
			InOSOSnapshot: so.inOSOSnapshot,
		}, eventNameScopeDeletion)
	}
}

func (so *observer) ModifyCollection(event gocbcore.DcpCollectionModification) {
	so.modifyCollectionAt(event, so.streamGenAtomic.Load())
}

func (so *observer) modifyCollectionAt(event gocbcore.DcpCollectionModification, expectedGen uint64) {
	if !so.enterEventAt(event.SeqNo, true, expectedGen) {
		return
	}
	defer so.leaveEvent()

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
		}, eventNameCollectionModification)
	}
}

func (so *observer) OSOSnapshot(event gocbcore.DcpOSOSnapshot) {
	so.osoSnapshotAt(event, so.streamGenAtomic.Load())
}

func (so *observer) osoSnapshotAt(event gocbcore.DcpOSOSnapshot, gen uint64) {
	if so.closed.Load() || so.endTimeReached.Load() || so.branchInvalidatedAtomic.Load() || so.streamGenAtomic.Load() != gen {
		return
	}

	switch event.SnapshotType {
	case models.OSOSnapshotStart:
		so.eventMu.Lock()
		if so.closed.Load() || so.endTimeReached.Load() || so.branchInvalidatedAtomic.Load() || !so.syncEventGenLocked(gen) {
			so.eventMu.Unlock()
			return
		}
		defer so.leaveEvent()
		so.resetOSOStateLocked()
		so.inOSOSnapshot = true
		so.currentSnapshot = nil
		logger.Log.Debug("oso snapshot started", "vbID", so.vbID)
		so.sendOrSkip(models.ListenerArgs{
			Event: models.InternalDcpOSOSnapshot{
				DcpOSOSnapshot: &event,
			},
			InOSOSnapshot: true,
		}, eventNameOSOSnapshot)
	case models.OSOSnapshotEnd:
		so.handleOSOSnapshotEndAt(event, gen)
	default:
		so.eventMu.Lock()
		if so.closed.Load() || so.endTimeReached.Load() || so.branchInvalidatedAtomic.Load() || !so.syncEventGenLocked(gen) {
			so.eventMu.Unlock()
			return
		}
		defer so.leaveEvent()
		logger.Log.Warn("unknown oso snapshot type", "vbID", so.vbID, "snapshotType", event.SnapshotType)
		so.sendOrSkip(models.ListenerArgs{
			Event: models.InternalDcpOSOSnapshot{
				DcpOSOSnapshot: &event,
			},
		}, eventNameOSOSnapshot)
	}
}

func (so *observer) handleOSOSnapshotEndAt(event gocbcore.DcpOSOSnapshot, gen uint64) {
	so.eventMu.Lock()
	if so.closed.Load() || so.endTimeReached.Load() || so.branchInvalidatedAtomic.Load() || so.streamGenAtomic.Load() != gen {
		so.eventMu.Unlock()
		return
	}
	if so.lastEventGen != gen {
		so.resetOSOStateLocked()
		so.currentSnapshot = nil
		so.lastEventGen = gen
	}
	maxSeq := so.osoMaxSeqNo
	minSkipped := so.osoMinSkippedSeqNo
	endTimeExceeded := so.osoEndTimeExceeded
	so.resetOSOStateLocked()
	so.eventMu.Unlock()

	// Never advance the post-OSO checkpoint to or past an undelivered event
	// filtered out by EndTime or SkipUntil.
	if minSkipped > 0 && maxSeq >= minSkipped {
		maxSeq = minSkipped - 1
	}

	if maxSeq > 0 {
		if !so.isActiveForSeqNoAt(maxSeq, gen) {
			return
		}
	}

	so.eventMu.Lock()
	if so.closed.Load() || so.endTimeReached.Load() || so.branchInvalidatedAtomic.Load() || !so.syncEventGenLocked(gen) {
		so.eventMu.Unlock()
		return
	}

	var endOffset *models.Offset
	if maxSeq > 0 {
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
	}, eventNameOSOSnapshot)
	so.leaveEvent()

	if endTimeExceeded {
		so.notifyEndTimeReached()
	}
}

func (so *observer) SeqNoAdvanced(advanced gocbcore.DcpSeqNoAdvanced) {
	so.seqNoAdvancedAt(advanced, so.streamGenAtomic.Load())
}

func (so *observer) seqNoAdvancedAt(advanced gocbcore.DcpSeqNoAdvanced, expectedGen uint64) {
	so.eventMu.Lock()
	inOSO := so.inOSOSnapshot && so.lastEventGen == expectedGen
	so.eventMu.Unlock()

	if !so.enterEventAt(advanced.SeqNo, inOSO, expectedGen) {
		return
	}
	defer so.leaveEvent()

	if so.inOSOSnapshot {
		so.sendOrSkip(models.ListenerArgs{
			Event: models.InternalDcpSeqNoAdvance{
				DcpSeqNoAdvanced: &advanced,
				Offset:           so.buildOffset(advanced.SeqNo),
			},
			InOSOSnapshot: true,
		}, eventNameSeqNoAdvance)
		return
	}

	if so.currentSnapshot != nil &&
		advanced.SeqNo >= so.currentSnapshot.StartSeqNo &&
		advanced.SeqNo < so.currentSnapshot.EndSeqNo {
		so.currentSnapshot = &models.SnapshotMarker{
			StartSeqNo: so.currentSnapshot.StartSeqNo,
			EndSeqNo:   so.currentSnapshot.EndSeqNo,
		}
	} else {
		so.currentSnapshot = &models.SnapshotMarker{
			StartSeqNo: advanced.SeqNo,
			EndSeqNo:   advanced.SeqNo,
		}
	}

	so.sendOrSkip(models.ListenerArgs{
		Event: models.InternalDcpSeqNoAdvance{
			DcpSeqNoAdvanced: &advanced,
			Offset:           so.buildOffset(advanced.SeqNo),
		},
	}, eventNameSeqNoAdvance)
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

	if vbUUID != 0 && vbUUID != streamVbUUID {
		if _, retired := so.retiredVbUUIDs[vbUUID]; retired {
			so.persistMu.Unlock()
			return
		}
	}

	if vbUUID != 0 && streamVbUUID != 0 && vbUUID != streamVbUUID {
		so.branchInvalidated = true
		so.branchInvalidatedAtomic.Store(true)
		so.persistSeqNoAtomic.Store(0)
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
		so.persistSeqNoAtomic.Store(uint64(persistSeqNo))
		so.persistMu.Unlock()
		so.notifyPersist()
		return
	}

	if persistSeqNo > so.persistSeqNo {
		so.persistSeqNo = persistSeqNo
		so.persistSeqNoAtomic.Store(uint64(persistSeqNo))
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

func (so *observer) Close() {
	logger.Log.Debug("observer closing")
	so.closed.Store(true)
	so.closeOnce.Do(func() {
		close(so.closeCh)
	})
	logger.Log.Debug("observer closed")
}

// WaitInFlight blocks until any observer event callback that acquired eventMu
// before Close() has exited its critical section.
func (so *observer) WaitInFlight() {
	so.eventMu.Lock()
	so.eventMu.Unlock() //nolint:staticcheck // intentional barrier to drain in-flight event callbacks
}

func (so *observer) applyVbUUIDLocked(vbUUID gocbcore.VbUUID) {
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
	delete(so.retiredVbUUIDs, vbUUID)
	so.branchInvalidated = false
	// Always validate any previously cached watermark against the active stream branch,
	// including initial startup (prev == 0), while preserving watermarks already observed for vbUUID.
	// Do NOT blindly retire so.persistVbUUID when prev == 0 because RollbackMitigation may have
	// already observed a newer post-failover branch before a stale initial OpenStream completed;
	// genuine failover ancestors are retired explicitly via retireFailoverAncestors(entries[1:]).
	if (prev != 0 && prev != vbUUID && so.persistVbUUID != vbUUID) ||
		(so.persistVbUUID != 0 && so.persistVbUUID != vbUUID) {
		so.persistSeqNo = 0
		so.persistVbUUID = vbUUID
	}
	so.persistSeqNoAtomic.Store(uint64(so.persistSeqNo))
	so.branchInvalidatedAtomic.Store(false)
}

func (so *observer) bindStreamAttempt() (gocbcore.StreamObserver, uint64) {
	so.persistMu.Lock()
	so.streamGen++
	gen := so.streamGen
	so.streamGenAtomic.Store(gen)
	so.persistMu.Unlock()
	so.notifyPersist()
	return &attemptStreamObserver{obs: so, gen: gen}, gen
}

func (so *observer) invalidateStreamAttempt(attemptGen uint64) bool {
	so.persistMu.Lock()
	wasActive := so.streamGen == attemptGen
	if wasActive {
		so.streamGen++
		so.streamGenAtomic.Store(so.streamGen)
		so.branchInvalidated = true
		so.branchInvalidatedAtomic.Store(true)
	}
	so.persistMu.Unlock()
	so.notifyPersist()
	return wasActive
}

func (so *observer) setVbUUIDForAttempt(attemptGen uint64, vbUUID gocbcore.VbUUID) bool {
	so.persistMu.Lock()
	if so.closed.Load() || so.streamGen != attemptGen {
		so.persistMu.Unlock()
		return false
	}
	so.applyVbUUIDLocked(vbUUID)
	so.persistMu.Unlock()
	so.notifyPersist()
	return true
}

func (so *observer) applyStreamOpenForAttempt(
	attemptGen uint64,
	entries []gocbcore.FailoverEntry,
	result StreamOpenResult,
) bool {
	if len(entries) == 0 {
		return false
	}
	so.persistMu.Lock()
	if so.closed.Load() || so.streamGen != attemptGen {
		so.persistMu.Unlock()
		return false
	}
	if len(entries) > 1 {
		if so.retiredVbUUIDs == nil {
			so.retiredVbUUIDs = make(map[gocbcore.VbUUID]struct{}, len(entries)-1)
		}
		for _, entry := range entries[1:] {
			if entry.VbUUID != 0 {
				so.retiredVbUUIDs[entry.VbUUID] = struct{}{}
			}
		}
	}
	so.applyVbUUIDLocked(entries[0].VbUUID)
	so.SetFailoverLog(entries)
	if result.RolledBack && (result.LatestSeqNo != 0 || result.SeqNo == 0) {
		so.latestSeqNo.Store(uint64(result.LatestSeqNo))
	}
	handler := so.streamOpenHandler
	so.persistMu.Unlock()
	so.notifyPersist()

	if handler != nil && !so.closed.Load() && so.streamGenAtomic.Load() == attemptGen {
		handler(result)
	}
	return true
}

func (so *observer) SetVbUUID(vbUUID gocbcore.VbUUID) {
	so.persistMu.Lock()
	so.streamGen++
	so.streamGenAtomic.Store(so.streamGen)
	so.applyVbUUIDLocked(vbUUID)
	so.persistMu.Unlock()
	so.notifyPersist()
}

type attemptStreamObserver struct {
	obs *observer
	gen uint64
}

func (a *attemptStreamObserver) SnapshotMarker(event gocbcore.DcpSnapshotMarker) {
	a.obs.snapshotMarkerAt(event, a.gen)
}

func (a *attemptStreamObserver) Mutation(event gocbcore.DcpMutation) {
	a.obs.mutationAt(event, a.gen)
}

func (a *attemptStreamObserver) Deletion(event gocbcore.DcpDeletion) {
	a.obs.deletionAt(event, a.gen)
}

func (a *attemptStreamObserver) Expiration(event gocbcore.DcpExpiration) {
	a.obs.expirationAt(event, a.gen)
}

func (a *attemptStreamObserver) End(event gocbcore.DcpStreamEnd, err error) {
	a.obs.endAt(event, err, a.gen)
}

func (a *attemptStreamObserver) CreateCollection(event gocbcore.DcpCollectionCreation) {
	a.obs.createCollectionAt(event, a.gen)
}

func (a *attemptStreamObserver) DeleteCollection(event gocbcore.DcpCollectionDeletion) {
	a.obs.deleteCollectionAt(event, a.gen)
}

func (a *attemptStreamObserver) FlushCollection(event gocbcore.DcpCollectionFlush) {
	a.obs.flushCollectionAt(event, a.gen)
}

func (a *attemptStreamObserver) CreateScope(event gocbcore.DcpScopeCreation) {
	a.obs.createScopeAt(event, a.gen)
}

func (a *attemptStreamObserver) DeleteScope(event gocbcore.DcpScopeDeletion) {
	a.obs.deleteScopeAt(event, a.gen)
}

func (a *attemptStreamObserver) ModifyCollection(event gocbcore.DcpCollectionModification) {
	a.obs.modifyCollectionAt(event, a.gen)
}

func (a *attemptStreamObserver) OSOSnapshot(event gocbcore.DcpOSOSnapshot) {
	a.obs.osoSnapshotAt(event, a.gen)
}

func (a *attemptStreamObserver) SeqNoAdvanced(event gocbcore.DcpSeqNoAdvanced) {
	a.obs.seqNoAdvancedAt(event, a.gen)
}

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
	obs := &observer{
		vbID:            vbID,
		tracer:          tc,
		observerLabels:  tracing.NewObserverLabels(vbID, collectionIDs),
		collectionIDs:   collectionIDs,
		listener:        listener,
		endListener:     endListener,
		config:          config,
		closeCh:         make(chan struct{}),
		persistNotifyCh: make(chan struct{}, 1),
	}
	obs.latestSeqNo.Store(latestSeqNo)
	return obs
}
