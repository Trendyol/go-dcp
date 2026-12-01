package stream

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/membership"
	"github.com/Trendyol/go-dcp/metadata"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/stream/offset"
	"github.com/Trendyol/go-dcp/tracing"
	"github.com/Trendyol/go-dcp/wrapper"
	"github.com/couchbase/gocbcore/v10"
)

const (
	defaultReopenMaxRetries = 30
	defaultReopenBaseDelay  = 500 * time.Millisecond
	defaultReopenMaxDelay   = 5 * time.Second
	stateChangedReopenDelay = 50 * time.Millisecond
	resyncCloseTimeout      = 10 * time.Second
	resyncPendingEndTimeout = 5 * time.Second
)

type Stream interface {
	Open()
	Rebalance()
	Save()
	Close(bool)
	GetOffsets() (*wrapper.ConcurrentSwissMap[uint16, *models.Offset], *wrapper.ConcurrentSwissMap[uint16, bool], bool)
	GetObservers() *wrapper.ConcurrentSwissMap[uint16, couchbase.Observer]
	GetMetric() (*Metric, int32)
	UnmarkDirtyOffsets()
	GetCheckpointMetric() *CheckpointMetric
	IsOpen() bool
}

type savedOffset struct {
	vbUUID gocbcore.VbUUID
	seqNo  uint64
}

type savedOffsetUnmarker interface {
	unmarkSavedOffsets(saved map[uint16]savedOffset)
}

type persistSeqNoUUIDSetter interface {
	SetPersistSeqNoWithUUID(vbUUID gocbcore.VbUUID, seqNo gocbcore.SeqNo)
}

type Metric struct {
	ProcessLatency        int64
	DcpLatency            int64
	Rebalance             int
	Rebalancing           bool
	RebalanceDurationMs   int64
	UnackedEvents         int64
	StreamEndOk           int64
	StreamEndClosed       int64
	StreamEndFilterEmpty  int64
	StreamEndError        int64
	OSOSnapshots          int64
	PrefetchQueueEvents   int64
	PrefetchQueueBytes    int64
	PrefetchQueueMaxBytes int64
}

type observerCounterTotals struct {
	mutations   uint64
	deletions   uint64
	expirations uint64
}

type pendingAckState struct {
	mu           sync.Mutex
	unacked      map[uint16]int
	deferred     map[uint16]*deferredOffset
	totalUnacked atomic.Int64
}

type deferredOffset struct {
	offset *models.Offset
	dirty  bool
}

func newPendingAckState() *pendingAckState {
	return &pendingAckState{
		unacked:  make(map[uint16]int),
		deferred: make(map[uint16]*deferredOffset),
	}
}

func (p *pendingAckState) addUnacked(vbID uint16) {
	p.mu.Lock()
	p.unacked[vbID]++
	p.totalUnacked.Add(1)
	p.mu.Unlock()
}

func (p *pendingAckState) completeUnacked(vbID uint16) (*models.Offset, bool, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.unacked[vbID] > 0 {
		p.unacked[vbID]--
		p.totalUnacked.Add(-1)
	}
	if p.unacked[vbID] > 0 {
		return nil, false, false
	}
	delete(p.unacked, vbID)
	def := p.deferred[vbID]
	if def == nil {
		return nil, false, false
	}
	delete(p.deferred, vbID)
	return def.offset, def.dirty, true
}

func (p *pendingAckState) deferIfPending(vbID uint16, off *models.Offset, dirty bool) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.unacked[vbID] <= 0 {
		return false
	}
	prev := p.deferred[vbID]
	if prev == nil || prev.offset.VbUUID != off.VbUUID || off.SeqNo >= prev.offset.SeqNo {
		combinedDirty := dirty || (prev != nil && prev.dirty)
		p.deferred[vbID] = &deferredOffset{offset: off, dirty: combinedDirty}
	} else if dirty {
		prev.dirty = true
	}
	return true
}

func (p *pendingAckState) reset() {
	p.mu.Lock()
	clear(p.unacked)
	clear(p.deferred)
	p.totalUnacked.Store(0)
	p.mu.Unlock()
}

func (p *pendingAckState) count() int64 {
	return p.totalUnacked.Load()
}

type stream struct {
	client                       couchbase.Client
	metadata                     metadata.Metadata
	checkpoint                   Checkpoint
	rollbackMitigation           couchbase.RollbackMitigation
	vBucketDiscovery             VBucketDiscovery
	eventHandler                 models.EventHandler
	systemEventHandler           models.SystemEventHandler
	systemEventDispatcher        *systemEventDispatcher
	eventDispatcher              *eventDispatcher
	collectionRegistry           *couchbase.CollectionRegistry
	config                       *config.Dcp
	rebalanceTimer               *time.Timer
	vbIDRange                    *models.VbIDRange
	dirtyOffsets                 *wrapper.ConcurrentSwissMap[uint16, bool]
	stopCh                       chan struct{}
	closedCh                     chan struct{}
	consumer                     models.Consumer
	bucketInfo                   *couchbase.BucketInfo
	lifecycle                    *streamLifecycle
	offsets                      *wrapper.ConcurrentSwissMap[uint16, *models.Offset]
	observers                    *wrapper.ConcurrentSwissMap[uint16, couchbase.Observer]
	observerMetricTotals         map[uint16]observerCounterTotals
	collectionIDs                map[uint32]string
	streamEndNotSupportedData    *streamEndNotSupportedData
	tracerComponent              *tracing.TracerComponent
	pendingAcks                  *pendingAckState
	reopenRetryDelay             time.Duration
	reopenMaxRetries             int
	checkpointSaveSuccessBase    int64
	checkpointSaveErrorBase      int64
	checkpointCorruptedResetBase int64
	lastCheckpointOffsetWrite    int
	lastCheckpointWriteLatency   int64
	processLatencyMs             atomic.Int64
	dcpLatencyMs                 atomic.Int64
	rebalanceCount               atomic.Int64
	rebalanceStartNano           atomic.Int64
	rebalanceDurationMs          atomic.Int64
	streamEndOk                  atomic.Int64
	streamEndClosed              atomic.Int64
	streamEndFilterEmpty         atomic.Int64
	streamEndError               atomic.Int64
	osoSnapshots                 atomic.Int64
	opMu                         sync.Mutex
	rebalanceStateMu             sync.Mutex
	rebalanceWg                  sync.WaitGroup
	stateMu                      sync.RWMutex
	stopOnce                     sync.Once
	closedChOnce                 sync.Once
	activeStreams                atomic.Int32
	closed                       atomic.Bool
	rebalancing                  atomic.Bool
	rollbackMitigationDisabled   atomic.Bool
	anyDirtyOffset               bool
	balancing                    bool
	rebalancePending             bool
	closeWithCancel              bool
	open                         bool
}

// Each opening owns its completion. Neither a late callback nor a delayed
// waiter from an earlier opening may terminate a stream opened by rebalance.
type streamLifecycle struct {
	done           chan bool
	cancelCh       chan struct{}
	mu             sync.Mutex
	wg             sync.WaitGroup
	finishOnce     sync.Once
	cancelOnce     sync.Once
	closing        bool
	activeStreams  atomic.Int32
	vbLocks        map[uint16]*sync.Mutex
	resyncInFlight map[uint16]bool
	resyncClosing  map[uint16]time.Time
}

func newStreamLifecycle() *streamLifecycle {
	return &streamLifecycle{
		done:           make(chan bool, 1),
		cancelCh:       make(chan struct{}),
		vbLocks:        make(map[uint16]*sync.Mutex),
		resyncInFlight: make(map[uint16]bool),
		resyncClosing:  make(map[uint16]time.Time),
	}
}

func (l *streamLifecycle) vbLock(vbID uint16) *sync.Mutex {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.vbLocks == nil {
		l.vbLocks = make(map[uint16]*sync.Mutex)
	}
	mu := l.vbLocks[vbID]
	if mu == nil {
		mu = &sync.Mutex{}
		l.vbLocks[vbID] = mu
	}
	return mu
}

func (l *streamLifecycle) finish(terminal bool) {
	l.finishOnce.Do(func() { l.done <- terminal })
}

func (l *streamLifecycle) markClosing() {
	l.mu.Lock()
	l.closing = true
	l.mu.Unlock()
	l.cancelOnce.Do(func() {
		if l.cancelCh != nil {
			close(l.cancelCh)
		}
	})
}

func (l *streamLifecycle) isClosing() bool {
	l.mu.Lock()
	c := l.closing
	l.mu.Unlock()
	return c
}

type streamEndNotSupportedData struct {
	queue    chan struct{}
	closeSem chan struct{}
	ending   atomic.Bool
	opMu     sync.RWMutex
}

func (s *stream) isStaleOffset(
	vbID uint16,
	observers *wrapper.ConcurrentSwissMap[uint16, couchbase.Observer],
	current *models.Offset,
	candidate *models.Offset,
) bool {
	if current == nil || candidate == nil {
		return false
	}
	if current.VbUUID == candidate.VbUUID {
		return current.SeqNo > candidate.SeqNo
	}
	if current.SeqNo <= candidate.SeqNo {
		return false
	}
	if observers != nil {
		if obs, ok := observers.Load(vbID); ok && obs != nil {
			if checker, ok := obs.(couchbase.OffsetOrderChecker); ok {
				return checker.IsStaleOffset(current.VbUUID, current.SeqNo, candidate.VbUUID, candidate.SeqNo)
			}
		}
	}
	return false
}

func buildOpenedOffset(current *models.Offset, found bool, res couchbase.StreamOpenResult) (*models.Offset, bool) {
	if res.RolledBack {
		var latestSeqNo uint64
		if found && current != nil {
			latestSeqNo = current.LatestSeqNo
		}
		return &models.Offset{
			SnapshotMarker: &models.SnapshotMarker{StartSeqNo: uint64(res.SeqNo), EndSeqNo: uint64(res.SeqNo)},
			VbUUID:         res.VbUUID,
			SeqNo:          uint64(res.SeqNo),
			LatestSeqNo:    latestSeqNo,
		}, true
	}

	// Populate in-memory VbUUID for empty (0, 0) initial offsets so idle vBuckets
	// don't stay at VbUUID=0 before their first event arrives.
	if found && current != nil && current.VbUUID == 0 && current.SeqNo == 0 && res.VbUUID != 0 {
		snap := &models.SnapshotMarker{}
		if current.SnapshotMarker != nil {
			snap.StartSeqNo = current.StartSeqNo
			snap.EndSeqNo = current.EndSeqNo
		}
		return &models.Offset{
			SnapshotMarker: snap,
			VbUUID:         res.VbUUID,
			SeqNo:          0,
			LatestSeqNo:    current.LatestSeqNo,
		}, false
	}
	return nil, false
}

func (s *stream) onStreamOpen(res couchbase.StreamOpenResult) {
	s.stateMu.RLock()
	vbIDRange := s.vbIDRange
	offsets := s.offsets
	dirtyOffsets := s.dirtyOffsets
	s.stateMu.RUnlock()

	if vbIDRange == nil || offsets == nil || dirtyOffsets == nil || !vbIDRange.In(res.VbID) {
		return
	}

	var updatedOffset *models.Offset
	markDirty := false

	offsets.StoreIf(res.VbID, func(current *models.Offset, found bool) (*models.Offset, bool) {
		next, dirty := buildOpenedOffset(current, found, res)
		if next == nil {
			return current, false
		}
		updatedOffset = next
		markDirty = dirty
		return next, true
	})

	if updatedOffset == nil {
		return
	}
	if s.consumer != nil {
		s.consumer.TrackOffset(res.VbID, updatedOffset)
	}
	if !markDirty {
		return
	}

	dirtyOffsets.StoreIf(res.VbID, func(p bool, f bool) (bool, bool) {
		if !f || !p {
			return true, true
		}
		return p, false
	})

	s.stateMu.Lock()
	if s.dirtyOffsets == dirtyOffsets {
		s.anyDirtyOffset = true
	}
	s.stateMu.Unlock()
}

func (s *stream) setOffset(vbID uint16, offset *models.Offset, dirty bool) {
	s.stateMu.RLock()
	vbIDRange := s.vbIDRange
	offsets := s.offsets
	dirtyOffsets := s.dirtyOffsets
	observers := s.observers
	s.stateMu.RUnlock()

	if vbIDRange == nil || offsets == nil || dirtyOffsets == nil || !vbIDRange.In(vbID) {
		logger.Log.Warn("vbID does not belong to our range", "vbID", vbID)
		return
	}

	updated := false
	offsets.StoreIf(vbID, func(current *models.Offset, found bool) (*models.Offset, bool) {
		if found && s.isStaleOffset(vbID, observers, current, offset) {
			return current, false
		}
		updated = true
		return offset, true
	})

	if !updated {
		return
	}

	s.consumer.TrackOffset(vbID, offset)
	if !dirty {
		return
	}

	dirtyOffsets.StoreIf(vbID, func(p bool, f bool) (v bool, s bool) {
		if !f || (f && !p) {
			return true, true
		}

		return p, false
	})

	s.stateMu.Lock()
	if s.dirtyOffsets == dirtyOffsets {
		s.anyDirtyOffset = true
	}
	s.stateMu.Unlock()
}

func (s *stream) setControlOrMetaOffset(vbID uint16, offset *models.Offset, dirty bool, inOSOSnapshot bool) {
	if inOSOSnapshot {
		return
	}
	if s.pendingAcks != nil && s.pendingAcks.deferIfPending(vbID, offset, dirty) {
		return
	}
	s.setOffset(vbID, offset, dirty)
}

func (s *stream) waitAndForward(
	payload interface{},
	spanCtx tracing.RequestSpanContext,
	offset *models.Offset,
	vbID uint16,
	eventTime time.Time,
	key []byte,
	inOSOSnapshot bool,
) {
	if helpers.HasMetadataPrefix(key) {
		s.setControlOrMetaOffset(vbID, offset, false, inOSOSnapshot)
		return
	}

	if !eventTime.IsZero() {
		dcpLatency := time.Since(eventTime).Milliseconds()
		if dcpLatency < 0 {
			dcpLatency = 0
		}
		s.dcpLatencyMs.Store(dcpLatency)
	}

	s.stateMu.RLock()
	cp := s.checkpoint
	s.stateMu.RUnlock()

	var commitFn func()
	if cp != nil {
		commitFn = cp.Save
	}

	if s.pendingAcks != nil {
		s.pendingAcks.addUnacked(vbID)
	}

	var ackOnce sync.Once
	ctx := &models.ListenerContext{
		Commit: commitFn,
		Event:  payload,
		Ack: func() {
			ackOnce.Do(func() {
				if !inOSOSnapshot {
					s.setOffset(vbID, offset, true)
				}
				if s.pendingAcks != nil {
					if defOff, defDirty, ok := s.pendingAcks.completeUnacked(vbID); ok {
						s.setOffset(vbID, defOff, defDirty)
					}
				}
			})
		},
		ListenerTracerComponent: s.tracerComponent.NewListenerTracerComponent(spanCtx),
	}

	start := time.Now()

	s.consumer.ConsumeEvent(ctx)

	s.processLatencyMs.Store(time.Since(start).Milliseconds())
}

func (s *stream) listen(args models.ListenerArgs) {
	switch v := args.Event.(type) {
	case models.DcpMutation:
		var key []byte
		if v.DcpMutation != nil {
			key = v.Key
		}
		s.waitAndForward(v, args.TraceContext, v.Offset, v.VbID, v.EventTime, key, args.InOSOSnapshot)
	case models.DcpDeletion:
		var key []byte
		if v.DcpDeletion != nil {
			key = v.Key
		}
		s.waitAndForward(v, args.TraceContext, v.Offset, v.VbID, v.EventTime, key, args.InOSOSnapshot)
	case models.DcpExpiration:
		var key []byte
		if v.DcpExpiration != nil {
			key = v.Key
		}
		s.waitAndForward(v, args.TraceContext, v.Offset, v.VbID, v.EventTime, key, args.InOSOSnapshot)
	case models.DcpSeqNoAdvanced:
		s.setControlOrMetaOffset(v.VbID, v.Offset, true, args.InOSOSnapshot)
	case models.InternalDcpOSOSnapshot:
		s.handleOSOSnapshot(v)
	case models.DcpCollectionCreation:
		s.setControlOrMetaOffset(v.VbID, v.Offset, true, args.InOSOSnapshot)
		s.handleCollectionCreated(v)
	case models.DcpCollectionDeletion:
		s.setControlOrMetaOffset(v.VbID, v.Offset, true, args.InOSOSnapshot)
		s.handleCollectionDeleted(v)
	case models.DcpCollectionFlush:
		s.setControlOrMetaOffset(v.VbID, v.Offset, true, args.InOSOSnapshot)
		s.handleCollectionFlushed(v)
	case models.DcpScopeCreation:
		s.setControlOrMetaOffset(v.VbID, v.Offset, true, args.InOSOSnapshot)
		s.handleScopeCreated(v)
	case models.DcpScopeDeletion:
		s.setControlOrMetaOffset(v.VbID, v.Offset, true, args.InOSOSnapshot)
		s.handleScopeDeleted(v)
	case models.DcpCollectionModification:
		s.setControlOrMetaOffset(v.VbID, v.Offset, true, args.InOSOSnapshot)
		s.handleCollectionModified(v)
	default:
	}
}

func (s *stream) handleOSOSnapshot(v models.InternalDcpOSOSnapshot) {
	if v.DcpOSOSnapshot != nil && v.SnapshotType == models.OSOSnapshotEnd {
		s.osoSnapshots.Add(1)
		if v.Offset != nil {
			s.setControlOrMetaOffset(v.VbID, v.Offset, true, false)
		}
	}
}

func (s *stream) getSystemEventHandler() models.SystemEventHandler {
	s.stateMu.RLock()
	h := s.systemEventHandler
	s.stateMu.RUnlock()
	if h == nil {
		return models.DefaultSystemEventHandler
	}
	return h
}

func (s *stream) dispatchSystemEvent(fn func(handler models.SystemEventHandler)) {
	handler := s.getSystemEventHandler()
	s.stateMu.RLock()
	dispatcher := s.systemEventDispatcher
	s.stateMu.RUnlock()
	if dispatcher != nil {
		dispatcher.enqueue(func() { fn(handler) })
		return
	}
	fn(handler)
}

func (s *stream) handleCollectionCreated(ev models.DcpCollectionCreation) {
	if s.collectionRegistry == nil {
		return
	}
	enriched, first := s.collectionRegistry.ApplyCollectionCreated(ev)
	if !first {
		return
	}
	logger.Log.Info(
		"collection created",
		"scope", enriched.ScopeName,
		"collection", enriched.CollectionName,
		"collectionID", enriched.CollectionID,
		"scopeID", enriched.ScopeID,
		"manifestUID", enriched.ManifestUID,
		"ttl", enriched.Ttl,
	)
	s.dispatchSystemEvent(func(h models.SystemEventHandler) { h.OnCollectionCreated(enriched) })
}

func (s *stream) handleCollectionDeleted(ev models.DcpCollectionDeletion) {
	if s.collectionRegistry == nil {
		return
	}
	enriched, first := s.collectionRegistry.ApplyCollectionDeleted(ev)
	if !first {
		return
	}
	logger.Log.Warn(
		"collection deleted",
		"scope", enriched.ScopeName,
		"collection", enriched.CollectionName,
		"collectionID", enriched.CollectionID,
		"scopeID", enriched.ScopeID,
		"manifestUID", enriched.ManifestUID,
	)
	s.dispatchSystemEvent(func(h models.SystemEventHandler) { h.OnCollectionDeleted(enriched) })
}

func (s *stream) handleCollectionFlushed(ev models.DcpCollectionFlush) {
	if s.collectionRegistry == nil {
		return
	}
	enriched, first := s.collectionRegistry.ApplyCollectionFlushed(ev)
	if !first {
		return
	}
	logger.Log.Warn(
		"collection flushed",
		"scope", enriched.ScopeName,
		"collection", enriched.CollectionName,
		"collectionID", enriched.CollectionID,
		"manifestUID", enriched.ManifestUID,
	)
	s.dispatchSystemEvent(func(h models.SystemEventHandler) { h.OnCollectionFlushed(enriched) })
}

func (s *stream) handleCollectionModified(ev models.DcpCollectionModification) {
	if s.collectionRegistry == nil {
		return
	}
	enriched, first := s.collectionRegistry.ApplyCollectionModified(ev)
	if !first {
		return
	}
	logger.Log.Info(
		"collection modified",
		"scope", enriched.ScopeName,
		"collection", enriched.CollectionName,
		"collectionID", enriched.CollectionID,
		"manifestUID", enriched.ManifestUID,
		"ttl", enriched.Ttl,
	)
	s.dispatchSystemEvent(func(h models.SystemEventHandler) { h.OnCollectionModified(enriched) })
}

func (s *stream) handleScopeCreated(ev models.DcpScopeCreation) {
	if s.collectionRegistry == nil {
		return
	}
	enriched, first := s.collectionRegistry.ApplyScopeCreated(ev)
	if !first {
		return
	}
	logger.Log.Info(
		"scope created",
		"scope", enriched.ScopeName,
		"scopeID", enriched.ScopeID,
		"manifestUID", enriched.ManifestUID,
	)
	s.dispatchSystemEvent(func(h models.SystemEventHandler) { h.OnScopeCreated(enriched) })
}

func (s *stream) handleScopeDeleted(ev models.DcpScopeDeletion) {
	if s.collectionRegistry == nil {
		return
	}
	enriched, first := s.collectionRegistry.ApplyScopeDeleted(ev)
	if !first {
		return
	}
	logger.Log.Warn(
		"scope deleted",
		"scope", enriched.ScopeName,
		"scopeID", enriched.ScopeID,
		"manifestUID", enriched.ManifestUID,
	)
	s.dispatchSystemEvent(func(h models.SystemEventHandler) { h.OnScopeDeleted(enriched) })
}

func (s *stream) newOpenContext(lifecycle *streamLifecycle) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())

	var lifecycleCancelCh <-chan struct{}
	if lifecycle != nil {
		lifecycleCancelCh = lifecycle.cancelCh
	}
	closedCh := s.closedCh

	if s.closed.Load() || (lifecycle != nil && lifecycle.isClosing()) {
		cancel()
		return ctx, cancel
	}

	if lifecycleCancelCh == nil && closedCh == nil {
		return ctx, cancel
	}

	go func() {
		select {
		case <-lifecycleCancelCh:
			cancel()
		case <-closedCh:
			cancel()
		case <-ctx.Done():
		}
	}()

	return ctx, cancel
}

func (s *stream) closeStreamWithContext(ctx context.Context, vbID uint16) error {
	if cc, ok := s.client.(couchbase.ContextCloseStreamClient); ok {
		return cc.CloseStreamWithContext(ctx, vbID)
	}
	return s.client.CloseStream(vbID)
}

func (s *stream) isObserverBranchInvalidatedAt(vbID uint16, streamGen uint64) bool {
	s.stateMu.RLock()
	observers := s.observers
	s.stateMu.RUnlock()
	if observers == nil {
		return false
	}
	obs, ok := observers.Load(vbID)
	if !ok || obs == nil {
		return false
	}
	checker, ok := obs.(couchbase.BranchInvalidationChecker)
	if !ok {
		return false
	}
	return checker.IsBranchInvalidatedAt(streamGen)
}

func (s *stream) onBranchInvalidated(vbID uint16, streamGen uint64, lifecycle *streamLifecycle) {
	if lifecycle == nil || s.closed.Load() {
		return
	}

	lifecycle.mu.Lock()
	if lifecycle.closing || s.closed.Load() {
		lifecycle.mu.Unlock()
		return
	}
	if lifecycle.resyncInFlight == nil {
		lifecycle.resyncInFlight = make(map[uint16]bool)
	}
	if lifecycle.resyncInFlight[vbID] {
		lifecycle.mu.Unlock()
		return
	}
	if startedAt, waiting := lifecycle.resyncClosing[vbID]; waiting && time.Since(startedAt) < resyncPendingEndTimeout {
		lifecycle.mu.Unlock()
		return
	}
	lifecycle.resyncInFlight[vbID] = true
	lifecycle.wg.Add(1)
	lifecycle.mu.Unlock()

	go func() {
		defer lifecycle.wg.Done()
		defer func() {
			lifecycle.mu.Lock()
			delete(lifecycle.resyncInFlight, vbID)
			lifecycle.mu.Unlock()
		}()
		s.resyncBranchInvalidated(vbID, streamGen, lifecycle)
	}()
}

func (s *stream) acquireLegacyResyncSlot(ctx context.Context) bool {
	if s.streamEndNotSupportedData == nil || s.streamEndNotSupportedData.closeSem == nil {
		return true
	}
	select {
	case s.streamEndNotSupportedData.closeSem <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	}
}

func (s *stream) releaseLegacyResyncSlot() {
	if s.streamEndNotSupportedData == nil || s.streamEndNotSupportedData.closeSem == nil {
		return
	}
	<-s.streamEndNotSupportedData.closeSem
}

func (s *stream) canResyncBranch(vbID uint16, streamGen uint64, lifecycle *streamLifecycle) bool {
	return !s.closed.Load() && !lifecycle.isClosing() && s.isObserverBranchInvalidatedAt(vbID, streamGen)
}

func (s *stream) resyncBranchInvalidated(vbID uint16, streamGen uint64, lifecycle *streamLifecycle) {
	if !s.canResyncBranch(vbID, streamGen, lifecycle) {
		return
	}

	ctx, cancel := s.newOpenContext(lifecycle)
	defer cancel()

	// On Couchbase < 5.5.0, gocbcore's MB-26363 workaround reads client.opList
	// (Find / FindOpenStream) without holding client.lock on CmdDcpCloseStream
	// responses. Serialize CloseStream calls before acquiring vbMu so queued
	// resyncs do not block reopenStream on other vBuckets or race with opList writes.
	if !s.acquireLegacyResyncSlot(ctx) {
		return
	}
	defer s.releaseLegacyResyncSlot()

	if !s.canResyncBranch(vbID, streamGen, lifecycle) {
		return
	}

	vbMu := lifecycle.vbLock(vbID)
	vbMu.Lock()
	defer vbMu.Unlock()

	if !s.canResyncBranch(vbID, streamGen, lifecycle) {
		return
	}

	if s.streamEndNotSupportedData != nil {
		s.streamEndNotSupportedData.opMu.Lock()
		defer s.streamEndNotSupportedData.opMu.Unlock()
		if !s.canResyncBranch(vbID, streamGen, lifecycle) {
			return
		}
	}

	lifecycle.mu.Lock()
	if lifecycle.closing || s.closed.Load() {
		lifecycle.mu.Unlock()
		return
	}
	if lifecycle.resyncClosing == nil {
		lifecycle.resyncClosing = make(map[uint16]time.Time)
	}
	lifecycle.resyncClosing[vbID] = time.Now()
	lifecycle.mu.Unlock()

	closeCtx, closeCancel := context.WithTimeout(ctx, resyncCloseTimeout)
	err := s.closeStreamWithContext(closeCtx, vbID)
	closeCancel()

	if err != nil {
		if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, gocbcore.ErrAmbiguousTimeout) {
			lifecycle.mu.Lock()
			delete(lifecycle.resyncClosing, vbID)
			lifecycle.mu.Unlock()
		}
		logCloseStreamError("cannot close stream for failover branch resync", vbID, err)
		return
	}

	logger.Log.Info("closed stream for failover branch resync", "vbID", vbID)
}

func (s *stream) waitBeforeStateChangedReopen(ctx context.Context, endErr error, fixedDelay time.Duration) bool {
	// Couchbase ep-engine closes existing streams on vBucket state transitions
	// (e.g. replica -> active during failover) slightly before appending the new
	// failover-table entry. Wait briefly so the reopened stream receives the
	// updated failover log instead of a stale pre-promotion VbUUID.
	if !errors.Is(endErr, gocbcore.ErrDCPStreamStateChanged) || fixedDelay > 0 {
		return true
	}
	timer := time.NewTimer(stateChangedReopenDelay)
	select {
	case <-ctx.Done():
		timer.Stop()
		return false
	case <-timer.C:
		return true
	}
}

func (s *stream) reopenStream(vbID uint16, endErr error, lifecycle *streamLifecycle) {
	if lifecycle != nil {
		vbMu := lifecycle.vbLock(vbID)
		vbMu.Lock()
		defer vbMu.Unlock()
	}

	maxRetries := s.reopenMaxRetries
	if maxRetries <= 0 {
		maxRetries = defaultReopenMaxRetries
	}

	fixedDelay := s.reopenRetryDelay
	delay := fixedDelay
	if delay <= 0 {
		delay = defaultReopenBaseDelay
	}

	ctx, cancel := s.newOpenContext(lifecycle)
	defer cancel()

	if !s.waitBeforeStateChangedReopen(ctx, endErr, fixedDelay) {
		return
	}

	for attempt := 1; attempt <= maxRetries; attempt++ {
		if s.closed.Load() || (lifecycle != nil && lifecycle.isClosing()) || ctx.Err() != nil {
			logger.Log.Debug("re-open stream aborted because stream is closing", "vbID", vbID)
			return
		}

		err := s.openStreamWithContext(ctx, vbID)
		if err == nil {
			if lifecycle != nil {
				lifecycle.mu.Lock()
				delete(lifecycle.resyncClosing, vbID)
				lifecycle.mu.Unlock()
			}
			logger.Log.Info("re-open stream", "vbID", vbID)
			return
		}

		if s.closed.Load() || (lifecycle != nil && lifecycle.isClosing()) || ctx.Err() != nil {
			logger.Log.Debug("re-open stream aborted because stream is closing", "vbID", vbID, "error", err)
			return
		}

		logger.Log.Warn("cannot re-open stream", "vbID", vbID, "attempt", attempt, "maxRetries", maxRetries, "error", err)

		if attempt == maxRetries {
			logger.Log.Error("error while re-open stream", "vbID", vbID, "error", err)
			panic(err)
		}

		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}

		if fixedDelay <= 0 {
			delay = min(delay*2, defaultReopenMaxDelay)
		}
	}
}

func (s *stream) recordStreamEnd(err error) {
	switch {
	case err == nil:
		s.streamEndOk.Add(1)
	case errors.Is(err, gocbcore.ErrDCPStreamClosed):
		s.streamEndClosed.Add(1)
	case errors.Is(err, gocbcore.ErrDCPStreamFilterEmpty):
		s.streamEndFilterEmpty.Add(1)
	default:
		s.streamEndError.Add(1)
	}
}

func (s *stream) listenEnd(endContext models.DcpStreamEndContext, lifecycle *streamLifecycle) {
	if s.streamEndNotSupportedData != nil && s.streamEndNotSupportedData.ending.Load() {
		select {
		case <-s.streamEndNotSupportedData.queue:
		default:
		}
	}
	lifecycle.mu.Lock()
	if lifecycle.closing {
		lifecycle.mu.Unlock()
		return
	}

	_, wasResyncClosing := lifecycle.resyncClosing[endContext.Event.VbID]
	delete(lifecycle.resyncClosing, endContext.Event.VbID)
	isResyncClose := wasResyncClosing && errors.Is(endContext.Err, gocbcore.ErrDCPStreamClosed)

	if !isResyncClose {
		s.recordStreamEnd(endContext.Err)
	}

	s.stateMu.RLock()
	closeWithCancel := s.closeWithCancel
	s.stateMu.RUnlock()

	// Intentional shutdowns and rebalances always mark lifecycle.closing before
	// calling CloseStream, so any ErrDCPStreamClosed arriving here (including
	// gocbcore's < 5.5.0 MB-26363 synthetic StreamEndClosed emitted even when
	// CloseStream returns an error) must reopen instead of killing the vBucket.
	isTerminalErr := errors.Is(endContext.Err, gocbcore.ErrDCPStreamFilterEmpty)

	if !closeWithCancel && endContext.Err != nil {
		switch {
		case isResyncClose:
			logger.Log.Info("re-opening stream after failover branch change", "vbID", endContext.Event.VbID)
		case errors.Is(endContext.Err, gocbcore.ErrDCPStreamFilterEmpty):
			logger.Log.Warn("stream ended because subscribed collection/scope filter is empty", "vbID", endContext.Event.VbID)
		default:
			logger.Log.Warn("end stream got error", "vbID", endContext.Event.VbID, "error", endContext.Err)
		}
	}

	if endContext.Err == nil {
		logger.Log.Debug("end stream", "vbID", endContext.Event.VbID)
	}

	if endContext.Err != nil && !isTerminalErr {
		lifecycle.wg.Add(1)
		lifecycle.mu.Unlock()
		go func(vbID uint16, endErr error) {
			defer lifecycle.wg.Done()
			s.reopenStream(vbID, endErr, lifecycle)
		}(endContext.Event.VbID, endContext.Err)
	} else {
		activeStreams := lifecycle.activeStreams.Add(-1)
		s.activeStreams.Store(activeStreams)
		lifecycle.mu.Unlock()
		if activeStreams == 0 {
			lifecycle.finish(true)
		}
	}
}

func (s *stream) Open() {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	s.openLocked()
}

func (s *stream) newEventDispatcherForVBuckets(vbCount int) *eventDispatcher {
	if s.config == nil || !s.config.Dcp.Prefetch.Enabled || vbCount <= 0 {
		return nil
	}

	workers := s.config.Dcp.Prefetch.Workers
	if workers <= 0 {
		workers = 1
	}
	workers = min(workers, vbCount)

	maxBytes := int64(helpers.ResolveUnionIntOrStringValue(s.config.Dcp.Prefetch.BufferSize))
	if maxBytes <= 0 {
		maxBytes = int64(helpers.ResolveUnionIntOrStringValue(s.config.Dcp.BufferSize))
	}

	logger.Log.Info(
		"dcp prefetch enabled",
		"workers", workers,
		"bufferSizeBytes", maxBytes,
	)

	return newEventDispatcher(workers, maxBytes, s.listen, s.listenEnd)
}

func (s *stream) buildObservers(
	vBuckets int,
	offsets *wrapper.ConcurrentSwissMap[uint16, *models.Offset],
	rollbackDisabled bool,
	lifecycle *streamLifecycle,
	eventDisp *eventDispatcher,
) *wrapper.ConcurrentSwissMap[uint16, couchbase.Observer] {
	observerCfg := *s.config
	observerCfg.RollbackMitigation.Disabled = rollbackDisabled

	listenFn := s.listen
	endFn := func(ctx models.DcpStreamEndContext) { s.listenEnd(ctx, lifecycle) }
	if eventDisp != nil {
		listenFn = func(args models.ListenerArgs) { eventDisp.enqueueEvent(args) }
		endFn = func(ctx models.DcpStreamEndContext) {
			if s.streamEndNotSupportedData != nil && s.streamEndNotSupportedData.ending.Load() {
				select {
				case <-s.streamEndNotSupportedData.queue:
				default:
				}
			}
			eventDisp.enqueueEnd(ctx, lifecycle)
		}
	}

	observers := wrapper.CreateConcurrentSwissMap[uint16, couchbase.Observer](uint64(vBuckets))
	offsets.Range(func(vbID uint16, off *models.Offset) bool {
		obs := couchbase.NewObserver(&observerCfg,
			vbID, off.LatestSeqNo, listenFn,
			endFn,
			s.collectionIDs, s.tracerComponent,
		)
		if setter, ok := obs.(couchbase.CollectionRegistryAware); ok && s.collectionRegistry != nil {
			setter.SetCollectionRegistry(s.collectionRegistry)
		}
		if openSetter, ok := obs.(couchbase.StreamOpenHandlerSetter); ok {
			openSetter.SetStreamOpenHandler(s.onStreamOpen)
		}
		if invalidSetter, ok := obs.(couchbase.BranchInvalidationHandlerSetter); ok {
			invalidSetter.SetBranchInvalidatedHandler(func(vb uint16, streamGen uint64) {
				s.onBranchInvalidated(vb, streamGen, lifecycle)
			})
		}
		if baseSetter, ok := obs.(couchbase.ObserverMetricBaseSetter); ok {
			s.stateMu.RLock()
			base := s.observerMetricTotals[vbID]
			s.stateMu.RUnlock()
			if base.mutations > 0 || base.deletions > 0 || base.expirations > 0 {
				baseSetter.SetMetricBase(base.mutations, base.deletions, base.expirations)
			}
		}
		observers.Store(vbID, obs)

		return true
	})

	return observers
}

func (s *stream) openLocked() {
	if s.closed.Load() {
		return
	}

	lifecycle := newStreamLifecycle()
	s.stateMu.Lock()
	s.lifecycle = lifecycle
	s.stateMu.Unlock()

	s.eventHandler.BeforeStreamStart()

	vBuckets := s.client.GetNumVBuckets()
	vbIDs := s.vBucketDiscovery.Get()
	if s.closed.Load() {
		return
	}

	var vbIDRange *models.VbIDRange
	if len(vbIDs) > 0 {
		vbIDRange = &models.VbIDRange{
			Start: vbIDs[0],
			End:   vbIDs[len(vbIDs)-1],
		}
	}

	lifecycle.activeStreams.Store(int32(len(vbIDs)))
	s.activeStreams.Store(int32(len(vbIDs)))

	latestSeqNoInitializer := offset.NewOffsetLatestSeqNoInit(s.config)

	cp := NewCheckpoint(s, vbIDs, s.client, s.metadata, s.config, latestSeqNoInitializer)
	offsets, dirtyOffsets, anyDirtyOffset := cp.Load()

	// Determine rollback mitigation disable state BEFORE constructing observers so
	// ephemeral buckets never block inside observer.waitRollbackMitigation.
	rollbackDisabled := s.isRollbackMitigationDisabled()
	if !rollbackDisabled && s.bucketInfo != nil && s.bucketInfo.IsEphemeral() {
		logger.Log.Info("rollback mitigation is disabled for ephemeral bucket")
		s.rollbackMitigationDisabled.Store(true)
		rollbackDisabled = true
	}

	eventDisp := s.newEventDispatcherForVBuckets(len(vbIDs))
	observers := s.buildObservers(vBuckets, offsets, rollbackDisabled, lifecycle, eventDisp)

	if s.pendingAcks != nil {
		s.pendingAcks.reset()
	}

	dispatcher := newSystemEventDispatcher()

	s.stateMu.Lock()
	s.vbIDRange = vbIDRange
	s.checkpoint = cp
	s.offsets = offsets
	s.dirtyOffsets = dirtyOffsets
	s.anyDirtyOffset = anyDirtyOffset
	s.observers = observers
	s.systemEventDispatcher = dispatcher
	s.eventDispatcher = eventDisp
	s.stateMu.Unlock()

	if !rollbackDisabled && len(vbIDs) > 0 {
		rm := couchbase.NewRollbackMitigation(s.client, s.config, vbIDs, s.dispatchPersistSeqNo)
		s.stateMu.Lock()
		s.rollbackMitigation = rm
		s.stateMu.Unlock()
		rm.Start()
	}

	if len(vbIDs) > 0 {
		if s.collectionRegistry != nil && !s.collectionRegistry.HasActiveTargets() {
			logger.Log.Warn("no active subscribed collections or scope remaining; skipping stream open")
			lifecycle.activeStreams.Store(0)
			s.activeStreams.Store(0)
		} else {
			s.openAllStreams(vbIDs, lifecycle)
		}
	}

	if s.closed.Load() || lifecycle.isClosing() {
		go s.wait(lifecycle)
		return
	}

	logger.Log.Info("stream started")
	s.eventHandler.AfterStreamStart()

	cp.StartSchedule()

	go s.wait(lifecycle)
	s.stateMu.Lock()
	s.open = true
	s.stateMu.Unlock()
}

func (s *stream) isRollbackMitigationDisabled() bool {
	return s.config.RollbackMitigation.Disabled || s.rollbackMitigationDisabled.Load()
}

func (s *stream) IsOpen() bool {
	s.stateMu.RLock()
	open := s.open
	s.stateMu.RUnlock()
	return open
}

// ActiveStreamStatus returns an atomic snapshot of stream openness, active DCP
// stream count, and assigned vBucket count under stateMu so health checks cannot
// observe a torn or ABA rebalance state.
func (s *stream) ActiveStreamStatus() (bool, int32, int32) {
	s.stateMu.RLock()
	defer s.stateMu.RUnlock()
	if !s.open || s.offsets == nil {
		return false, 0, 0
	}
	return true, s.activeStreams.Load(), int32(s.offsets.Count())
}

func (s *stream) rebalanceDelay() time.Duration {
	if s.config.Dcp.Group.Membership.Type == membership.DynamicMembershipType {
		return 0
	}
	return s.config.Dcp.Group.Membership.RebalanceDelay
}

func (s *stream) tryReschedulePendingRebalance() bool {
	s.rebalanceStateMu.Lock()
	defer s.rebalanceStateMu.Unlock()

	if s.closed.Load() {
		return true
	}

	if !s.balancing {
		s.balancing = true
		s.rebalancing.Store(true)
		s.rebalanceStartNano.Store(time.Now().UnixNano())
		s.rebalanceWg.Add(1)
		return false
	}

	delay := s.rebalanceDelay()
	if s.rebalanceTimer != nil && s.rebalanceTimer.Stop() {
		s.rebalanceTimer.Reset(delay)
		logger.Log.Info("latest rebalance time is resetted")
	} else {
		// Timer already fired or rebalance is currently opening; coalesce into one follow-up pass.
		s.rebalancePending = true
		logger.Log.Info("rebalance already in progress, coalescing follow-up rebalance")
	}
	return true
}

func (s *stream) Rebalance() {
	if s.closed.Load() {
		return
	}

	if s.tryReschedulePendingRebalance() {
		return
	}

	logger.Log.Info("rebalance starting")

	s.stateMu.RLock()
	lifecycle := s.lifecycle
	s.stateMu.RUnlock()
	if lifecycle != nil {
		lifecycle.markClosing()
	}

	s.eventHandler.BeforeRebalanceStart()
	s.opMu.Lock()
	s.closeLocked(false)
	s.opMu.Unlock()
	s.eventHandler.AfterRebalanceStart()

	s.rebalanceStateMu.Lock()
	if s.closed.Load() {
		s.balancing = false
		s.rebalancing.Store(false)
		s.rebalancePending = false
		s.rebalanceTimer = nil
		s.rebalanceStateMu.Unlock()
		s.rebalanceWg.Done()
		return
	}

	delay := s.rebalanceDelay()
	// Any Rebalance() that arrived during closeLocked(false) is already covered by this timer.
	s.rebalancePending = false
	s.rebalanceTimer = time.AfterFunc(delay, s.rebalance)
	if delay == 0 {
		logger.Log.Info("rebalance delay is disabled on dynamic membership")
	} else {
		logger.Log.Info("rebalance will start", "delay", delay)
	}
	s.rebalanceStateMu.Unlock()
}

func (s *stream) waitDelayOrClosed(delay time.Duration) bool {
	if delay <= 0 {
		return !s.closed.Load()
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-s.closedCh:
		return false
	case <-timer.C:
		return !s.closed.Load()
	}
}

func (s *stream) clearRebalanceState() {
	s.rebalanceStateMu.Lock()
	s.balancing = false
	s.rebalancing.Store(false)
	s.rebalancePending = false
	s.rebalanceTimer = nil
	s.rebalanceStateMu.Unlock()
}

func (s *stream) closeForFollowUpRebalance() {
	s.stateMu.RLock()
	lifecycle := s.lifecycle
	s.stateMu.RUnlock()
	if lifecycle != nil {
		lifecycle.markClosing()
	}

	s.eventHandler.BeforeRebalanceStart()
	s.opMu.Lock()
	s.closeLocked(false)
	s.opMu.Unlock()
	s.eventHandler.AfterRebalanceStart()
}

func (s *stream) rebalance() {
	defer s.rebalanceWg.Done()

	for {
		if s.closed.Load() {
			s.clearRebalanceState()
			return
		}

		logger.Log.Info("reassigning vbuckets and opening stream is starting")
		if mc, ok := s.client.(couchbase.ManifestClient); ok && s.collectionRegistry != nil {
			if manifest, err := mc.GetCollectionManifest(); err == nil && manifest != nil {
				s.collectionRegistry.SyncManifest(manifest)
			}
		}
		s.eventHandler.BeforeRebalanceEnd()
		s.Open()

		s.rebalanceCount.Add(1)
		if startNano := s.rebalanceStartNano.Load(); startNano > 0 {
			elapsedMs := (time.Now().UnixNano() - startNano) / int64(time.Millisecond)
			if elapsedMs < 0 {
				elapsedMs = 0
			}
			s.rebalanceDurationMs.Store(elapsedMs)
		}

		logger.Log.Info("rebalance is finished")
		s.eventHandler.AfterRebalanceEnd()

		s.rebalanceStateMu.Lock()
		if !s.rebalancePending || s.closed.Load() {
			s.balancing = false
			s.rebalancing.Store(false)
			s.rebalancePending = false
			s.rebalanceTimer = nil
			s.rebalanceStateMu.Unlock()
			return
		}
		s.rebalancePending = false
		s.rebalanceStartNano.Store(time.Now().UnixNano())
		s.rebalanceStateMu.Unlock()

		s.closeForFollowUpRebalance()

		if !s.waitDelayOrClosed(s.rebalanceDelay()) {
			s.clearRebalanceState()
			return
		}
	}
}

func (s *stream) Save() {
	s.stateMu.RLock()
	cp := s.checkpoint
	s.stateMu.RUnlock()
	if cp != nil {
		cp.Save()
	}
}

func (s *stream) dispatchPersistSeqNo(persistSeqNo *models.PersistSeqNo) {
	if persistSeqNo == nil {
		return
	}
	s.stateMu.RLock()
	observers := s.observers
	s.stateMu.RUnlock()
	if observers != nil {
		if observer, ok := observers.Load(persistSeqNo.VbID); ok && observer != nil {
			if setter, ok := observer.(persistSeqNoUUIDSetter); ok {
				setter.SetPersistSeqNoWithUUID(persistSeqNo.VbUUID, persistSeqNo.SeqNo)
			} else {
				observer.SetPersistSeqNo(persistSeqNo.SeqNo)
			}
		}
	}
}

func (s *stream) openStream(vbID uint16) error {
	return s.openStreamWithContext(context.Background(), vbID)
}

func (s *stream) openStreamWithContext(ctx context.Context, vbID uint16) error {
	if s.streamEndNotSupportedData != nil {
		s.streamEndNotSupportedData.opMu.RLock()
		defer s.streamEndNotSupportedData.opMu.RUnlock()
		if ctx != nil && ctx.Err() != nil {
			return ctx.Err()
		}
	}

	s.stateMu.RLock()
	offsets := s.offsets
	observers := s.observers
	s.stateMu.RUnlock()

	if offsets == nil {
		return fmt.Errorf("offset map is not initialized for vbID %d", vbID)
	}

	offset, exist := offsets.Load(vbID)
	if !exist {
		err := fmt.Errorf("vbID %d not found on offset map", vbID)
		logger.Log.Error("error while opening stream", "vbID", vbID, "error", err)
		return err
	}
	if observers == nil {
		return fmt.Errorf("observers not initialized for vbID %d", vbID)
	}
	observer, ok := observers.Load(vbID)
	if !ok || observer == nil {
		return fmt.Errorf("observer not found for vbID %d", vbID)
	}
	if s.collectionRegistry != nil {
		if fc, ok := s.client.(couchbase.ContextFilteredStreamClient); ok {
			return fc.OpenStreamWithFilterContext(ctx, vbID, s.collectionRegistry.ActiveFilter(), offset, observer)
		}
		if fc, ok := s.client.(couchbase.FilteredStreamClient); ok {
			return fc.OpenStreamWithFilter(vbID, s.collectionRegistry.ActiveFilter(), offset, observer)
		}
	}
	if cc, ok := s.client.(couchbase.ContextStreamClient); ok {
		return cc.OpenStreamWithContext(ctx, vbID, s.collectionIDs, offset, observer)
	}
	return s.client.OpenStream(vbID, s.collectionIDs, offset, observer)
}

func (s *stream) openAllStreams(vbIDs []uint16, lifecycle *streamLifecycle) {
	ctx, cancel := s.newOpenContext(lifecycle)
	defer cancel()

	openWg := &sync.WaitGroup{}
	openWg.Add(len(vbIDs))

	var openErrMu sync.Mutex
	var openErr error

	for _, vbID := range vbIDs {
		go func(innerVbId uint16) {
			defer openWg.Done()
			if lifecycle != nil {
				vbMu := lifecycle.vbLock(innerVbId)
				vbMu.Lock()
				defer vbMu.Unlock()
			}
			err := s.openStreamWithContext(ctx, innerVbId)
			if err != nil {
				if s.closed.Load() || (lifecycle != nil && lifecycle.isClosing()) || ctx.Err() != nil {
					logger.Log.Debug("open stream aborted because stream is closing", "vbID", innerVbId, "error", err)
					return
				}
				logger.Log.Error("error while open stream", "vbID", innerVbId, "error", err)
				openErrMu.Lock()
				if openErr == nil {
					openErr = err
				}
				openErrMu.Unlock()
			}
		}(vbID)
	}

	openWg.Wait()
	if openErr != nil {
		if s.closed.Load() || (lifecycle != nil && lifecycle.isClosing()) {
			return
		}
		panic(openErr)
	}
}

func isBenignCloseStreamError(err error) bool {
	return errors.Is(err, gocbcore.ErrDocumentNotFound) ||
		errors.Is(err, gocbcore.ErrDCPStreamClosed) ||
		errors.Is(err, gocbcore.ErrShutdown) ||
		errors.Is(err, gocbcore.ErrSocketClosed) ||
		errors.Is(err, gocbcore.ErrRequestCanceled)
}

func logCloseStreamError(msg string, vbID uint16, err error) {
	if isBenignCloseStreamError(err) {
		logger.Log.Debug(msg, "vbID", vbID, "error", err)
		return
	}
	logger.Log.Warn(msg, "vbID", vbID, "error", err)
}

func (s *stream) closeAllStreams(lifecycle *streamLifecycle) {
	if lifecycle != nil && lifecycle.activeStreams.Load() <= 0 {
		return
	}

	s.stateMu.RLock()
	vbIDRange := s.vbIDRange
	offsets := s.offsets
	s.stateMu.RUnlock()

	if offsets == nil {
		return
	}

	// We need to do this without async when couchbase version below v5.5.0.
	// Because "gocbcore - memdopmap.go - FindOpenStream" is not thread safe.
	if s.streamEndNotSupportedData != nil {
		if vbIDRange == nil {
			return
		}
		select {
		case <-s.streamEndNotSupportedData.queue:
		default:
		}
		s.streamEndNotSupportedData.ending.Store(true)
		for vbID := vbIDRange.Start; vbID <= vbIDRange.End; vbID++ {
			select {
			case s.streamEndNotSupportedData.queue <- struct{}{}:
			case <-time.After(time.Second):
				logger.Log.Warn("timed out waiting for previous stream end on legacy mode", "vbID", vbID)
			}
			if err := s.client.CloseStream(vbID); err != nil {
				select {
				case <-s.streamEndNotSupportedData.queue:
				default:
				}
				logCloseStreamError("cannot close stream on stream end not supporting mode", vbID, err)
			}
		}
		s.streamEndNotSupportedData.ending.Store(false)
		return
	}

	var wg sync.WaitGroup
	offsets.Range(func(vbID uint16, _ *models.Offset) bool {
		wg.Add(1)
		go func(vbID uint16) {
			defer wg.Done()
			if err := s.client.CloseStream(vbID); err != nil {
				logCloseStreamError("cannot close stream", vbID, err)
			}
		}(vbID)

		return true
	})

	wg.Wait()
}

func (s *stream) wait(lifecycle *streamLifecycle) {
	if <-lifecycle.done {
		s.stopOnce.Do(func() {
			close(s.stopCh)
		})
	}
}

func (s *stream) cancelPendingRebalance() {
	s.rebalanceStateMu.Lock()
	s.closed.Store(true)
	s.closedChOnce.Do(func() {
		if s.closedCh != nil {
			close(s.closedCh)
		}
	})

	var stoppedPendingTimer bool
	if s.rebalanceTimer != nil {
		stoppedPendingTimer = s.rebalanceTimer.Stop()
		s.rebalanceTimer = nil
	}
	if stoppedPendingTimer {
		s.balancing = false
		s.rebalancePending = false
	}
	s.rebalanceStateMu.Unlock()

	if stoppedPendingTimer {
		s.rebalanceWg.Done()
	}

	s.rebalanceWg.Wait()
}

// StopPermanently terminates the stream on shutdown (both signal-cancel and finite-mode end),
// stopping any armed rebalance timer and waiting for any in-flight rebalance before closing.
func (s *stream) StopPermanently(closeWithCancel bool) {
	s.cancelPendingRebalance()
	s.opMu.Lock()
	defer s.opMu.Unlock()
	s.closeLocked(closeWithCancel)
}

func (s *stream) Close(closeWithCancel bool) {
	if closeWithCancel {
		s.StopPermanently(true)
		return
	}

	s.opMu.Lock()
	defer s.opMu.Unlock()
	s.closeLocked(false)
}

func (s *stream) closeLocked(closeWithCancel bool) {
	vBuckets := s.client.GetNumVBuckets()
	s.stateMu.Lock()
	s.open = false
	lifecycle := s.lifecycle
	s.closeWithCancel = closeWithCancel
	observers := s.observers
	cp := s.checkpoint
	rm := s.rollbackMitigation
	s.rollbackMitigation = nil
	dispatcher := s.systemEventDispatcher
	s.systemEventDispatcher = nil
	eventDisp := s.eventDispatcher
	s.eventDispatcher = nil
	s.stateMu.Unlock()

	if lifecycle != nil {
		lifecycle.markClosing()
	}
	if eventDisp != nil {
		eventDisp.abort()
	}
	if lifecycle != nil {
		lifecycle.wg.Wait()
	}

	s.eventHandler.BeforeStreamStop()

	if !s.isRollbackMitigationDisabled() && rm != nil {
		rm.Stop()
	}

	if observers != nil {
		observers.Range(func(_ uint16, observer couchbase.Observer) bool {
			observer.Close()
			return true
		})
	}

	if cp != nil {
		cp.StopSchedule()
	}

	s.closeAllStreams(lifecycle)

	if observers != nil {
		observers.Range(func(_ uint16, observer couchbase.Observer) bool {
			observer.CloseEnd()
			return true
		})
	}

	if eventDisp != nil {
		eventDisp.wait()
	}

	if s.config.Checkpoint.Type == CheckpointTypeAuto && cp != nil {
		cp.Save()
	}

	if s.pendingAcks != nil {
		s.pendingAcks.reset()
	}

	if dispatcher != nil {
		dispatcher.stop()
	}

	s.stateMu.Lock()
	s.snapshotObserversLocked(observers)
	s.snapshotCheckpointLocked(cp)
	s.observers = nil
	s.checkpoint = nil
	s.vbIDRange = nil
	s.anyDirtyOffset = false
	s.offsets = wrapper.CreateConcurrentSwissMap[uint16, *models.Offset](uint64(vBuckets))
	s.dirtyOffsets = wrapper.CreateConcurrentSwissMap[uint16, bool](uint64(vBuckets))
	s.stateMu.Unlock()

	logger.Log.Info("stream stopped")
	s.eventHandler.AfterStreamStop()
	if lifecycle != nil {
		lifecycle.activeStreams.Store(0)
	}
	s.activeStreams.Store(0)

	s.rebalanceStateMu.Lock()
	balancing := s.balancing && !s.closed.Load()
	s.rebalanceStateMu.Unlock()

	if lifecycle != nil {
		lifecycle.finish(!balancing)
	}
}

func (s *stream) GetOffsets() (*wrapper.ConcurrentSwissMap[uint16, *models.Offset], *wrapper.ConcurrentSwissMap[uint16, bool], bool) {
	s.stateMu.RLock()
	offsets, dirtyOffsets, anyDirty := s.offsets, s.dirtyOffsets, s.anyDirtyOffset
	s.stateMu.RUnlock()
	return offsets, dirtyOffsets, anyDirty
}

func (s *stream) GetObservers() *wrapper.ConcurrentSwissMap[uint16, couchbase.Observer] {
	s.stateMu.RLock()
	observers := s.observers
	s.stateMu.RUnlock()
	return observers
}

func (s *stream) snapshotObserversLocked(observers *wrapper.ConcurrentSwissMap[uint16, couchbase.Observer]) {
	if observers == nil {
		return
	}
	if s.observerMetricTotals == nil {
		s.observerMetricTotals = make(map[uint16]observerCounterTotals)
	}
	observers.Range(func(vbID uint16, obs couchbase.Observer) bool {
		if obs == nil {
			return true
		}
		m := obs.GetMetrics()
		if m == nil {
			return true
		}
		prev := s.observerMetricTotals[vbID]
		prev.mutations = max(prev.mutations, uint64(m.TotalMutations))
		prev.deletions = max(prev.deletions, uint64(m.TotalDeletions))
		prev.expirations = max(prev.expirations, uint64(m.TotalExpirations))
		s.observerMetricTotals[vbID] = prev
		return true
	})
}

func (s *stream) snapshotCheckpointLocked(cp Checkpoint) {
	if cp == nil {
		return
	}
	m := cp.GetMetric()
	if m == nil {
		return
	}
	s.checkpointSaveSuccessBase += m.SaveSuccess
	s.checkpointSaveErrorBase += m.SaveError
	s.checkpointCorruptedResetBase += m.CorruptedReset
	if m.SaveSuccess > 0 || m.OffsetWrite > 0 {
		s.lastCheckpointOffsetWrite = m.OffsetWrite
	}
	if m.SaveSuccess > 0 || m.SaveError > 0 || m.OffsetWriteLatency > 0 {
		s.lastCheckpointWriteLatency = m.OffsetWriteLatency
	}
}

func (s *stream) GetMetric() (*Metric, int32) {
	var unacked int64
	if s.pendingAcks != nil {
		unacked = s.pendingAcks.count()
	}

	s.stateMu.RLock()
	eventDisp := s.eventDispatcher
	s.stateMu.RUnlock()

	var prefetchEvents, prefetchBytes, prefetchMaxBytes int64
	if eventDisp != nil {
		prefetchEvents, prefetchBytes, prefetchMaxBytes = eventDisp.metrics()
	}

	return &Metric{
		ProcessLatency:        s.processLatencyMs.Load(),
		DcpLatency:            s.dcpLatencyMs.Load(),
		Rebalance:             int(s.rebalanceCount.Load()),
		Rebalancing:           s.rebalancing.Load(),
		RebalanceDurationMs:   s.rebalanceDurationMs.Load(),
		UnackedEvents:         unacked,
		StreamEndOk:           s.streamEndOk.Load(),
		StreamEndClosed:       s.streamEndClosed.Load(),
		StreamEndFilterEmpty:  s.streamEndFilterEmpty.Load(),
		StreamEndError:        s.streamEndError.Load(),
		OSOSnapshots:          s.osoSnapshots.Load(),
		PrefetchQueueEvents:   prefetchEvents,
		PrefetchQueueBytes:    prefetchBytes,
		PrefetchQueueMaxBytes: prefetchMaxBytes,
	}, s.activeStreams.Load()
}

func (s *stream) GetCheckpointMetric() *CheckpointMetric {
	s.stateMu.RLock()
	defer s.stateMu.RUnlock()

	m := &CheckpointMetric{
		OffsetWrite:        s.lastCheckpointOffsetWrite,
		OffsetWriteLatency: s.lastCheckpointWriteLatency,
		SaveSuccess:        s.checkpointSaveSuccessBase,
		SaveError:          s.checkpointSaveErrorBase,
		CorruptedReset:     s.checkpointCorruptedResetBase,
	}
	if s.checkpoint != nil {
		if cur := s.checkpoint.GetMetric(); cur != nil {
			if cur.SaveSuccess > 0 || cur.OffsetWrite > 0 {
				m.OffsetWrite = cur.OffsetWrite
			}
			if cur.SaveSuccess > 0 || cur.SaveError > 0 || cur.OffsetWriteLatency > 0 {
				m.OffsetWriteLatency = cur.OffsetWriteLatency
			}
			m.SaveSuccess += cur.SaveSuccess
			m.SaveError += cur.SaveError
			m.CorruptedReset += cur.CorruptedReset
		}
	}
	return m
}

func (s *stream) unmarkSavedOffsets(saved map[uint16]savedOffset) {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()

	if s.offsets == nil || s.dirtyOffsets == nil {
		s.anyDirtyOffset = false
		return
	}

	for vbID, sv := range saved {
		if current, ok := s.offsets.Load(vbID); ok && current != nil {
			if current.VbUUID != sv.vbUUID || current.SeqNo > sv.seqNo {
				// A newer offset or a rollback branch arrived while checkpoint save was in flight.
				continue
			}
		}
		s.dirtyOffsets.Store(vbID, false)
	}

	stillDirty := false
	s.dirtyOffsets.Range(func(_ uint16, dirty bool) bool {
		if dirty {
			stillDirty = true
			return false
		}
		return true
	})
	s.anyDirtyOffset = stillDirty
}

func (s *stream) UnmarkDirtyOffsets() {
	vBuckets := s.client.GetNumVBuckets()
	dirtyOffsets := wrapper.CreateConcurrentSwissMap[uint16, bool](uint64(vBuckets))
	s.stateMu.Lock()
	s.anyDirtyOffset = false
	s.dirtyOffsets = dirtyOffsets
	s.stateMu.Unlock()
}

func (s *stream) SetCollectionRegistry(registry *couchbase.CollectionRegistry) {
	s.stateMu.Lock()
	s.collectionRegistry = registry
	s.stateMu.Unlock()
}

func (s *stream) SetSystemEventHandler(handler models.SystemEventHandler) {
	if handler == nil {
		handler = models.DefaultSystemEventHandler
	}
	s.stateMu.Lock()
	s.systemEventHandler = handler
	s.stateMu.Unlock()
}

func (s *stream) GetCollectionMetric() *couchbase.CollectionRegistryMetric {
	s.stateMu.RLock()
	reg := s.collectionRegistry
	s.stateMu.RUnlock()
	if reg == nil {
		return nil
	}
	m := reg.GetMetric()
	return &m
}

func NewStream(client couchbase.Client,
	metadata metadata.Metadata,
	config *config.Dcp,
	version *couchbase.Version,
	bucketInfo *couchbase.BucketInfo,
	vBucketDiscovery VBucketDiscovery,
	consumer models.Consumer,
	collectionIDs map[uint32]string,
	stopCh chan struct{},
	eventHandler models.EventHandler,
	tc *tracing.TracerComponent,
) Stream {
	reg, _ := couchbase.NewCollectionRegistry(config, nil, collectionIDs)
	st := &stream{
		client:               client,
		metadata:             metadata,
		consumer:             consumer,
		config:               config,
		bucketInfo:           bucketInfo,
		vBucketDiscovery:     vBucketDiscovery,
		collectionIDs:        collectionIDs,
		collectionRegistry:   reg,
		lifecycle:            newStreamLifecycle(),
		stopCh:               stopCh,
		closedCh:             make(chan struct{}),
		eventHandler:         eventHandler,
		systemEventHandler:   models.DefaultSystemEventHandler,
		observerMetricTotals: make(map[uint16]observerCounterTotals),
		tracerComponent:      tc,
		pendingAcks:          newPendingAckState(),
	}

	if version != nil && version.Lower(couchbase.SrvVer550) {
		st.streamEndNotSupportedData = &streamEndNotSupportedData{
			queue:    make(chan struct{}, 1),
			closeSem: make(chan struct{}, 1),
		}
	}

	return st
}
