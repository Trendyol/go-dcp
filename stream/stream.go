package stream

import (
	"context"
	"errors"
	"fmt"
	"slices"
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
	defaultReopenMaxRetries        = 30
	defaultReopenBaseDelay         = 500 * time.Millisecond
	defaultReopenMaxDelay          = 5 * time.Second
	stateChangedReopenDelay        = 50 * time.Millisecond
	resyncCloseTimeout             = 10 * time.Second
	resyncPendingEndTimeout        = 5 * time.Second
	defaultLegacyResyncQuietWindow = 2 * time.Second
	defaultLegacyResyncCloseGap    = 200 * time.Millisecond
	barrierMarkTimeout             = 5 * time.Second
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
	vbUUID      gocbcore.VbUUID
	seqNo       uint64
	dirtyGen    uint64
	hasDirtyGen bool
}

type dirtyGenProvider interface {
	usesOffsetTable() bool
	snapshotDirtyGen(vbID uint16, useTable bool) uint64
}

type savedOffsetUnmarker interface {
	unmarkSavedOffsets(saved map[uint16]savedOffset)
}

type checkpointVBSetter interface {
	setVBuckets(vbIDs []uint16)
}

type checkpointSaveSynchronizer interface {
	runUnderSaveLock(fn func())
}

type persistSeqNoUUIDSetter interface {
	SetPersistSeqNoWithUUID(vbUUID gocbcore.VbUUID, seqNo gocbcore.SeqNo)
}

type epochProvider interface {
	CurrentEpoch() uint64
}

type appliedMembershipProvider interface {
	AppliedEpoch() uint64
	AppliedTotalMembers() int
}

type appliedAssignmentChecker interface {
	HasAppliedAssignment() bool
}

type rebalanceCoordinatorProvider interface {
	RebalanceCoordinator() membership.RebalanceCoordinator
}

type discoveryCloseNotifier interface {
	Closed() <-chan struct{}
}

type Metric struct {
	ProcessLatency           int64
	DcpLatency               int64
	ProcessLatencyHistogram  *HistogramSnapshot
	DcpLatencyHistogram      *HistogramSnapshot
	ProcessedMutationBytes   uint64
	ProcessedDeletionBytes   uint64
	ProcessedExpirationBytes uint64
	Rebalance                int
	Rebalancing              bool
	RebalanceDurationMs      int64
	UnackedEvents            int64
	OldestUnackedAgeSeconds  float64
	StreamEndOk              int64
	StreamEndClosed          int64
	StreamEndFilterEmpty     int64
	StreamEndError           int64
	OSOSnapshots             int64
	PrefetchQueueEvents      int64
	PrefetchQueueBytes       int64
	PrefetchQueueMaxBytes    int64
}

type observerCounterTotals struct {
	mutations   uint64
	deletions   uint64
	expirations uint64
}

const defaultPendingAckSlots = 1024

type pendingEventEntry struct {
	offPtr        *models.Offset
	offVal        models.EventOffset
	addedAtNano   int64
	isVal         bool
	inOSOSnapshot bool
	acked         bool
}

type vbPendingSlot struct {
	mu          sync.Mutex
	epoch       uint64
	unacked     int
	inflight    []pendingEventEntry
	head        int
	defOffset   *models.Offset
	defValue    models.EventOffset
	defIsValue  bool
	defDirty    bool
	hasDeferred bool
}

type vbOffsetSlot struct {
	mu             sync.RWMutex
	offset         models.EventOffset
	version        uint64
	syncedVersion  uint64
	dirtyGen       uint64
	syncedDirtyGen uint64
	set            bool
	dirty          bool
}

type typedConsumerProvider interface {
	UnwrapTypedConsumer() models.TypedConsumer
}

type streamAcknowledger struct {
	s *stream
}

func (a *streamAcknowledger) Ack(token *models.AckToken) {
	vbID, off, inOSOSnapshot, epoch, hasEpoch, ok := token.ConsumeWithEpoch()
	if !ok {
		return
	}
	a.s.completeEventAckValueWithEpoch(vbID, off, inOSOSnapshot, epoch, hasEpoch)
}

func (a *streamAcknowledger) Commit() {
	a.s.Save()
}

type pendingAckState struct {
	slots        [defaultPendingAckSlots]vbPendingSlot
	overflowMu   sync.Mutex
	overflow     map[uint16]*vbPendingSlot
	totalUnacked atomic.Int64
}

func newPendingAckState() *pendingAckState {
	return &pendingAckState{}
}

func (p *pendingAckState) slotFor(vbID uint16) *vbPendingSlot {
	if int(vbID) < len(p.slots) {
		return &p.slots[vbID]
	}
	p.overflowMu.Lock()
	if p.overflow == nil {
		p.overflow = make(map[uint16]*vbPendingSlot)
	}
	slot := p.overflow[vbID]
	if slot == nil {
		slot = &vbPendingSlot{}
		p.overflow[vbID] = slot
	}
	p.overflowMu.Unlock()
	return slot
}

func (p *pendingAckState) addUnackedOffset(vbID uint16, off *models.Offset, inOSOSnapshot bool) uint64 {
	return p.addUnackedEntry(vbID, pendingEventEntry{
		offPtr:        off,
		inOSOSnapshot: inOSOSnapshot,
	})
}

func (p *pendingAckState) addUnackedValue(vbID uint16, off models.EventOffset, inOSOSnapshot bool) uint64 {
	return p.addUnackedEntry(vbID, pendingEventEntry{
		offVal:        off,
		isVal:         true,
		inOSOSnapshot: inOSOSnapshot,
	})
}

func (p *pendingAckState) addUnackedEntry(vbID uint16, entry pendingEventEntry) uint64 {
	if entry.addedAtNano == 0 {
		entry.addedAtNano = time.Now().UnixNano()
	}
	slot := p.slotFor(vbID)
	slot.mu.Lock()
	epoch := slot.epoch
	slot.unacked++
	slot.inflight = append(slot.inflight, entry)
	p.totalUnacked.Add(1)
	slot.mu.Unlock()
	return epoch
}

func entrySeqNo(isVal bool, val models.EventOffset, ptr *models.Offset) uint64 {
	if isVal {
		return val.SeqNo
	}
	if ptr != nil {
		return ptr.SeqNo
	}
	return 0
}

func (p *pendingAckState) highestDeliveredSeqNo(vbID uint16) uint64 {
	slot := p.slotFor(vbID)
	slot.mu.Lock()
	var highest uint64
	for i := slot.head; i < len(slot.inflight); i++ {
		e := slot.inflight[i]
		if e.inOSOSnapshot {
			continue
		}
		highest = max(highest, entrySeqNo(e.isVal, e.offVal, e.offPtr))
	}
	if slot.hasDeferred {
		highest = max(highest, entrySeqNo(slot.defIsValue, slot.defValue, slot.defOffset))
	}
	slot.mu.Unlock()
	return highest
}

func (e pendingEventEntry) matchesCoords(vbUUID gocbcore.VbUUID, seqNo uint64, inOSO bool) bool {
	if e.acked || e.inOSOSnapshot != inOSO {
		return false
	}
	if e.isVal {
		return e.offVal.VbUUID == vbUUID && e.offVal.SeqNo == seqNo
	}
	if e.offPtr != nil {
		return e.offPtr.VbUUID == vbUUID && e.offPtr.SeqNo == seqNo
	}
	return false
}

// ackAdvanceResult returns the contiguous acknowledged prefix offset (if any) plus
// any deferred control/meta offset once all in-flight data events have drained.
type ackAdvanceResult struct {
	dataPtr   *models.Offset
	dataVal   models.EventOffset
	dataIsVal bool
	hasData   bool
	defPtr    *models.Offset
	defVal    models.EventOffset
	defIsVal  bool
	defDirty  bool
	hasDef    bool
	epoch     uint64
}

func findMatchingInflightIndex(slot *vbPendingSlot, vbUUID gocbcore.VbUUID, seqNo uint64, inOSOSnapshot bool) int {
	for i := slot.head; i < len(slot.inflight); i++ {
		if slot.inflight[i].matchesCoords(vbUUID, seqNo, inOSOSnapshot) {
			return i
		}
	}
	return -1
}

func drainAckedPrefixLocked(slot *vbPendingSlot) ackAdvanceResult {
	res := ackAdvanceResult{epoch: slot.epoch}
	// Advance only through the contiguous prefix of acknowledged entries from head.
	for slot.head < len(slot.inflight) && slot.inflight[slot.head].acked {
		e := slot.inflight[slot.head]
		slot.inflight[slot.head] = pendingEventEntry{}
		slot.head++
		if !e.inOSOSnapshot && (e.isVal || e.offPtr != nil) {
			res.dataPtr = e.offPtr
			res.dataVal = e.offVal
			res.dataIsVal = e.isVal
			res.hasData = true
		}
	}

	// Reclaim backing slice storage once head catches up (zero-alloc reuse for small rings).
	if slot.head == len(slot.inflight) {
		slot.head = 0
		if cap(slot.inflight) > 64 {
			slot.inflight = nil
		} else {
			slot.inflight = slot.inflight[:0]
		}
	} else if slot.head >= 32 && slot.head*2 >= len(slot.inflight) {
		n := copy(slot.inflight, slot.inflight[slot.head:])
		clear(slot.inflight[n:])
		slot.inflight = slot.inflight[:n]
		slot.head = 0
	}

	if slot.unacked == 0 && slot.hasDeferred {
		res.defPtr = slot.defOffset
		res.defVal = slot.defValue
		res.defIsVal = slot.defIsValue
		res.defDirty = slot.defDirty
		res.hasDef = true
		slot.defOffset = nil
		slot.defValue = models.EventOffset{}
		slot.defIsValue = false
		slot.defDirty = false
		slot.hasDeferred = false
	}

	return res
}

func (p *pendingAckState) ackEvent(
	vbID uint16,
	vbUUID gocbcore.VbUUID,
	seqNo uint64,
	inOSOSnapshot bool,
) {
	_ = p.ackEventWithEpoch(vbID, vbUUID, seqNo, inOSOSnapshot, 0, false)
}

func (p *pendingAckState) ackEventWithEpoch(
	vbID uint16,
	vbUUID gocbcore.VbUUID,
	seqNo uint64,
	inOSOSnapshot bool,
	expectedEpoch uint64,
	checkEpoch bool,
) ackAdvanceResult {
	slot := p.slotFor(vbID)
	slot.mu.Lock()
	defer slot.mu.Unlock()

	if checkEpoch && slot.epoch != expectedEpoch {
		return ackAdvanceResult{}
	}
	if slot.unacked == 0 && len(slot.inflight) == 0 {
		// Stale/post-rebalance/post-rollback ack for an untracked event must never
		// bypass FIFO tracking and jump the checkpoint past unacked events.
		return ackAdvanceResult{}
	}

	matchedIdx := findMatchingInflightIndex(slot, vbUUID, seqNo, inOSOSnapshot)
	if matchedIdx == -1 {
		// Already reset/evicted or duplicate/stale ack while other events are still unacked.
		return ackAdvanceResult{}
	}

	slot.inflight[matchedIdx].acked = true
	if slot.unacked > 0 {
		slot.unacked--
		p.totalUnacked.Add(-1)
	}

	return drainAckedPrefixLocked(slot)
}

func (p *pendingAckState) isEpochCurrent(vbID uint16, epoch uint64) bool {
	slot := p.slotFor(vbID)
	slot.mu.Lock()
	ok := slot.epoch == epoch
	slot.mu.Unlock()
	return ok
}

func (p *pendingAckState) slotDeferredCoords(slot *vbPendingSlot) (gocbcore.VbUUID, uint64) {
	if slot.defIsValue {
		return slot.defValue.VbUUID, slot.defValue.SeqNo
	}
	if slot.defOffset != nil {
		return slot.defOffset.VbUUID, slot.defOffset.SeqNo
	}
	return 0, 0
}

func (p *pendingAckState) deferIfPending(vbID uint16, off *models.Offset, dirty bool) bool {
	slot := p.slotFor(vbID)
	slot.mu.Lock()
	if slot.unacked <= 0 {
		slot.mu.Unlock()
		return false
	}
	prevUUID, prevSeq := p.slotDeferredCoords(slot)
	if !slot.hasDeferred || prevUUID != off.VbUUID || off.SeqNo >= prevSeq {
		slot.defOffset = off
		slot.defValue = models.EventOffset{}
		slot.defIsValue = false
		slot.defDirty = dirty || (slot.hasDeferred && slot.defDirty)
		slot.hasDeferred = true
	} else if dirty {
		slot.defDirty = true
	}
	slot.mu.Unlock()
	return true
}

func (p *pendingAckState) deferIfPendingValue(vbID uint16, off models.EventOffset, dirty bool) bool {
	slot := p.slotFor(vbID)
	slot.mu.Lock()
	if slot.unacked <= 0 {
		slot.mu.Unlock()
		return false
	}
	prevUUID, prevSeq := p.slotDeferredCoords(slot)
	if !slot.hasDeferred || prevUUID != off.VbUUID || off.SeqNo >= prevSeq {
		slot.defOffset = nil
		slot.defValue = off
		slot.defIsValue = true
		slot.defDirty = dirty || (slot.hasDeferred && slot.defDirty)
		slot.hasDeferred = true
	} else if dirty {
		slot.defDirty = true
	}
	slot.mu.Unlock()
	return true
}

func resetPendingSlotLocked(s *vbPendingSlot) int {
	dropped := s.unacked
	s.epoch++
	s.unacked = 0
	s.inflight = nil
	s.head = 0
	s.defOffset = nil
	s.defValue = models.EventOffset{}
	s.defIsValue = false
	s.defDirty = false
	s.hasDeferred = false
	return dropped
}

func (p *pendingAckState) reset() {
	for i := range p.slots {
		s := &p.slots[i]
		s.mu.Lock()
		if dropped := resetPendingSlotLocked(s); dropped > 0 {
			p.totalUnacked.Add(-int64(dropped))
		}
		s.mu.Unlock()
	}
	p.overflowMu.Lock()
	for _, s := range p.overflow {
		s.mu.Lock()
		if dropped := resetPendingSlotLocked(s); dropped > 0 {
			p.totalUnacked.Add(-int64(dropped))
		}
		s.mu.Unlock()
	}
	p.overflowMu.Unlock()
}

func (p *pendingAckState) resetVB(vbID uint16) {
	slot := p.slotFor(vbID)
	slot.mu.Lock()
	if dropped := resetPendingSlotLocked(slot); dropped > 0 {
		p.totalUnacked.Add(-int64(dropped))
	}
	slot.mu.Unlock()
}

func (p *pendingAckState) count() int64 {
	return p.totalUnacked.Load()
}

func oldestUnackedNanoInSlot(s *vbPendingSlot) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.unacked == 0 {
		return 0
	}
	for i := s.head; i < len(s.inflight); i++ {
		if !s.inflight[i].acked && s.inflight[i].addedAtNano > 0 {
			return s.inflight[i].addedAtNano
		}
	}
	return 0
}

func (p *pendingAckState) oldestUnackedAge(now time.Time) time.Duration {
	if p == nil || p.totalUnacked.Load() <= 0 {
		return 0
	}
	var oldest int64
	update := func(ts int64) {
		if ts > 0 && (oldest == 0 || ts < oldest) {
			oldest = ts
		}
	}
	for i := range p.slots {
		update(oldestUnackedNanoInSlot(&p.slots[i]))
	}
	p.overflowMu.Lock()
	for _, s := range p.overflow {
		update(oldestUnackedNanoInSlot(s))
	}
	p.overflowMu.Unlock()
	if oldest == 0 {
		return 0
	}
	diff := now.UnixNano() - oldest
	if diff <= 0 {
		return 0
	}
	return time.Duration(diff)
}

type stream struct {
	client                       couchbase.Client
	metadata                     metadata.Metadata
	checkpoint                   Checkpoint
	checkpointSaveFn             func()
	rollbackMitigation           couchbase.RollbackMitigation
	vBucketDiscovery             VBucketDiscovery
	eventHandler                 models.EventHandler
	systemEventHandler           models.SystemEventHandler
	systemEventDispatcher        *systemEventDispatcher
	eventDispatcher              *eventDispatcher
	collectionRegistry           *couchbase.CollectionRegistry
	config                       *config.Dcp
	rebalanceTimer               *time.Timer
	rebalanceBarrierCancel       context.CancelFunc
	vbIDRange                    *models.VbIDRange
	assignedVBs                  []bool
	dirtyOffsets                 *wrapper.ConcurrentSwissMap[uint16, bool]
	dirtyGens                    [defaultPendingAckSlots]atomic.Uint64
	dirtyGenOverflowMu           sync.Mutex
	dirtyGenOverflow             map[uint16]*atomic.Uint64
	stopCh                       chan struct{}
	closedCh                     chan struct{}
	consumer                     models.Consumer
	typedConsumer                models.TypedConsumer
	offsetTracker                models.OffsetTracker
	bucketInfo                   *couchbase.BucketInfo
	lifecycle                    *streamLifecycle
	offsets                      *wrapper.ConcurrentSwissMap[uint16, *models.Offset]
	offsetTable                  []vbOffsetSlot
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
	processLatencyHist           *latencyHistogram
	dcpLatencyHist               *latencyHistogram
	processedMutationBytes       atomic.Uint64
	processedDeletionBytes       atomic.Uint64
	processedExpirationBytes     atomic.Uint64
	rebalanceCount               atomic.Int64
	rebalanceStartNano           atomic.Int64
	rebalanceDurationMs          atomic.Int64
	numVBuckets                  atomic.Int32
	streamEndOk                  atomic.Int64
	streamEndClosed              atomic.Int64
	streamEndFilterEmpty         atomic.Int64
	streamEndError               atomic.Int64
	osoSnapshots                 atomic.Int64
	opMu                         sync.Mutex
	checkpointSaveLock           sync.Mutex
	checkpointSaveSeq            atomic.Uint64
	resetWakeCh                  chan struct{}
	resetWatchInterval           time.Duration
	resetWatchMu                 sync.Mutex
	resetWatchWg                 sync.WaitGroup
	resetEpoch                   atomic.Uint64
	resetGeneration              string
	rebalanceTimerGen            uint64
	saveFencedPending            atomic.Bool
	resetReopenPending           atomic.Bool
	resetWatchStarted            bool
	resetWatchStopped            bool
	rebalanceStateMu             sync.Mutex
	rebalanceWg                  sync.WaitGroup
	stateMu                      sync.RWMutex
	stopOnce                     sync.Once
	closedChOnce                 sync.Once
	activeStreams                atomic.Int32
	closed                       atomic.Bool
	rebalancing                  atomic.Bool
	rollbackMitigationDisabled   atomic.Bool
	anyDirtyOffset               atomic.Bool
	balancing                    bool
	rebalancePending             bool
	pendingForceFullRebalance    atomic.Bool
	closeWithCancel              atomic.Bool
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
	closing        atomic.Bool
	activeStreams  atomic.Int32
	vbLocks        map[uint16]*sync.Mutex
	resyncInFlight map[uint16]bool
	resyncClosing  map[uint16]time.Time
	endTimeClosing map[uint16]bool
	removedVBs     map[uint16]bool
	endedVBs       map[uint16]bool
	vbCancel       map[uint16]chan struct{}
	vbGen          map[uint16]uint64
	reopenEpoch    map[uint16]uint64
}

func newStreamLifecycle() *streamLifecycle {
	return &streamLifecycle{
		done:           make(chan bool, 1),
		cancelCh:       make(chan struct{}),
		vbLocks:        make(map[uint16]*sync.Mutex),
		resyncInFlight: make(map[uint16]bool),
		resyncClosing:  make(map[uint16]time.Time),
		endTimeClosing: make(map[uint16]bool),
		removedVBs:     make(map[uint16]bool),
		endedVBs:       make(map[uint16]bool),
		vbCancel:       make(map[uint16]chan struct{}),
		vbGen:          make(map[uint16]uint64),
		reopenEpoch:    make(map[uint16]uint64),
	}
}

func (l *streamLifecycle) markVBRemoved(vbID uint16) {
	l.mu.Lock()
	if l.removedVBs == nil {
		l.removedVBs = make(map[uint16]bool)
	}
	if l.vbGen == nil {
		l.vbGen = make(map[uint16]uint64)
	}
	if l.reopenEpoch == nil {
		l.reopenEpoch = make(map[uint16]uint64)
	}
	l.removedVBs[vbID] = true
	l.vbGen[vbID]++
	l.reopenEpoch[vbID]++
	if ch, ok := l.vbCancel[vbID]; ok {
		close(ch)
		delete(l.vbCancel, vbID)
	}
	l.mu.Unlock()
}

func (l *streamLifecycle) clearVBRemoved(vbID uint16) {
	l.mu.Lock()
	if l.vbGen == nil {
		l.vbGen = make(map[uint16]uint64)
	}
	if l.reopenEpoch == nil {
		l.reopenEpoch = make(map[uint16]uint64)
	}
	delete(l.removedVBs, vbID)
	delete(l.endedVBs, vbID)
	delete(l.resyncClosing, vbID)
	delete(l.endTimeClosing, vbID)
	l.vbGen[vbID]++
	l.reopenEpoch[vbID]++
	l.mu.Unlock()
}

func (l *streamLifecycle) currentVBGen(vbID uint16) uint64 {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	gen := l.vbGen[vbID]
	l.mu.Unlock()
	return gen
}

func (l *streamLifecycle) isVBGenStale(vbID uint16, gen uint64) bool {
	l.mu.Lock()
	stale := l.vbGen[vbID] != gen
	l.mu.Unlock()
	return stale
}

func (l *streamLifecycle) isReopenEpochStale(vbID uint16, epoch uint64) bool {
	l.mu.Lock()
	stale := l.reopenEpoch[vbID] != epoch
	l.mu.Unlock()
	return stale
}

func (l *streamLifecycle) addActiveStreamsLocked(delta int32, streamCounter *atomic.Int32) int32 {
	next := max(l.activeStreams.Load()+delta, 0)
	l.activeStreams.Store(next)
	if streamCounter != nil {
		streamCounter.Store(next)
	}
	return next
}

func (l *streamLifecycle) isVBRemoved(vbID uint16) bool {
	l.mu.Lock()
	removed := l.removedVBs[vbID]
	l.mu.Unlock()
	return removed
}

func (l *streamLifecycle) isVBEnded(vbID uint16) bool {
	l.mu.Lock()
	ended := l.endedVBs[vbID]
	l.mu.Unlock()
	return ended
}

func (l *streamLifecycle) vbCancelChan(vbID uint16) (<-chan struct{}, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.removedVBs[vbID] {
		return nil, true
	}
	if l.vbCancel == nil {
		l.vbCancel = make(map[uint16]chan struct{})
	}
	ch, ok := l.vbCancel[vbID]
	if !ok {
		ch = make(chan struct{})
		l.vbCancel[vbID] = ch
	}
	return ch, false
}

func makeAssignedVBSet(vBuckets int, vbIDs []uint16) []bool {
	maxLen := vBuckets
	for _, vbID := range vbIDs {
		if int(vbID)+1 > maxLen {
			maxLen = int(vbID) + 1
		}
	}
	if maxLen <= 0 {
		return nil
	}
	set := make([]bool, maxLen)
	for _, vbID := range vbIDs {
		set[vbID] = true
	}
	return set
}

func vbRangeFromSlice(vbIDs []uint16) *models.VbIDRange {
	if len(vbIDs) == 0 {
		return nil
	}
	minVB, maxVB := vbIDs[0], vbIDs[0]
	for _, vb := range vbIDs[1:] {
		if vb < minVB {
			minVB = vb
		}
		if vb > maxVB {
			maxVB = vb
		}
	}
	return &models.VbIDRange{Start: minVB, End: maxVB}
}

func diffVBuckets(current, desired []uint16) (kept, removed, added []uint16) {
	cur := slices.Clone(current)
	des := slices.Clone(desired)
	slices.Sort(cur)
	slices.Sort(des)

	i, j := 0, 0
	for i < len(cur) && j < len(des) {
		switch {
		case cur[i] == des[j]:
			kept = append(kept, cur[i])
			i++
			j++
		case cur[i] < des[j]:
			removed = append(removed, cur[i])
			i++
		default:
			added = append(added, des[j])
			j++
		}
	}
	removed = append(removed, cur[i:]...)
	added = append(added, des[j:]...)
	return kept, removed, added
}

func (s *stream) isVBAssignedLocked(vbID uint16) bool {
	if len(s.assignedVBs) > 0 {
		return int(vbID) < len(s.assignedVBs) && s.assignedVBs[vbID]
	}
	return s.vbIDRange != nil && s.vbIDRange.In(vbID)
}

func (s *stream) currentAssignedVBIDsLocked() []uint16 {
	if len(s.assignedVBs) > 0 {
		out := make([]uint16, 0, len(s.assignedVBs))
		for vb, ok := range s.assignedVBs {
			if ok {
				out = append(out, uint16(vb))
			}
		}
		return out
	}
	if s.offsets == nil {
		return nil
	}
	var out []uint16
	s.offsets.Range(func(vbID uint16, _ *models.Offset) bool {
		out = append(out, vbID)
		return true
	})
	slices.Sort(out)
	return out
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
	l.closing.Store(true)
	l.mu.Unlock()
	l.cancelOnce.Do(func() {
		if l.cancelCh != nil {
			close(l.cancelCh)
		}
	})
}

func (l *streamLifecycle) isClosing() bool {
	return l.closing.Load()
}

type streamEndNotSupportedData struct {
	queue             chan struct{}
	closeSem          chan struct{}
	resyncQuietWindow time.Duration
	resyncCloseGap    time.Duration
	lastStreamEndNano atomic.Int64
	lastCloseNano     atomic.Int64
	ending            atomic.Bool
	opMu              sync.RWMutex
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
	if observers != nil {
		if obs, ok := observers.Load(vbID); ok && obs != nil {
			if checker, ok := obs.(couchbase.OffsetOrderChecker); ok {
				return checker.IsStaleOffset(current.VbUUID, current.SeqNo, candidate.VbUUID, candidate.SeqNo)
			}
		}
	}
	if current.VbUUID == candidate.VbUUID {
		return current.SeqNo > candidate.SeqNo
	}
	return false
}

func buildOpenedOffset(
	current *models.Offset,
	found bool,
	res couchbase.StreamOpenResult,
	autoResetLatest bool,
) (*models.Offset, bool) {
	if res.RolledBack {
		var latestSeqNo uint64
		if res.LatestSeqNo != 0 || res.SeqNo == 0 {
			latestSeqNo = uint64(res.LatestSeqNo)
		} else if found && current != nil {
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
		}, autoResetLatest
	}
	return nil, false
}

func (s *stream) isStaleOffsetValue(
	vbID uint16,
	observers *wrapper.ConcurrentSwissMap[uint16, couchbase.Observer],
	current models.EventOffset,
	candidate models.EventOffset,
) bool {
	if observers != nil {
		if obs, ok := observers.Load(vbID); ok && obs != nil {
			if checker, ok := obs.(couchbase.OffsetOrderChecker); ok {
				return checker.IsStaleOffset(current.VbUUID, current.SeqNo, candidate.VbUUID, candidate.SeqNo)
			}
		}
	}
	if current.VbUUID == candidate.VbUUID {
		return current.SeqNo > candidate.SeqNo
	}
	return false
}

func initOffsetTable(
	vBuckets int,
	offsets *wrapper.ConcurrentSwissMap[uint16, *models.Offset],
	dirtyOffsets *wrapper.ConcurrentSwissMap[uint16, bool],
) []vbOffsetSlot {
	if vBuckets <= 0 {
		return nil
	}
	table := make([]vbOffsetSlot, vBuckets)
	if offsets != nil {
		offsets.Range(func(vbID uint16, off *models.Offset) bool {
			if int(vbID) < len(table) && off != nil {
				dirty := false
				if dirtyOffsets != nil {
					dirty, _ = dirtyOffsets.Load(vbID)
				}
				table[vbID].offset = models.EventOffsetFromOffset(off)
				table[vbID].version = 1
				table[vbID].syncedVersion = 1
				table[vbID].set = true
				table[vbID].dirty = dirty
			}
			return true
		})
	}
	return table
}

func (s *stream) syncOffsetSlotLocked(vbID uint16) {
	if s.offsetTable == nil || s.offsets == nil || int(vbID) >= len(s.offsetTable) {
		return
	}
	slot := &s.offsetTable[vbID]
	slot.mu.Lock()
	if !slot.set || slot.version == slot.syncedVersion {
		slot.mu.Unlock()
		return
	}
	off := slot.offset.ToOffset()
	s.offsets.Store(vbID, off)
	slot.syncedVersion = slot.version
	slot.mu.Unlock()
}

func (s *stream) dirtyGenCounter(vbID uint16) *atomic.Uint64 {
	if int(vbID) < len(s.dirtyGens) {
		return &s.dirtyGens[vbID]
	}
	s.dirtyGenOverflowMu.Lock()
	if s.dirtyGenOverflow == nil {
		s.dirtyGenOverflow = make(map[uint16]*atomic.Uint64)
	}
	c := s.dirtyGenOverflow[vbID]
	if c == nil {
		c = &atomic.Uint64{}
		s.dirtyGenOverflow[vbID] = c
	}
	s.dirtyGenOverflowMu.Unlock()
	return c
}

func (s *stream) bumpDirtyGen(vbID uint16) {
	s.dirtyGenCounter(vbID).Add(1)
}

func (s *stream) usesOffsetTable() bool {
	s.stateMu.RLock()
	has := s.offsetTable != nil
	s.stateMu.RUnlock()
	return has
}

func (s *stream) snapshotDirtyGen(vbID uint16, useTable bool) uint64 {
	if useTable {
		s.stateMu.RLock()
		table := s.offsetTable
		if table != nil && int(vbID) < len(table) {
			slot := &table[vbID]
			slot.mu.RLock()
			gen := slot.syncedDirtyGen
			slot.mu.RUnlock()
			s.stateMu.RUnlock()
			return gen
		}
		s.stateMu.RUnlock()
	}
	return s.dirtyGenCounter(vbID).Load()
}

func (s *stream) syncOffsetTableLocked() {
	if s.offsetTable == nil || s.offsets == nil {
		return
	}
	for i := range s.offsetTable {
		slot := &s.offsetTable[i]
		slot.mu.Lock()
		if !slot.set || (slot.version == slot.syncedVersion && slot.dirtyGen == slot.syncedDirtyGen) {
			slot.mu.Unlock()
			continue
		}
		if slot.version != slot.syncedVersion {
			off := slot.offset.ToOffset()
			s.offsets.Store(uint16(i), off)
			slot.syncedVersion = slot.version
		}
		slot.syncedDirtyGen = slot.dirtyGen
		slot.mu.Unlock()
	}
}

func applyOpenedOffset(
	offsets *wrapper.ConcurrentSwissMap[uint16, *models.Offset],
	table []vbOffsetSlot,
	res couchbase.StreamOpenResult,
	autoResetLatest bool,
) (*models.Offset, bool, gocbcore.VbUUID) {
	var (
		updatedOffset *models.Offset
		prevVbUUID    gocbcore.VbUUID
		markDirty     bool
	)

	apply := func() {
		offsets.StoreIf(res.VbID, func(current *models.Offset, found bool) (*models.Offset, bool) {
			if found && current != nil {
				prevVbUUID = current.VbUUID
			}
			next, dirty := buildOpenedOffset(current, found, res, autoResetLatest)
			if next == nil {
				return current, false
			}
			updatedOffset = next
			markDirty = dirty
			return next, true
		})
	}

	if table != nil && int(res.VbID) < len(table) {
		slot := &table[res.VbID]
		slot.mu.Lock()
		if slot.set {
			prevVbUUID = slot.offset.VbUUID
		}
		if slot.set && slot.version != slot.syncedVersion {
			offsets.Store(res.VbID, slot.offset.ToOffset())
			slot.syncedVersion = slot.version
		}
		apply()
		if updatedOffset != nil {
			slot.offset = models.EventOffsetFromOffset(updatedOffset)
			slot.set = true
			slot.version++
			slot.syncedVersion = slot.version
			if markDirty {
				slot.dirty = true
				slot.dirtyGen++
				slot.syncedDirtyGen = slot.dirtyGen
			}
		}
		slot.mu.Unlock()
		return updatedOffset, markDirty, prevVbUUID
	}

	apply()
	return updatedOffset, markDirty, prevVbUUID
}

func (s *stream) onStreamOpen(res couchbase.StreamOpenResult) {
	s.onStreamOpenAt(res, nil, 0, nil)
}

func isStreamOpenLifecycleStale(lifecycle *streamLifecycle, vbID uint16, expectedGen uint64) bool {
	return lifecycle != nil && (lifecycle.isClosing() || lifecycle.isVBRemoved(vbID) || lifecycle.isVBGenStale(vbID, expectedGen))
}

func (s *stream) isCurrentObserverLocked(vbID uint16, obs couchbase.Observer) bool {
	if obs == nil {
		return true
	}
	if s.observers == nil {
		return false
	}
	curObs, ok := s.observers.Load(vbID)
	return ok && curObs == obs
}

func (s *stream) isStreamOpenTargetValidLocked(
	vbID uint16,
	lifecycle *streamLifecycle,
	expectedGen uint64,
	obs couchbase.Observer,
) bool {
	if lifecycle != nil && s.lifecycle != lifecycle {
		return false
	}
	if !s.isCurrentObserverLocked(vbID, obs) || isStreamOpenLifecycleStale(lifecycle, vbID, expectedGen) {
		return false
	}
	return s.offsets != nil && s.dirtyOffsets != nil && s.isVBAssignedLocked(vbID)
}

func (s *stream) onStreamOpenAt(
	res couchbase.StreamOpenResult,
	lifecycle *streamLifecycle,
	expectedGen uint64,
	obs couchbase.Observer,
) {
	if s.closed.Load() || isStreamOpenLifecycleStale(lifecycle, res.VbID, expectedGen) {
		return
	}

	needsNonZeroVbUUID := s.config != nil && requiresNonZeroEmptyVbUUID(s.config.Checkpoint.AutoReset)

	s.stateMu.RLock()
	if !s.isStreamOpenTargetValidLocked(res.VbID, lifecycle, expectedGen, obs) {
		s.stateMu.RUnlock()
		return
	}
	offsets, dirtyOffsets, table := s.offsets, s.dirtyOffsets, s.offsetTable

	if s.pendingAcks != nil {
		// Clear any prior unacked/deferred entries on every valid (re)open so replayed,
		// compacted, or interrupted OSO events cannot stall FIFO checkpoint advancement.
		s.pendingAcks.resetVB(res.VbID)
	}

	updatedOffset, markDirty, _ := applyOpenedOffset(offsets, table, res, needsNonZeroVbUUID)

	if updatedOffset != nil && markDirty {
		s.markDirtyOffset(res.VbID, dirtyOffsets)
	}
	s.stateMu.RUnlock()

	if updatedOffset != nil {
		if s.offsetTracker != nil {
			s.offsetTracker.TrackOffset(res.VbID, models.EventOffsetFromOffset(updatedOffset))
		}
		if s.consumer != nil {
			s.consumer.TrackOffset(res.VbID, updatedOffset)
		}
	}
}

func (s *stream) updateOffsetSlotLocked(
	vbID uint16,
	offset *models.Offset,
	dirty bool,
	checkEpoch bool,
	expectedEpoch uint64,
	table []vbOffsetSlot,
	offsets *wrapper.ConcurrentSwissMap[uint16, *models.Offset],
	observers *wrapper.ConcurrentSwissMap[uint16, couchbase.Observer],
) (models.EventOffset, bool, bool) {
	candVal := models.EventOffsetFromOffset(offset)
	slot := &table[vbID]
	slot.mu.Lock()
	if checkEpoch && s.pendingAcks != nil && !s.pendingAcks.isEpochCurrent(vbID, expectedEpoch) {
		slot.mu.Unlock()
		return candVal, false, false
	}
	if slot.set && s.isStaleOffsetValue(vbID, observers, slot.offset, candVal) {
		markedDirty := false
		if dirty && slot.offset.VbUUID == candVal.VbUUID && slot.offset.SeqNo > candVal.SeqNo {
			// A higher non-dirty metadata offset raced ahead of an async user ack on the
			// same VbUUID; keep the higher offset but preserve dirty=true so it persists.
			slot.dirty = true
			slot.dirtyGen++
			markedDirty = true
		}
		slot.mu.Unlock()
		return candVal, false, markedDirty
	}
	slot.offset = candVal
	slot.set = true
	slot.version++
	slot.syncedVersion = slot.version
	if dirty {
		slot.dirty = true
		slot.dirtyGen++
		slot.syncedDirtyGen = slot.dirtyGen
	}
	offsets.StoreIf(vbID, func(current *models.Offset, found bool) (*models.Offset, bool) {
		if found && s.isStaleOffset(vbID, observers, current, offset) {
			return current, false
		}
		return offset, true
	})
	slot.mu.Unlock()
	return candVal, true, dirty
}

func (s *stream) markDirtyOffset(vbID uint16, dirtyOffsets *wrapper.ConcurrentSwissMap[uint16, bool]) {
	s.bumpDirtyGen(vbID)
	dirtyOffsets.StoreIf(vbID, func(p bool, f bool) (v bool, s bool) {
		if !f || !p {
			return true, true
		}
		return p, false
	})
	if !s.anyDirtyOffset.Load() {
		s.anyDirtyOffset.Store(true)
	}
}

func (s *stream) setOffset(vbID uint16, offset *models.Offset, dirty bool) {
	s.setOffsetChecked(vbID, offset, dirty, false, 0)
}

func (s *stream) storeOffsetMapLocked(
	vbID uint16,
	offset *models.Offset,
	dirty bool,
	checkEpoch bool,
	expectedEpoch uint64,
	offsets *wrapper.ConcurrentSwissMap[uint16, *models.Offset],
	observers *wrapper.ConcurrentSwissMap[uint16, couchbase.Observer],
) (updated bool, shouldMarkDirty bool) {
	offsets.StoreIf(vbID, func(current *models.Offset, found bool) (*models.Offset, bool) {
		if checkEpoch && s.pendingAcks != nil && !s.pendingAcks.isEpochCurrent(vbID, expectedEpoch) {
			return current, false
		}
		if found && s.isStaleOffset(vbID, observers, current, offset) {
			if dirty && current != nil && offset != nil && current.VbUUID == offset.VbUUID && current.SeqNo > offset.SeqNo {
				shouldMarkDirty = true
			}
			return current, false
		}
		updated = true
		shouldMarkDirty = dirty
		return offset, true
	})
	return updated, shouldMarkDirty
}

func (s *stream) setOffsetChecked(vbID uint16, offset *models.Offset, dirty bool, checkEpoch bool, expectedEpoch uint64) {
	s.stateMu.RLock()
	offsets := s.offsets
	dirtyOffsets := s.dirtyOffsets
	observers := s.observers
	table := s.offsetTable

	if offsets == nil || dirtyOffsets == nil || !s.isVBAssignedLocked(vbID) {
		s.stateMu.RUnlock()
		logger.Log.Warn("vbID does not belong to our range", "vbID", vbID)
		return
	}

	var candVal models.EventOffset
	updated := false
	shouldMarkDirty := false
	if table != nil && int(vbID) < len(table) && offset != nil {
		candVal, updated, shouldMarkDirty = s.updateOffsetSlotLocked(
			vbID, offset, dirty, checkEpoch, expectedEpoch, table, offsets, observers,
		)
	} else {
		updated, shouldMarkDirty = s.storeOffsetMapLocked(vbID, offset, dirty, checkEpoch, expectedEpoch, offsets, observers)
		if updated && offset != nil {
			candVal = models.EventOffsetFromOffset(offset)
		}
	}

	if shouldMarkDirty {
		s.markDirtyOffset(vbID, dirtyOffsets)
	}
	s.stateMu.RUnlock()

	if updated {
		if s.offsetTracker != nil {
			s.offsetTracker.TrackOffset(vbID, candVal)
		}
		if s.consumer != nil {
			s.consumer.TrackOffset(vbID, offset)
		}
	}
}

func (s *stream) setOffsetValue(vbID uint16, off models.EventOffset, dirty bool) {
	s.setOffsetValueChecked(vbID, off, dirty, false, 0)
}

func (s *stream) setOffsetValueChecked(vbID uint16, off models.EventOffset, dirty bool, checkEpoch bool, expectedEpoch uint64) {
	s.stateMu.RLock()
	table := s.offsetTable
	dirtyOffsets := s.dirtyOffsets
	observers := s.observers

	if dirtyOffsets == nil || !s.isVBAssignedLocked(vbID) {
		s.stateMu.RUnlock()
		logger.Log.Warn("vbID does not belong to our range", "vbID", vbID)
		return
	}

	if table != nil && int(vbID) < len(table) {
		slot := &table[vbID]
		slot.mu.Lock()
		if checkEpoch && s.pendingAcks != nil && !s.pendingAcks.isEpochCurrent(vbID, expectedEpoch) {
			slot.mu.Unlock()
			s.stateMu.RUnlock()
			return
		}
		if slot.set && s.isStaleOffsetValue(vbID, observers, slot.offset, off) {
			if dirty && slot.offset.VbUUID == off.VbUUID && slot.offset.SeqNo > off.SeqNo {
				becameDirty := !slot.dirty
				slot.dirty = true
				slot.dirtyGen++
				s.bumpDirtyGen(vbID)
				if becameDirty {
					dirtyOffsets.Store(vbID, true)
					if !s.anyDirtyOffset.Load() {
						s.anyDirtyOffset.Store(true)
					}
				}
			}
			slot.mu.Unlock()
			s.stateMu.RUnlock()
			return
		}
		slot.offset = off
		slot.set = true
		slot.version++
		if dirty {
			becameDirty := !slot.dirty
			slot.dirty = true
			slot.dirtyGen++
			s.bumpDirtyGen(vbID)
			if becameDirty {
				dirtyOffsets.Store(vbID, true)
				if !s.anyDirtyOffset.Load() {
					s.anyDirtyOffset.Store(true)
				}
			}
		}
		slot.mu.Unlock()
		s.stateMu.RUnlock()

		if s.offsetTracker != nil {
			s.offsetTracker.TrackOffset(vbID, off)
		}
		return
	}
	s.stateMu.RUnlock()

	s.setOffsetChecked(vbID, off.ToOffset(), dirty, checkEpoch, expectedEpoch)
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

func (s *stream) setControlOrMetaOffsetValue(vbID uint16, off models.EventOffset, dirty bool, inOSOSnapshot bool) {
	if inOSOSnapshot {
		return
	}
	if s.pendingAcks != nil && s.pendingAcks.deferIfPendingValue(vbID, off, dirty) {
		return
	}
	s.setOffsetValue(vbID, off, dirty)
}

func (s *stream) applyAckAdvance(vbID uint16, res ackAdvanceResult) {
	if res.hasData {
		if res.dataIsVal {
			s.setOffsetValueChecked(vbID, res.dataVal, true, true, res.epoch)
		} else if res.dataPtr != nil {
			s.setOffsetChecked(vbID, res.dataPtr, true, true, res.epoch)
		}
	}
	if res.hasDef {
		if res.defIsVal {
			s.setOffsetValueChecked(vbID, res.defVal, res.defDirty, true, res.epoch)
		} else if res.defPtr != nil {
			s.setOffsetChecked(vbID, res.defPtr, res.defDirty, true, res.epoch)
		}
	}
}

func (s *stream) completeEventAckValueWithEpoch(
	vbID uint16,
	off models.EventOffset,
	inOSOSnapshot bool,
	epoch uint64,
	checkEpoch bool,
) {
	if s.pendingAcks == nil {
		if !inOSOSnapshot {
			s.setOffsetValue(vbID, off, true)
		}
		return
	}
	res := s.pendingAcks.ackEventWithEpoch(vbID, off.VbUUID, off.SeqNo, inOSOSnapshot, epoch, checkEpoch)
	s.applyAckAdvance(vbID, res)
}

func (s *stream) recordDcpLatency(eventTime time.Time) {
	if !eventTime.IsZero() {
		dcpDuration := max(time.Since(eventTime), 0)
		s.dcpLatencyMs.Store(dcpDuration.Milliseconds())
		s.dcpLatencyHist.observe(dcpDuration)
	}
}

func (s *stream) recordProcessLatency(d time.Duration) {
	d = max(d, 0)
	s.processLatencyMs.Store(d.Milliseconds())
	s.processLatencyHist.observe(d)
}

func (s *stream) trackTypedUnacked(vbID uint16, off models.EventOffset, inOSOSnapshot bool) (uint64, bool) {
	if s.pendingAcks == nil {
		return 0, false
	}
	return s.pendingAcks.addUnackedValue(vbID, off, inOSOSnapshot), true
}

func (s *stream) handleTypedMutation(ev *models.MutationEvent, inOSOSnapshot bool) {
	if helpers.HasMetadataPrefix(ev.Key) {
		s.setControlOrMetaOffsetValue(ev.VbID, ev.Offset, false, inOSOSnapshot)
		return
	}
	s.recordDcpLatency(ev.EventTime)
	s.processedMutationBytes.Add(uint64(len(ev.Key) + len(ev.Value)))
	ackEpoch, hasAckEpoch := s.trackTypedUnacked(ev.VbID, ev.Offset, inOSOSnapshot)
	if hasAckEpoch {
		ev.SetAckEpoch(ackEpoch)
	}
	start := time.Now()
	acked := s.typedConsumer.OnMutation(ev)
	s.recordProcessLatency(time.Since(start))
	if acked {
		s.completeEventAckValueWithEpoch(ev.VbID, ev.Offset, inOSOSnapshot, ackEpoch, hasAckEpoch)
	}
}

func (s *stream) handleTypedDeletion(ev *models.DeletionEvent, inOSOSnapshot bool) {
	if helpers.HasMetadataPrefix(ev.Key) {
		s.setControlOrMetaOffsetValue(ev.VbID, ev.Offset, false, inOSOSnapshot)
		return
	}
	s.recordDcpLatency(ev.EventTime)
	s.processedDeletionBytes.Add(uint64(len(ev.Key) + len(ev.Value)))
	ackEpoch, hasAckEpoch := s.trackTypedUnacked(ev.VbID, ev.Offset, inOSOSnapshot)
	if hasAckEpoch {
		ev.SetAckEpoch(ackEpoch)
	}
	start := time.Now()
	if s.typedConsumer.OnDeletion(ev) {
		s.recordProcessLatency(time.Since(start))
		s.completeEventAckValueWithEpoch(ev.VbID, ev.Offset, inOSOSnapshot, ackEpoch, hasAckEpoch)
		return
	}
	s.recordProcessLatency(time.Since(start))
}

func (s *stream) handleTypedExpiration(ev *models.ExpirationEvent, inOSOSnapshot bool) {
	if helpers.HasMetadataPrefix(ev.Key) {
		s.setControlOrMetaOffsetValue(ev.VbID, ev.Offset, false, inOSOSnapshot)
		return
	}
	s.recordDcpLatency(ev.EventTime)
	s.processedExpirationBytes.Add(uint64(len(ev.Key)))
	ackEpoch, hasAckEpoch := s.trackTypedUnacked(ev.VbID, ev.Offset, inOSOSnapshot)
	if hasAckEpoch {
		ev.SetAckEpoch(ackEpoch)
	}
	start := time.Now()
	acked := s.typedConsumer.OnExpiration(ev)
	s.recordProcessLatency(time.Since(start))
	if acked {
		s.completeEventAckValueWithEpoch(ev.VbID, ev.Offset, inOSOSnapshot, ackEpoch, hasAckEpoch)
	}
}

type listenerAckCtx struct {
	ctx           models.ListenerContext
	stream        *stream
	offset        *models.Offset
	ackEpoch      uint64
	vbID          uint16
	inOSOSnapshot bool
	hasAckEpoch   bool
	acked         atomic.Bool
}

func (a *listenerAckCtx) ack() {
	if a.acked.Swap(true) {
		return
	}
	if a.stream.pendingAcks == nil {
		if !a.inOSOSnapshot {
			a.stream.setOffset(a.vbID, a.offset, true)
		}
		return
	}
	var vbUUID gocbcore.VbUUID
	var seqNo uint64
	if a.offset != nil {
		vbUUID = a.offset.VbUUID
		seqNo = a.offset.SeqNo
	}
	res := a.stream.pendingAcks.ackEventWithEpoch(a.vbID, vbUUID, seqNo, a.inOSOSnapshot, a.ackEpoch, a.hasAckEpoch)
	a.stream.applyAckAdvance(a.vbID, res)
}

func (s *stream) recordLegacyProcessedBytes(payload interface{}) {
	switch v := payload.(type) {
	case models.DcpMutation:
		if v.DcpMutation != nil {
			s.processedMutationBytes.Add(uint64(len(v.Key) + len(v.Value)))
		}
	case models.DcpDeletion:
		if v.DcpDeletion != nil {
			s.processedDeletionBytes.Add(uint64(len(v.Key) + len(v.Value)))
		}
	case models.DcpExpiration:
		if v.DcpExpiration != nil {
			s.processedExpirationBytes.Add(uint64(len(v.Key)))
		}
	}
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

	s.recordDcpLatency(eventTime)
	s.recordLegacyProcessedBytes(payload)

	s.stateMu.RLock()
	commitFn := s.checkpointSaveFn
	s.stateMu.RUnlock()
	if commitFn == nil {
		commitFn = s.Save
	}

	var (
		ackEpoch    uint64
		hasAckEpoch bool
	)
	if s.pendingAcks != nil {
		ackEpoch = s.pendingAcks.addUnackedOffset(vbID, offset, inOSOSnapshot)
		hasAckEpoch = true
	}

	holder := &listenerAckCtx{
		ctx: models.ListenerContext{
			Commit:                  commitFn,
			Event:                   payload,
			ListenerTracerComponent: s.tracerComponent.NewListenerTracerComponent(spanCtx),
		},
		stream:        s,
		offset:        offset,
		ackEpoch:      ackEpoch,
		vbID:          vbID,
		inOSOSnapshot: inOSOSnapshot,
		hasAckEpoch:   hasAckEpoch,
	}
	holder.ctx.Ack = holder.ack

	start := time.Now()

	s.consumer.ConsumeEvent(&holder.ctx)

	s.recordProcessLatency(time.Since(start))
}

func (s *stream) listen(args models.ListenerArgs) {
	switch v := args.Event.(type) {
	case models.DcpMutation:
		var key []byte
		if v.DcpMutation != nil {
			key = v.Key
		}
		s.waitAndForward(args.Event, args.TraceContext, v.Offset, v.VbID, v.EventTime, key, args.InOSOSnapshot)
	case models.DcpDeletion:
		var key []byte
		if v.DcpDeletion != nil {
			key = v.Key
		}
		s.waitAndForward(args.Event, args.TraceContext, v.Offset, v.VbID, v.EventTime, key, args.InOSOSnapshot)
	case models.DcpExpiration:
		var key []byte
		if v.DcpExpiration != nil {
			key = v.Key
		}
		s.waitAndForward(args.Event, args.TraceContext, v.Offset, v.VbID, v.EventTime, key, args.InOSOSnapshot)
	case models.DcpSeqNoAdvanced:
		s.setControlOrMetaOffset(v.VbID, v.Offset, !v.NonDirty, args.InOSOSnapshot)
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

func (s *stream) newVBOpenContext(lifecycle *streamLifecycle, vbID uint16) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())

	var (
		lifecycleCancelCh <-chan struct{}
		vbCancelCh        <-chan struct{}
	)
	if lifecycle != nil {
		lifecycleCancelCh = lifecycle.cancelCh
		var removed bool
		vbCancelCh, removed = lifecycle.vbCancelChan(vbID)
		if removed {
			cancel()
			return ctx, cancel
		}
	}
	closedCh := s.closedCh

	if s.closed.Load() || (lifecycle != nil && lifecycle.isClosing()) {
		cancel()
		return ctx, cancel
	}

	if lifecycleCancelCh == nil && closedCh == nil && vbCancelCh == nil {
		return ctx, cancel
	}

	go func() {
		select {
		case <-lifecycleCancelCh:
			cancel()
		case <-vbCancelCh:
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

func (s *stream) closeEndedStreamWithRetry(vbID uint16, lifecycle *streamLifecycle, vbGen uint64) {
	vbMu := lifecycle.vbLock(vbID)
	vbMu.Lock()
	defer vbMu.Unlock()

	if lifecycle.isClosing() || lifecycle.isVBRemoved(vbID) || lifecycle.isVBGenStale(vbID, vbGen) || s.closed.Load() {
		return
	}

	ctx, cancel := s.newVBOpenContext(lifecycle, vbID)
	defer cancel()

	delay := 100 * time.Millisecond
	const maxAttempts = 5
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if lifecycle.isClosing() || lifecycle.isVBRemoved(vbID) || lifecycle.isVBGenStale(vbID, vbGen) || ctx.Err() != nil {
			return
		}
		closeCtx, closeCancel := context.WithTimeout(ctx, resyncCloseTimeout)
		err := s.closeStreamLegacySafe(closeCtx, vbID, lifecycle, vbMu, func() bool {
			return !lifecycle.isClosing() && !lifecycle.isVBRemoved(vbID) && !lifecycle.isVBGenStale(vbID, vbGen) && ctx.Err() == nil
		})
		closeCancel()
		if err == nil || isBenignCloseStreamError(err) {
			return
		}
		logCloseStreamError("cannot close stream after finite endTime reached", vbID, err)
		if attempt == maxAttempts {
			return
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		delay = min(delay*2, time.Second)
	}
}

func (s *stream) closeStreamLegacySafe(
	ctx context.Context,
	vbID uint16,
	lifecycle *streamLifecycle,
	heldVBMu *sync.Mutex,
	stillValid func() bool,
) error {
	if s.streamEndNotSupportedData == nil {
		return s.closeStreamWithContext(ctx, vbID)
	}
	// Preserve global lock ordering: closeSem -> vbMu -> opMu.
	if heldVBMu != nil {
		heldVBMu.Unlock()
		defer heldVBMu.Lock()
	}
	if !s.acquireLegacyResyncSlot(ctx) {
		return ctx.Err()
	}
	defer s.releaseLegacyResyncSlot()

	var vbMu *sync.Mutex
	if heldVBMu != nil {
		vbMu = heldVBMu
	} else if lifecycle != nil {
		vbMu = lifecycle.vbLock(vbID)
	}
	if vbMu != nil {
		vbMu.Lock()
		defer vbMu.Unlock()
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if stillValid != nil && !stillValid() {
		return nil
	}
	s.streamEndNotSupportedData.opMu.Lock()
	defer s.streamEndNotSupportedData.opMu.Unlock()
	return s.closeStreamWithContext(ctx, vbID)
}

func (s *stream) refreshCollectionManifest() bool {
	if s.collectionRegistry == nil || s.client == nil {
		return false
	}
	mc, ok := s.client.(couchbase.ManifestClient)
	if !ok {
		return false
	}
	manifest, err := mc.GetCollectionManifest()
	if err != nil {
		logger.Log.Warn("failed to refresh collection manifest", "error", err)
		return false
	}
	s.collectionRegistry.SyncManifest(manifest)
	return true
}

func (s *stream) onEndTimeReachedAt(vbID uint16, lifecycle *streamLifecycle, expectedGen uint64) {
	if lifecycle == nil || s.closed.Load() {
		return
	}

	lifecycle.mu.Lock()
	if lifecycle.closing.Load() || lifecycle.removedVBs[vbID] || lifecycle.vbGen[vbID] != expectedGen ||
		lifecycle.endTimeClosing[vbID] || s.closed.Load() {
		lifecycle.mu.Unlock()
		return
	}
	if lifecycle.endTimeClosing == nil {
		lifecycle.endTimeClosing = make(map[uint16]bool)
	}
	lifecycle.endTimeClosing[vbID] = true
	lifecycle.wg.Add(1)
	lifecycle.mu.Unlock()

	go func() {
		defer lifecycle.wg.Done()
		s.closeEndedStreamWithRetry(vbID, lifecycle, expectedGen)
	}()
}

func (s *stream) currentOffsetSeqNo(vbID uint16) (uint64, bool) {
	s.stateMu.RLock()
	if !s.isVBAssignedLocked(vbID) {
		s.stateMu.RUnlock()
		return 0, false
	}
	if s.offsetTable != nil && int(vbID) < len(s.offsetTable) {
		slot := &s.offsetTable[vbID]
		slot.mu.RLock()
		set := slot.set
		seq := slot.offset.SeqNo
		slot.mu.RUnlock()
		if set {
			s.stateMu.RUnlock()
			return seq, true
		}
	}
	offsets := s.offsets
	s.stateMu.RUnlock()
	if offsets == nil {
		return 0, false
	}
	off, ok := offsets.Load(vbID)
	if !ok || off == nil {
		return 0, false
	}
	return off.SeqNo, true
}

func (s *stream) snapshotEndSeqNosForCatchup(lifecycle *streamLifecycle) *wrapper.ConcurrentSwissMap[uint16, uint64] {
	if s.client == nil {
		return nil
	}
	ctx, cancel := s.newOpenContext(lifecycle)
	defer cancel()
	timeout := resyncCloseTimeout
	if s.config != nil && s.config.Checkpoint.Timeout > 0 && s.config.Checkpoint.Timeout < timeout {
		timeout = s.config.Checkpoint.Timeout
	}
	reqCtx, reqCancel := context.WithTimeout(ctx, timeout)
	defer reqCancel()

	var (
		endSeqNos *wrapper.ConcurrentSwissMap[uint16, uint64]
		err       error
	)
	if ctxClient, ok := s.client.(couchbase.VBucketSeqNosContextClient); ok {
		endSeqNos, err = ctxClient.GetVBucketSeqNosWithContext(reqCtx, false)
	} else {
		endSeqNos, err = s.client.GetVBucketSeqNos(false)
	}
	if err != nil {
		if reqCtx.Err() == nil {
			logger.Log.Warn("failed to snapshot vBucket seqNos at finite endTime", "error", err)
		}
		return nil
	}
	return endSeqNos
}

func (s *stream) addCatchupTargetsFromSnapshot(
	lifecycle *streamLifecycle,
	endSeqNos *wrapper.ConcurrentSwissMap[uint16, uint64],
	seenVBs map[uint16]bool,
	targets map[uint16]uint64,
	lastSeen map[uint16]uint64,
) bool {
	if endSeqNos == nil {
		return false
	}
	s.stateMu.RLock()
	vbIDs := s.currentAssignedVBIDsLocked()
	s.stateMu.RUnlock()

	added := false
	for _, vbID := range vbIDs {
		if seenVBs[vbID] {
			continue
		}
		seenVBs[vbID] = true
		targetSeq, ok := endSeqNos.Load(vbID)
		if !ok || targetSeq == 0 {
			continue
		}
		if s.isEndTimeVBDone(lifecycle, vbID) {
			continue
		}
		curSeq, assigned := s.currentOffsetSeqNo(vbID)
		if !assigned || curSeq >= targetSeq {
			continue
		}
		targets[vbID] = targetSeq
		lastSeen[vbID] = curSeq
		added = true
	}
	return added
}

func (s *stream) collectEndTimeCatchupTargets(
	lifecycle *streamLifecycle,
) (*wrapper.ConcurrentSwissMap[uint16, uint64], map[uint16]bool, map[uint16]uint64, map[uint16]uint64) {
	if s.client == nil {
		return nil, nil, nil, nil
	}
	s.stateMu.RLock()
	hasOffsets := s.offsets != nil
	s.stateMu.RUnlock()
	if !hasOffsets {
		return nil, nil, nil, nil
	}

	endSeqNos := s.snapshotEndSeqNosForCatchup(lifecycle)
	if endSeqNos == nil {
		return nil, nil, nil, nil
	}

	seenVBs := make(map[uint16]bool)
	targets := make(map[uint16]uint64)
	lastSeen := make(map[uint16]uint64)
	s.addCatchupTargetsFromSnapshot(lifecycle, endSeqNos, seenVBs, targets, lastSeen)
	return endSeqNos, seenVBs, targets, lastSeen
}

func (s *stream) isEndTimeVBDone(lifecycle *streamLifecycle, vbID uint16) bool {
	lifecycle.mu.Lock()
	done := lifecycle.endedVBs[vbID] || lifecycle.endTimeClosing[vbID] || lifecycle.removedVBs[vbID]
	lifecycle.mu.Unlock()
	return done
}

func (s *stream) stepEndTimeCatchupTargets(
	lifecycle *streamLifecycle,
	seenVBs map[uint16]bool,
	targets map[uint16]uint64,
	lastSeen map[uint16]uint64,
) bool {
	progressed := false
	for vbID, targetSeq := range targets {
		if s.isEndTimeVBDone(lifecycle, vbID) {
			delete(targets, vbID)
			if lifecycle.isVBRemoved(vbID) {
				delete(seenVBs, vbID)
			}
			progressed = true
			continue
		}
		curSeq, assigned := s.currentOffsetSeqNo(vbID)
		if !assigned {
			delete(targets, vbID)
			delete(seenVBs, vbID)
			progressed = true
			continue
		}
		if s.pendingAcks != nil {
			curSeq = max(curSeq, s.pendingAcks.highestDeliveredSeqNo(vbID))
		}
		if curSeq >= targetSeq {
			delete(targets, vbID)
			progressed = true
			continue
		}
		if curSeq > lastSeen[vbID] {
			lastSeen[vbID] = curSeq
			progressed = true
		}
	}
	return progressed
}

func (s *stream) hasQueuedDispatchEvents() bool {
	s.stateMu.RLock()
	eventDisp := s.eventDispatcher
	s.stateMu.RUnlock()
	return eventDisp != nil && eventDisp.hasInFlight()
}

func (s *stream) waitForEndTimeCatchup(lifecycle *streamLifecycle, rmGrace time.Duration) bool {
	endSeqNos, seenVBs, targets, lastSeen := s.collectEndTimeCatchupTargets(lifecycle)
	if len(targets) == 0 {
		return !lifecycle.isClosing() && !s.closed.Load()
	}

	idleGrace := max(250*time.Millisecond, rmGrace+250*time.Millisecond)
	lastProgress := time.Now()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()

	for len(targets) > 0 {
		select {
		case <-lifecycle.cancelCh:
			return false
		case <-s.closedCh:
			return false
		case <-ticker.C:
		}
		if lifecycle.isClosing() || s.closed.Load() {
			return false
		}

		// Include any vBuckets newly acquired via incremental rebalance while catching up.
		addedNew := s.addCatchupTargetsFromSnapshot(lifecycle, endSeqNos, seenVBs, targets, lastSeen)
		progressed := s.stepEndTimeCatchupTargets(lifecycle, seenVBs, targets, lastSeen)
		if len(targets) == 0 {
			if s.addCatchupTargetsFromSnapshot(lifecycle, endSeqNos, seenVBs, targets, lastSeen) {
				lastProgress = time.Now()
				continue
			}
			return true
		}
		if progressed || addedNew || s.hasQueuedDispatchEvents() {
			lastProgress = time.Now()
		} else if time.Since(lastProgress) >= idleGrace {
			return true
		}
	}
	return true
}

func (s *stream) waitTimerOrCancel(d time.Duration, lifecycle *streamLifecycle) bool {
	if d <= 0 {
		return true
	}
	timer := time.NewTimer(d)
	select {
	case <-lifecycle.cancelCh:
		timer.Stop()
		return false
	case <-s.closedCh:
		timer.Stop()
		return false
	case <-timer.C:
		return true
	}
}

func (s *stream) startEndTimeTimer(lifecycle *streamLifecycle, hasOpenEndedVBs bool) {
	if lifecycle == nil || s.config == nil || !s.config.IsDcpModeFinite() || s.config.Dcp.EndTime == nil {
		return
	}
	endTime := *s.config.Dcp.EndTime
	remaining := time.Until(endTime)
	if remaining <= 0 && !hasOpenEndedVBs {
		return
	}
	if remaining < 0 {
		remaining = 0
	}

	lifecycle.mu.Lock()
	if lifecycle.closing.Load() || s.closed.Load() {
		lifecycle.mu.Unlock()
		return
	}
	lifecycle.wg.Add(1)
	lifecycle.mu.Unlock()

	go func() {
		defer lifecycle.wg.Done()
		if !s.waitTimerOrCancel(remaining, lifecycle) {
			return
		}

		var rmGrace time.Duration
		// Allow in-flight rollback mitigation observations for events <= EndTime to flush.
		if !s.isRollbackMitigationDisabled() {
			rmGrace = min(max(s.config.RollbackMitigation.Interval, 0), 2*time.Second)
			if !s.waitTimerOrCancel(rmGrace, lifecycle) {
				return
			}
		}

		if !s.waitForEndTimeCatchup(lifecycle, rmGrace) {
			return
		}

		// Drain any already-prefetched events before terminating the finite stream so
		// events with eventTime <= EndTime are delivered rather than aborted.
		s.stateMu.RLock()
		eventDisp := s.eventDispatcher
		s.stateMu.RUnlock()
		if eventDisp != nil {
			eventDisp.drainAll()
		}

		if lifecycle.isClosing() || s.closed.Load() {
			return
		}

		logger.Log.Info("finite mode endTime reached, stopping stream", "endTime", endTime)
		lifecycle.finish(true)
	}()
}

func (s *stream) onBranchInvalidatedAt(vbID uint16, streamGen uint64, lifecycle *streamLifecycle, expectedGen uint64) {
	if lifecycle == nil || s.closed.Load() {
		return
	}

	lifecycle.mu.Lock()
	if lifecycle.closing.Load() || lifecycle.removedVBs[vbID] || lifecycle.vbGen[vbID] != expectedGen || s.closed.Load() {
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
		s.resyncBranchInvalidatedAt(vbID, streamGen, lifecycle, expectedGen)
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
	return !s.closed.Load() && !lifecycle.isClosing() && !lifecycle.isVBRemoved(vbID) && s.isObserverBranchInvalidatedAt(vbID, streamGen)
}

func (s *stream) waitForLegacyResyncQuiet(
	ctx context.Context,
	vbID uint16,
	streamGen uint64,
	lifecycle *streamLifecycle,
) bool {
	if s.streamEndNotSupportedData == nil {
		return true
	}
	window := s.streamEndNotSupportedData.resyncQuietWindow
	if window <= 0 {
		return true
	}

	// On Couchbase < 5.5.0, gocbcore's MB-26363 workaround reads client.opList
	// without client.lock on CmdDcpCloseStream responses. Waiting for a quiet
	// StreamEnd window lets server-initiated failover StreamEnds heal streams
	// without calling CloseStream and avoids racing with dcpBufferQ removals.
	minReadyAt := time.Now().Add(window)
	for {
		if !s.canResyncBranch(vbID, streamGen, lifecycle) {
			return false
		}
		target := minReadyAt
		if lastEnd := s.streamEndNotSupportedData.lastStreamEndNano.Load(); lastEnd > 0 {
			if endQuietAt := time.Unix(0, lastEnd).Add(window); endQuietAt.After(target) {
				target = endQuietAt
			}
		}
		remaining := time.Until(target)
		if remaining <= 0 {
			return s.canResyncBranch(vbID, streamGen, lifecycle)
		}
		timer := time.NewTimer(remaining)
		select {
		case <-ctx.Done():
			timer.Stop()
			return false
		case <-timer.C:
		}
	}
}

func (s *stream) waitForLegacyCloseGap(
	ctx context.Context,
	vbID uint16,
	streamGen uint64,
	lifecycle *streamLifecycle,
) bool {
	if s.streamEndNotSupportedData == nil {
		return true
	}
	gap := s.streamEndNotSupportedData.resyncCloseGap
	if gap <= 0 {
		return true
	}
	for {
		if !s.canResyncBranch(vbID, streamGen, lifecycle) {
			return false
		}
		var target time.Time
		if lastClose := s.streamEndNotSupportedData.lastCloseNano.Load(); lastClose > 0 {
			target = time.Unix(0, lastClose).Add(gap)
		}
		if lastEnd := s.streamEndNotSupportedData.lastStreamEndNano.Load(); lastEnd > 0 {
			if endQuietAt := time.Unix(0, lastEnd).Add(gap); endQuietAt.After(target) {
				target = endQuietAt
			}
		}
		remaining := time.Until(target)
		if remaining <= 0 {
			return s.canResyncBranch(vbID, streamGen, lifecycle)
		}
		timer := time.NewTimer(remaining)
		select {
		case <-ctx.Done():
			timer.Stop()
			return false
		case <-timer.C:
		}
	}
}

func (s *stream) canResyncBranchAt(vbID uint16, streamGen uint64, lifecycle *streamLifecycle, expectedGen uint64) bool {
	return !s.closed.Load() && !lifecycle.isClosing() && !lifecycle.isVBRemoved(vbID) &&
		!lifecycle.isVBGenStale(vbID, expectedGen) && s.isObserverBranchInvalidatedAt(vbID, streamGen)
}

func (s *stream) resyncBranchInvalidated(vbID uint16, streamGen uint64, lifecycle *streamLifecycle) {
	if lifecycle == nil {
		return
	}
	s.resyncBranchInvalidatedAt(vbID, streamGen, lifecycle, lifecycle.currentVBGen(vbID))
}

func (s *stream) resyncBranchInvalidatedAt(vbID uint16, streamGen uint64, lifecycle *streamLifecycle, expectedGen uint64) {
	if !s.canResyncBranchAt(vbID, streamGen, lifecycle, expectedGen) {
		return
	}

	ctx, cancel := s.newVBOpenContext(lifecycle, vbID)
	defer cancel()

	if !s.waitForLegacyResyncQuiet(ctx, vbID, streamGen, lifecycle) {
		return
	}

	// On Couchbase < 5.5.0, gocbcore's MB-26363 workaround reads client.opList
	// (Find / FindOpenStream) without holding client.lock on CmdDcpCloseStream
	// responses. Serialize CloseStream calls before acquiring vbMu so queued
	// resyncs do not block reopenStream on other vBuckets or race with opList writes.
	if !s.acquireLegacyResyncSlot(ctx) {
		return
	}
	defer s.releaseLegacyResyncSlot()

	if !s.waitForLegacyCloseGap(ctx, vbID, streamGen, lifecycle) {
		return
	}

	vbMu := lifecycle.vbLock(vbID)
	vbMu.Lock()
	defer vbMu.Unlock()

	if !s.canResyncBranchAt(vbID, streamGen, lifecycle, expectedGen) {
		return
	}

	if s.streamEndNotSupportedData != nil {
		s.streamEndNotSupportedData.opMu.Lock()
		defer s.streamEndNotSupportedData.opMu.Unlock()
		if !s.canResyncBranchAt(vbID, streamGen, lifecycle, expectedGen) {
			return
		}
	}

	lifecycle.mu.Lock()
	if lifecycle.closing.Load() || lifecycle.removedVBs[vbID] || lifecycle.vbGen[vbID] != expectedGen || s.closed.Load() {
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
	if s.streamEndNotSupportedData != nil {
		s.streamEndNotSupportedData.lastCloseNano.Store(time.Now().UnixNano())
	}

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

func (s *stream) isReopenAbortedAt(
	ctx context.Context,
	vbID uint16,
	lifecycle *streamLifecycle,
	vbGen uint64,
) bool {
	if s.closed.Load() || ctx.Err() != nil {
		return true
	}
	if lifecycle == nil {
		return false
	}
	return lifecycle.isClosing() ||
		lifecycle.isVBRemoved(vbID) ||
		lifecycle.isVBEnded(vbID) ||
		lifecycle.isVBGenStale(vbID, vbGen)
}

func (s *stream) isReopenSuperseded(
	ctx context.Context,
	vbID uint16,
	lifecycle *streamLifecycle,
	vbGen uint64,
	expectedReopenEpoch uint64,
) bool {
	if s.isReopenAbortedAt(ctx, vbID, lifecycle, vbGen) {
		return true
	}
	return lifecycle != nil && lifecycle.isReopenEpochStale(vbID, expectedReopenEpoch)
}

func advanceReopenEpoch(lifecycle *streamLifecycle, vbID uint16) uint64 {
	if lifecycle == nil {
		return 0
	}
	lifecycle.mu.Lock()
	if lifecycle.reopenEpoch == nil {
		lifecycle.reopenEpoch = make(map[uint16]uint64)
	}
	lifecycle.reopenEpoch[vbID]++
	next := lifecycle.reopenEpoch[vbID]
	lifecycle.mu.Unlock()
	return next
}

func (s *stream) markVBEndedTerminal(vbID uint16, lifecycle *streamLifecycle, vbGen uint64) {
	if lifecycle == nil {
		return
	}
	lifecycle.mu.Lock()
	if lifecycle.closing.Load() || lifecycle.removedVBs[vbID] || lifecycle.vbGen[vbID] != vbGen || lifecycle.endedVBs[vbID] {
		lifecycle.mu.Unlock()
		return
	}
	if lifecycle.endedVBs == nil {
		lifecycle.endedVBs = make(map[uint16]bool)
	}
	lifecycle.endedVBs[vbID] = true
	activeStreams := lifecycle.addActiveStreamsLocked(-1, &s.activeStreams)
	lifecycle.mu.Unlock()
	if activeStreams == 0 {
		s.finishLifecycleIfNotBalancing(lifecycle)
	}
}

func (s *stream) finishLifecycleIfNotBalancing(lifecycle *streamLifecycle) {
	if lifecycle == nil {
		return
	}
	s.rebalanceStateMu.Lock()
	balancing := s.balancing
	s.rebalanceStateMu.Unlock()
	if !balancing {
		lifecycle.finish(true)
	}
}

func (s *stream) finishEndedOpenLifecycle() {
	if s.closed.Load() {
		return
	}
	s.stateMu.RLock()
	open := s.open
	offsets := s.offsets
	lifecycle := s.lifecycle
	s.stateMu.RUnlock()
	if open && offsets != nil && offsets.Count() > 0 && lifecycle != nil &&
		!lifecycle.isClosing() && lifecycle.activeStreams.Load() == 0 {
		lifecycle.finish(true)
	}
}

func (s *stream) handleReopenStreamError(
	ctx context.Context,
	vbID uint16,
	err error,
	lifecycle *streamLifecycle,
	vbGen uint64,
	expectedReopenEpoch uint64,
	vbMu *sync.Mutex,
) bool {
	if errors.Is(err, gocbcore.ErrDCPStreamFilterEmpty) {
		logger.Log.Warn("re-open stream skipped because subscribed collection/scope filter is empty", "vbID", vbID)
		s.markVBEndedTerminal(vbID, lifecycle, vbGen)
		return true
	}
	// On live scope/collection drop or drop+recreate before system events drain,
	// sync the latest manifest so subsequent retries use live IDs or exit cleanly.
	if errors.Is(err, gocbcore.ErrCollectionNotFound) || errors.Is(err, gocbcore.ErrScopeNotFound) {
		if s.refreshCollectionManifest() && !s.collectionRegistry.HasActiveTargets() {
			logger.Log.Warn("re-open stream skipped after manifest sync showed no active targets", "vbID", vbID)
			s.markVBEndedTerminal(vbID, lifecycle, vbGen)
			return true
		}
	}
	// Clean up any leaked server-side DCP stream before retrying on ErrDocumentExists.
	if errors.Is(err, gocbcore.ErrDocumentExists) {
		cleanupCtx, cleanupCancel := context.WithTimeout(ctx, resyncCloseTimeout)
		_ = s.closeStreamLegacySafe(cleanupCtx, vbID, lifecycle, vbMu, func() bool {
			return !s.isReopenSuperseded(ctx, vbID, lifecycle, vbGen, expectedReopenEpoch)
		})
		cleanupCancel()
	}
	return false
}

func (s *stream) reopenStreamAtEpoch(
	vbID uint16,
	endErr error,
	lifecycle *streamLifecycle,
	vbGen uint64,
	expectedReopenEpoch uint64,
) {
	var vbMu *sync.Mutex
	if lifecycle != nil {
		vbMu = lifecycle.vbLock(vbID)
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

	ctx, cancel := s.newVBOpenContext(lifecycle, vbID)
	defer cancel()

	if s.isReopenSuperseded(ctx, vbID, lifecycle, vbGen, expectedReopenEpoch) {
		return
	}

	if !s.waitBeforeStateChangedReopen(ctx, endErr, fixedDelay) {
		return
	}

	for attempt := 1; attempt <= maxRetries; attempt++ {
		if s.isReopenSuperseded(ctx, vbID, lifecycle, vbGen, expectedReopenEpoch) {
			logger.Log.Debug("re-open stream aborted because stream is closing or superseded", "vbID", vbID)
			return
		}

		expectedReopenEpoch = advanceReopenEpoch(lifecycle, vbID)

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

		if s.isReopenAbortedAt(ctx, vbID, lifecycle, vbGen) {
			logger.Log.Debug("re-open stream aborted because stream is closing", "vbID", vbID, "error", err)
			return
		}

		if s.handleReopenStreamError(ctx, vbID, err, lifecycle, vbGen, expectedReopenEpoch, vbMu) {
			return
		}
		if s.isReopenSuperseded(ctx, vbID, lifecycle, vbGen, expectedReopenEpoch) {
			logger.Log.Debug("re-open stream aborted because stream is closing or superseded", "vbID", vbID, "error", err)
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
	s.listenEndInternal(endContext, lifecycle, 0, false, true)
}

func (s *stream) listenEndAt(endContext models.DcpStreamEndContext, lifecycle *streamLifecycle, expectedGen uint64) {
	s.listenEndInternal(endContext, lifecycle, expectedGen, true, true)
}

func (s *stream) listenEndAtDispatched(endContext models.DcpStreamEndContext, lifecycle *streamLifecycle, expectedGen uint64) {
	s.listenEndInternal(endContext, lifecycle, expectedGen, true, false)
}

func (s *stream) recordLegacyStreamEnd() {
	if s.streamEndNotSupportedData == nil {
		return
	}
	s.streamEndNotSupportedData.lastStreamEndNano.Store(time.Now().UnixNano())
	if s.streamEndNotSupportedData.ending.Load() {
		select {
		case <-s.streamEndNotSupportedData.queue:
		default:
		}
	}
}

func (s *stream) listenEndInternal(
	endContext models.DcpStreamEndContext,
	lifecycle *streamLifecycle,
	expectedGen uint64,
	checkGen bool,
	recordLegacy bool,
) {
	if recordLegacy {
		s.recordLegacyStreamEnd()
	}
	lifecycle.mu.Lock()
	if lifecycle.closing.Load() || lifecycle.removedVBs[endContext.Event.VbID] ||
		(checkGen && lifecycle.vbGen[endContext.Event.VbID] != expectedGen) {
		lifecycle.mu.Unlock()
		return
	}

	_, wasResyncClosing := lifecycle.resyncClosing[endContext.Event.VbID]
	delete(lifecycle.resyncClosing, endContext.Event.VbID)
	isResyncClose := wasResyncClosing && errors.Is(endContext.Err, gocbcore.ErrDCPStreamClosed)

	isEndTimeClose := lifecycle.endTimeClosing[endContext.Event.VbID]
	delete(lifecycle.endTimeClosing, endContext.Event.VbID)
	if isEndTimeClose {
		endContext.Err = nil
	}

	if !isResyncClose {
		s.recordStreamEnd(endContext.Err)
	}

	closeWithCancel := s.closeWithCancel.Load()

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
		vbGen := lifecycle.vbGen[endContext.Event.VbID]
		if lifecycle.reopenEpoch == nil {
			lifecycle.reopenEpoch = make(map[uint16]uint64)
		}
		reopenEpoch := lifecycle.reopenEpoch[endContext.Event.VbID]
		lifecycle.wg.Add(1)
		lifecycle.mu.Unlock()
		go func(vbID uint16, endErr error, gen, rEpoch uint64) {
			defer lifecycle.wg.Done()
			s.reopenStreamAtEpoch(vbID, endErr, lifecycle, gen, rEpoch)
		}(endContext.Event.VbID, endContext.Err, vbGen, reopenEpoch)
	} else {
		if lifecycle.endedVBs == nil {
			lifecycle.endedVBs = make(map[uint16]bool)
		}
		if lifecycle.endedVBs[endContext.Event.VbID] {
			lifecycle.mu.Unlock()
			return
		}
		lifecycle.endedVBs[endContext.Event.VbID] = true
		activeStreams := lifecycle.addActiveStreamsLocked(-1, &s.activeStreams)
		lifecycle.mu.Unlock()
		if activeStreams == 0 {
			s.finishLifecycleIfNotBalancing(lifecycle)
		}
	}
}

func (s *stream) Open() {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	s.openLocked(true)
}

func (s *stream) newEventDispatcherForVBuckets(vbCount int) *eventDispatcher {
	if s.config == nil || !s.config.Dcp.Prefetch.Enabled || vbCount <= 0 {
		return nil
	}

	workers := s.config.Dcp.Prefetch.Workers
	if workers <= 0 {
		workers = config.DefaultPrefetchWorkers()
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

	var disp *eventDispatcher
	if s.typedConsumer != nil {
		disp = newEventDispatcherWithTyped(
			workers,
			maxBytes,
			s.listen,
			s.listenEnd,
			s.handleTypedMutation,
			s.handleTypedDeletion,
			s.handleTypedExpiration,
		)
	} else {
		disp = newEventDispatcher(workers, maxBytes, s.listen, s.listenEnd)
	}
	disp.onEndAt = s.listenEndAtDispatched
	return disp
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
	if eventDisp != nil {
		listenFn = func(args models.ListenerArgs) { eventDisp.enqueueEvent(args) }
	}

	typedHandlers, hasTyped := s.buildTypedEventHandlers(eventDisp)

	observers := wrapper.CreateConcurrentSwissMap[uint16, couchbase.Observer](uint64(vBuckets))
	offsets.Range(func(vbID uint16, off *models.Offset) bool {
		expectedGen := lifecycle.currentVBGen(vbID)
		endFn := func(ctx models.DcpStreamEndContext) { s.listenEndAt(ctx, lifecycle, expectedGen) }
		if eventDisp != nil {
			endFn = func(ctx models.DcpStreamEndContext) {
				if s.streamEndNotSupportedData != nil {
					s.streamEndNotSupportedData.lastStreamEndNano.Store(time.Now().UnixNano())
					if s.streamEndNotSupportedData.ending.Load() {
						select {
						case <-s.streamEndNotSupportedData.queue:
						default:
						}
					}
				}
				eventDisp.enqueueEndAt(ctx, lifecycle, expectedGen)
			}
		}
		obs := couchbase.NewObserver(&observerCfg,
			vbID, off.LatestSeqNo, listenFn,
			endFn,
			s.collectionIDs, s.tracerComponent,
		)
		if hasTyped {
			if typedSetter, ok := obs.(couchbase.TypedEventHandlersSetter); ok {
				typedSetter.SetTypedEventHandlers(typedHandlers)
			}
		}
		if setter, ok := obs.(couchbase.CollectionRegistryAware); ok && s.collectionRegistry != nil {
			setter.SetCollectionRegistry(s.collectionRegistry)
		}
		if openSetter, ok := obs.(couchbase.StreamOpenHandlerSetter); ok {
			openSetter.SetStreamOpenHandler(func(res couchbase.StreamOpenResult) {
				s.onStreamOpenAt(res, lifecycle, expectedGen, obs)
			})
		}
		if invalidSetter, ok := obs.(couchbase.BranchInvalidationHandlerSetter); ok {
			invalidSetter.SetBranchInvalidatedHandler(func(vb uint16, streamGen uint64) {
				s.onBranchInvalidatedAt(vb, streamGen, lifecycle, expectedGen)
			})
		}
		if endTimeSetter, ok := obs.(couchbase.EndTimeReachedHandlerSetter); ok {
			endTimeSetter.SetEndTimeReachedHandler(func(vb uint16) {
				s.onEndTimeReachedAt(vb, lifecycle, expectedGen)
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

func (s *stream) buildTypedEventHandlers(eventDisp *eventDispatcher) (couchbase.TypedEventHandlers, bool) {
	if s.typedConsumer == nil {
		return couchbase.TypedEventHandlers{}, false
	}

	if eventDisp != nil {
		return couchbase.TypedEventHandlers{
			OnMutation: func(ev *models.MutationEvent, inOSO bool, snappyBuf *[]byte) {
				eventDisp.enqueueTypedMutation(ev, inOSO, snappyBuf)
			},
			OnDeletion: func(ev *models.DeletionEvent, inOSO bool, snappyBuf *[]byte) {
				eventDisp.enqueueTypedDeletion(ev, inOSO, snappyBuf)
			},
			OnExpiration: func(ev *models.ExpirationEvent, inOSO bool) {
				eventDisp.enqueueTypedExpiration(ev, inOSO)
			},
			PoolSnappy: true,
		}, true
	}

	return couchbase.TypedEventHandlers{
		OnMutation: func(ev *models.MutationEvent, inOSO bool, _ *[]byte) {
			s.handleTypedMutation(ev, inOSO)
		},
		OnDeletion: func(ev *models.DeletionEvent, inOSO bool, _ *[]byte) {
			s.handleTypedDeletion(ev, inOSO)
		},
		OnExpiration: func(ev *models.ExpirationEvent, inOSO bool) {
			s.handleTypedExpiration(ev, inOSO)
		},
		PoolSnappy: false,
	}, true
}

func (s *stream) resolveRollbackDisabled() bool {
	// Determine rollback mitigation disable state BEFORE constructing observers so
	// ephemeral buckets never block inside observer.waitRollbackMitigation.
	rollbackDisabled := s.isRollbackMitigationDisabled()
	if !rollbackDisabled && s.bucketInfo != nil && s.bucketInfo.IsEphemeral() {
		logger.Log.Info("rollback mitigation is disabled for ephemeral bucket")
		s.rollbackMitigationDisabled.Store(true)
		return true
	}
	return rollbackDisabled
}

func (s *stream) startRollbackMitigationLocked(vbIDs []uint16, rollbackDisabled bool) {
	if rollbackDisabled || len(vbIDs) == 0 {
		return
	}
	rm := couchbase.NewRollbackMitigation(s.client, s.config, vbIDs, s.dispatchPersistSeqNo)
	if setter, ok := rm.(couchbase.PersistSeqNoValueDispatcherSetter); ok {
		setter.SetPersistSeqNoValueDispatcher(s.dispatchPersistSeqNoValue)
	}
	s.stateMu.Lock()
	s.rollbackMitigation = rm
	s.stateMu.Unlock()
	rm.Start()
}

func (s *stream) openAssignedStreamsLocked(vbIDs []uint16, lifecycle *streamLifecycle, openNow time.Time) {
	if len(vbIDs) == 0 {
		if s.config.IsDcpModeFinite() &&
			(s.config.Dcp.EndTime == nil || !s.config.Dcp.EndTime.After(openNow)) &&
			lifecycle != nil {
			lifecycle.finish(true)
		}
		return
	}
	if s.collectionRegistry != nil && !s.collectionRegistry.HasActiveTargets() {
		logger.Log.Warn("no active subscribed collections or scope remaining; skipping stream open")
		lifecycle.mu.Lock()
		for _, vbID := range vbIDs {
			lifecycle.endedVBs[vbID] = true
		}
		lifecycle.activeStreams.Store(0)
		s.activeStreams.Store(0)
		lifecycle.mu.Unlock()
		lifecycle.finish(true)
		return
	}
	s.openAllStreams(vbIDs, lifecycle)
}

func (s *stream) hasOpenEndedVBuckets(offsets *wrapper.ConcurrentSwissMap[uint16, *models.Offset]) bool {
	if !s.config.IsDcpModeFinite() || s.config.Dcp.EndTime == nil || offsets == nil {
		return false
	}
	found := false
	offsets.Range(func(_ uint16, off *models.Offset) bool {
		if off != nil && off.LatestSeqNo == helpers.MaxIntValue {
			found = true
			return false
		}
		return true
	})
	return found
}

func (s *stream) commitOpenStateLocked(
	vbIDRange *models.VbIDRange,
	assignedVBs []bool,
	cp Checkpoint,
	offsets *wrapper.ConcurrentSwissMap[uint16, *models.Offset],
	offsetTable []vbOffsetSlot,
	dirtyOffsets *wrapper.ConcurrentSwissMap[uint16, bool],
	anyDirtyOffset bool,
	observers *wrapper.ConcurrentSwissMap[uint16, couchbase.Observer],
	dispatcher *systemEventDispatcher,
	eventDisp *eventDispatcher,
) {
	s.stateMu.Lock()
	s.vbIDRange = vbIDRange
	s.assignedVBs = assignedVBs
	s.checkpoint = cp
	s.offsets = offsets
	s.offsetTable = offsetTable
	s.dirtyOffsets = dirtyOffsets
	s.anyDirtyOffset.Store(anyDirtyOffset)
	s.observers = observers
	s.systemEventDispatcher = dispatcher
	s.eventDispatcher = eventDisp
	s.stateMu.Unlock()
}

func (s *stream) openLocked(waitBarrier bool) {
	_ = s.openLockedForEpoch(waitBarrier, 0)
}

func (s *stream) reopenAfterResetLocked() bool {
	s.rebalanceStateMu.Lock()
	balancing := s.balancing
	if balancing && s.rebalanceTimer == nil && s.rebalanceBarrierCancel == nil {
		s.rebalancePending = true
	}
	s.rebalanceStateMu.Unlock()
	if balancing {
		return false
	}
	_ = s.openLockedForEpoch(true, 0)
	return s.IsOpen()
}

func (s *stream) resolveOpenVBucketsLocked(waitBarrier bool, approvedEpoch uint64) ([]uint16, bool, bool) {
	for {
		vbIDs := s.vBucketDiscovery.Get()
		appliedEpoch := s.appliedMembershipEpoch()
		appliedTotalMembers := s.appliedTotalMembers()
		if s.closed.Load() || s.isDiscoveryClosed() {
			return nil, false, false
		}
		if !waitBarrier {
			if s.isRebalanceEpochSuperseded(approvedEpoch) {
				return nil, true, false
			}
			return vbIDs, false, true
		}
		if s.coordinateInitialOpen(appliedEpoch, appliedTotalMembers) {
			return vbIDs, false, true
		}
		if s.closed.Load() || s.isDiscoveryClosed() {
			return nil, false, false
		}
		curEpoch := s.currentMembershipEpoch()
		if curEpoch == 0 || curEpoch == appliedEpoch {
			return vbIDs, false, true
		}
		logger.Log.Info(
			"initial open barrier interrupted by topology change, retrying for updated epoch",
			"previousEpoch", appliedEpoch,
			"currentEpoch", curEpoch,
		)
	}
}

func (s *stream) openLockedForEpoch(waitBarrier bool, approvedEpoch uint64) bool {
	if s.closed.Load() {
		return false
	}

	vBuckets := s.client.GetNumVBuckets()
	s.numVBuckets.Store(int32(vBuckets))

	vbIDs, superseded, ok := s.resolveOpenVBucketsLocked(waitBarrier, approvedEpoch)
	if !ok {
		return superseded
	}

	openNow := time.Now()
	latestSeqNoInitializer := offset.NewOffsetLatestSeqNoInitAt(s.config, openNow)
	cp := NewCheckpoint(s, vbIDs, s.client, s.metadata, s.config, latestSeqNoInitializer)
	if rawCP, ok := cp.(*checkpoint); ok {
		rawCP.bindSharedSaveLock(&s.checkpointSaveLock, &s.checkpointSaveSeq)
		rawCP.bindCloseChannel(s.closedCh)
		rawCP.bindSaveFencedCallback(s.onCheckpointSaveFenced)
	}
	offsets, dirtyOffsets, anyDirtyOffset := cp.Load()
	if s.closed.Load() || s.isDiscoveryClosed() || offsets == nil {
		return false
	}
	if rawCP, ok := cp.(*checkpoint); ok {
		s.resetEpoch.Store(rawCP.loadedResetEpoch())
		s.setResetGeneration(rawCP.loadedResetGeneration())
	}

	lifecycle := newStreamLifecycle()
	s.stateMu.Lock()
	s.lifecycle = lifecycle
	s.stateMu.Unlock()

	s.eventHandler.BeforeStreamStart()

	lifecycle.mu.Lock()
	lifecycle.activeStreams.Store(int32(len(vbIDs)))
	s.activeStreams.Store(int32(len(vbIDs)))
	lifecycle.mu.Unlock()
	hasOpenEndedVBs := s.hasOpenEndedVBuckets(offsets) ||
		(len(vbIDs) == 0 && s.config.IsDcpModeFinite() && s.config.Dcp.EndTime != nil && s.config.Dcp.EndTime.After(openNow))

	rollbackDisabled := s.resolveRollbackDisabled()
	eventDisp := s.newEventDispatcherForVBuckets(len(vbIDs))
	observers := s.buildObservers(vBuckets, offsets, rollbackDisabled, lifecycle, eventDisp)
	if s.pendingAcks != nil {
		s.pendingAcks.reset()
	}

	var offsetTable []vbOffsetSlot
	if s.typedConsumer != nil {
		offsetTable = initOffsetTable(vBuckets, offsets, dirtyOffsets)
	}

	s.commitOpenStateLocked(
		vbRangeFromSlice(vbIDs), makeAssignedVBSet(vBuckets, vbIDs),
		cp, offsets, offsetTable, dirtyOffsets, anyDirtyOffset,
		observers, newSystemEventDispatcher(), eventDisp,
	)
	if s.pendingForceFullRebalance.Load() {
		invalidateCheckpointIfRaw(cp)
	}

	s.startRollbackMitigationLocked(vbIDs, rollbackDisabled)
	s.openAssignedStreamsLocked(vbIDs, lifecycle, openNow)

	if s.closed.Load() || lifecycle.isClosing() {
		go s.wait(lifecycle)
		return false
	}

	logger.Log.Info("stream started")
	s.eventHandler.AfterStreamStart()
	cp.StartSchedule()
	s.startEndTimeTimer(lifecycle, hasOpenEndedVBs)
	go s.wait(lifecycle)

	s.stateMu.Lock()
	s.open = true
	s.stateMu.Unlock()
	s.startResetWatcher()
	return false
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

func (s *stream) IsClosed() bool {
	return s.closed.Load()
}

func (s *stream) OldestUnackedAge() time.Duration {
	if s.pendingAcks == nil {
		return 0
	}
	return s.pendingAcks.oldestUnackedAge(time.Now())
}

func (s *stream) rebalanceDelay() time.Duration {
	if s.config.Dcp.Group.Membership.Type == membership.DynamicMembershipType {
		return 0
	}
	return s.config.Dcp.Group.Membership.RebalanceDelay
}

func (s *stream) canIncrementalRebalanceLocked() bool {
	s.stateMu.RLock()
	defer s.stateMu.RUnlock()
	return s.open &&
		s.lifecycle != nil &&
		!s.lifecycle.isClosing() &&
		s.streamEndNotSupportedData == nil &&
		s.offsets != nil &&
		s.offsets.Count() > 0 &&
		s.observers != nil &&
		s.checkpoint != nil
}

func (s *stream) restartRollbackMitigationLocked(vbIDs []uint16) {
	s.stateMu.Lock()
	oldRM := s.rollbackMitigation
	s.rollbackMitigation = nil
	s.stateMu.Unlock()

	if oldRM != nil {
		oldRM.Stop()
	}

	if s.isRollbackMitigationDisabled() || len(vbIDs) == 0 || s.closed.Load() {
		return
	}

	rm := couchbase.NewRollbackMitigation(s.client, s.config, vbIDs, s.dispatchPersistSeqNo)
	if setter, ok := rm.(couchbase.PersistSeqNoValueDispatcherSetter); ok {
		setter.SetPersistSeqNoValueDispatcher(s.dispatchPersistSeqNoValue)
	}
	s.stateMu.Lock()
	s.rollbackMitigation = rm
	s.stateMu.Unlock()
	rm.Start()
}

func (s *stream) closeRemovedStreams(
	removed []uint16,
	lifecycle *streamLifecycle,
	observers *wrapper.ConcurrentSwissMap[uint16, couchbase.Observer],
) {
	for _, vbID := range removed {
		lifecycle.markVBRemoved(vbID)
	}

	ctx, cancel := s.newOpenContext(lifecycle)
	defer cancel()

	var wg sync.WaitGroup
	for _, vbID := range removed {
		wg.Add(1)
		go func(id uint16) {
			defer wg.Done()
			vbMu := lifecycle.vbLock(id)
			vbMu.Lock()
			defer vbMu.Unlock()

			var obs couchbase.Observer
			if observers != nil {
				obs, _ = observers.Load(id)
			}
			if obs != nil {
				obs.Close()
				obs.CloseEnd()
			}
			closeCtx, closeCancel := context.WithTimeout(ctx, resyncCloseTimeout)
			err := s.closeStreamWithContext(closeCtx, id)
			closeCancel()
			if err != nil {
				logCloseStreamError("cannot close stream during incremental rebalance", id, err)
			}
			if obs != nil {
				if waiter, ok := obs.(couchbase.InFlightWaiter); ok {
					waiter.WaitInFlight()
				}
			}
		}(vbID)
	}
	wg.Wait()
}

func (s *stream) evictRemovedVBucketsLocked(removed, kept []uint16) {
	if s.observerMetricTotals == nil {
		s.observerMetricTotals = make(map[uint16]observerCounterTotals)
	}
	for _, vbID := range removed {
		if s.observers != nil {
			if obs, ok := s.observers.Load(vbID); ok && obs != nil {
				if m := obs.GetMetrics(); m != nil {
					prev := s.observerMetricTotals[vbID]
					prev.mutations = max(prev.mutations, uint64(m.TotalMutations))
					prev.deletions = max(prev.deletions, uint64(m.TotalDeletions))
					prev.expirations = max(prev.expirations, uint64(m.TotalExpirations))
					s.observerMetricTotals[vbID] = prev
				}
			}
			s.observers.Delete(vbID)
		}
		if s.offsets != nil {
			s.offsets.Delete(vbID)
		}
		if s.dirtyOffsets != nil {
			s.dirtyOffsets.Delete(vbID)
		}
		if int(vbID) < len(s.assignedVBs) {
			s.assignedVBs[vbID] = false
		}
		if s.offsetTable != nil && int(vbID) < len(s.offsetTable) {
			slot := &s.offsetTable[vbID]
			slot.mu.Lock()
			slot.offset = models.EventOffset{}
			slot.set = false
			slot.dirty = false
			slot.syncedVersion = slot.version
			slot.mu.Unlock()
		}
		if s.pendingAcks != nil {
			s.pendingAcks.resetVB(vbID)
		}
	}
	s.vbIDRange = vbRangeFromSlice(kept)
}

func (s *stream) releaseRemovedVBucketsLocked(removed, kept []uint16) {
	if len(removed) == 0 {
		return
	}

	s.stateMu.RLock()
	lifecycle := s.lifecycle
	observers := s.observers
	eventDisp := s.eventDispatcher
	cp := s.checkpoint
	s.stateMu.RUnlock()

	if lifecycle == nil {
		return
	}

	removedSet := make(map[uint16]bool, len(removed))
	for _, vbID := range removed {
		removedSet[vbID] = true
		if observers != nil {
			if obs, ok := observers.Load(vbID); ok && obs != nil {
				obs.Close()
			}
		}
	}
	if eventDisp != nil {
		// Block and purge removed vBuckets BEFORE closing streams so any gocbcore
		// reader goroutines stalled in acquireBytes unblock immediately and cannot
		// push stale events into the queue after purge.
		eventDisp.blockAndPurgeVBuckets(removedSet)
	}

	s.closeRemovedStreams(removed, lifecycle, observers)

	if eventDisp != nil {
		eventDisp.drainVBuckets(removedSet)
	}

	if bc := s.batchLifecycle(); bc != nil {
		bc.DiscardVBuckets(removed)
	}

	if !s.pendingForceFullRebalance.Load() && s.config.Checkpoint.Type == CheckpointTypeAuto && cp != nil {
		cp.Save()
	}

	evictFn := func() {
		s.stateMu.Lock()
		s.evictRemovedVBucketsLocked(removed, kept)
		lifecycle.mu.Lock()
		var activeDec int32
		for _, vbID := range removed {
			if !lifecycle.endedVBs[vbID] {
				activeDec++
			}
			delete(lifecycle.endedVBs, vbID)
			delete(lifecycle.resyncClosing, vbID)
			delete(lifecycle.endTimeClosing, vbID)
		}
		if activeDec > 0 {
			lifecycle.addActiveStreamsLocked(-activeDec, &s.activeStreams)
		}
		lifecycle.mu.Unlock()
		s.stateMu.Unlock()
	}
	if syncer, ok := cp.(checkpointSaveSynchronizer); ok {
		// Synchronize eviction under cp.saveLock so any in-flight manual or scheduled
		// Save() completes before ownership is handed off via MarkReleased().
		syncer.runUnderSaveLock(evictFn)
	} else {
		evictFn()
	}

	if setter, ok := cp.(checkpointVBSetter); ok {
		setter.setVBuckets(kept)
	}

	s.restartRollbackMitigationLocked(kept)

	logger.Log.Info("incremental rebalance released vbuckets", "removed", len(removed), "kept", len(kept))
}

func (s *stream) mergeAddedVBucketsStateLocked(
	vBuckets int,
	added, desired []uint16,
	addedCP Checkpoint,
	addedOffsets *wrapper.ConcurrentSwissMap[uint16, *models.Offset],
	addedDirty *wrapper.ConcurrentSwissMap[uint16, bool],
	addedAnyDirty bool,
	forceDirty bool,
	addedObservers *wrapper.ConcurrentSwissMap[uint16, couchbase.Observer],
	lifecycle *streamLifecycle,
	hasActiveTargets bool,
) bool {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()

	if cm := addedCP.GetMetric(); cm != nil {
		s.checkpointCorruptedResetBase += cm.CorruptedReset
	}
	if len(s.assignedVBs) < vBuckets {
		s.assignedVBs = makeAssignedVBSet(vBuckets, desired)
	} else {
		for _, vbID := range added {
			if int(vbID) >= len(s.assignedVBs) {
				s.assignedVBs = makeAssignedVBSet(vBuckets, desired)
				break
			}
			s.assignedVBs[vbID] = true
		}
	}
	addedOffsets.Range(func(vbID uint16, off *models.Offset) bool {
		if off != nil {
			s.offsets.Store(vbID, off)
			dirty, _ := addedDirty.Load(vbID)
			if forceDirty {
				dirty = true
			}
			if dirty {
				s.bumpDirtyGen(vbID)
				s.dirtyOffsets.Store(vbID, true)
			}
			if s.offsetTable != nil && int(vbID) < len(s.offsetTable) {
				slot := &s.offsetTable[vbID]
				slot.mu.Lock()
				slot.offset = models.EventOffsetFromOffset(off)
				slot.version++
				slot.syncedVersion = slot.version
				slot.set = true
				slot.dirty = dirty
				if dirty {
					slot.dirtyGen++
					slot.syncedDirtyGen = slot.dirtyGen
				}
				slot.mu.Unlock()
			}
		}
		return true
	})
	addedObservers.Range(func(vbID uint16, obs couchbase.Observer) bool {
		if obs != nil {
			s.observers.Store(vbID, obs)
		}
		return true
	})
	if addedAnyDirty || forceDirty {
		s.anyDirtyOffset.Store(true)
	}
	s.vbIDRange = vbRangeFromSlice(desired)

	shouldFinish := false
	if lifecycle != nil {
		if hasActiveTargets {
			lifecycle.mu.Lock()
			lifecycle.addActiveStreamsLocked(int32(len(added)), &s.activeStreams)
			lifecycle.mu.Unlock()
		} else {
			lifecycle.mu.Lock()
			for _, vbID := range added {
				lifecycle.endedVBs[vbID] = true
			}
			shouldFinish = lifecycle.activeStreams.Load() == 0
			lifecycle.mu.Unlock()
		}
	}
	return shouldFinish
}

func shouldForceDirtyOnFullStateMerge(
	parentCP *checkpoint,
	hasParentCP bool,
	addedRawCP *checkpoint,
	hasAddedRawCP bool,
	saveSeqBeforeLoad uint64,
) (forceDirty bool, needImmediateSave bool) {
	if !hasParentCP || parentCP.supportsDirtyOnlySave() {
		return false, false
	}
	if hasAddedRawCP && addedRawCP.didRollbackFullState {
		dirty := parentCP.effectiveSaveSeq().Load() != addedRawCP.rollbackSaveSeq
		return dirty, dirty
	}
	dirty := parentCP.effectiveSaveSeq().Load() != saveSeqBeforeLoad
	return dirty, dirty
}

func (s *stream) prepareAddedCheckpoint(
	added []uint16,
	cp Checkpoint,
) (Checkpoint, *checkpoint, bool, *checkpoint, bool, uint64) {
	latestSeqNoInitializer := offset.NewOffsetLatestSeqNoInitAt(s.config, time.Now())
	addedCP := NewCheckpoint(s, added, s.client, s.metadata, s.config, latestSeqNoInitializer)
	parentCP, hasParentCP := cp.(*checkpoint)
	addedRawCP, hasAddedRawCP := addedCP.(*checkpoint)
	if hasAddedRawCP {
		addedRawCP.bindSharedSaveLock(&s.checkpointSaveLock, &s.checkpointSaveSeq)
		addedRawCP.bindCloseChannel(s.closedCh)
		addedRawCP.bindSaveFencedCallback(s.onCheckpointSaveFenced)
	}
	if hasParentCP && hasAddedRawCP {
		addedRawCP.shareSaveLockWith(parentCP)
	}
	var saveSeqBeforeLoad uint64
	if hasParentCP {
		saveSeqBeforeLoad = parentCP.effectiveSaveSeq().Load()
	}
	return addedCP, parentCP, hasParentCP, addedRawCP, hasAddedRawCP, saveSeqBeforeLoad
}

func (s *stream) acquireAddedVBucketsLocked(added, desired []uint16) {
	if len(added) == 0 || s.closed.Load() {
		return
	}

	s.stateMu.RLock()
	lifecycle := s.lifecycle
	eventDisp := s.eventDispatcher
	cp := s.checkpoint
	s.stateMu.RUnlock()

	if lifecycle == nil || lifecycle.isClosing() {
		return
	}

	for _, vbID := range added {
		lifecycle.clearVBRemoved(vbID)
	}
	if eventDisp != nil {
		eventDisp.unblockVBuckets(added)
	}

	vBuckets := s.client.GetNumVBuckets()
	s.numVBuckets.Store(int32(vBuckets))
	addedCP, parentCP, hasParentCP, addedRawCP, hasAddedRawCP, saveSeqBeforeLoad := s.prepareAddedCheckpoint(added, cp)
	addedOffsets, addedDirty, addedAnyDirty := addedCP.Load()
	if s.closed.Load() || s.isDiscoveryClosed() || lifecycle.isClosing() || addedOffsets == nil {
		return
	}

	rollbackDisabled := s.isRollbackMitigationDisabled()
	addedObservers := s.buildObservers(vBuckets, addedOffsets, rollbackDisabled, lifecycle, eventDisp)
	hasActiveTargets := s.collectionRegistry == nil || s.collectionRegistry.HasActiveTargets()

	var (
		shouldFinish      bool
		needImmediateSave bool
	)
	mergeFn := func() {
		var forceDirty bool
		forceDirty, needImmediateSave = shouldForceDirtyOnFullStateMerge(
			parentCP, hasParentCP, addedRawCP, hasAddedRawCP, saveSeqBeforeLoad,
		)
		parentCP.mergeResetEpochs(addedRawCP)
		shouldFinish = s.mergeAddedVBucketsStateLocked(
			vBuckets, added, desired, addedCP,
			addedOffsets, addedDirty, addedAnyDirty, forceDirty, addedObservers,
			lifecycle, hasActiveTargets,
		)
	}
	if syncer, ok := cp.(checkpointSaveSynchronizer); ok {
		syncer.runUnderSaveLock(mergeFn)
	} else {
		mergeFn()
	}
	if needImmediateSave && cp != nil && !s.pendingForceFullRebalance.Load() {
		cp.Save()
	}
	if shouldFinish {
		lifecycle.finish(true)
	}

	if setter, ok := cp.(checkpointVBSetter); ok {
		setter.setVBuckets(desired)
	}

	s.restartRollbackMitigationLocked(desired)

	if hasActiveTargets {
		s.openAllStreams(added, lifecycle)
	}
	s.notifyResetWatchIfNewer(addedRawCP)

	logger.Log.Info("incremental rebalance acquired vbuckets", "added", len(added), "total", len(desired))
}

func (s *stream) currentMembershipEpoch() uint64 {
	if p, ok := s.vBucketDiscovery.(epochProvider); ok {
		return p.CurrentEpoch()
	}
	return 0
}

func (s *stream) appliedMembershipEpoch() uint64 {
	if p, ok := s.vBucketDiscovery.(appliedMembershipProvider); ok {
		if checker, hasChecker := s.vBucketDiscovery.(appliedAssignmentChecker); hasChecker && checker.HasAppliedAssignment() {
			return p.AppliedEpoch()
		}
		if epoch := p.AppliedEpoch(); epoch != 0 {
			return epoch
		}
	}
	return s.currentMembershipEpoch()
}

func (s *stream) appliedTotalMembers() int {
	if p, ok := s.vBucketDiscovery.(appliedMembershipProvider); ok {
		if total := p.AppliedTotalMembers(); total > 0 {
			return total
		}
	}
	if m := s.vBucketDiscovery.GetMetric(); m != nil {
		return m.TotalMembers
	}
	return 0
}

func (s *stream) rebalanceCoordinator() membership.RebalanceCoordinator {
	if p, ok := s.vBucketDiscovery.(rebalanceCoordinatorProvider); ok {
		return p.RebalanceCoordinator()
	}
	return nil
}

func (s *stream) isDiscoveryClosed() bool {
	if n, ok := s.vBucketDiscovery.(discoveryCloseNotifier); ok {
		if ch := n.Closed(); ch != nil {
			select {
			case <-ch:
				return true
			default:
			}
		}
	}
	return false
}

func (s *stream) newBarrierContext(timeout time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	var vbdClosed <-chan struct{}
	if n, ok := s.vBucketDiscovery.(discoveryCloseNotifier); ok {
		vbdClosed = n.Closed()
	}
	closedCh := s.closedCh
	done := make(chan struct{})
	go func() {
		defer close(done)
		select {
		case <-ctx.Done():
		case <-closedCh:
			cancel()
		case <-vbdClosed:
			cancel()
		}
	}()
	return ctx, func() {
		cancel()
		<-done
	}
}

func (s *stream) coordinateInitialOpen(epoch uint64, totalMembers int) bool {
	coord := s.rebalanceCoordinator()
	if coord == nil || epoch == 0 {
		return true
	}

	markCtx, markCancel := s.newBarrierContext(barrierMarkTimeout)
	if err := coord.MarkReleased(markCtx, epoch); err != nil {
		logger.Log.Warn("failed to mark initial open released epoch", "epoch", epoch, "error", err)
	}
	markCancel()

	delay := s.rebalanceDelay()
	if delay <= 0 {
		return true
	}
	if totalMembers <= 1 {
		return true
	}

	waitCtx, waitCancel := s.newBarrierContext(delay)
	defer waitCancel()
	if coord.WaitAllReleased(waitCtx, epoch) {
		logger.Log.Info("initial rebalance barrier satisfied", "epoch", epoch)
		return true
	}
	// Guard against ABA epoch return (E2 -> E3 -> E2) interrupting WaitAllReleased before delay expires.
	if waitCtx.Err() == nil && !s.closed.Load() && !s.isDiscoveryClosed() && s.currentMembershipEpoch() == epoch {
		if coord.WaitAllReleased(waitCtx, epoch) {
			logger.Log.Info("initial rebalance barrier satisfied", "epoch", epoch)
			return true
		}
		if waitCtx.Err() == nil && !s.closed.Load() && !s.isDiscoveryClosed() && s.currentMembershipEpoch() == epoch {
			<-waitCtx.Done()
		}
	}
	return false
}

// MarkForceFullRebalance forces the next rebalance to close all active streams
// without persisting potentially stale pre-eviction offsets and reload fresh
// checkpoints from metadata after the barrier.
func (s *stream) MarkForceFullRebalance() {
	s.pendingForceFullRebalance.Store(true)
	s.stateMu.RLock()
	cp := s.checkpoint
	s.stateMu.RUnlock()
	if rawCP, ok := cp.(*checkpoint); ok {
		rawCP.invalidate()
	}
}

func (s *stream) releaseForRebalance() uint64 {
	forcedFull := s.pendingForceFullRebalance.Load()
	if forcedFull || !s.canIncrementalRebalanceLocked() {
		s.stateMu.RLock()
		lifecycle := s.lifecycle
		s.stateMu.RUnlock()
		if lifecycle != nil {
			lifecycle.markClosing()
		}
	}

	s.notifyBeforeRebalanceStart(forcedFull)
	s.opMu.Lock()
	if s.pendingForceFullRebalance.Swap(false) {
		forcedFull = true
	}
	var epoch uint64
	if !forcedFull && s.canIncrementalRebalanceLocked() {
		desired := s.vBucketDiscovery.Get()
		epoch = s.appliedMembershipEpoch()
		s.stateMu.RLock()
		current := s.currentAssignedVBIDsLocked()
		s.stateMu.RUnlock()

		kept, removed, _ := diffVBuckets(current, desired)
		if len(kept) == 0 && len(current) > 0 {
			s.stateMu.RLock()
			lifecycle := s.lifecycle
			s.stateMu.RUnlock()
			if lifecycle != nil {
				lifecycle.markClosing()
			}
			s.closeLocked(false)
		} else if len(removed) > 0 {
			s.releaseRemovedVBucketsLocked(removed, kept)
		}
	} else {
		epoch = s.currentMembershipEpoch()
		s.stateMu.RLock()
		lifecycle := s.lifecycle
		s.stateMu.RUnlock()
		if lifecycle != nil {
			lifecycle.markClosing()
		}
		s.closeLockedWithOptions(false, forcedFull)
	}
	s.opMu.Unlock()

	if coord := s.rebalanceCoordinator(); coord != nil && epoch != 0 && !s.closed.Load() {
		markCtx, markCancel := s.newBarrierContext(barrierMarkTimeout)
		if err := coord.MarkReleased(markCtx, epoch); err != nil {
			logger.Log.Warn("failed to mark rebalance released epoch", "epoch", epoch, "error", err)
		}
		markCancel()
	}

	s.eventHandler.AfterRebalanceStart()
	return epoch
}

func (s *stream) hasPendingRebalance() bool {
	s.rebalanceStateMu.Lock()
	pending := s.rebalancePending
	s.rebalanceStateMu.Unlock()
	return pending
}

func (s *stream) isRebalanceEpochSuperseded(approvedEpoch uint64) bool {
	if s.hasPendingRebalance() || s.pendingForceFullRebalance.Load() {
		return true
	}
	if approvedEpoch != 0 {
		if applied := s.appliedMembershipEpoch(); applied != 0 && applied != approvedEpoch {
			return true
		}
	}
	return false
}

func (s *stream) reconcileForRebalance(approvedEpoch uint64) bool {
	s.opMu.Lock()
	defer s.opMu.Unlock()

	if s.closed.Load() {
		return false
	}
	if s.hasPendingRebalance() || s.pendingForceFullRebalance.Load() {
		return true
	}
	if approvedEpoch != 0 {
		if cur := s.currentMembershipEpoch(); cur != 0 && cur != approvedEpoch {
			return true
		}
	}
	if !s.canIncrementalRebalanceLocked() {
		if s.IsOpen() {
			s.stateMu.RLock()
			lifecycle := s.lifecycle
			s.stateMu.RUnlock()
			if lifecycle != nil {
				lifecycle.markClosing()
			}
			s.closeLocked(false)
		}
		return s.openLockedForEpoch(false, approvedEpoch)
	}

	desired := s.vBucketDiscovery.Get()
	if s.closed.Load() {
		return false
	}
	if s.isRebalanceEpochSuperseded(approvedEpoch) {
		return true
	}

	s.stateMu.RLock()
	current := s.currentAssignedVBIDsLocked()
	lifecycle := s.lifecycle
	s.stateMu.RUnlock()

	kept, removed, added := diffVBuckets(current, desired)
	if len(kept) == 0 && len(current) > 0 {
		if lifecycle != nil {
			lifecycle.markClosing()
		}
		s.closeLocked(false)
		return s.openLockedForEpoch(false, approvedEpoch)
	}
	if len(removed) > 0 {
		s.releaseRemovedVBucketsLocked(removed, kept)
	}
	if len(added) > 0 {
		s.acquireAddedVBucketsLocked(added, desired)
	} else if len(desired) > 0 && lifecycle != nil && lifecycle.activeStreams.Load() == 0 {
		lifecycle.finish(true)
	}
	return false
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
	switch {
	case s.rebalanceBarrierCancel != nil:
		s.rebalancePending = true
		cancel := s.rebalanceBarrierCancel
		s.rebalanceBarrierCancel = nil
		cancel()
		logger.Log.Info("coordinated rebalance barrier canceled for updated topology")
	case s.rebalanceTimer != nil && s.rebalanceTimer.Stop():
		if s.IsOpen() {
			s.rebalanceTimer = nil
			logger.Log.Info("incremental rebalance timer stopped for updated release")
			return false
		}
		s.pendingForceFullRebalance.Store(false)
		s.rebalanceTimer.Reset(delay)
		logger.Log.Info("latest rebalance time is resetted")
	default:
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

	handedOff := false
	defer func() {
		if !handedOff {
			s.clearRebalanceState()
			s.rebalanceWg.Done()
		}
	}()

	logger.Log.Info("rebalance starting")
	var epoch uint64
	for {
		s.rebalanceStateMu.Lock()
		s.rebalancePending = false
		s.rebalanceStateMu.Unlock()

		epoch = s.releaseForRebalance()

		s.rebalanceStateMu.Lock()
		if s.closed.Load() {
			s.rebalanceStateMu.Unlock()
			return
		}
		if s.rebalancePending {
			s.rebalanceStateMu.Unlock()
			continue
		}
		break
	}

	delay := s.rebalanceDelay()
	coord := s.rebalanceCoordinator()
	if coord != nil && epoch != 0 && delay > 0 {
		logger.Log.Info("rebalance waiting on peer release barrier", "epoch", epoch, "maxDelay", delay)
		handedOff = true
		go s.runCoordinatedRebalance(coord, epoch, delay)
	} else {
		approvedEpoch := epoch
		handedOff = true
		s.rebalanceTimerGen++
		timerGen := s.rebalanceTimerGen
		s.rebalanceTimer = time.AfterFunc(delay, func() {
			s.rebalanceForEpoch(approvedEpoch, timerGen)
		})
		if delay == 0 {
			logger.Log.Info("rebalance delay is disabled on dynamic membership")
		} else {
			logger.Log.Info("rebalance will start", "delay", delay)
		}
	}
	s.rebalanceStateMu.Unlock()
}

func (s *stream) waitForRebalanceBarrier(
	coord membership.RebalanceCoordinator,
	epoch uint64,
	delay time.Duration,
) (proceed bool, superseded bool) {
	waitCtx, waitCancel := context.WithTimeout(context.Background(), delay)

	s.rebalanceStateMu.Lock()
	if s.closed.Load() {
		s.rebalanceStateMu.Unlock()
		waitCancel()
		return false, false
	}
	if s.rebalancePending {
		s.rebalanceStateMu.Unlock()
		waitCancel()
		return true, true
	}
	s.rebalanceBarrierCancel = waitCancel
	s.rebalanceStateMu.Unlock()

	satisfied := coord.WaitAllReleased(waitCtx, epoch)
	if !satisfied && waitCtx.Err() == nil && !s.closed.Load() && !s.hasPendingRebalance() && s.currentMembershipEpoch() == epoch {
		// Re-wait once on ABA epoch return (E2 -> E3 -> E2) before treating delay as elapsed.
		satisfied = coord.WaitAllReleased(waitCtx, epoch)
		if !satisfied && waitCtx.Err() == nil && !s.closed.Load() && !s.hasPendingRebalance() && s.currentMembershipEpoch() == epoch {
			<-waitCtx.Done()
		}
	}

	s.rebalanceStateMu.Lock()
	s.rebalanceBarrierCancel = nil
	closed := s.closed.Load()
	pending := s.rebalancePending
	s.rebalanceStateMu.Unlock()
	waitCancel()

	if closed {
		return false, false
	}
	if pending {
		return true, true
	}
	if !satisfied {
		if curEpoch := s.currentMembershipEpoch(); curEpoch != 0 && curEpoch != epoch {
			return true, true
		}
	}
	if satisfied {
		logger.Log.Info("rebalance barrier satisfied", "epoch", epoch)
	} else {
		logger.Log.Info("rebalance barrier wait reached delay ceiling", "epoch", epoch, "delay", delay)
	}
	return true, false
}

func (s *stream) waitBarrierLoop(coord membership.RebalanceCoordinator, epoch uint64, delay time.Duration) (bool, uint64) {
	for {
		proceed, superseded := s.waitForRebalanceBarrier(coord, epoch, delay)
		if !proceed {
			return false, 0
		}
		if !superseded {
			return true, epoch
		}

		s.rebalanceStateMu.Lock()
		if s.closed.Load() {
			s.rebalanceStateMu.Unlock()
			return false, 0
		}
		s.rebalancePending = false
		s.rebalanceStartNano.Store(time.Now().UnixNano())
		s.rebalanceStateMu.Unlock()

		epoch = s.releaseForRebalance()
		delay = s.rebalanceDelay()
		if delay <= 0 {
			return !s.closed.Load(), epoch
		}
		if epoch == 0 {
			return s.waitDelayOrClosed(delay), 0
		}
	}
}

func (s *stream) runCoordinatedRebalance(coord membership.RebalanceCoordinator, epoch uint64, delay time.Duration) {
	defer s.rebalanceWg.Done()

	proceed, approvedEpoch := s.waitBarrierLoop(coord, epoch, delay)
	if !proceed {
		s.clearRebalanceState()
		return
	}
	s.rebalanceLoop(approvedEpoch)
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
	s.rebalanceBarrierCancel = nil
	s.rebalanceStateMu.Unlock()
}

func (s *stream) closeForFollowUpRebalance() uint64 {
	return s.releaseForRebalance()
}

func (s *stream) rebalanceForEpoch(approvedEpoch uint64, timerGen uint64) {
	defer s.rebalanceWg.Done()
	s.rebalanceStateMu.Lock()
	if s.rebalanceTimerGen == timerGen {
		s.rebalanceTimer = nil
	}
	s.rebalanceStateMu.Unlock()
	s.rebalanceLoop(approvedEpoch)
}

func (s *stream) rebalanceLoop(approvedEpoch uint64) {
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
		superseded := s.reconcileForRebalance(approvedEpoch)

		if !superseded {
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
		}

		s.rebalanceStateMu.Lock()
		if (!superseded && !s.rebalancePending) || s.closed.Load() {
			s.balancing = false
			s.rebalancing.Store(false)
			s.rebalancePending = false
			s.rebalanceTimer = nil
			s.rebalanceBarrierCancel = nil
			s.rebalanceStateMu.Unlock()
			s.finishEndedOpenLifecycle()
			return
		}
		s.rebalancePending = false
		s.rebalanceStartNano.Store(time.Now().UnixNano())
		s.rebalanceStateMu.Unlock()

		followEpoch := s.closeForFollowUpRebalance()
		followDelay := s.rebalanceDelay()
		if coord := s.rebalanceCoordinator(); coord != nil && followEpoch != 0 && followDelay > 0 {
			var proceed bool
			proceed, approvedEpoch = s.waitBarrierLoop(coord, followEpoch, followDelay)
			if !proceed {
				s.clearRebalanceState()
				return
			}
		} else {
			if !s.waitDelayOrClosed(followDelay) {
				s.clearRebalanceState()
				return
			}
			approvedEpoch = followEpoch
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
	s.dispatchPersistSeqNoValue(persistSeqNo.VbID, persistSeqNo.VbUUID, persistSeqNo.SeqNo)
}

func (s *stream) dispatchPersistSeqNoValue(vbID uint16, vbUUID gocbcore.VbUUID, seqNo gocbcore.SeqNo) {
	s.stateMu.RLock()
	observers := s.observers
	s.stateMu.RUnlock()
	if observers != nil {
		if observer, ok := observers.Load(vbID); ok && observer != nil {
			if setter, ok := observer.(persistSeqNoUUIDSetter); ok {
				setter.SetPersistSeqNoWithUUID(vbUUID, seqNo)
			} else {
				observer.SetPersistSeqNo(seqNo)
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
	s.syncOffsetSlotLocked(vbID)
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

func (s *stream) isOpenActive(ctx context.Context, lifecycle *streamLifecycle) bool {
	return !s.closed.Load() && (lifecycle == nil || !lifecycle.isClosing()) && ctx.Err() == nil
}

func (s *stream) openSingleStreamWithRecovery(ctx context.Context, vbID uint16, lifecycle *streamLifecycle) error {
	var vbMu *sync.Mutex
	if lifecycle != nil {
		vbMu = lifecycle.vbLock(vbID)
		vbMu.Lock()
		defer vbMu.Unlock()
	}
	err := s.openStreamWithContext(ctx, vbID)
	if err != nil && errors.Is(err, gocbcore.ErrDocumentExists) && s.isOpenActive(ctx, lifecycle) {
		cleanupCtx, cleanupCancel := context.WithTimeout(ctx, resyncCloseTimeout)
		_ = s.closeStreamLegacySafe(cleanupCtx, vbID, lifecycle, vbMu, func() bool {
			return s.isOpenActive(ctx, lifecycle)
		})
		cleanupCancel()
		if s.isOpenActive(ctx, lifecycle) {
			err = s.openStreamWithContext(ctx, vbID)
		}
	}
	if err != nil &&
		(errors.Is(err, gocbcore.ErrCollectionNotFound) || errors.Is(err, gocbcore.ErrScopeNotFound)) &&
		s.isOpenActive(ctx, lifecycle) {
		if s.refreshCollectionManifest() {
			if !s.collectionRegistry.HasActiveTargets() {
				err = gocbcore.ErrDCPStreamFilterEmpty
			} else {
				err = s.openStreamWithContext(ctx, vbID)
			}
		}
	}
	if err == nil {
		return nil
	}
	if !s.isOpenActive(ctx, lifecycle) {
		logger.Log.Debug("open stream aborted because stream is closing", "vbID", vbID, "error", err)
		return nil
	}
	if errors.Is(err, gocbcore.ErrDCPStreamFilterEmpty) {
		logger.Log.Warn("stream filter empty during open; marking vBucket ended", "vbID", vbID)
		s.streamEndFilterEmpty.Add(1)
		var vbGen uint64
		if lifecycle != nil {
			vbGen = lifecycle.currentVBGen(vbID)
		}
		s.markVBEndedTerminal(vbID, lifecycle, vbGen)
		return nil
	}
	logger.Log.Error("error while open stream", "vbID", vbID, "error", err)
	return err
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
			if err := s.openSingleStreamWithRecovery(ctx, innerVbId, lifecycle); err != nil {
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
		var legacyVBIDs []uint16
		offsets.Range(func(vbID uint16, _ *models.Offset) bool {
			if lifecycle != nil && lifecycle.isVBEnded(vbID) {
				return true
			}
			legacyVBIDs = append(legacyVBIDs, vbID)
			return true
		})
		if len(legacyVBIDs) == 0 && vbIDRange != nil {
			for vbID := vbIDRange.Start; vbID <= vbIDRange.End; vbID++ {
				if lifecycle != nil && lifecycle.isVBEnded(vbID) {
					continue
				}
				legacyVBIDs = append(legacyVBIDs, vbID)
			}
		}
		slices.Sort(legacyVBIDs)
		if len(legacyVBIDs) == 0 {
			return
		}
		select {
		case <-s.streamEndNotSupportedData.queue:
		default:
		}
		s.streamEndNotSupportedData.ending.Store(true)
		for _, vbID := range legacyVBIDs {
			select {
			case s.streamEndNotSupportedData.queue <- struct{}{}:
			case <-time.After(time.Second):
				logger.Log.Warn("timed out waiting for previous stream end on legacy mode", "vbID", vbID)
			}
			closeCtx, closeCancel := context.WithTimeout(context.Background(), resyncCloseTimeout)
			err := s.closeStreamWithContext(closeCtx, vbID)
			closeCancel()
			if err != nil {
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
			closeCtx, closeCancel := context.WithTimeout(context.Background(), resyncCloseTimeout)
			err := s.closeStreamWithContext(closeCtx, vbID)
			closeCancel()
			if err != nil {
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

// Abort signals permanent shutdown without acquiring opMu or waiting on rebalanceWg,
// immediately canceling any in-flight st.Open() / openAllStreams() contexts.
func (s *stream) Abort() {
	s.rebalanceStateMu.Lock()
	s.closed.Store(true)
	s.closedChOnce.Do(func() {
		if s.closedCh != nil {
			close(s.closedCh)
		}
	})
	if s.rebalanceBarrierCancel != nil {
		s.rebalanceBarrierCancel()
		s.rebalanceBarrierCancel = nil
	}
	s.rebalanceStateMu.Unlock()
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
	if s.rebalanceBarrierCancel != nil {
		s.rebalanceBarrierCancel()
		s.rebalanceBarrierCancel = nil
	}
	if s.rebalanceTimer != nil {
		stoppedPendingTimer = s.rebalanceTimer.Stop()
		s.rebalanceTimer = nil
	}
	if stoppedPendingTimer {
		s.balancing = false
		s.rebalancePending = false
		s.rebalancing.Store(false)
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
	s.stopResetWatcher()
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

func (s *stream) resetStreamStateLocked(
	vBuckets int,
	observers *wrapper.ConcurrentSwissMap[uint16, couchbase.Observer],
	cp Checkpoint,
) {
	if rawCP, ok := cp.(*checkpoint); ok {
		rawCP.invalidate()
	}
	s.stateMu.Lock()
	s.snapshotObserversLocked(observers)
	s.snapshotCheckpointLocked(cp)
	s.observers = nil
	s.checkpoint = nil
	s.systemEventDispatcher = nil
	s.vbIDRange = nil
	s.assignedVBs = nil
	s.anyDirtyOffset.Store(false)
	s.offsets = wrapper.CreateConcurrentSwissMap[uint16, *models.Offset](uint64(vBuckets))
	s.offsetTable = nil
	s.dirtyOffsets = wrapper.CreateConcurrentSwissMap[uint16, bool](uint64(vBuckets))
	s.stateMu.Unlock()
}

func (s *stream) closeLocked(closeWithCancel bool) {
	s.closeLockedWithOptions(closeWithCancel, false)
}

func closeObserverEnds(observers *wrapper.ConcurrentSwissMap[uint16, couchbase.Observer]) {
	if observers == nil {
		return
	}
	observers.Range(func(_ uint16, observer couchbase.Observer) bool {
		observer.CloseEnd()
		if waiter, ok := observer.(couchbase.InFlightWaiter); ok {
			waiter.WaitInFlight()
		}
		return true
	})
}

func invalidateCheckpointIfRaw(cp Checkpoint) {
	if rawCP, ok := cp.(*checkpoint); ok {
		rawCP.invalidate()
	}
}

func (s *stream) closeLockedForReset() {
	s.closeLockedWithOptionsAndTerminal(false, true, true)
}

func (s *stream) finalizeCloseActiveStreams(lifecycle *streamLifecycle, nonTerminal bool) {
	if lifecycle != nil {
		lifecycle.mu.Lock()
		lifecycle.activeStreams.Store(0)
		s.activeStreams.Store(0)
		lifecycle.mu.Unlock()
	} else {
		s.activeStreams.Store(0)
	}

	s.rebalanceStateMu.Lock()
	closed := s.closed.Load()
	balancing := s.balancing && !closed
	s.rebalanceStateMu.Unlock()

	if lifecycle != nil {
		lifecycle.finish((!balancing && !nonTerminal) || closed)
	}
}

func (s *stream) closeLockedWithOptions(closeWithCancel bool, skipCheckpointSave bool) {
	s.closeLockedWithOptionsAndTerminal(closeWithCancel, skipCheckpointSave, false)
}

func (s *stream) closeLockedWithOptionsAndTerminal(closeWithCancel bool, skipCheckpointSave bool, nonTerminal bool) {
	vBuckets := int(s.numVBuckets.Load())
	if vBuckets <= 0 {
		vBuckets = defaultPendingAckSlots
	}
	if !nonTerminal && s.pendingForceFullRebalance.Swap(false) {
		skipCheckpointSave = true
	}
	s.closeWithCancel.Store(closeWithCancel)
	s.stateMu.Lock()
	s.open = false
	lifecycle := s.lifecycle
	observers := s.observers
	cp := s.checkpoint
	rm := s.rollbackMitigation
	s.rollbackMitigation = nil
	dispatcher := s.systemEventDispatcher
	eventDisp := s.eventDispatcher
	s.eventDispatcher = nil
	s.stateMu.Unlock()

	if skipCheckpointSave {
		invalidateCheckpointIfRaw(cp)
	}

	if lifecycle != nil {
		lifecycle.markClosing()
	}
	if eventDisp != nil {
		eventDisp.abort()
	}
	if lifecycle != nil {
		lifecycle.wg.Wait()
	}

	s.notifyBeforeStreamStop(skipCheckpointSave)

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

	closeObserverEnds(observers)

	if eventDisp != nil {
		eventDisp.wait()
	}

	s.finalizeBatchConsumerOnClose(skipCheckpointSave)

	if !skipCheckpointSave && s.config.Checkpoint.Type == CheckpointTypeAuto && cp != nil {
		cp.Save()
	}

	if s.pendingAcks != nil {
		s.pendingAcks.reset()
	}

	if dispatcher != nil {
		dispatcher.stop()
	}

	resetFn := func() {
		s.resetStreamStateLocked(vBuckets, observers, cp)
	}
	if syncer, ok := cp.(checkpointSaveSynchronizer); ok {
		syncer.runUnderSaveLock(resetFn)
	} else {
		resetFn()
	}

	logger.Log.Info("stream stopped")
	s.eventHandler.AfterStreamStop()
	s.finalizeCloseActiveStreams(lifecycle, nonTerminal)
}

func (s *stream) batchLifecycle() batchLifecycleConsumer {
	if s.typedConsumer != nil {
		if bc, ok := s.typedConsumer.(batchLifecycleConsumer); ok {
			return bc
		}
	}
	if s.consumer != nil {
		if bc, ok := s.consumer.(batchLifecycleConsumer); ok {
			return bc
		}
	}
	return nil
}

func (s *stream) notifyBeforeRebalanceStart(forcedFull bool) {
	if !forcedFull {
		s.eventHandler.BeforeRebalanceStart()
		return
	}
	if dh, ok := s.eventHandler.(discardingRebalanceEventHandler); ok {
		dh.BeforeRebalanceStartDiscard()
		return
	}
	if bc := s.batchLifecycle(); bc != nil {
		bc.DiscardAllBuffered()
	}
	s.eventHandler.BeforeRebalanceStart()
}

func (s *stream) notifyBeforeStreamStop(skipCheckpointSave bool) {
	if !skipCheckpointSave {
		s.eventHandler.BeforeStreamStop()
		return
	}
	if dh, ok := s.eventHandler.(discardingStopEventHandler); ok {
		dh.BeforeStreamStopDiscard()
		return
	}
	if bc := s.batchLifecycle(); bc != nil {
		bc.DiscardAllBuffered()
	}
	s.eventHandler.BeforeStreamStop()
}

func (s *stream) finalizeBatchConsumerOnClose(skipCheckpointSave bool) {
	bc := s.batchLifecycle()
	if bc == nil {
		return
	}
	if skipCheckpointSave {
		bc.DiscardAllBuffered()
	} else {
		bc.FlushBeforeCheckpoint()
	}
}

type batchLifecycleConsumer interface {
	FlushBeforeCheckpoint()
	DiscardAllBuffered()
	DiscardVBuckets(removed []uint16)
}

type discardingRebalanceEventHandler interface {
	BeforeRebalanceStartDiscard()
}

type discardingStopEventHandler interface {
	BeforeStreamStopDiscard()
}

func (s *stream) GetOffsets() (*wrapper.ConcurrentSwissMap[uint16, *models.Offset], *wrapper.ConcurrentSwissMap[uint16, bool], bool) {
	s.stateMu.RLock()
	s.syncOffsetTableLocked()
	offsets, dirtyOffsets, anyDirty := s.offsets, s.dirtyOffsets, s.anyDirtyOffset.Load()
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
	var oldestUnackedSec float64
	if s.pendingAcks != nil {
		unacked = s.pendingAcks.count()
		oldestUnackedSec = s.pendingAcks.oldestUnackedAge(time.Now()).Seconds()
	}

	s.stateMu.RLock()
	eventDisp := s.eventDispatcher
	s.stateMu.RUnlock()

	var prefetchEvents, prefetchBytes, prefetchMaxBytes int64
	if eventDisp != nil {
		prefetchEvents, prefetchBytes, prefetchMaxBytes = eventDisp.metrics()
	}

	return &Metric{
		ProcessLatency:           s.processLatencyMs.Load(),
		DcpLatency:               s.dcpLatencyMs.Load(),
		ProcessLatencyHistogram:  s.processLatencyHist.snapshot(),
		DcpLatencyHistogram:      s.dcpLatencyHist.snapshot(),
		ProcessedMutationBytes:   s.processedMutationBytes.Load(),
		ProcessedDeletionBytes:   s.processedDeletionBytes.Load(),
		ProcessedExpirationBytes: s.processedExpirationBytes.Load(),
		Rebalance:                int(s.rebalanceCount.Load()),
		Rebalancing:              s.rebalancing.Load(),
		RebalanceDurationMs:      s.rebalanceDurationMs.Load(),
		UnackedEvents:            unacked,
		OldestUnackedAgeSeconds:  oldestUnackedSec,
		StreamEndOk:              s.streamEndOk.Load(),
		StreamEndClosed:          s.streamEndClosed.Load(),
		StreamEndFilterEmpty:     s.streamEndFilterEmpty.Load(),
		StreamEndError:           s.streamEndError.Load(),
		OSOSnapshots:             s.osoSnapshots.Load(),
		PrefetchQueueEvents:      prefetchEvents,
		PrefetchQueueBytes:       prefetchBytes,
		PrefetchQueueMaxBytes:    prefetchMaxBytes,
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

func savedOffsetMatches(vbUUID gocbcore.VbUUID, seqNo uint64, dirtyGen uint64, checkGen bool, sv savedOffset) bool {
	if sv.hasDirtyGen {
		return vbUUID == sv.vbUUID && seqNo >= sv.seqNo && (!checkGen || dirtyGen == sv.dirtyGen)
	}
	return vbUUID == sv.vbUUID && seqNo == sv.seqNo
}

func (s *stream) canUnmarkOffsetLocked(vbID uint16, sv savedOffset) bool {
	if current, ok := s.offsets.Load(vbID); ok && current != nil {
		checkGen := s.offsetTable == nil || int(vbID) >= len(s.offsetTable)
		var gen uint64
		if checkGen && sv.hasDirtyGen {
			gen = s.dirtyGenCounter(vbID).Load()
		}
		if !savedOffsetMatches(current.VbUUID, current.SeqNo, gen, checkGen, sv) {
			return false
		}
	}
	if s.offsetTable != nil && int(vbID) < len(s.offsetTable) {
		slot := &s.offsetTable[vbID]
		slot.mu.Lock()
		if slot.set && !savedOffsetMatches(slot.offset.VbUUID, slot.offset.SeqNo, slot.dirtyGen, true, sv) {
			slot.mu.Unlock()
			return false
		}
		slot.dirty = false
		slot.mu.Unlock()
	}
	return true
}

func (s *stream) unmarkSavedOffsets(saved map[uint16]savedOffset) {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()

	if s.offsets == nil || s.dirtyOffsets == nil {
		s.anyDirtyOffset.Store(false)
		return
	}

	s.syncOffsetTableLocked()

	for vbID, sv := range saved {
		if s.canUnmarkOffsetLocked(vbID, sv) {
			s.dirtyOffsets.Store(vbID, false)
		}
	}

	stillDirty := false
	s.dirtyOffsets.Range(func(_ uint16, dirty bool) bool {
		if dirty {
			stillDirty = true
			return false
		}
		return true
	})
	s.anyDirtyOffset.Store(stillDirty)
}

func (s *stream) UnmarkDirtyOffsets() {
	vBuckets := int(s.numVBuckets.Load())
	if vBuckets <= 0 && s.client != nil {
		vBuckets = s.client.GetNumVBuckets()
	}
	if vBuckets <= 0 {
		vBuckets = defaultPendingAckSlots
	}
	dirtyOffsets := wrapper.CreateConcurrentSwissMap[uint16, bool](uint64(vBuckets))
	s.stateMu.Lock()
	for i := range s.offsetTable {
		s.offsetTable[i].mu.Lock()
		s.offsetTable[i].dirty = false
		s.offsetTable[i].mu.Unlock()
	}
	s.anyDirtyOffset.Store(false)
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
	if eventHandler == nil {
		eventHandler = models.DefaultEventHandler
	}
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
		resetWakeCh:          make(chan struct{}, 1),
		eventHandler:         eventHandler,
		systemEventHandler:   models.DefaultSystemEventHandler,
		observerMetricTotals: make(map[uint16]observerCounterTotals),
		tracerComponent:      tc,
		pendingAcks:          newPendingAckState(),
		processLatencyHist:   newLatencyHistogram(ProcessLatencyBucketsSeconds, processLatencyBoundsNs),
		dcpLatencyHist:       newLatencyHistogram(DcpLatencyBucketsSeconds, dcpLatencyBoundsNs),
	}
	st.checkpointSaveFn = st.Save

	if version != nil && version.Lower(couchbase.SrvVer550) {
		st.streamEndNotSupportedData = &streamEndNotSupportedData{
			queue:             make(chan struct{}, 1),
			closeSem:          make(chan struct{}, 1),
			resyncQuietWindow: defaultLegacyResyncQuietWindow,
			resyncCloseGap:    defaultLegacyResyncCloseGap,
		}
	}

	if provider, ok := consumer.(typedConsumerProvider); ok {
		st.typedConsumer = provider.UnwrapTypedConsumer()
	} else if typed, ok := consumer.(models.TypedConsumer); ok {
		st.typedConsumer = typed
	}
	if st.typedConsumer != nil {
		if ot, ok := st.typedConsumer.(models.OffsetTracker); ok {
			st.offsetTracker = ot
		}
		if aa, ok := st.typedConsumer.(models.AcknowledgerAware); ok {
			aa.SetAcknowledger(&streamAcknowledger{s: st})
		}
	}

	return st
}
