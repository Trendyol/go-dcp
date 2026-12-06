package stream

import (
	"sync"
	"sync/atomic"

	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/models"
	"github.com/couchbase/gocbcore/v10"
)

const (
	// minPrefetchEventBytes accounts for struct/pointer overhead of each buffered
	// data event so even zero-length tombstones or expirations stay bounded.
	minPrefetchEventBytes int64 = 256
	maxIdleDispatchCap    int   = 4096
)

type dispatchItemKind uint8

const (
	dispatchKindLegacy dispatchItemKind = iota
	dispatchKindEnd
	dispatchKindTypedMutation
	dispatchKindTypedDeletion
	dispatchKindTypedExpiration
)

type dispatchItem struct {
	args          models.ListenerArgs
	endCtx        models.DcpStreamEndContext
	lifecycle     *streamLifecycle
	typed         models.MutationEvent
	snappyBuf     *[]byte
	bytes         int64
	vbGen         uint64
	deleteTime    uint32
	vbID          uint16
	kind          dispatchItemKind
	inOSOSnapshot bool
	hasVBGen      bool
}

type dispatchRing struct {
	buf   []dispatchItem
	head  int
	tail  int
	count int
}

func (r *dispatchRing) len() int {
	return r.count
}

func (r *dispatchRing) push(item dispatchItem) {
	if r.count == len(r.buf) {
		r.grow()
	}
	r.buf[r.tail] = item
	r.tail = (r.tail + 1) % len(r.buf)
	r.count++
}

func (r *dispatchRing) pop() dispatchItem {
	item := r.buf[r.head]
	r.buf[r.head] = dispatchItem{}
	r.head = (r.head + 1) % len(r.buf)
	r.count--
	if r.count == 0 {
		r.head = 0
		r.tail = 0
		if len(r.buf) > maxIdleDispatchCap {
			r.buf = nil
		}
	}
	return item
}

func (r *dispatchRing) grow() {
	newCap := len(r.buf) * 2
	if newCap < 16 {
		newCap = 16
	}
	next := make([]dispatchItem, newCap)
	if r.count > 0 {
		if r.head < r.tail {
			copy(next, r.buf[r.head:r.tail])
		} else {
			n := copy(next, r.buf[r.head:])
			copy(next[n:], r.buf[:r.tail])
		}
	}
	r.buf = next
	r.head = 0
	r.tail = r.count
}

func (r *dispatchRing) clear() (int, int64) {
	if r.count == 0 {
		return 0, 0
	}
	var droppedEvents int
	var droppedBytes int64
	for i := range r.count {
		idx := (r.head + i) % len(r.buf)
		item := r.buf[idx]
		if item.kind != dispatchKindEnd {
			droppedEvents++
		}
		droppedBytes += item.bytes
		if item.snappyBuf != nil {
			couchbase.ReleaseSnappyBuffer(item.snappyBuf)
		}
		r.buf[idx] = dispatchItem{}
	}
	r.head = 0
	r.tail = 0
	r.count = 0
	r.buf = nil
	return droppedEvents, droppedBytes
}

func (r *dispatchRing) purgeVBuckets(removed map[uint16]bool) (int, int64) {
	if r.count == 0 || len(removed) == 0 {
		return 0, 0
	}
	kept := make([]dispatchItem, 0, r.count)
	var droppedEvents int
	var droppedBytes int64
	for i := range r.count {
		idx := (r.head + i) % len(r.buf)
		item := r.buf[idx]
		r.buf[idx] = dispatchItem{}
		if removed[item.vbID] {
			if item.kind != dispatchKindEnd {
				droppedEvents++
			}
			droppedBytes += item.bytes
			if item.snappyBuf != nil {
				couchbase.ReleaseSnappyBuffer(item.snappyBuf)
			}
			continue
		}
		kept = append(kept, item)
	}
	if len(kept) == 0 {
		r.head = 0
		r.tail = 0
		r.count = 0
		if len(r.buf) > maxIdleDispatchCap {
			r.buf = nil
		}
		return droppedEvents, droppedBytes
	}
	copy(r.buf, kept)
	r.head = 0
	r.tail = len(kept) % len(r.buf)
	r.count = len(kept)
	return droppedEvents, droppedBytes
}

type dispatchShard struct {
	mu         sync.Mutex
	cond       *sync.Cond
	queue      dispatchRing
	blockedVBs map[uint16]bool
	current    dispatchItem
	delBuf     models.DeletionEvent
	expBuf     models.ExpirationEvent
	inFlightVB uint16
	inFlight   bool
	aborted    bool
}

// eventDispatcher decouples gocbcore's per-node DCP reader/processor loop from
// consumer processing using a byte-bounded sliding prefetch buffer sharded by
// vbID % workers so strict per-vBucket ordering is preserved.
type eventDispatcher struct {
	shards            []*dispatchShard
	onEvent           func(args models.ListenerArgs)
	onEnd             func(ctx models.DcpStreamEndContext, lifecycle *streamLifecycle)
	onEndAt           func(ctx models.DcpStreamEndContext, lifecycle *streamLifecycle, vbGen uint64)
	onTypedMutation   func(ev *models.MutationEvent, inOSOSnapshot bool)
	onTypedDeletion   func(ev *models.DeletionEvent, inOSOSnapshot bool)
	onTypedExpiration func(ev *models.ExpirationEvent, inOSOSnapshot bool)
	budgetMu          sync.Mutex
	budgetCond        *sync.Cond
	blockedVBs        map[uint16]bool
	maxBytes          int64
	usedBytes         int64
	aborted           bool
	queuedEvents      atomic.Int64
	currentBytes      atomic.Int64
	wg                sync.WaitGroup
}

func newEventDispatcher(
	workers int,
	maxBytes int64,
	onEvent func(args models.ListenerArgs),
	onEnd func(ctx models.DcpStreamEndContext, lifecycle *streamLifecycle),
) *eventDispatcher {
	return newEventDispatcherWithTyped(workers, maxBytes, onEvent, onEnd, nil, nil, nil)
}

func newEventDispatcherWithTyped(
	workers int,
	maxBytes int64,
	onEvent func(args models.ListenerArgs),
	onEnd func(ctx models.DcpStreamEndContext, lifecycle *streamLifecycle),
	onTypedMutation func(ev *models.MutationEvent, inOSOSnapshot bool),
	onTypedDeletion func(ev *models.DeletionEvent, inOSOSnapshot bool),
	onTypedExpiration func(ev *models.ExpirationEvent, inOSOSnapshot bool),
) *eventDispatcher {
	if workers <= 0 {
		workers = 1
	}
	if maxBytes < minPrefetchEventBytes {
		maxBytes = minPrefetchEventBytes
	}

	d := &eventDispatcher{
		shards:            make([]*dispatchShard, workers),
		onEvent:           onEvent,
		onEnd:             onEnd,
		onTypedMutation:   onTypedMutation,
		onTypedDeletion:   onTypedDeletion,
		onTypedExpiration: onTypedExpiration,
		maxBytes:          maxBytes,
	}
	d.budgetCond = sync.NewCond(&d.budgetMu)

	for i := range workers {
		shard := &dispatchShard{}
		shard.cond = sync.NewCond(&shard.mu)
		d.shards[i] = shard
		d.wg.Add(1)
		go d.workerLoop(shard)
	}

	return d
}

func (d *eventDispatcher) setTypedHandlers(
	onMutation func(ev *models.MutationEvent, inOSOSnapshot bool),
	onDeletion func(ev *models.DeletionEvent, inOSOSnapshot bool),
	onExpiration func(ev *models.ExpirationEvent, inOSOSnapshot bool),
) {
	if d == nil {
		return
	}
	d.onTypedMutation = onMutation
	d.onTypedDeletion = onDeletion
	d.onTypedExpiration = onExpiration
}

func xattrsBytes(xattrs map[string][]byte) int64 {
	var total int64
	for k, v := range xattrs {
		total += int64(len(k)) + int64(len(v))
	}
	return total
}

func inspectControlEvent(event any) (uint16, bool) {
	switch v := event.(type) {
	case models.DcpSeqNoAdvanced:
		if v.DcpSeqNoAdvanced == nil {
			return 0, false
		}
		return v.VbID, true
	case models.InternalDcpOSOSnapshot:
		if v.DcpOSOSnapshot == nil {
			return 0, false
		}
		return v.VbID, true
	case models.DcpCollectionCreation:
		if v.DcpCollectionCreation == nil {
			return 0, false
		}
		return v.VbID, true
	case models.DcpCollectionDeletion:
		if v.DcpCollectionDeletion == nil {
			return 0, false
		}
		return v.VbID, true
	case models.DcpCollectionFlush:
		if v.DcpCollectionFlush == nil {
			return 0, false
		}
		return v.VbID, true
	case models.DcpScopeCreation:
		if v.DcpScopeCreation == nil {
			return 0, false
		}
		return v.VbID, true
	case models.DcpScopeDeletion:
		if v.DcpScopeDeletion == nil {
			return 0, false
		}
		return v.VbID, true
	case models.DcpCollectionModification:
		if v.DcpCollectionModification == nil {
			return 0, false
		}
		return v.VbID, true
	default:
		return 0, false
	}
}

func inspectListenerArgs(args models.ListenerArgs) (uint16, int64, bool) {
	switch v := args.Event.(type) {
	case models.DcpMutation:
		if v.DcpMutation == nil {
			return 0, 0, false
		}
		size := minPrefetchEventBytes + int64(len(v.Key)) + int64(len(v.Value)) + xattrsBytes(v.Xattrs)
		return v.VbID, size, true
	case models.DcpDeletion:
		if v.DcpDeletion == nil {
			return 0, 0, false
		}
		size := minPrefetchEventBytes + int64(len(v.Key)) + int64(len(v.Value)) + xattrsBytes(v.Xattrs)
		return v.VbID, size, true
	case models.DcpExpiration:
		if v.DcpExpiration == nil {
			return 0, 0, false
		}
		size := minPrefetchEventBytes + int64(len(v.Key))
		return v.VbID, size, true
	default:
		vbID, ok := inspectControlEvent(args.Event)
		if !ok {
			return 0, 0, false
		}
		if _, isSeqAdv := args.Event.(models.DcpSeqNoAdvanced); isSeqAdv {
			return vbID, minPrefetchEventBytes, true
		}
		return vbID, 0, true
	}
}

func (d *eventDispatcher) acquireBytes(vbID uint16, n int64) bool {
	d.budgetMu.Lock()
	if n > 0 {
		for !d.aborted && !d.blockedVBs[vbID] && d.usedBytes > 0 && d.usedBytes+n > d.maxBytes {
			d.budgetCond.Wait()
		}
	}
	if d.aborted || d.blockedVBs[vbID] {
		d.budgetMu.Unlock()
		return false
	}
	if n > 0 {
		d.usedBytes += n
		d.currentBytes.Store(d.usedBytes)
	}
	d.budgetMu.Unlock()
	return true
}

func (d *eventDispatcher) releaseBytes(n int64) {
	if n <= 0 {
		return
	}
	d.budgetMu.Lock()
	d.usedBytes -= n
	if d.usedBytes < 0 {
		d.usedBytes = 0
	}
	d.currentBytes.Store(d.usedBytes)
	d.budgetCond.Broadcast()
	d.budgetMu.Unlock()
}

func (d *eventDispatcher) pushShard(shard *dispatchShard, item dispatchItem) bool {
	shard.mu.Lock()
	if shard.aborted || shard.blockedVBs[item.vbID] {
		shard.mu.Unlock()
		return false
	}
	shard.queue.push(item)
	if item.kind != dispatchKindEnd {
		d.queuedEvents.Add(1)
	}
	// Broadcast instead of Signal because drainAll / drainVBuckets share shard.cond
	// with the shard worker; Signal could wake a drain waiter and leave the worker asleep.
	shard.cond.Broadcast()
	shard.mu.Unlock()
	return true
}

func (d *eventDispatcher) enqueueEvent(args models.ListenerArgs) bool {
	if d == nil {
		return false
	}
	vbID, itemBytes, ok := inspectListenerArgs(args)
	if !ok {
		return false
	}
	if !d.acquireBytes(vbID, itemBytes) {
		return false
	}
	shard := d.shards[int(vbID)%len(d.shards)]
	if !d.pushShard(shard, dispatchItem{args: args, bytes: itemBytes, vbID: vbID, kind: dispatchKindLegacy}) {
		d.releaseBytes(itemBytes)
		return false
	}
	return true
}

func typedEventPrefetchBytes(keyLen, valLen, xattrLen int, snappyBuf *[]byte) int64 {
	payloadBytes := int64(valLen) + int64(xattrLen)
	if snappyBuf != nil {
		payloadBytes = max(payloadBytes, int64(cap(*snappyBuf)))
	}
	return minPrefetchEventBytes + int64(keyLen) + payloadBytes
}

func (d *eventDispatcher) enqueueTypedMutation(ev *models.MutationEvent, inOSOSnapshot bool, snappyBuf *[]byte) {
	if d == nil || ev == nil {
		couchbase.ReleaseSnappyBuffer(snappyBuf)
		return
	}
	itemBytes := typedEventPrefetchBytes(len(ev.Key), len(ev.Value), ev.RawXattrsLen(), snappyBuf)
	if !d.acquireBytes(ev.VbID, itemBytes) {
		couchbase.ReleaseSnappyBuffer(snappyBuf)
		return
	}
	shard := d.shards[int(ev.VbID)%len(d.shards)]
	item := dispatchItem{
		typed:         *ev,
		snappyBuf:     snappyBuf,
		bytes:         itemBytes,
		vbID:          ev.VbID,
		kind:          dispatchKindTypedMutation,
		inOSOSnapshot: inOSOSnapshot,
	}
	if !d.pushShard(shard, item) {
		d.releaseBytes(itemBytes)
		couchbase.ReleaseSnappyBuffer(snappyBuf)
	}
}

func (d *eventDispatcher) enqueueTypedDeletion(ev *models.DeletionEvent, inOSOSnapshot bool, snappyBuf *[]byte) {
	if d == nil || ev == nil {
		couchbase.ReleaseSnappyBuffer(snappyBuf)
		return
	}
	itemBytes := typedEventPrefetchBytes(len(ev.Key), len(ev.Value), ev.RawXattrsLen(), snappyBuf)
	if !d.acquireBytes(ev.VbID, itemBytes) {
		couchbase.ReleaseSnappyBuffer(snappyBuf)
		return
	}
	shard := d.shards[int(ev.VbID)%len(d.shards)]
	item := dispatchItem{
		typed: models.MutationEvent{
			DcpMutation: gocbcore.DcpMutation{
				SeqNo:        ev.SeqNo,
				RevNo:        ev.RevNo,
				Cas:          ev.Cas,
				Datatype:     ev.Datatype,
				VbID:         ev.VbID,
				CollectionID: ev.CollectionID,
				StreamID:     ev.StreamID,
				Key:          ev.Key,
				Value:        ev.Value,
			},
			EventTime:      ev.EventTime,
			Offset:         ev.Offset,
			ScopeName:      ev.ScopeName,
			CollectionName: ev.CollectionName,
		},
		deleteTime:    ev.DeleteTime,
		snappyBuf:     snappyBuf,
		bytes:         itemBytes,
		vbID:          ev.VbID,
		kind:          dispatchKindTypedDeletion,
		inOSOSnapshot: inOSOSnapshot,
	}
	item.typed.SetRawXattrs(ev.RawXattrs())
	item.typed.SetInOSOSnapshot(inOSOSnapshot)
	if !d.pushShard(shard, item) {
		d.releaseBytes(itemBytes)
		couchbase.ReleaseSnappyBuffer(snappyBuf)
	}
}

func (d *eventDispatcher) enqueueTypedExpiration(ev *models.ExpirationEvent, inOSOSnapshot bool) {
	if d == nil || ev == nil {
		return
	}
	itemBytes := minPrefetchEventBytes + int64(len(ev.Key))
	if !d.acquireBytes(ev.VbID, itemBytes) {
		return
	}
	shard := d.shards[int(ev.VbID)%len(d.shards)]
	item := dispatchItem{
		typed: models.MutationEvent{
			DcpMutation: gocbcore.DcpMutation{
				SeqNo:        ev.SeqNo,
				RevNo:        ev.RevNo,
				Cas:          ev.Cas,
				VbID:         ev.VbID,
				CollectionID: ev.CollectionID,
				StreamID:     ev.StreamID,
				Key:          ev.Key,
			},
			EventTime:      ev.EventTime,
			Offset:         ev.Offset,
			ScopeName:      ev.ScopeName,
			CollectionName: ev.CollectionName,
		},
		deleteTime:    ev.DeleteTime,
		bytes:         itemBytes,
		vbID:          ev.VbID,
		kind:          dispatchKindTypedExpiration,
		inOSOSnapshot: inOSOSnapshot,
	}
	item.typed.SetInOSOSnapshot(inOSOSnapshot)
	if !d.pushShard(shard, item) {
		d.releaseBytes(itemBytes)
	}
}

// enqueueEnd routes StreamEnd through the vBucket's shard with zero byte cost so
// previously queued events for that vBucket drain in order without deadlocking
// against a full byte budget.
func (d *eventDispatcher) enqueueEnd(ctx models.DcpStreamEndContext, lifecycle *streamLifecycle) bool {
	if d == nil {
		return false
	}
	shard := d.shards[int(ctx.Event.VbID)%len(d.shards)]
	return d.pushShard(shard, dispatchItem{
		endCtx:    ctx,
		lifecycle: lifecycle,
		vbID:      ctx.Event.VbID,
		kind:      dispatchKindEnd,
	})
}

func (d *eventDispatcher) enqueueEndAt(ctx models.DcpStreamEndContext, lifecycle *streamLifecycle, vbGen uint64) bool {
	if d == nil {
		return false
	}
	shard := d.shards[int(ctx.Event.VbID)%len(d.shards)]
	return d.pushShard(shard, dispatchItem{
		endCtx:    ctx,
		lifecycle: lifecycle,
		vbID:      ctx.Event.VbID,
		vbGen:     vbGen,
		hasVBGen:  true,
		kind:      dispatchKindEnd,
	})
}

func (d *eventDispatcher) workerLoop(shard *dispatchShard) {
	defer d.wg.Done()
	for {
		shard.mu.Lock()
		for shard.queue.len() == 0 && !shard.aborted {
			shard.cond.Wait()
		}
		if shard.aborted {
			shard.mu.Unlock()
			return
		}
		shard.current = shard.queue.pop()
		shard.inFlight = true
		shard.inFlightVB = shard.current.vbID
		if shard.current.kind != dispatchKindEnd {
			d.queuedEvents.Add(-1)
		}
		shard.mu.Unlock()

		d.processShardCurrent(shard)

		shard.mu.Lock()
		shard.inFlight = false
		shard.cond.Broadcast()
		shard.mu.Unlock()
	}
}

func (d *eventDispatcher) processShardCurrent(shard *dispatchShard) {
	item := &shard.current
	itemBytes := item.bytes
	snappyBuf := item.snappyBuf
	defer func() {
		shard.current = dispatchItem{}
		shard.delBuf = models.DeletionEvent{}
		shard.expBuf = models.ExpirationEvent{}
		if snappyBuf != nil {
			couchbase.ReleaseSnappyBuffer(snappyBuf)
		}
		d.releaseBytes(itemBytes)
	}()

	switch item.kind {
	case dispatchKindEnd:
		if item.hasVBGen && d.onEndAt != nil {
			d.onEndAt(item.endCtx, item.lifecycle, item.vbGen)
		} else if d.onEnd != nil {
			d.onEnd(item.endCtx, item.lifecycle)
		}
	case dispatchKindTypedMutation:
		if d.onTypedMutation != nil {
			d.onTypedMutation(&item.typed, item.inOSOSnapshot)
		}
	case dispatchKindTypedDeletion:
		if d.onTypedDeletion != nil {
			shard.delBuf = models.DeletionEvent{
				DcpDeletion: gocbcore.DcpDeletion{
					SeqNo:        item.typed.SeqNo,
					RevNo:        item.typed.RevNo,
					Cas:          item.typed.Cas,
					Datatype:     item.typed.Datatype,
					VbID:         item.typed.VbID,
					CollectionID: item.typed.CollectionID,
					StreamID:     item.typed.StreamID,
					DeleteTime:   item.deleteTime,
					Key:          item.typed.Key,
					Value:        item.typed.Value,
				},
				EventTime:      item.typed.EventTime,
				Offset:         item.typed.Offset,
				ScopeName:      item.typed.ScopeName,
				CollectionName: item.typed.CollectionName,
			}
			shard.delBuf.SetRawXattrs(item.typed.RawXattrs())
			shard.delBuf.SetInOSOSnapshot(item.inOSOSnapshot)
			d.onTypedDeletion(&shard.delBuf, item.inOSOSnapshot)
		}
	case dispatchKindTypedExpiration:
		if d.onTypedExpiration != nil {
			shard.expBuf = models.ExpirationEvent{
				DcpExpiration: gocbcore.DcpExpiration{
					SeqNo:        item.typed.SeqNo,
					RevNo:        item.typed.RevNo,
					Cas:          item.typed.Cas,
					VbID:         item.typed.VbID,
					CollectionID: item.typed.CollectionID,
					StreamID:     item.typed.StreamID,
					DeleteTime:   item.deleteTime,
					Key:          item.typed.Key,
				},
				EventTime:      item.typed.EventTime,
				Offset:         item.typed.Offset,
				ScopeName:      item.typed.ScopeName,
				CollectionName: item.typed.CollectionName,
			}
			shard.expBuf.SetInOSOSnapshot(item.inOSOSnapshot)
			d.onTypedExpiration(&shard.expBuf, item.inOSOSnapshot)
		}
	case dispatchKindLegacy:
		if d.onEvent != nil {
			d.onEvent(item.args)
		}
	}
}

// abort unblocks any producer waiting for prefetch byte budget, drops unstarted
// queued items, and signals all worker goroutines to exit after finishing any
// currently in-flight callback.
func (d *eventDispatcher) abort() {
	if d == nil {
		return
	}
	d.budgetMu.Lock()
	d.aborted = true
	d.budgetCond.Broadcast()
	d.budgetMu.Unlock()

	var droppedEvents int64
	var droppedBytes int64
	for _, shard := range d.shards {
		shard.mu.Lock()
		shard.aborted = true
		cnt, b := shard.queue.clear()
		droppedEvents += int64(cnt)
		droppedBytes += b
		shard.cond.Broadcast()
		shard.mu.Unlock()
	}
	if droppedEvents > 0 {
		d.queuedEvents.Add(-droppedEvents)
	}
	if droppedBytes > 0 {
		d.releaseBytes(droppedBytes)
	}
}

// blockAndPurgeVBuckets marks removed vBuckets as blocked (immediately waking any
// producers stalled in acquireBytes and rejecting any late pushShard attempts) and
// purges unstarted queued items for those vBuckets.
func (d *eventDispatcher) blockAndPurgeVBuckets(removed map[uint16]bool) {
	if d == nil || len(removed) == 0 {
		return
	}

	d.budgetMu.Lock()
	if d.blockedVBs == nil {
		d.blockedVBs = make(map[uint16]bool, len(removed))
	}
	for vbID := range removed {
		d.blockedVBs[vbID] = true
	}
	d.budgetCond.Broadcast()
	d.budgetMu.Unlock()

	var droppedEvents int64
	var droppedBytes int64
	numShards := len(d.shards)
	for i, shard := range d.shards {
		shard.mu.Lock()
		if shard.blockedVBs == nil {
			shard.blockedVBs = make(map[uint16]bool)
		}
		for vbID := range removed {
			if int(vbID)%numShards == i {
				shard.blockedVBs[vbID] = true
			}
		}
		prevLen := shard.queue.len()
		cnt, b := shard.queue.purgeVBuckets(removed)
		droppedEvents += int64(cnt)
		droppedBytes += b
		if prevLen > 0 && shard.queue.len() == 0 && !shard.inFlight {
			shard.cond.Broadcast()
		}
		shard.mu.Unlock()
	}
	if droppedEvents > 0 {
		d.queuedEvents.Add(-droppedEvents)
	}
	if droppedBytes > 0 {
		d.releaseBytes(droppedBytes)
	}
}

// drainVBuckets waits for any currently executing callback on removed vBuckets to finish.
func (d *eventDispatcher) drainVBuckets(removed map[uint16]bool) {
	if d == nil || len(removed) == 0 {
		return
	}
	for _, shard := range d.shards {
		shard.mu.Lock()
		for shard.inFlight && removed[shard.inFlightVB] && !shard.aborted {
			shard.cond.Wait()
		}
		shard.mu.Unlock()
	}
}

// unblockVBuckets allows newly (re-)acquired vBuckets to enqueue events again.
func (d *eventDispatcher) unblockVBuckets(added []uint16) {
	if d == nil || len(added) == 0 {
		return
	}

	d.budgetMu.Lock()
	for _, vbID := range added {
		delete(d.blockedVBs, vbID)
	}
	d.budgetMu.Unlock()

	numShards := len(d.shards)
	for _, vbID := range added {
		shard := d.shards[int(vbID)%numShards]
		shard.mu.Lock()
		delete(shard.blockedVBs, vbID)
		shard.mu.Unlock()
	}
}

// purgeAndDrainVBuckets blocks new enqueues for removed vBuckets, drops all
// unstarted queued items (including stale StreamEnd items), releases their
// prefetch byte budget and pooled Snappy buffers, and waits for any currently
// executing callback on those vBuckets to finish.
func (d *eventDispatcher) purgeAndDrainVBuckets(removed map[uint16]bool) {
	if d == nil || len(removed) == 0 {
		return
	}
	d.blockAndPurgeVBuckets(removed)
	d.drainVBuckets(removed)
}

// drainAll waits until all currently queued and in-flight items across all shards
// have finished processing (or abort() is called).
func (d *eventDispatcher) drainAll() {
	if d == nil {
		return
	}
	for _, shard := range d.shards {
		shard.mu.Lock()
		for (shard.queue.len() > 0 || shard.inFlight) && !shard.aborted {
			shard.cond.Wait()
		}
		shard.mu.Unlock()
	}
}

func (d *eventDispatcher) hasInFlight() bool {
	if d == nil {
		return false
	}
	if d.queuedEvents.Load() > 0 {
		return true
	}
	for _, shard := range d.shards {
		shard.mu.Lock()
		busy := shard.inFlight || shard.queue.len() > 0
		shard.mu.Unlock()
		if busy {
			return true
		}
	}
	return false
}

func (d *eventDispatcher) wait() {
	if d == nil {
		return
	}
	d.wg.Wait()
}

func (d *eventDispatcher) metrics() (int64, int64, int64) {
	if d == nil {
		return 0, 0, 0
	}
	return max(0, d.queuedEvents.Load()), d.currentBytes.Load(), d.maxBytes
}
