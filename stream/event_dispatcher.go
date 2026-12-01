package stream

import (
	"sync"
	"sync/atomic"

	"github.com/Trendyol/go-dcp/models"
)

const (
	// minPrefetchEventBytes accounts for struct/pointer overhead of each buffered
	// data event so even zero-length tombstones or expirations stay bounded.
	minPrefetchEventBytes int64 = 256
	maxIdleDispatchCap    int   = 4096
)

type dispatchItem struct {
	args      models.ListenerArgs
	endCtx    models.DcpStreamEndContext
	lifecycle *streamLifecycle
	bytes     int64
	isEnd     bool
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
		if !item.isEnd {
			droppedEvents++
		}
		droppedBytes += item.bytes
		r.buf[idx] = dispatchItem{}
	}
	r.head = 0
	r.tail = 0
	r.count = 0
	r.buf = nil
	return droppedEvents, droppedBytes
}

type dispatchShard struct {
	mu      sync.Mutex
	cond    *sync.Cond
	queue   dispatchRing
	aborted bool
}

// eventDispatcher decouples gocbcore's per-node DCP reader/processor loop from
// consumer processing using a byte-bounded sliding prefetch buffer sharded by
// vbID % workers so strict per-vBucket ordering is preserved.
type eventDispatcher struct {
	shards       []*dispatchShard
	onEvent      func(args models.ListenerArgs)
	onEnd        func(ctx models.DcpStreamEndContext, lifecycle *streamLifecycle)
	budgetMu     sync.Mutex
	budgetCond   *sync.Cond
	maxBytes     int64
	usedBytes    int64
	aborted      bool
	queuedEvents atomic.Int64
	currentBytes atomic.Int64
	wg           sync.WaitGroup
}

func newEventDispatcher(
	workers int,
	maxBytes int64,
	onEvent func(args models.ListenerArgs),
	onEnd func(ctx models.DcpStreamEndContext, lifecycle *streamLifecycle),
) *eventDispatcher {
	if workers <= 0 {
		workers = 1
	}
	if maxBytes < minPrefetchEventBytes {
		maxBytes = minPrefetchEventBytes
	}

	d := &eventDispatcher{
		shards:   make([]*dispatchShard, workers),
		onEvent:  onEvent,
		onEnd:    onEnd,
		maxBytes: maxBytes,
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
		return vbID, 0, ok
	}
}

func (d *eventDispatcher) acquireBytes(n int64) bool {
	if n <= 0 {
		return true
	}
	d.budgetMu.Lock()
	for !d.aborted && d.usedBytes > 0 && d.usedBytes+n > d.maxBytes {
		d.budgetCond.Wait()
	}
	if d.aborted {
		d.budgetMu.Unlock()
		return false
	}
	d.usedBytes += n
	d.currentBytes.Store(d.usedBytes)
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
	if shard.aborted {
		shard.mu.Unlock()
		return false
	}
	shard.queue.push(item)
	if !item.isEnd {
		d.queuedEvents.Add(1)
	}
	shard.cond.Signal()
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
	if !d.acquireBytes(itemBytes) {
		return false
	}
	shard := d.shards[int(vbID)%len(d.shards)]
	if !d.pushShard(shard, dispatchItem{args: args, bytes: itemBytes}) {
		d.releaseBytes(itemBytes)
		return false
	}
	return true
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
		isEnd:     true,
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
		item := shard.queue.pop()
		if !item.isEnd {
			d.queuedEvents.Add(-1)
		}
		shard.mu.Unlock()

		d.processItem(item)
	}
}

func (d *eventDispatcher) processItem(item dispatchItem) {
	defer d.releaseBytes(item.bytes)
	if item.isEnd {
		if d.onEnd != nil {
			d.onEnd(item.endCtx, item.lifecycle)
		}
		return
	}
	if d.onEvent != nil {
		d.onEvent(item.args)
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
