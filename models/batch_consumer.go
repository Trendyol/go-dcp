package models

import (
	"bytes"
	"errors"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Trendyol/go-dcp/logger"
)

func currentGoroutineID() uint64 {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	line := bytes.TrimPrefix(buf[:n], []byte("goroutine "))
	idx := bytes.IndexByte(line, ' ')
	if idx <= 0 {
		return 0
	}
	id, err := strconv.ParseUint(string(line[:idx]), 10, 64)
	if err != nil {
		return 0
	}
	return id
}

const defaultBatchMaxEvents = 1000

// ErrNilBatchHandler is returned when NewBatchDcp receives a nil BatchHandler.
var ErrNilBatchHandler = errors.New("batch handler must not be nil")

// BatchEventKind identifies the DCP operation stored in a BatchItem.
type BatchEventKind uint8

const (
	BatchEventMutation BatchEventKind = iota + 1
	BatchEventDeletion
	BatchEventExpiration
)

// BatchConfig configures micro-batch flushing and acknowledgment for BatchConsumer.
type BatchConfig struct {
	// Workers overrides dcp.batch.parallel when positive. Standalone consumers default to one.
	Workers int
	// MaxEvents flushes a batch once it reaches this many items.
	// If MaxEvents, MaxBytes, and FlushInterval are all <= 0, defaults to 1000.
	MaxEvents int
	// MaxBytes flushes a batch once the accumulated key, value, and raw XATTR
	// payload bytes reach or exceed this threshold (0 disables byte-based flushing).
	MaxBytes int
	// FlushInterval periodically flushes non-empty batches (0 disables timer flushing).
	FlushInterval time.Duration
	// AutoAck automatically acknowledges every item in a batch when BatchHandler
	// returns a nil error. When false, the handler calls batch.Ack() explicitly.
	AutoAck bool
	// OnError is invoked (when non-nil) if an asynchronous threshold, timer, or
	// lifecycle flush returns a non-nil error from BatchHandler.
	OnError func(err error, batch *Batch)
}

// BatchItem holds owned copies of a single DCP event inside a Batch.
// Unlike TypedConsumer callbacks, Key, Value, and XATTR slices remain valid
// for as long as the Batch is retained.
type BatchItem struct {
	EventTime      time.Time
	Offset         EventOffset
	ScopeName      string
	CollectionName string
	Key            []byte
	Value          []byte
	xattrRaw       []byte
	AckToken       AckToken
	Cas            uint64
	RevNo          uint64
	Flags          uint32
	Expiry         uint32
	LockTime       uint32
	DeleteTime     uint32
	CollectionID   uint32
	VbID           uint16
	Datatype       uint8
	Kind           BatchEventKind
}

// IsCreated reports whether this item is a newly created document mutation (RevNo == 1).
func (item *BatchItem) IsCreated() bool {
	return item.Kind == BatchEventMutation && item.RevNo == 1
}

// HasXattrs reports whether this item carries decoded XATTR data.
func (item *BatchItem) HasXattrs() bool {
	return len(item.xattrRaw) > 0
}

// ForEachXattr iterates over decoded XATTR key-value pairs without additional allocations.
func (item *BatchItem) ForEachXattr(fn func(key, value []byte) bool) {
	forEachRawXattr(item.xattrRaw, fn)
}

// XattrsMap returns a freshly allocated map copy of this item's XATTRs.
func (item *BatchItem) XattrsMap() map[string][]byte {
	return materializeRawXattrs(item.xattrRaw)
}

// Batch represents a flushed micro-batch of owned DCP events.
type Batch struct {
	Items   []BatchItem
	Bytes   int
	ack     EventAcknowledger
	workers int
}

// Len returns the number of items in the batch.
func (b *Batch) Len() int {
	if b == nil {
		return 0
	}
	return len(b.Items)
}

// Ack acknowledges every item in the batch in delivery order. Safe to call multiple times.
func (b *Batch) Ack() {
	if b == nil || b.ack == nil {
		return
	}
	for i := range b.Items {
		b.ack.Ack(&b.Items[i].AckToken)
	}
}

// Commit triggers a manual checkpoint save through the stream's EventAcknowledger.
func (b *Batch) Commit() {
	if b == nil || b.ack == nil {
		return
	}
	b.ack.Commit()
}

// BatchHandler processes a flushed micro-batch of DCP events.
type BatchHandler func(batch *Batch) error

// BatchConsumer is an opt-in, thread-safe micro-batch wrapper implementing
// TypedConsumer, AcknowledgerAware, and EventHandler. It copies borrowed
// TypedConsumer slices into a single contiguous byte arena per batch, flushes
// strictly in FIFO order on count, byte size, interval, rebalance, or stream
// stop, and coordinates deferred AckTokens cleanly.
type BatchConsumer struct {
	cfg     BatchConfig
	handler BatchHandler
	ackPtr  atomic.Pointer[EventAcknowledger]

	flushMu  sync.Mutex // strict lock order: flushMu -> mu
	flushGID atomic.Uint64
	mu       sync.Mutex
	items    []BatchItem
	arena    []byte
	bytes    int

	tickerMu            sync.Mutex
	tickerStopCh        chan struct{}
	tickerDoneCh        chan struct{}
	closed              bool
	closedFlag          atomic.Bool
	stoppedFlag         atomic.Bool
	closeFlushRequested atomic.Bool
}

// NewBatchConsumer constructs a BatchConsumer with the provided config and handler.
func NewBatchConsumer(cfg BatchConfig, handler BatchHandler) *BatchConsumer {
	if cfg.MaxEvents <= 0 && cfg.MaxBytes <= 0 && cfg.FlushInterval <= 0 {
		cfg.MaxEvents = defaultBatchMaxEvents
	}
	return &BatchConsumer{
		cfg:     cfg,
		handler: handler,
	}
}

// SetAcknowledger satisfies AcknowledgerAware so go-dcp injects deferred Ack/Commit support.
func (bc *BatchConsumer) SetAcknowledger(ack EventAcknowledger) {
	if ack == nil {
		bc.ackPtr.Store(nil)
		return
	}
	bc.ackPtr.Store(&ack)
}

func (bc *BatchConsumer) acknowledger() EventAcknowledger {
	if p := bc.ackPtr.Load(); p != nil {
		return *p
	}
	return nil
}

func (bc *BatchConsumer) copyIntoArenaLocked(src []byte) []byte {
	if len(src) == 0 {
		return nil
	}
	start := len(bc.arena)
	bc.arena = append(bc.arena, src...)
	end := len(bc.arena)
	return bc.arena[start:end:end]
}

func (bc *BatchConsumer) ensureTicker() {
	if bc.cfg.FlushInterval <= 0 {
		return
	}
	bc.tickerMu.Lock()
	if bc.tickerStopCh != nil || bc.closed {
		bc.tickerMu.Unlock()
		return
	}
	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	bc.tickerStopCh = stopCh
	bc.tickerDoneCh = doneCh
	interval := bc.cfg.FlushInterval
	bc.tickerMu.Unlock()

	go func() {
		defer close(doneCh)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-stopCh:
				return
			case <-ticker.C:
				_ = bc.flushInternal(true, true)
			}
		}
	}()
}

func (bc *BatchConsumer) isOnFlushGoroutine() bool {
	owner := bc.flushGID.Load()
	return owner != 0 && owner == currentGoroutineID()
}

func (bc *BatchConsumer) stopTicker(markClosed bool) {
	bc.tickerMu.Lock()
	if markClosed {
		bc.closed = true
		bc.closedFlag.Store(true)
	}
	stopCh := bc.tickerStopCh
	doneCh := bc.tickerDoneCh
	bc.tickerStopCh = nil
	bc.tickerDoneCh = nil
	bc.tickerMu.Unlock()

	if stopCh != nil {
		close(stopCh)
		if !bc.isOnFlushGoroutine() {
			<-doneCh
		}
	}
}

func (bc *BatchConsumer) discardBuffered() {
	if !bc.isOnFlushGoroutine() {
		bc.flushMu.Lock()
		defer bc.flushMu.Unlock()
	}
	bc.mu.Lock()
	bc.items = nil
	bc.arena = nil
	bc.bytes = 0
	bc.mu.Unlock()
}

// DiscardVBuckets drops unacked buffered items belonging to removed vBuckets while
// preserving FIFO order and compacting the backing byte arena for retained items.
func (bc *BatchConsumer) DiscardVBuckets(removed []uint16) {
	if len(removed) == 0 {
		return
	}
	if !bc.isOnFlushGoroutine() {
		bc.flushMu.Lock()
		defer bc.flushMu.Unlock()
	}
	dropSet := make(map[uint16]struct{}, len(removed))
	for _, vb := range removed {
		dropSet[vb] = struct{}{}
	}
	bc.mu.Lock()
	defer bc.mu.Unlock()
	if len(bc.items) == 0 {
		return
	}
	kept := make([]BatchItem, 0, len(bc.items))
	var newArena []byte
	totalBytes := 0
	for i := range bc.items {
		it := bc.items[i]
		if _, drop := dropSet[it.VbID]; drop {
			continue
		}
		copySlice := func(src []byte) []byte {
			if len(src) == 0 {
				return nil
			}
			start := len(newArena)
			newArena = append(newArena, src...)
			end := len(newArena)
			return newArena[start:end:end]
		}
		it.Key = copySlice(it.Key)
		it.Value = copySlice(it.Value)
		it.xattrRaw = copySlice(it.xattrRaw)
		totalBytes += len(it.Key) + len(it.Value) + len(it.xattrRaw)
		kept = append(kept, it)
	}
	if len(kept) == 0 {
		bc.items = nil
		bc.arena = nil
		bc.bytes = 0
		return
	}
	bc.items = kept
	bc.arena = newArena
	bc.bytes = totalBytes
}

// FlushBeforeCheckpoint stops the background flush ticker (allowing restart if new
// events arrive) and flushes any remaining drained items prior to checkpoint persistence.
func (bc *BatchConsumer) FlushBeforeCheckpoint() {
	bc.stopTicker(false)
	_ = bc.flushWithCallback()
}

// DiscardAllBuffered stops the background flush ticker (allowing restart) and discards
// all buffered items without invoking BatchHandler (used on reset / forced-full rebalance).
func (bc *BatchConsumer) DiscardAllBuffered() {
	bc.stopTicker(false)
	bc.discardBuffered()
}

func (bc *BatchConsumer) appendItem(item BatchItem, key, val, xattrRaw []byte) {
	itemBytes := len(key) + len(val) + len(xattrRaw)

	bc.mu.Lock()
	if bc.stoppedFlag.Load() {
		bc.mu.Unlock()
		return
	}
	if bc.items == nil && bc.cfg.MaxEvents > 0 {
		bc.items = make([]BatchItem, 0, min(bc.cfg.MaxEvents, 1024))
	}
	if bc.arena == nil && bc.cfg.MaxBytes > 0 {
		bc.arena = make([]byte, 0, min(bc.cfg.MaxBytes, 256*1024))
	}
	item.Key = bc.copyIntoArenaLocked(key)
	item.Value = bc.copyIntoArenaLocked(val)
	item.xattrRaw = bc.copyIntoArenaLocked(xattrRaw)
	bc.items = append(bc.items, item)
	bc.bytes += itemBytes
	shouldFlush := (bc.cfg.MaxEvents > 0 && len(bc.items) >= bc.cfg.MaxEvents) ||
		(bc.cfg.MaxBytes > 0 && bc.bytes >= bc.cfg.MaxBytes)
	bc.mu.Unlock()

	if shouldFlush {
		_ = bc.flushWithCallback()
		return
	}
	bc.ensureTicker()
}

// OnMutation appends an owned copy of the mutation and defers acknowledgment until batch flush.
func (bc *BatchConsumer) OnMutation(ev *MutationEvent) bool {
	if ev == nil {
		return true
	}
	bc.appendItem(BatchItem{
		Kind:           BatchEventMutation,
		VbID:           ev.VbID,
		Cas:            ev.Cas,
		RevNo:          ev.RevNo,
		Flags:          ev.Flags,
		Expiry:         ev.Expiry,
		LockTime:       ev.LockTime,
		CollectionID:   ev.CollectionID,
		Datatype:       ev.Datatype,
		EventTime:      ev.EventTime,
		ScopeName:      ev.ScopeName,
		CollectionName: ev.CollectionName,
		Offset:         ev.Offset,
		AckToken:       ev.AckToken(),
	}, ev.Key, ev.Value, ev.RawXattrs())
	return false
}

// OnDeletion appends an owned copy of the deletion and defers acknowledgment until batch flush.
func (bc *BatchConsumer) OnDeletion(ev *DeletionEvent) bool {
	if ev == nil {
		return true
	}
	bc.appendItem(BatchItem{
		Kind:           BatchEventDeletion,
		VbID:           ev.VbID,
		Cas:            ev.Cas,
		RevNo:          ev.RevNo,
		DeleteTime:     ev.DeleteTime,
		CollectionID:   ev.CollectionID,
		Datatype:       ev.Datatype,
		EventTime:      ev.EventTime,
		ScopeName:      ev.ScopeName,
		CollectionName: ev.CollectionName,
		Offset:         ev.Offset,
		AckToken:       ev.AckToken(),
	}, ev.Key, ev.Value, ev.RawXattrs())
	return false
}

// OnExpiration appends an owned copy of the expiration and defers acknowledgment until batch flush.
func (bc *BatchConsumer) OnExpiration(ev *ExpirationEvent) bool {
	if ev == nil {
		return true
	}
	bc.appendItem(BatchItem{
		Kind:           BatchEventExpiration,
		VbID:           ev.VbID,
		Cas:            ev.Cas,
		RevNo:          ev.RevNo,
		DeleteTime:     ev.DeleteTime,
		CollectionID:   ev.CollectionID,
		EventTime:      ev.EventTime,
		ScopeName:      ev.ScopeName,
		CollectionName: ev.CollectionName,
		Offset:         ev.Offset,
		AckToken:       ev.AckToken(),
	}, ev.Key, nil, nil)
	return false
}

func (bc *BatchConsumer) popBatchLocked() *Batch {
	bc.mu.Lock()
	defer bc.mu.Unlock()
	if len(bc.items) == 0 {
		return nil
	}
	batch := &Batch{
		Items:   bc.items,
		Bytes:   bc.bytes,
		ack:     bc.acknowledger(),
		workers: bc.cfg.Workers,
	}
	bc.items = nil
	bc.arena = nil
	bc.bytes = 0
	return batch
}

func (bc *BatchConsumer) deliverBatch(batch *Batch, invokeOnError bool) error {
	if bc.handler == nil {
		if bc.cfg.AutoAck {
			batch.Ack()
		}
		return nil
	}
	err := bc.handler(batch)
	if err == nil && bc.cfg.AutoAck {
		batch.Ack()
	}
	if err != nil && invokeOnError {
		if bc.cfg.OnError != nil {
			bc.cfg.OnError(err, batch)
		} else {
			logger.Log.Error(
				"batch handler returned error with no OnError callback; batch left unacknowledged",
				"items", batch.Len(),
				"bytes", batch.Bytes,
				"error", err,
			)
		}
	}
	return err
}

func (bc *BatchConsumer) flushInternal(invokeOnError bool, fromTicker bool) error {
	if bc.isOnFlushGoroutine() {
		if !fromTicker && !bc.stoppedFlag.Load() {
			bc.closeFlushRequested.Store(true)
		}
		return nil
	}
	bc.flushMu.Lock()
	bc.flushGID.Store(currentGoroutineID())
	defer func() {
		bc.flushGID.Store(0)
		bc.flushMu.Unlock()
	}()

	var firstErr error
	for {
		if bc.stoppedFlag.Load() {
			bc.mu.Lock()
			bc.items = nil
			bc.arena = nil
			bc.bytes = 0
			bc.mu.Unlock()
			bc.closeFlushRequested.Store(false)
			return firstErr
		}
		if fromTicker && bc.closedFlag.Load() {
			return firstErr
		}
		batch := bc.popBatchLocked()
		if batch != nil {
			if err := bc.deliverBatch(batch, invokeOnError); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		if !bc.closeFlushRequested.Swap(false) || bc.stoppedFlag.Load() {
			return firstErr
		}
		// A re-entrant Close()/Flush() requested draining items buffered during handler execution;
		// clear fromTicker so the closedFlag ticker guard does not abort the requested drain.
		fromTicker = false
	}
}

func (bc *BatchConsumer) flushWithCallback() error {
	return bc.flushInternal(true, false)
}

// Flush synchronously delivers all currently buffered items to BatchHandler in FIFO order.
func (bc *BatchConsumer) Flush() error {
	return bc.flushInternal(false, false)
}

// Close permanently stops the background flush ticker (if active) and flushes any buffered items.
func (bc *BatchConsumer) Close() error {
	bc.stopTicker(true)
	return bc.Flush()
}

// Stop permanently stops the background flush ticker and discards any unacked buffered items
// without invoking the batch handler (used after stream shutdown has already released offsets).
func (bc *BatchConsumer) Stop() {
	bc.stoppedFlag.Store(true)
	bc.closeFlushRequested.Store(false)
	bc.stopTicker(true)
	bc.discardBuffered()
}

// EventHandler implementation: flush cleanly before rebalances and stream stops.
func (bc *BatchConsumer) BeforeRebalanceStart()        { _ = bc.flushWithCallback() }
func (bc *BatchConsumer) BeforeRebalanceStartDiscard() { bc.DiscardAllBuffered() }
func (bc *BatchConsumer) AfterRebalanceStart()         {}
func (bc *BatchConsumer) BeforeRebalanceEnd()          {}
func (bc *BatchConsumer) AfterRebalanceEnd()           {}
func (bc *BatchConsumer) BeforeStreamStart()           {}
func (bc *BatchConsumer) AfterStreamStart()            {}
func (bc *BatchConsumer) BeforeStreamStop() {
	bc.stopTicker(false)
	_ = bc.flushWithCallback()
}

// BeforeStreamStopDiscard stops the background flush ticker and discards buffered items
// without invoking BatchHandler (used for forced-full rebalance and checkpoint reset).
func (bc *BatchConsumer) BeforeStreamStopDiscard() {
	bc.DiscardAllBuffered()
}

func (bc *BatchConsumer) AfterStreamStop() {
	bc.stopTicker(false)
	bc.discardBuffered()
}

type chainedBatchEventHandler struct {
	batch *BatchConsumer
	inner EventHandler
}

func (h *chainedBatchEventHandler) BeforeRebalanceStart() {
	h.batch.BeforeRebalanceStart()
	h.inner.BeforeRebalanceStart()
}

func (h *chainedBatchEventHandler) BeforeRebalanceStartDiscard() {
	h.batch.BeforeRebalanceStartDiscard()
	h.inner.BeforeRebalanceStart()
}

func (h *chainedBatchEventHandler) AfterRebalanceStart() { h.inner.AfterRebalanceStart() }
func (h *chainedBatchEventHandler) BeforeRebalanceEnd()  { h.inner.BeforeRebalanceEnd() }
func (h *chainedBatchEventHandler) AfterRebalanceEnd()   { h.inner.AfterRebalanceEnd() }
func (h *chainedBatchEventHandler) BeforeStreamStart() {
	h.batch.BeforeStreamStart()
	h.inner.BeforeStreamStart()
}
func (h *chainedBatchEventHandler) AfterStreamStart() { h.inner.AfterStreamStart() }

func (h *chainedBatchEventHandler) BeforeStreamStop() {
	h.batch.BeforeStreamStop()
	h.inner.BeforeStreamStop()
}

func (h *chainedBatchEventHandler) BeforeStreamStopDiscard() {
	h.batch.DiscardAllBuffered()
	h.inner.BeforeStreamStop()
}

func (h *chainedBatchEventHandler) AfterStreamStop() {
	h.batch.AfterStreamStop()
	h.inner.AfterStreamStop()
}

// WrapEventHandler returns an EventHandler that flushes this BatchConsumer on
// BeforeRebalanceStart and BeforeStreamStop before invoking inner.
func (bc *BatchConsumer) WrapEventHandler(inner EventHandler) EventHandler {
	if inner == nil {
		inner = DefaultEventHandler
	}
	return &chainedBatchEventHandler{batch: bc, inner: inner}
}
