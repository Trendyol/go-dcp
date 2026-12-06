package models

import (
	"bytes"
	"encoding/binary"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/couchbase/gocbcore/v10"
)

type recordingAck struct {
	mu      sync.Mutex
	acked   []uint64
	commits atomic.Int32
}

func (r *recordingAck) Ack(token *AckToken) {
	_, off, _, ok := token.Consume()
	if !ok {
		return
	}
	r.mu.Lock()
	r.acked = append(r.acked, off.SeqNo)
	r.mu.Unlock()
}

func (r *recordingAck) Commit() {
	r.commits.Add(1)
}

func (r *recordingAck) snapshotAcked() []uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]uint64, len(r.acked))
	copy(out, r.acked)
	return out
}

func buildRawXattrPair(key, val string) []byte {
	pair := make([]byte, 0, len(key)+len(val)+2)
	pair = append(pair, key...)
	pair = append(pair, 0)
	pair = append(pair, val...)
	pair = append(pair, 0)
	out := make([]byte, 4+len(pair))
	binary.BigEndian.PutUint32(out[:4], uint32(len(pair)))
	copy(out[4:], pair)
	return out
}

func TestBatchConsumer_OwnershipXattrsTriggersAckAndLifecycle(t *testing.T) {
	t.Run("copies borrowed slices into owned arena and supports AutoAck", func(t *testing.T) {
		ack := &recordingAck{}
		var got []*Batch
		bc := NewBatchConsumer(BatchConfig{MaxEvents: 2, AutoAck: true}, func(b *Batch) error {
			got = append(got, b)
			return nil
		})
		bc.SetAcknowledger(ack)

		keyBuf := []byte("doc-1")
		valBuf := []byte(`{"v":1}`)
		xattrBuf := buildRawXattrPair("_meta", `"ok"`)
		m1 := &MutationEvent{
			DcpMutation:    gocbcore.DcpMutation{VbID: 3, Key: keyBuf, Value: valBuf, RevNo: 1, Cas: 10},
			Offset:         EventOffset{VbUUID: 100, SeqNo: 1},
			ScopeName:      "shop",
			CollectionName: "orders",
		}
		m1.SetRawXattrs(xattrBuf)
		if bc.OnMutation(m1) {
			t.Fatal("expected OnMutation to return false (deferred ack)")
		}
		// Mutate caller buffers immediately after OnMutation returns.
		copy(keyBuf, "XXXXX")
		copy(valBuf, "YYYYYYY")
		copy(xattrBuf, "ZZZZ")

		d1 := &DeletionEvent{
			DcpDeletion: gocbcore.DcpDeletion{VbID: 3, Key: []byte("doc-2"), DeleteTime: 42},
			Offset:      EventOffset{VbUUID: 100, SeqNo: 2},
		}
		if bc.OnDeletion(d1) {
			t.Fatal("expected OnDeletion to return false (deferred ack)")
		}

		if len(got) != 1 || got[0].Len() != 2 {
			t.Fatalf("expected 1 flushed batch of 2 items, got %d batches", len(got))
		}
		item0 := &got[0].Items[0]
		if !item0.IsCreated() || string(item0.Key) != "doc-1" || string(item0.Value) != `{"v":1}` {
			t.Fatalf("borrowed buffer mutation leaked into BatchItem: key=%q val=%q created=%v", item0.Key, item0.Value, item0.IsCreated())
		}
		if !item0.HasXattrs() || string(item0.XattrsMap()["_meta"]) != `"ok"` {
			t.Fatalf("unexpected xattrs: %v", item0.XattrsMap())
		}
		// Verify full-slice cap prevents append aliasing into Value.
		_ = append(item0.Key, '!')
		if !bytes.Equal(item0.Value, []byte(`{"v":1}`)) {
			t.Fatalf("appending to Key aliased Value: %q", item0.Value)
		}
		if got[0].Items[1].Kind != BatchEventDeletion || got[0].Items[1].DeleteTime != 42 {
			t.Fatalf("unexpected deletion item: %+v", got[0].Items[1])
		}
		acked := ack.snapshotAcked()
		if len(acked) != 2 || acked[0] != 1 || acked[1] != 2 {
			t.Fatalf("expected AutoAck seqNos [1 2], got %v", acked)
		}
	})

	t.Run("MaxBytes flush, error skips AutoAck, invokes OnError, manual Ack and Commit", func(t *testing.T) {
		ack := &recordingAck{}
		var errCalls atomic.Int32
		var failNext atomic.Bool
		failNext.Store(true)
		var captured *Batch

		bc := NewBatchConsumer(BatchConfig{
			MaxBytes: 10,
			AutoAck:  true,
			OnError: func(_ error, b *Batch) {
				errCalls.Add(1)
				captured = b
			},
		}, func(_ *Batch) error {
			if failNext.Load() {
				return errors.New("sink unavailable")
			}
			return nil
		})
		bc.SetAcknowledger(ack)

		bc.OnMutation(&MutationEvent{
			DcpMutation: gocbcore.DcpMutation{Key: []byte("12345"), Value: []byte("67890")},
			Offset:      EventOffset{SeqNo: 7},
		})
		if errCalls.Load() != 1 || captured == nil {
			t.Fatalf("expected OnError called once on failed MaxBytes flush, got %d", errCalls.Load())
		}
		if len(ack.snapshotAcked()) != 0 {
			t.Fatal("AutoAck must not ack when handler returns error")
		}
		// Explicit manual retry ack + commit works and duplicate Ack is idempotent.
		captured.Ack()
		captured.Ack()
		captured.Commit()
		if acked := ack.snapshotAcked(); len(acked) != 1 || acked[0] != 7 || ack.commits.Load() != 1 {
			t.Fatalf("unexpected manual ack/commit state: acked=%v commits=%d", acked, ack.commits.Load())
		}
	})

	t.Run("FlushInterval, WrapEventHandler lifecycle flushes, and post-stop ticker restart", func(t *testing.T) {
		var mu sync.Mutex
		var flushedSeqs []uint64
		flushCh := make(chan struct{}, 8)

		bc := NewBatchConsumer(BatchConfig{
			MaxEvents:     100,
			FlushInterval: 25 * time.Millisecond,
			AutoAck:       true,
		}, func(b *Batch) error {
			mu.Lock()
			for _, it := range b.Items {
				flushedSeqs = append(flushedSeqs, it.Offset.SeqNo)
			}
			mu.Unlock()
			flushCh <- struct{}{}
			return nil
		})
		defer func() { _ = bc.Close() }()

		bc.OnExpiration(&ExpirationEvent{
			DcpExpiration: gocbcore.DcpExpiration{Key: []byte("exp-1")},
			Offset:        EventOffset{SeqNo: 10},
		})
		select {
		case <-flushCh:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for interval flush")
		}

		var innerRebal, innerStop atomic.Int32
		wrapped := bc.WrapEventHandler(&countingEventHandler{
			onRebal: func() { innerRebal.Add(1) },
			onStop:  func() { innerStop.Add(1) },
		})

		bc.OnMutation(&MutationEvent{DcpMutation: gocbcore.DcpMutation{Key: []byte("k11")}, Offset: EventOffset{SeqNo: 11}})
		wrapped.BeforeRebalanceStart()
		bc.OnMutation(&MutationEvent{DcpMutation: gocbcore.DcpMutation{Key: []byte("k12")}, Offset: EventOffset{SeqNo: 12}})
		wrapped.BeforeStreamStop()

		// After full rebalance stop, new events must restart the flush ticker cleanly.
		bc.OnMutation(&MutationEvent{DcpMutation: gocbcore.DcpMutation{Key: []byte("k13")}, Offset: EventOffset{SeqNo: 13}})
		deadline := time.After(time.Second)
		for {
			mu.Lock()
			n := len(flushedSeqs)
			mu.Unlock()
			if n >= 4 {
				break
			}
			select {
			case <-flushCh:
			case <-deadline:
				t.Fatalf("expected ticker restart after BeforeStreamStop; got %d flushed items", n)
			}
		}
		if innerRebal.Load() != 1 || innerStop.Load() != 1 {
			t.Fatalf("expected wrapped inner handler called (1,1), got (%d,%d)", innerRebal.Load(), innerStop.Load())
		}
	})

	t.Run("concurrent multi-worker appends are race-free and account for every event", func(t *testing.T) {
		var total atomic.Int64
		bc := NewBatchConsumer(BatchConfig{MaxEvents: 7, FlushInterval: 10 * time.Millisecond}, func(b *Batch) error {
			total.Add(int64(b.Len()))
			return nil
		})
		var wg sync.WaitGroup
		for w := range 4 {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for i := range 25 {
					bc.OnMutation(&MutationEvent{
						DcpMutation: gocbcore.DcpMutation{VbID: uint16(id), Key: []byte("k")},
						Offset:      EventOffset{SeqNo: uint64(i + 1)},
					})
				}
			}(w)
		}
		wg.Wait()
		if err := bc.Close(); err != nil {
			t.Fatal(err)
		}
		if total.Load() != 100 {
			t.Fatalf("expected 100 flushed events, got %d", total.Load())
		}
	})
}

type countingEventHandler struct {
	EmptyEventHandler
	onRebal func()
	onStop  func()
}

func (c *countingEventHandler) BeforeRebalanceStart() { c.onRebal() }
func (c *countingEventHandler) BeforeStreamStop()     { c.onStop() }

func TestBatchConsumer_DeletionValueAndAfterStreamStopLifecycle(t *testing.T) {
	var (
		mu      sync.Mutex
		flushed [][]BatchItem
	)
	bc := NewBatchConsumer(BatchConfig{MaxEvents: 10, FlushInterval: 15 * time.Millisecond}, func(b *Batch) error {
		cp := make([]BatchItem, len(b.Items))
		copy(cp, b.Items)
		mu.Lock()
		flushed = append(flushed, cp)
		mu.Unlock()
		return nil
	})

	// OnDeletion preserves deletion Value (e.g. delete_with_value tombstone).
	bc.OnDeletion(&DeletionEvent{
		DcpDeletion: gocbcore.DcpDeletion{Key: []byte("del-k"), Value: []byte(`{"tombstone":true}`)},
		Offset:      EventOffset{SeqNo: 1},
	})
	if err := bc.Flush(); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	if len(flushed) != 1 || len(flushed[0]) != 1 || string(flushed[0][0].Value) != `{"tombstone":true}` {
		mu.Unlock()
		t.Fatalf("expected deletion value preserved, got %+v", flushed)
	}
	mu.Unlock()

	// Late item arriving between BeforeStreamStop and AfterStreamStop has its ticker stopped and is discarded.
	bc.BeforeStreamStop()
	bc.OnMutation(&MutationEvent{DcpMutation: gocbcore.DcpMutation{Key: []byte("late")}, Offset: EventOffset{SeqNo: 2}})
	bc.AfterStreamStop()
	bc.tickerMu.Lock()
	tickerAfterStop := bc.tickerStopCh
	bc.tickerMu.Unlock()
	if tickerAfterStop != nil {
		t.Fatal("expected ticker stopped by AfterStreamStop")
	}

	// Close prevents subsequent ensureTicker from spawning a leaked goroutine.
	if err := bc.Close(); err != nil {
		t.Fatal(err)
	}
	bc.OnMutation(&MutationEvent{DcpMutation: gocbcore.DcpMutation{Key: []byte("post-close")}, Offset: EventOffset{SeqNo: 3}})
	bc.tickerMu.Lock()
	tickerAfterClose := bc.tickerStopCh
	bc.tickerMu.Unlock()
	if tickerAfterClose != nil {
		t.Fatal("expected Close to prevent spawning a new ticker goroutine")
	}
}

func TestBatchConsumer_Iteration4Hardening(t *testing.T) {
	t.Run("re-entrant Close and Stop from ticker flush handler do not deadlock", func(t *testing.T) {
		done := make(chan struct{})
		var bc *BatchConsumer
		bc = NewBatchConsumer(BatchConfig{FlushInterval: 10 * time.Millisecond}, func(_ *Batch) error {
			_ = bc.Close()
			bc.Stop()
			select {
			case <-done:
			default:
				close(done)
			}
			return nil
		})
		bc.OnMutation(&MutationEvent{DcpMutation: gocbcore.DcpMutation{Key: []byte("k1")}, Offset: EventOffset{SeqNo: 1}})
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("re-entrant Close/Stop from ticker callback deadlocked")
		}
	})

	t.Run("OnError runs serialized under flushMu before next batch", func(t *testing.T) {
		var mu sync.Mutex
		var trace []string
		errStarted := make(chan struct{})
		releaseErr := make(chan struct{})
		var calls atomic.Int32
		bc := NewBatchConsumer(BatchConfig{
			MaxEvents: 1,
			OnError: func(_ error, _ *Batch) {
				close(errStarted)
				<-releaseErr
				mu.Lock()
				trace = append(trace, "onerror-1")
				mu.Unlock()
			},
		}, func(_ *Batch) error {
			n := calls.Add(1)
			mu.Lock()
			trace = append(trace, "handler-"+string('0'+n))
			mu.Unlock()
			if n == 1 {
				return errors.New("boom")
			}
			return nil
		})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			bc.OnMutation(&MutationEvent{DcpMutation: gocbcore.DcpMutation{Key: []byte("a")}, Offset: EventOffset{SeqNo: 1}})
		}()
		<-errStarted
		wg.Add(1)
		go func() {
			defer wg.Done()
			bc.OnMutation(&MutationEvent{DcpMutation: gocbcore.DcpMutation{Key: []byte("b")}, Offset: EventOffset{SeqNo: 2}})
		}()
		time.Sleep(25 * time.Millisecond)
		close(releaseErr)
		wg.Wait()

		mu.Lock()
		defer mu.Unlock()
		if len(trace) != 3 || trace[0] != "handler-1" || trace[1] != "onerror-1" || trace[2] != "handler-2" {
			t.Fatalf("expected FIFO handler-1 -> onerror-1 -> handler-2, got %v", trace)
		}
	})

	t.Run("DiscardVBuckets drops only removed vBuckets and compacts arena", func(t *testing.T) {
		var got []*Batch
		bc := NewBatchConsumer(BatchConfig{MaxEvents: 100}, func(b *Batch) error {
			got = append(got, b)
			return nil
		})
		bc.OnMutation(&MutationEvent{DcpMutation: gocbcore.DcpMutation{VbID: 1, Key: []byte("k1"), Value: []byte("v1")}, Offset: EventOffset{SeqNo: 1}})
		bc.OnMutation(&MutationEvent{DcpMutation: gocbcore.DcpMutation{VbID: 2, Key: []byte("k2"), Value: []byte("v2")}, Offset: EventOffset{SeqNo: 2}})
		bc.OnMutation(&MutationEvent{DcpMutation: gocbcore.DcpMutation{VbID: 3, Key: []byte("k3"), Value: []byte("v3")}, Offset: EventOffset{SeqNo: 3}})
		bc.DiscardVBuckets([]uint16{2})
		if err := bc.Flush(); err != nil {
			t.Fatal(err)
		}
		if len(got) != 1 || got[0].Len() != 2 || got[0].Items[0].VbID != 1 || got[0].Items[1].VbID != 3 || string(got[0].Items[1].Value) != "v3" {
			t.Fatalf("unexpected remaining batch after DiscardVBuckets: %+v", got)
		}
		if got[0].Bytes != 8 {
			t.Fatalf("expected compacted batch bytes=8, got %d", got[0].Bytes)
		}
	})

	t.Run("re-entrant Close flushes items appended mid-handler and Stop suppresses ticker flush", func(t *testing.T) {
		var mu sync.Mutex
		var seen []uint64
		var bc *BatchConsumer
		bc = NewBatchConsumer(BatchConfig{MaxEvents: 1, FlushInterval: 10 * time.Millisecond}, func(b *Batch) error {
			mu.Lock()
			for i := range b.Items {
				seen = append(seen, b.Items[i].Offset.SeqNo)
			}
			first := len(seen) == 1
			mu.Unlock()
			if first {
				// Append a second item while handler holds flushMu, then call Close() re-entrantly.
				bc.mu.Lock()
				bc.items = append(bc.items, BatchItem{Offset: EventOffset{SeqNo: 2}})
				bc.mu.Unlock()
				_ = bc.Close()
			}
			return nil
		})
		bc.OnMutation(&MutationEvent{DcpMutation: gocbcore.DcpMutation{Key: []byte("k1")}, Offset: EventOffset{SeqNo: 1}})
		mu.Lock()
		got := append([]uint64(nil), seen...)
		mu.Unlock()
		if len(got) != 2 || got[0] != 1 || got[1] != 2 {
			t.Fatalf("expected re-entrant Close to drain item 2, got %v", got)
		}

		// Re-entrant Close from ticker-driven flush (fromTicker=true) must also drain mid-handler items.
		var tMu sync.Mutex
		var tSeen []uint64
		tDone := make(chan struct{})
		var bcTick *BatchConsumer
		bcTick = NewBatchConsumer(BatchConfig{MaxEvents: 100, FlushInterval: 10 * time.Millisecond}, func(b *Batch) error {
			tMu.Lock()
			for i := range b.Items {
				tSeen = append(tSeen, b.Items[i].Offset.SeqNo)
			}
			n := len(tSeen)
			tMu.Unlock()
			switch n {
			case 1:
				bcTick.mu.Lock()
				bcTick.items = append(bcTick.items, BatchItem{Offset: EventOffset{SeqNo: 20}})
				bcTick.mu.Unlock()
				_ = bcTick.Close()
			case 2:
				close(tDone)
			}
			return nil
		})
		bcTick.OnMutation(&MutationEvent{DcpMutation: gocbcore.DcpMutation{Key: []byte("t1")}, Offset: EventOffset{SeqNo: 10}})
		select {
		case <-tDone:
		case <-time.After(2 * time.Second):
			t.Fatalf("re-entrant Close from ticker flush dropped mid-handler item; seen=%v", tSeen)
		}

		// Stop prevents queued ticker flushes and subsequent appends from invoking handler.
		var afterStop atomic.Int32
		bc2 := NewBatchConsumer(BatchConfig{MaxEvents: 10}, func(_ *Batch) error {
			afterStop.Add(1)
			return nil
		})
		bc2.OnMutation(&MutationEvent{DcpMutation: gocbcore.DcpMutation{Key: []byte("x")}, Offset: EventOffset{SeqNo: 1}})
		bc2.Stop()
		bc2.OnMutation(&MutationEvent{DcpMutation: gocbcore.DcpMutation{Key: []byte("y")}, Offset: EventOffset{SeqNo: 2}})
		_ = bc2.flushInternal(true, true)
		if afterStop.Load() != 0 {
			t.Fatalf("expected 0 handler calls after Stop, got %d", afterStop.Load())
		}
	})
}
