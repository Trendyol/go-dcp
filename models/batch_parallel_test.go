package models

import (
	"encoding/json"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

func TestBatchParallelMapping(t *testing.T) {
	var empty *Batch
	empty.ForEachParallel(2, nil)
	if MapBatch[int](&Batch{}, 0, nil) != nil {
		t.Fatal("expected empty result")
	}
	for _, workers := range []int{0, 1, 2, 128} {
		b := &Batch{Items: make([]BatchItem, 64), workers: workers, Bytes: 10}
		view := b.View()
		view.Ack()
		view.Commit()
		view.Items[0].Cas = 10
		if b.Items[0].Cas != 0 || view.Bytes != 10 || view.Workers() != max(1, workers) {
			t.Fatal("bad view")
		}
		var calls atomic.Int64
		got := MapBatch(view, 0, func(i int, item *BatchItem) int {
			calls.Add(1)
			if item != &view.Items[i] {
				t.Error("wrong item")
			}
			return i + 1
		})
		if calls.Load() != 64 {
			t.Fatal("call count")
		}
		for i, x := range got {
			if x != i+1 {
				t.Fatal("wrong order")
			}
		}
	}
}

func TestBatchWorkerPanicWaits(t *testing.T) {
	b := &Batch{Items: make([]BatchItem, 100)}
	ready := make(chan struct{})
	var calls, active atomic.Int32
	defer func() {
		if p := recover(); p != "failed" || active.Load() != 0 || calls.Load() != 2 {
			t.Fatalf("panic=%v active=%d calls=%d", p, active.Load(), calls.Load())
		}
	}()
	b.ForEachParallel(2, func(i int, _ *BatchItem) {
		calls.Add(1)
		active.Add(1)
		defer active.Add(-1)
		if i == 0 {
			select {
			case <-ready:
			case <-time.After(time.Second):
				panic("no concurrent worker")
			}
		} else {
			close(ready)
		}
		panic("failed")
	})
}

func BenchmarkBatchMapping(b *testing.B) {
	batch := &Batch{Items: make([]BatchItem, 1000)}
	for i := range batch.Items {
		batch.Items[i].Value = []byte(`{"id":123,"name":"example","tags":["a","b","c"]}`)
	}
	for _, w := range []int{1, 4} {
		b.Run("json/"+strconv.Itoa(w), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				MapBatch(batch, w, func(_ int, it *BatchItem) int {
					var doc struct{ ID int }
					if err := json.Unmarshal(it.Value, &doc); err != nil {
						panic(err)
					}
					return doc.ID
				})
			}
		})
		b.Run("cas/"+strconv.Itoa(w), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				MapBatch(batch, w, func(_ int, it *BatchItem) uint64 { return it.Cas })
			}
		})
	}
}
