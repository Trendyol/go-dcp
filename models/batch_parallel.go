package models

import (
	"slices"
	"sync"
	"sync/atomic"

	"github.com/Trendyol/go-dcp/config"
)

// Workers reports the configured mapping concurrency, including for detached views.
func (b *Batch) Workers() int {
	if b == nil {
		return 1
	}
	return min(config.MaxBatchWorkers, max(1, b.workers))
}

// View copies item headers and detaches Ack and Commit. Payload bytes remain shared and read-only.
func (b *Batch) View() *Batch {
	if b == nil {
		return nil
	}
	return &Batch{Items: slices.Clone(b.Items), Bytes: b.Bytes, workers: b.workers}
}

// ForEachParallel runs fn once per item and waits for all workers. Pass zero to use Workers().
// Callbacks may run out of order, including for the same key. Treat items as read-only,
// keep lifecycle and acknowledgment calls outside fn, and synchronize any shared state.
// On panic, stop scheduling work and propagate the first panic after workers finish.
func (b *Batch) ForEachParallel(workers int, fn func(int, *BatchItem)) {
	n := b.Len()
	if workers == 0 {
		workers = b.Workers()
	}
	workers = min(workers, n, config.MaxBatchWorkers)
	if workers <= 1 {
		for i := range n {
			fn(i, &b.Items[i])
		}
		return
	}
	b.parallel(workers, fn)
}

func (b *Batch) parallel(workers int, fn func(int, *BatchItem)) {
	var next atomic.Int64
	var stopped atomic.Bool
	var firstPanic any
	run := func() {
		defer func() {
			if p := recover(); p != nil && stopped.CompareAndSwap(false, true) {
				firstPanic = p
			}
		}()
		for !stopped.Load() {
			i := int(next.Add(1) - 1)
			if i >= len(b.Items) {
				return
			}
			fn(i, &b.Items[i])
		}
	}
	var wg sync.WaitGroup
	for range workers - 1 {
		wg.Go(run)
	}
	run()
	wg.Wait()
	if firstPanic != nil {
		panic(firstPanic)
	}
}

// MapBatch applies fn with ForEachParallel's concurrency rules and returns results in input order.
func MapBatch[T any](b *Batch, workers int, fn func(int, *BatchItem) T) []T {
	if b.Len() == 0 {
		return nil
	}
	results := make([]T, b.Len())
	b.ForEachParallel(workers, func(i int, item *BatchItem) { results[i] = fn(i, item) })
	return results
}
