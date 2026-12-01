package stream

import (
	"math"
	"sync/atomic"
	"time"
)

const latencyHistogramBuckets = 14

var (
	// ProcessLatencyBucketsSeconds defines Prometheus histogram buckets (seconds)
	// for consumer event processing duration (100us to 10s).
	ProcessLatencyBucketsSeconds = [latencyHistogramBuckets]float64{
		0.0001, 0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
	}

	// DcpLatencyBucketsSeconds defines Prometheus histogram buckets (seconds)
	// for end-to-end DCP event delivery latency (1ms to 60s).
	DcpLatencyBucketsSeconds = [latencyHistogramBuckets]float64{
		0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
	}

	processLatencyBoundsNs = [latencyHistogramBuckets]int64{
		int64(100 * time.Microsecond),
		int64(500 * time.Microsecond),
		int64(1 * time.Millisecond),
		int64(5 * time.Millisecond),
		int64(10 * time.Millisecond),
		int64(25 * time.Millisecond),
		int64(50 * time.Millisecond),
		int64(100 * time.Millisecond),
		int64(250 * time.Millisecond),
		int64(500 * time.Millisecond),
		int64(1 * time.Second),
		int64(2500 * time.Millisecond),
		int64(5 * time.Second),
		int64(10 * time.Second),
	}

	dcpLatencyBoundsNs = [latencyHistogramBuckets]int64{
		int64(1 * time.Millisecond),
		int64(5 * time.Millisecond),
		int64(10 * time.Millisecond),
		int64(25 * time.Millisecond),
		int64(50 * time.Millisecond),
		int64(100 * time.Millisecond),
		int64(250 * time.Millisecond),
		int64(500 * time.Millisecond),
		int64(1 * time.Second),
		int64(2500 * time.Millisecond),
		int64(5 * time.Second),
		int64(10 * time.Second),
		int64(30 * time.Second),
		int64(60 * time.Second),
	}
)

// HistogramSnapshot holds an immutable Prometheus-compatible cumulative histogram snapshot.
type HistogramSnapshot struct {
	Buckets map[float64]uint64
	Count   uint64
	Sum     float64
}

// EmptyHistogramSnapshot returns a zero-count snapshot populated with the given bucket bounds.
func EmptyHistogramSnapshot(bounds [latencyHistogramBuckets]float64) *HistogramSnapshot {
	buckets := make(map[float64]uint64, len(bounds))
	for _, b := range bounds {
		buckets[b] = 0
	}
	return &HistogramSnapshot{Buckets: buckets}
}

// latencyHistogram is a lock-free, zero-allocation fixed-bucket duration histogram.
// Hot-path observations execute two atomic adds without allocations; cumulative
// bucket counts are computed lazily during metric scrapes.
type latencyHistogram struct {
	boundsNs   [latencyHistogramBuckets]int64
	boundsSec  [latencyHistogramBuckets]float64
	buckets    [latencyHistogramBuckets + 1]atomic.Uint64 // last slot is +Inf overflow
	sumSecBits atomic.Uint64                              // IEEE-754 float64 bits in seconds (avoids uint64 ns overflow on backfills)
}

func newLatencyHistogram(boundsSec [latencyHistogramBuckets]float64, boundsNs [latencyHistogramBuckets]int64) *latencyHistogram {
	return &latencyHistogram{
		boundsSec: boundsSec,
		boundsNs:  boundsNs,
	}
}

func atomicAddFloat64(bits *atomic.Uint64, delta float64) {
	if delta == 0 {
		return
	}
	for {
		oldBits := bits.Load()
		newBits := math.Float64bits(math.Float64frombits(oldBits) + delta)
		if bits.CompareAndSwap(oldBits, newBits) {
			return
		}
	}
}

func (h *latencyHistogram) observe(d time.Duration) {
	if h == nil {
		return
	}
	ns := max(d.Nanoseconds(), 0)
	idx := latencyHistogramBuckets
	for i := range latencyHistogramBuckets {
		if ns <= h.boundsNs[i] {
			idx = i
			break
		}
	}
	h.buckets[idx].Add(1)
	atomicAddFloat64(&h.sumSecBits, float64(ns)/float64(time.Second))
}

func (h *latencyHistogram) snapshot() *HistogramSnapshot {
	if h == nil {
		return nil
	}
	buckets := make(map[float64]uint64, latencyHistogramBuckets)
	var cum uint64
	for i := range latencyHistogramBuckets {
		cum += h.buckets[i].Load()
		buckets[h.boundsSec[i]] = cum
	}
	total := cum + h.buckets[latencyHistogramBuckets].Load()
	return &HistogramSnapshot{
		Buckets: buckets,
		Count:   total,
		Sum:     math.Float64frombits(h.sumSecBits.Load()),
	}
}
