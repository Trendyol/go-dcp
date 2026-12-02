package stream

import (
	"sync"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/models"
	"github.com/couchbase/gocbcore/v10"
)

func TestLatencyHistogram_BucketsOverflowAndConcurrency(t *testing.T) {
	h := newLatencyHistogram(ProcessLatencyBucketsSeconds, processLatencyBoundsNs)

	// Negative duration clamps to 0 (first bucket <= 0.0001s).
	h.observe(-5 * time.Millisecond)
	// Exact upper bound of 1ms bucket.
	h.observe(time.Millisecond)
	// Middle bucket (50ms).
	h.observe(42 * time.Millisecond)
	// Above max bucket (10s) -> +Inf overflow.
	h.observe(15 * time.Second)

	snap := h.snapshot()
	if snap.Count != 4 {
		t.Fatalf("count = %d, want 4", snap.Count)
	}
	if snap.Buckets[0.0001] != 1 {
		t.Fatalf("bucket[0.0001] = %d, want 1", snap.Buckets[0.0001])
	}
	if snap.Buckets[0.001] != 2 {
		t.Fatalf("bucket[0.001] = %d, want 2", snap.Buckets[0.001])
	}
	if snap.Buckets[0.05] != 3 {
		t.Fatalf("bucket[0.05] = %d, want 3", snap.Buckets[0.05])
	}
	if snap.Buckets[10.0] != 3 {
		t.Fatalf("bucket[10.0] = %d, want 3 (15s in +Inf)", snap.Buckets[10.0])
	}
	if snap.Sum < 15.04 || snap.Sum > 15.05 {
		t.Fatalf("sum = %f, want ~15.043", snap.Sum)
	}

	// Concurrent observe + snapshot maintains cumulative monotonicity without races.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := range 200 {
			h.observe(time.Duration(i) * time.Millisecond)
		}
	}()
	go func() {
		defer wg.Done()
		for range 50 {
			s := h.snapshot()
			var prev uint64
			for _, b := range ProcessLatencyBucketsSeconds {
				if s.Buckets[b] < prev {
					t.Errorf("non-monotonic bucket %v: %d < %d", b, s.Buckets[b], prev)
				}
				prev = s.Buckets[b]
			}
			if s.Count < prev {
				t.Errorf("count %d < max bucket %d", s.Count, prev)
			}
		}
	}()
	wg.Wait()
}

func TestStream_LatencyHistogramsAndProcessedBytes(t *testing.T) {
	st, _, _ := newFullTestStream(couchbase.SrvVer720, &couchbase.BucketInfo{})
	st.Open()
	defer st.Close(true)

	past := time.Now().Add(-20 * time.Millisecond)
	st.listen(models.ListenerArgs{Event: models.DcpMutation{
		DcpMutation: &gocbcore.DcpMutation{VbID: 0, Key: []byte("k1"), Value: []byte("hello")},
		Offset:      &models.Offset{SnapshotMarker: &models.SnapshotMarker{}, VbUUID: 1, SeqNo: 1},
		EventTime:   past,
	}})
	st.listen(models.ListenerArgs{Event: models.DcpDeletion{
		DcpDeletion: &gocbcore.DcpDeletion{VbID: 0, Key: []byte("k2"), Value: []byte("ab")},
		Offset:      &models.Offset{SnapshotMarker: &models.SnapshotMarker{}, VbUUID: 1, SeqNo: 2},
		EventTime:   past,
	}})
	st.listen(models.ListenerArgs{Event: models.DcpExpiration{
		DcpExpiration: &gocbcore.DcpExpiration{VbID: 0, Key: []byte("k33")},
		Offset:        &models.Offset{SnapshotMarker: &models.SnapshotMarker{}, VbUUID: 1, SeqNo: 3},
		EventTime:     past,
	}})
	// Metadata-prefixed key must not be counted in processed bytes or latency histograms.
	st.listen(models.ListenerArgs{Event: models.DcpMutation{
		DcpMutation: &gocbcore.DcpMutation{VbID: 0, Key: []byte("_connector:cbgo:meta"), Value: []byte("ignored")},
		Offset:      &models.Offset{SnapshotMarker: &models.SnapshotMarker{}, VbUUID: 1, SeqNo: 4},
		EventTime:   past,
	}})

	m, _ := st.GetMetric()
	if m.ProcessedMutationBytes != 7 || m.ProcessedDeletionBytes != 4 || m.ProcessedExpirationBytes != 3 {
		t.Fatalf("unexpected processed bytes: mut=%d del=%d exp=%d",
			m.ProcessedMutationBytes, m.ProcessedDeletionBytes, m.ProcessedExpirationBytes)
	}
	if m.ProcessLatencyHistogram == nil || m.ProcessLatencyHistogram.Count != 3 {
		t.Fatalf("unexpected process latency histogram: %+v", m.ProcessLatencyHistogram)
	}
	if m.DcpLatencyHistogram == nil || m.DcpLatencyHistogram.Count != 3 || m.DcpLatencyHistogram.Sum <= 0 {
		t.Fatalf("unexpected dcp latency histogram: %+v", m.DcpLatencyHistogram)
	}
}

func TestLatencyHistogram_NoUint64OverflowOnBackfill(t *testing.T) {
	h := newLatencyHistogram(DcpLatencyBucketsSeconds, dcpLatencyBoundsNs)
	// 1,000 observations of 1-year-old backfill docs (~3.15e19 ns > math.MaxUint64).
	oneYear := 365 * 24 * time.Hour
	for range 1000 {
		h.observe(oneYear)
	}
	snap := h.snapshot()
	wantSeconds := 1000 * oneYear.Seconds()
	if snap.Count != 1000 {
		t.Fatalf("Count = %d, want 1000", snap.Count)
	}
	diff := snap.Sum - wantSeconds
	if diff < 0 {
		diff = -diff
	}
	if diff > 1.0 {
		t.Fatalf("Sum = %f, want ~%f (overflowed?)", snap.Sum, wantSeconds)
	}

	// EmptyHistogramSnapshot and nil latencyHistogram safety.
	empty := EmptyHistogramSnapshot(ProcessLatencyBucketsSeconds)
	if empty.Count != 0 || empty.Sum != 0 || len(empty.Buckets) != len(ProcessLatencyBucketsSeconds) {
		t.Fatalf("unexpected EmptyHistogramSnapshot: %+v", empty)
	}
	var nilHist *latencyHistogram
	nilHist.observe(time.Millisecond)
	if nilHist.snapshot() != nil {
		t.Fatal("expected nil snapshot from nil latencyHistogram")
	}
}
