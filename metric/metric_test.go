package metric

import (
	"errors"
	"sync"
	"testing"

	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/stream"
	"github.com/Trendyol/go-dcp/wrapper"
	"github.com/couchbase/gocbcore/v10"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

type fakeObserver struct {
	couchbase.Observer
	metrics      *couchbase.ObserverMetric
	persistSeqNo gocbcore.SeqNo
}

func (f *fakeObserver) GetMetrics() *couchbase.ObserverMetric { return f.metrics }
func (f *fakeObserver) GetPersistSeqNo() gocbcore.SeqNo       { return f.persistSeqNo }

type fakeMetricClient struct {
	couchbase.Client
	seqNos    *wrapper.ConcurrentSwissMap[uint16, uint64]
	seqNosErr error
	queues    []*models.AgentQueue
}

func (f *fakeMetricClient) GetVBucketSeqNos(bool) (*wrapper.ConcurrentSwissMap[uint16, uint64], error) {
	return f.seqNos, f.seqNosErr
}

func (f *fakeMetricClient) GetAgentQueues() []*models.AgentQueue { return f.queues }

type fakeMetricStream struct {
	stream.Stream
	observers        *wrapper.ConcurrentSwissMap[uint16, couchbase.Observer]
	offsets          *wrapper.ConcurrentSwissMap[uint16, *models.Offset]
	metric           *stream.Metric
	checkpointMetric *stream.CheckpointMetric
	activeStreams    int32
}

func (f *fakeMetricStream) GetObservers() *wrapper.ConcurrentSwissMap[uint16, couchbase.Observer] {
	return f.observers
}

func (f *fakeMetricStream) GetOffsets() (
	*wrapper.ConcurrentSwissMap[uint16, *models.Offset],
	*wrapper.ConcurrentSwissMap[uint16, bool],
	bool,
) {
	return f.offsets, nil, false
}

func (f *fakeMetricStream) GetMetric() (*stream.Metric, int32)            { return f.metric, f.activeStreams }
func (f *fakeMetricStream) GetCheckpointMetric() *stream.CheckpointMetric { return f.checkpointMetric }

type fakeVBucketDiscovery struct {
	stream.VBucketDiscovery
	metric *stream.VBucketDiscoveryMetric
}

func (f *fakeVBucketDiscovery) GetMetric() *stream.VBucketDiscoveryMetric { return f.metric }

func TestRegisterer(t *testing.T) {
	nilReg := WrapWithRegisterer(nil)
	c1 := prometheus.NewCounter(prometheus.CounterOpts{Name: "test_c1", Help: "c1"})
	if err := nilReg.Register(c1); err != nil {
		t.Fatalf("nil wrap Register err = %v", err)
	}
	if nilReg.Unregister(c1) {
		t.Fatal("nil wrap Unregister should return false")
	}

	promReg := prometheus.NewRegistry()
	reg := WrapWithRegisterer(promReg)

	c2 := prometheus.NewCounter(prometheus.CounterOpts{Name: "test_c2", Help: "c2"})
	if err := reg.RegisterAll([]prometheus.Collector{c1, c2}); err != nil {
		t.Fatalf("RegisterAll failed: %v", err)
	}
	if err := reg.RegisterAll([]prometheus.Collector{c1}); err == nil {
		t.Fatal("expected duplicate registration error")
	}

	// Externally unregister c2 so UnregisterAll sees partial failure.
	promReg.Unregister(c2)
	if reg.UnregisterAll() {
		t.Fatal("expected UnregisterAll to return false when a collector was already unregistered")
	}

	if err := reg.Register(c1); err != nil {
		t.Fatalf("re-register c1 failed: %v", err)
	}
	if !reg.UnregisterAll() {
		t.Fatal("expected UnregisterAll to return true")
	}
}

func TestRegisterer_Concurrent(t *testing.T) {
	reg := WrapWithRegisterer(prometheus.NewRegistry())
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			c := prometheus.NewCounter(prometheus.CounterOpts{
				Name:        "concurrent_counter",
				Help:        "h",
				ConstLabels: prometheus.Labels{"i": string(rune('a' + idx))},
			})
			_ = reg.Register(c)
			reg.Unregister(c)
		}(i)
	}
	wg.Wait()
	reg.UnregisterAll()
}

func TestMetricCollector_NilObservers(t *testing.T) {
	mc := NewMetricCollector(
		&fakeMetricClient{},
		&fakeMetricStream{
			observers:        nil,
			metric:           &stream.Metric{Rebalance: 1},
			checkpointMetric: &stream.CheckpointMetric{},
		},
		&fakeVBucketDiscovery{metric: &stream.VBucketDiscoveryMetric{Type: "static"}},
	)
	ch := make(chan prometheus.Metric, 32)
	mc.Collect(ch)
	close(ch)
	// Even when observers == nil (during rebalance), stream/discovery/checkpoint metrics are still emitted.
	if len(ch) == 0 {
		t.Fatal("expected stream and discovery metrics during rebalance when observers is nil")
	}
}

func newPopulatedMetricCollector() *metricCollector {
	observers := wrapper.CreateConcurrentSwissMap[uint16, couchbase.Observer](2)
	observers.Store(0, &fakeObserver{
		persistSeqNo: 10,
		metrics:      &couchbase.ObserverMetric{TotalMutations: 5, TotalDeletions: 2, TotalExpirations: 1},
	})

	offsets := wrapper.CreateConcurrentSwissMap[uint16, *models.Offset](2)
	offsets.Store(0, &models.Offset{
		SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 1, EndSeqNo: 20},
		SeqNo:          10,
	})
	offsets.Store(1, &models.Offset{
		SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 1, EndSeqNo: 5},
		SeqNo:          15,
	})

	seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](2)
	seqNos.Store(0, 25)
	seqNos.Store(1, 10)

	client := &fakeMetricClient{
		seqNos: seqNos,
		queues: []*models.AgentQueue{{Address: "127.0.0.1:11210", IsDcp: true, Current: 3, Max: 2048}},
	}
	st := &fakeMetricStream{
		observers:        observers,
		offsets:          offsets,
		metric:           &stream.Metric{ProcessLatency: 4, DcpLatency: 8, Rebalance: 2},
		checkpointMetric: &stream.CheckpointMetric{OffsetWrite: 1, OffsetWriteLatency: 5},
		activeStreams:    2,
	}
	vbd := &fakeVBucketDiscovery{
		metric: &stream.VBucketDiscoveryMetric{
			Type: "static", TotalMembers: 2, MemberNumber: 1,
			VBucketCount: 1024, VBucketRangeStart: 0, VBucketRangeEnd: 511,
		},
	}
	return NewMetricCollector(client, st, vbd)
}

func TestMetricCollector_CollectAndDescribe(t *testing.T) {
	mc := newPopulatedMetricCollector()

	descCh := make(chan *prometheus.Desc, 64)
	mc.Describe(descCh)
	close(descCh)
	if len(descCh) == 0 {
		t.Fatal("expected descriptors from Describe")
	}

	reg := prometheus.NewRegistry()
	if err := reg.Register(mc); err != nil {
		t.Fatalf("Register collector failed: %v", err)
	}
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather failed: %v", err)
	}
	if len(families) < 15 {
		t.Fatalf("expected at least 15 metric families, got %d", len(families))
	}

	var foundTotalLag bool
	for _, mf := range families {
		if mf.GetName() == "cbgo_total_lag_current" {
			foundTotalLag = true
			if got := mf.GetMetric()[0].GetGauge().GetValue(); got != 15 {
				t.Fatalf("total_lag = %v, want 15", got)
			}
		}
	}
	if !foundTotalLag {
		t.Fatal("cbgo_total_lag_current metric not found")
	}
}

func TestMetricCollector_DescribeAndUnregisterWhenObserversNil(t *testing.T) {
	mc := NewMetricCollector(
		&fakeMetricClient{},
		&fakeMetricStream{observers: nil},
		&fakeVBucketDiscovery{metric: &stream.VBucketDiscoveryMetric{}},
	)
	promReg := prometheus.NewRegistry()
	reg := WrapWithRegisterer(promReg)
	if err := reg.Register(mc); err != nil {
		t.Fatalf("Register failed: %v", err)
	}
	// Because Describe emits descriptors even when observers == nil,
	// collector is tracked as a checked collector and Unregister succeeds.
	if !reg.UnregisterAll() {
		t.Fatal("expected UnregisterAll to cleanly unregister metricCollector")
	}
}

func TestMetricCollector_SeqNosErrorOmitsLagCleanlyAndNilSafe(t *testing.T) {
	observers := wrapper.CreateConcurrentSwissMap[uint16, couchbase.Observer](2)
	observers.Store(0, nil)
	offsets := wrapper.CreateConcurrentSwissMap[uint16, *models.Offset](2)
	offsets.Store(0, &models.Offset{
		SnapshotMarker: nil, // nil SnapshotMarker must not panic
		SeqNo:          1,
	})
	offsets.Store(1, nil) // nil offset must not panic

	mc := NewMetricCollector(
		&fakeMetricClient{seqNosErr: errors.New("seqno failure")},
		&fakeMetricStream{
			observers:        observers,
			offsets:          offsets,
			metric:           &stream.Metric{},
			checkpointMetric: &stream.CheckpointMetric{},
		},
		&fakeVBucketDiscovery{metric: &stream.VBucketDiscoveryMetric{}},
	)

	ch := make(chan prometheus.Metric, 64)
	mc.Collect(ch)
	close(ch)

	invalidCount := 0
	for m := range ch {
		var pb dto.Metric
		if err := m.Write(&pb); err != nil {
			invalidCount++
		}
	}
	if invalidCount != 0 {
		t.Fatalf("expected 0 invalid metrics on seqNos error (so /metrics never returns 500), got %d", invalidCount)
	}
}

type fakeCollectionMetricStream struct {
	fakeMetricStream
	colMetric *couchbase.CollectionRegistryMetric
}

func (f *fakeCollectionMetricStream) GetCollectionMetric() *couchbase.CollectionRegistryMetric {
	return f.colMetric
}

func TestMetricCollector_EmitsCollectionLifecycleMetrics(t *testing.T) {
	mc := NewMetricCollector(
		&fakeMetricClient{},
		&fakeCollectionMetricStream{
			colMetric: &couchbase.CollectionRegistryMetric{
				ManifestUID:        42,
				ActiveCollections:  3,
				CollectionCreated:  2,
				CollectionDeleted:  1,
				CollectionFlushed:  1,
				CollectionModified: 1,
				ScopeCreated:       1,
				ScopeDeleted:       0,
			},
		},
		&fakeVBucketDiscovery{metric: &stream.VBucketDiscoveryMetric{}},
	)

	promReg := prometheus.NewRegistry()
	if err := promReg.Register(mc); err != nil {
		t.Fatalf("Register failed: %v", err)
	}
	fams, err := promReg.Gather()
	if err != nil {
		t.Fatalf("Gather failed: %v", err)
	}

	got := make(map[string]float64)
	for _, f := range fams {
		for _, m := range f.GetMetric() {
			key := f.GetName()
			if len(m.GetLabel()) > 0 {
				key += ":" + m.GetLabel()[0].GetValue()
			}
			if m.GetCounter() != nil {
				got[key] = m.GetCounter().GetValue()
			} else if m.GetGauge() != nil {
				got[key] = m.GetGauge().GetValue()
			}
		}
	}
	if got["cbgo_collection_manifest_uid_current"] != 42 ||
		got["cbgo_active_collection_count_current"] != 3 ||
		got["cbgo_collection_event_total:collection_created"] != 2 ||
		got["cbgo_collection_event_total:scope_created"] != 1 {
		t.Fatalf("unexpected collection metrics: %v", got)
	}
}
