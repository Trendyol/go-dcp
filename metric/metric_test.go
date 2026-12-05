package metric

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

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
	seqNos       *wrapper.ConcurrentSwissMap[uint16, uint64]
	seqNosErr    error
	seqNosCalls  int
	queues       []*models.AgentQueue
	clientMetric *couchbase.ClientMetric
}

func (f *fakeMetricClient) GetVBucketSeqNos(bool) (*wrapper.ConcurrentSwissMap[uint16, uint64], error) {
	f.seqNosCalls++
	return f.seqNos, f.seqNosErr
}

func (f *fakeMetricClient) GetAgentQueues() []*models.AgentQueue { return f.queues }

func (f *fakeMetricClient) GetMetric() *couchbase.ClientMetric { return f.clientMetric }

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

func (f *fakeMetricStream) GetMetric() (*stream.Metric, int32) { return f.metric, f.activeStreams }

func (f *fakeMetricStream) GetCheckpointMetric() *stream.CheckpointMetric { return f.checkpointMetric }

type fakeVBucketDiscovery struct {
	stream.VBucketDiscovery
	metric           *stream.VBucketDiscoveryMetric
	membershipMetric *couchbase.MembershipMetric
}

func (f *fakeVBucketDiscovery) GetMetric() *stream.VBucketDiscoveryMetric { return f.metric }
func (f *fakeVBucketDiscovery) GetMembershipMetric() *couchbase.MembershipMetric {
	return f.membershipMetric
}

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
		&fakeVBucketDiscovery{metric: &stream.VBucketDiscoveryMetric{
			Type:               "static",
			AssignmentStrategy: "consistent",
		}},
	)
	ch := make(chan prometheus.Metric, 64)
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

func gatherMetricMap(t *testing.T, mc prometheus.Collector) (map[string]dto.MetricType, map[string]float64) {
	t.Helper()
	promReg := prometheus.NewRegistry()
	if err := promReg.Register(mc); err != nil {
		t.Fatalf("Register failed: %v", err)
	}
	fams, err := promReg.Gather()
	if err != nil {
		t.Fatalf("Gather failed: %v", err)
	}

	types := make(map[string]dto.MetricType)
	vals := make(map[string]float64)
	for _, f := range fams {
		types[f.GetName()] = f.GetType()
		for _, m := range f.GetMetric() {
			key := f.GetName()
			for _, lp := range m.GetLabel() {
				key += ":" + lp.GetName() + "=" + lp.GetValue()
			}
			if m.GetCounter() != nil {
				vals[key] = m.GetCounter().GetValue()
			} else if m.GetGauge() != nil {
				vals[key] = m.GetGauge().GetValue()
			}
		}
	}
	return types, vals
}

func newRichMetricCollectorFixture() (*metricCollector, *fakeMetricClient) {
	client := &fakeMetricClient{
		queues:       []*models.AgentQueue{{Address: "127.0.0.1:11210", IsDcp: true, Current: 4, Max: 1024}},
		clientMetric: &couchbase.ClientMetric{StreamRollbacks: 3},
	}
	st := &fakeMetricStream{
		observers: nil, // intentionally nil to verify agent queues are still emitted and seqNos RPC is skipped
		offsets:   wrapper.CreateConcurrentSwissMap[uint16, *models.Offset](2),
		metric: &stream.Metric{
			ProcessLatency: 7, DcpLatency: 12, Rebalance: 5, Rebalancing: true, RebalanceDurationMs: 350,
			UnackedEvents: 9, StreamEndOk: 1, StreamEndClosed: 2, StreamEndFilterEmpty: 3, StreamEndError: 4, OSOSnapshots: 6,
			PrefetchQueueEvents: 11, PrefetchQueueBytes: 4096, PrefetchQueueMaxBytes: 16384,
		},
		checkpointMetric: &stream.CheckpointMetric{
			OffsetWrite: 8, OffsetWriteLatency: 15, SaveSuccess: 20, SaveError: 2, CorruptedReset: 1,
		},
		activeStreams: 16,
	}
	vbd := &fakeVBucketDiscovery{
		metric: &stream.VBucketDiscoveryMetric{
			Type: "couchbase", TotalMembers: 3, MemberNumber: 2,
			VBucketCount: 1024, AssignedVBucketCount: 341, VBucketRangeStart: 341, VBucketRangeEnd: 681,
		},
		membershipMetric: &couchbase.MembershipMetric{
			DeadPruned: 4, SelfReregister: 1, ErrorHeartbeat: 2, ErrorMonitor: 3, ErrorPrune: 1, ErrorRegister: 5,
		},
	}
	return NewMetricCollector(client, st, vbd), client
}

func TestMetricCollector_CorrectValuesTypesAndNewMetrics(t *testing.T) {
	mc, client := newRichMetricCollectorFixture()
	types, vals := gatherMetricMap(t, mc)

	if client.seqNosCalls != 0 {
		t.Fatalf("expected 0 GetVBucketSeqNos calls when offsets map is empty, got %d", client.seqNosCalls)
	}

	wantValues := map[string]float64{
		"cbgo_membership_type_current:type=couchbase":                  1,
		"cbgo_agent_queue_current:address=127.0.0.1:11210:is_dcp=true": 4,
		"cbgo_agent_queue_max:address=127.0.0.1:11210:is_dcp=true":     1024,
		"cbgo_assigned_vbucket_count_current":                          341,
		"cbgo_rebalancing_current":                                     1,
		"cbgo_rebalance_duration_ms_current":                           350,
		"cbgo_unacked_event_current":                                   9,
		"cbgo_stream_end_total:reason=ok":                              1,
		"cbgo_stream_end_total:reason=closed":                          2,
		"cbgo_stream_end_total:reason=filter_empty":                    3,
		"cbgo_stream_end_total:reason=error":                           4,
		"cbgo_stream_rollback_total":                                   3,
		"cbgo_oso_snapshot_total":                                      6,
		"cbgo_checkpoint_save_total:status=success":                    20,
		"cbgo_checkpoint_save_total:status=error":                      2,
		"cbgo_checkpoint_corrupted_reset_total":                        1,
		"cbgo_membership_dead_pruned_total":                            4,
		"cbgo_membership_self_reregister_total":                        1,
		"cbgo_membership_error_total:op=heartbeat":                     2,
		"cbgo_membership_error_total:op=monitor":                       3,
		"cbgo_membership_error_total:op=prune":                         1,
		"cbgo_membership_error_total:op=register":                      5,
	}
	for k, want := range wantValues {
		if got, ok := vals[k]; !ok || got != want {
			t.Fatalf("metric %s = %v (present=%v), want %v", k, got, ok, want)
		}
	}

	wantTypes := map[string]dto.MetricType{
		"cbgo_rebalance_current":                dto.MetricType_COUNTER,
		"cbgo_rebalancing_current":              dto.MetricType_GAUGE,
		"cbgo_rebalance_duration_ms_current":    dto.MetricType_GAUGE,
		"cbgo_assigned_vbucket_count_current":   dto.MetricType_GAUGE,
		"cbgo_unacked_event_current":            dto.MetricType_GAUGE,
		"cbgo_stream_end_total":                 dto.MetricType_COUNTER,
		"cbgo_stream_rollback_total":            dto.MetricType_COUNTER,
		"cbgo_oso_snapshot_total":               dto.MetricType_COUNTER,
		"cbgo_checkpoint_save_total":            dto.MetricType_COUNTER,
		"cbgo_checkpoint_corrupted_reset_total": dto.MetricType_COUNTER,
		"cbgo_membership_dead_pruned_total":     dto.MetricType_COUNTER,
		"cbgo_membership_self_reregister_total": dto.MetricType_COUNTER,
		"cbgo_membership_error_total":           dto.MetricType_COUNTER,
		"cbgo_membership_type_current":          dto.MetricType_GAUGE,
	}
	for name, wantType := range wantTypes {
		if got := types[name]; got != wantType {
			t.Fatalf("metric %s type = %v, want %v", name, got, wantType)
		}
	}
}

func TestNewMetricCollectorWithLabels_SharedRegistry(t *testing.T) {
	c1 := NewMetricCollectorWithLabels(
		&fakeMetricClient{},
		&fakeMetricStream{activeStreams: 4},
		&fakeVBucketDiscovery{metric: &stream.VBucketDiscoveryMetric{
			Type:               "static",
			AssignmentStrategy: "consistent",
		}},
		prometheus.Labels{"bucket": "orders", "group": "orders-sync"},
	)
	c2 := NewMetricCollectorWithLabels(
		&fakeMetricClient{},
		&fakeMetricStream{activeStreams: 8},
		&fakeVBucketDiscovery{metric: &stream.VBucketDiscoveryMetric{
			Type:               "static",
			AssignmentStrategy: "consistent",
		}},
		prometheus.Labels{"bucket": "users", "group": "users-sync"},
	)

	reg := prometheus.NewRegistry()
	if err := reg.Register(c1); err != nil {
		t.Fatalf("register c1 failed: %v", err)
	}
	if err := reg.Register(c2); err != nil {
		t.Fatalf("register c2 failed: %v", err)
	}

	fams, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather failed: %v", err)
	}

	got := map[string]float64{}
	for _, f := range fams {
		if f.GetName() != "cbgo_active_stream_current" {
			continue
		}
		for _, m := range f.GetMetric() {
			key := ""
			for _, lp := range m.GetLabel() {
				key += lp.GetName() + "=" + lp.GetValue() + ","
			}
			got[key] = m.GetGauge().GetValue()
		}
	}
	if got["bucket=orders,group=orders-sync,"] != 4 || got["bucket=users,group=users-sync,"] != 8 {
		t.Fatalf("unexpected labeled active stream metrics: %v", got)
	}
}

func TestNewLabeledGatherer(t *testing.T) {
	if got := NewLabeledGatherer(nil, prometheus.Labels{"bucket": "b"}); got != nil {
		t.Fatalf("expected nil for nil gatherer, got %v", got)
	}

	r1 := prometheus.NewRegistry()
	cnt1 := prometheus.NewCounter(prometheus.CounterOpts{Name: "shared_events_total", Help: "events"})
	cnt1.Add(3)
	_ = r1.Register(cnt1)
	// Custom metric that already defines "bucket" must keep its existing label without error.
	prelabeled := prometheus.NewGauge(prometheus.GaugeOpts{
		Name:        "prelabeled_gauge",
		Help:        "pre",
		ConstLabels: prometheus.Labels{"bucket": "custom-bucket"},
	})
	prelabeled.Set(7)
	_ = r1.Register(prelabeled)

	r2 := prometheus.NewRegistry()
	cnt2 := prometheus.NewCounter(prometheus.CounterOpts{Name: "shared_events_total", Help: "events"})
	cnt2.Add(5)
	_ = r2.Register(cnt2)

	if got := NewLabeledGatherer(r1, nil); got != r1 {
		t.Fatal("expected passthrough when labels map is empty")
	}

	g1 := NewLabeledGatherer(r1, prometheus.Labels{"bucket": "orders", "group": "g1"})
	g2 := NewLabeledGatherer(r2, prometheus.Labels{"bucket": "users", "group": "g2"})

	fams, err := prometheus.Gatherers{g1, g2}.Gather()
	if err != nil {
		t.Fatalf("Gatherers.Gather failed: %v", err)
	}

	vals := map[string]float64{}
	for _, f := range fams {
		for _, m := range f.GetMetric() {
			key := f.GetName()
			for _, lp := range m.GetLabel() {
				key += ":" + lp.GetName() + "=" + lp.GetValue()
			}
			if m.GetCounter() != nil {
				vals[key] = m.GetCounter().GetValue()
			} else if m.GetGauge() != nil {
				vals[key] = m.GetGauge().GetValue()
			}
		}
	}

	if vals["shared_events_total:bucket=orders:group=g1"] != 3 {
		t.Fatalf("missing g1 metric: %v", vals)
	}
	if vals["shared_events_total:bucket=users:group=g2"] != 5 {
		t.Fatalf("missing g2 metric: %v", vals)
	}
	if vals["prelabeled_gauge:bucket=custom-bucket:group=g1"] != 7 {
		t.Fatalf("expected existing bucket label preserved and group added: %v", vals)
	}
}

func TestMetricCollector_PrefetchMetrics(t *testing.T) {
	mc, _ := newRichMetricCollectorFixture()
	types, vals := gatherMetricMap(t, mc)

	checks := map[string]float64{
		"cbgo_prefetch_queue_events_current": 11,
		"cbgo_prefetch_queue_bytes_current":  4096,
		"cbgo_prefetch_queue_bytes_max":      16384,
	}
	for name, want := range checks {
		if types[name] != dto.MetricType_GAUGE {
			t.Errorf("%s type = %v, want GAUGE", name, types[name])
		}
		if vals[name] != want {
			t.Errorf("%s = %v, want %v", name, vals[name], want)
		}
	}
}

func TestMetricCollector_LatencyHistogramsAndProcessedBytes(t *testing.T) {
	procHist := &stream.HistogramSnapshot{
		Count: 3,
		Sum:   0.015,
		Buckets: map[float64]uint64{
			0.001: 1,
			0.01:  3,
			1.0:   3,
		},
	}
	dcpHist := &stream.HistogramSnapshot{
		Count: 2,
		Sum:   0.12,
		Buckets: map[float64]uint64{
			0.05: 1,
			0.1:  2,
			1.0:  2,
		},
	}

	mc := NewMetricCollector(
		&fakeMetricClient{},
		&fakeMetricStream{
			metric: &stream.Metric{
				ProcessLatency:           5,
				DcpLatency:               60,
				ProcessLatencyHistogram:  procHist,
				DcpLatencyHistogram:      dcpHist,
				ProcessedMutationBytes:   1024,
				ProcessedDeletionBytes:   128,
				ProcessedExpirationBytes: 64,
			},
			checkpointMetric: &stream.CheckpointMetric{},
		},
		&fakeVBucketDiscovery{metric: &stream.VBucketDiscoveryMetric{
			Type:               "static",
			AssignmentStrategy: "consistent",
		}},
	)

	reg := prometheus.NewRegistry()
	if err := reg.Register(mc); err != nil {
		t.Fatalf("register metric collector failed: %v", err)
	}
	fams, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather failed: %v", err)
	}

	byName := make(map[string]*dto.MetricFamily, len(fams))
	for _, f := range fams {
		byName[f.GetName()] = f
	}

	for _, tc := range []struct {
		name      string
		wantCount uint64
		wantSum   float64
	}{
		{"cbgo_process_latency_seconds", 3, 0.015},
		{"cbgo_dcp_latency_seconds", 2, 0.12},
	} {
		fam := byName[tc.name]
		if fam == nil || fam.GetType() != dto.MetricType_HISTOGRAM || len(fam.GetMetric()) != 1 {
			t.Fatalf("missing or wrong type for %s: %+v", tc.name, fam)
		}
		h := fam.GetMetric()[0].GetHistogram()
		if h.GetSampleCount() != tc.wantCount || h.GetSampleSum() != tc.wantSum {
			t.Fatalf("%s histogram mismatch: count=%d sum=%f", tc.name, h.GetSampleCount(), h.GetSampleSum())
		}
	}

	bytesFam := byName["cbgo_processed_bytes_total"]
	if bytesFam == nil || bytesFam.GetType() != dto.MetricType_COUNTER {
		t.Fatalf("missing or wrong type for cbgo_processed_bytes_total: %+v", bytesFam)
	}
	gotBytes := map[string]float64{}
	for _, m := range bytesFam.GetMetric() {
		for _, lp := range m.GetLabel() {
			if lp.GetName() == "type" {
				gotBytes[lp.GetValue()] = m.GetCounter().GetValue()
			}
		}
	}
	if gotBytes["mutation"] != 1024 || gotBytes["deletion"] != 128 || gotBytes["expiration"] != 64 {
		t.Fatalf("unexpected processed bytes metrics: %+v", gotBytes)
	}

	stratFam := byName["cbgo_vbucket_assignment_strategy_current"]
	if stratFam == nil || stratFam.GetType() != dto.MetricType_GAUGE || len(stratFam.GetMetric()) != 1 {
		t.Fatalf("missing or wrong type for cbgo_vbucket_assignment_strategy_current: %+v", stratFam)
	}
	var gotStrategy string
	for _, lp := range stratFam.GetMetric()[0].GetLabel() {
		if lp.GetName() == "strategy" {
			gotStrategy = lp.GetValue()
		}
	}
	if gotStrategy != "consistent" || stratFam.GetMetric()[0].GetGauge().GetValue() != 1 {
		t.Fatalf("unexpected assignment strategy metric: strategy=%q val=%v", gotStrategy, stratFam.GetMetric()[0].GetGauge().GetValue())
	}
}

type unhashableValueCollector struct {
	tags []string
	desc *prometheus.Desc
}

func (c unhashableValueCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.desc
}

func (c unhashableValueCollector) Collect(ch chan<- prometheus.Metric) {
	ch <- prometheus.MustNewConstMetric(c.desc, prometheus.GaugeValue, float64(len(c.tags)))
}

func TestRegisterer_UnhashableAndNilCollectors(t *testing.T) {
	reg := prometheus.NewRegistry()
	wrapped := WrapWithRegisterer(reg)

	if err := wrapped.Register(nil); err == nil {
		t.Fatal("expected error registering nil collector")
	}
	if wrapped.Unregister(nil) {
		t.Fatal("expected false unregistering nil collector")
	}

	funcDesc := prometheus.NewDesc("test_func_collector_metric", "h", nil, nil)
	fnCollector := prometheus.CollectorFunc(func(ch chan<- prometheus.Metric) {
		ch <- prometheus.MustNewConstMetric(funcDesc, prometheus.GaugeValue, 7)
	})
	if err := wrapped.Register(fnCollector); err != nil {
		t.Fatalf("register CollectorFunc failed: %v", err)
	}

	sliceCollector := unhashableValueCollector{
		tags: []string{"a", "b"},
		desc: prometheus.NewDesc("test_slice_collector_metric", "h", nil, nil),
	}
	if err := wrapped.Register(sliceCollector); err != nil {
		t.Fatalf("register unhashable value collector failed: %v", err)
	}

	if !wrapped.Unregister(fnCollector) {
		t.Fatal("expected Unregister(CollectorFunc) to succeed")
	}
	if !wrapped.UnregisterAll() {
		t.Fatal("expected UnregisterAll to succeed")
	}
}

type interfaceWrappingValueCollector struct {
	prometheus.Collector
	tag string
}

func TestRegisterer_WrapperInterfaceAndFactoryClosures(t *testing.T) {
	reg := prometheus.NewRegistry()
	wrapped := WrapWithRegisterer(reg)

	// 1. Value-type struct containing an interface field holding an uncomparable collector
	// has reflect.Type.Comparable() == true, so Unregister must not panic.
	wrapper1 := interfaceWrappingValueCollector{
		Collector: unhashableValueCollector{
			tags: []string{"x"},
			desc: prometheus.NewDesc("test_iface_wrap_1", "h", nil, nil),
		},
		tag: "one",
	}
	wrapper2 := interfaceWrappingValueCollector{
		Collector: unhashableValueCollector{
			tags: []string{"y"},
			desc: prometheus.NewDesc("test_iface_wrap_2", "h", nil, nil),
		},
		tag: "two",
	}
	if err := wrapped.Register(wrapper1); err != nil {
		t.Fatalf("register wrapper1 failed: %v", err)
	}
	if err := wrapped.Register(wrapper2); err != nil {
		t.Fatalf("register wrapper2 failed: %v", err)
	}
	if !wrapped.Unregister(wrapper2) {
		t.Fatal("expected Unregister(wrapper2) to succeed without panic")
	}

	// 2. Two CollectorFunc closures from the same factory share the same function PC;
	// unregistering fn2 must untrack fn2 (not fn1), so UnregisterAll cleans up fn1 cleanly.
	makeFuncCollector := func(name string) prometheus.Collector {
		desc := prometheus.NewDesc(name, "h", nil, nil)
		return prometheus.CollectorFunc(func(ch chan<- prometheus.Metric) {
			ch <- prometheus.MustNewConstMetric(desc, prometheus.GaugeValue, 1)
		})
	}
	fn1 := makeFuncCollector("test_factory_fn_1")
	fn2 := makeFuncCollector("test_factory_fn_2")
	if err := wrapped.Register(fn1); err != nil {
		t.Fatalf("register fn1 failed: %v", err)
	}
	if err := wrapped.Register(fn2); err != nil {
		t.Fatalf("register fn2 failed: %v", err)
	}
	if !wrapped.Unregister(fn2) {
		t.Fatal("expected Unregister(fn2) to succeed")
	}
	if !wrapped.UnregisterAll() {
		t.Fatal("expected UnregisterAll to unregister remaining wrapper1 and fn1 without leak")
	}
	fams, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather failed: %v", err)
	}
	if len(fams) != 0 {
		t.Fatalf("expected empty registry after UnregisterAll, got %d families", len(fams))
	}
}

type blockingSeqNoClient struct {
	fakeMetricClient
	calledWithCtx bool
}

func (b *blockingSeqNoClient) GetVBucketSeqNosWithContext(ctx context.Context, _ bool) (*wrapper.ConcurrentSwissMap[uint16, uint64], error) {
	b.calledWithCtx = true
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestMetricCollector_FetchSeqNosRespectsContextTimeout(t *testing.T) {
	offsets := wrapper.CreateConcurrentSwissMap[uint16, *models.Offset](16)
	offsets.Store(0, &models.Offset{SeqNo: 42})

	client := &blockingSeqNoClient{}
	fs := &fakeMetricStream{offsets: offsets, metric: &stream.Metric{}}
	mc := NewMetricCollector(client, fs, nil)
	mc.seqNoTimeout = 50 * time.Millisecond

	reg := prometheus.NewRegistry()
	if err := reg.Register(mc); err != nil {
		t.Fatalf("register failed: %v", err)
	}

	start := time.Now()
	fams, err := reg.Gather()
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("gather failed: %v", err)
	}
	if !client.calledWithCtx {
		t.Fatal("expected GetVBucketSeqNosWithContext to be invoked")
	}
	if elapsed > time.Second {
		t.Fatalf("expected bounded scrape timeout, took %v", elapsed)
	}
	foundSeqNo := false
	for _, f := range fams {
		if f.GetName() == "cbgo_seq_no_current" {
			foundSeqNo = true
		}
	}
	if !foundSeqNo {
		t.Fatal("expected non-lag offset metrics even when seqNo fetch times out")
	}
}

type silentUnhashableCollector struct {
	tags []string
}

func (silentUnhashableCollector) Describe(chan<- *prometheus.Desc) {}
func (silentUnhashableCollector) Collect(chan<- prometheus.Metric) {}

type errGatherer struct{}

func (errGatherer) Gather() ([]*dto.MetricFamily, error) {
	return nil, errors.New("gather boom")
}

func TestMetric_EdgeAndErrorBranches(t *testing.T) {
	ch := make(chan prometheus.Metric, 8)
	descWithLabel := prometheus.NewDesc("test_bad_labels", "h", []string{"lbl"}, nil)
	// Mismatched label count logs and returns without emitting.
	emitConstMetric(ch, descWithLabel, prometheus.GaugeValue, 1)
	emitConstHistogram(ch, descWithLabel, nil)
	emitConstHistogram(ch, descWithLabel, &stream.HistogramSnapshot{Count: 1, Sum: 0.1, Buckets: map[float64]uint64{1: 1}}, "a", "b")
	if len(ch) != 0 {
		t.Fatalf("expected 0 emitted metrics on invalid labels/nil histogram, got %d", len(ch))
	}

	// Nil stream, nil client, nil vbd, and nil queue element are handled safely.
	nilMC := NewMetricCollector(nil, nil, nil)
	nilMC.Collect(ch)
	if nilMC.effectiveSeqNoTimeout() != defaultMetricSeqNoTimeout {
		t.Fatalf("expected default seqNo timeout %v, got %v", defaultMetricSeqNoTimeout, nilMC.effectiveSeqNoTimeout())
	}

	withNilQueue := NewMetricCollector(
		&fakeMetricClient{queues: []*models.AgentQueue{nil}},
		&fakeMetricStream{},
		nil,
	)
	withNilQueue.Collect(ch)

	// sameCollector nil, empty-desc CollectorFunc pointer, and DeepEqual fallback branches.
	if !sameCollector(nil, nil) || sameCollector(nil, silentUnhashableCollector{}) {
		t.Fatal("unexpected nil sameCollector result")
	}
	noopFn1 := prometheus.CollectorFunc(func(chan<- prometheus.Metric) {})
	noopFn2 := prometheus.CollectorFunc(func(chan<- prometheus.Metric) {})
	if !sameCollector(noopFn1, noopFn1) || sameCollector(noopFn1, noopFn2) {
		t.Fatal("unexpected CollectorFunc pointer comparison in sameCollector")
	}
	s1 := silentUnhashableCollector{tags: []string{"a"}}
	s2 := silentUnhashableCollector{tags: []string{"a"}}
	s3 := silentUnhashableCollector{tags: []string{"b"}}
	if !sameCollector(s1, s2) || sameCollector(s1, s3) {
		t.Fatal("unexpected DeepEqual comparison in sameCollector")
	}

	// labeledGatherer propagates inner Gather errors.
	lg := NewLabeledGatherer(errGatherer{}, prometheus.Labels{"bucket": "b"})
	if _, err := lg.Gather(); err == nil {
		t.Fatal("expected labeledGatherer to propagate error")
	}
}

type staticSharedGatherer struct {
	mfs []*dto.MetricFamily
}

func (s *staticSharedGatherer) Gather() ([]*dto.MetricFamily, error) {
	return s.mfs, nil
}

func TestLabeledGatherer_DoesNotMutateSharedProtobufsAndHandlesNils(t *testing.T) {
	famName := "shared_metric"
	val := 42.0
	origMetric := &dto.Metric{Gauge: &dto.Gauge{Value: &val}}
	origFam := &dto.MetricFamily{
		Name:   &famName,
		Metric: []*dto.Metric{nil, origMetric},
	}
	inner := &staticSharedGatherer{mfs: []*dto.MetricFamily{nil, origFam}}
	lg := NewLabeledGatherer(inner, prometheus.Labels{"bucket": "orders"})

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				got, err := lg.Gather()
				if err != nil {
					t.Errorf("unexpected error: %v", err)
					return
				}
				if len(got) != 1 || len(got[0].Metric) != 1 || len(got[0].Metric[0].Label) != 1 {
					t.Errorf("unexpected gathered shape: %+v", got)
					return
				}
			}
		}()
	}
	wg.Wait()

	if len(origMetric.Label) != 0 {
		t.Fatalf("expected underlying cached metric to remain unmodified, got labels %+v", origMetric.Label)
	}
}

func TestMetricCollector_EmitsOldestUnackedAgeSeconds(t *testing.T) {
	reg := prometheus.NewRegistry()
	st := &fakeMetricStream{
		metric: &stream.Metric{
			UnackedEvents:           4,
			OldestUnackedAgeSeconds: 12.5,
		},
	}
	reg.MustRegister(NewMetricCollector(nil, st, nil))
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather failed: %v", err)
	}
	found := false
	for _, mf := range mfs {
		if mf.GetName() == "cbgo_oldest_unacked_age_seconds" {
			found = true
			if got := mf.GetMetric()[0].GetGauge().GetValue(); got != 12.5 {
				t.Fatalf("cbgo_oldest_unacked_age_seconds = %v, want 12.5", got)
			}
		}
	}
	if !found {
		t.Fatal("expected cbgo_oldest_unacked_age_seconds metric to be emitted")
	}
}
