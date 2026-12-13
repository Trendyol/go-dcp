package metric

import (
	"testing"

	"github.com/Trendyol/go-dcp/storage"
	"github.com/prometheus/client_golang/prometheus"
)

type staticStorageMetrics struct {
	snap storage.MetricsSnapshot
}

func (s staticStorageMetrics) SnapshotMetrics() storage.MetricsSnapshot { return s.snap }

func TestStorageCollector(t *testing.T) {
	// Nil collector and nil provider must not panic.
	var nilCol *storageCollector
	ch := make(chan *prometheus.Desc, 4)
	nilCol.Describe(ch)
	mCh := make(chan prometheus.Metric, 4)
	nilCol.Collect(mCh)

	// Nil provider collector registers and gathers 0 series without error.
	nilReg := prometheus.NewRegistry()
	if err := nilReg.Register(NewStorageCollector(nil)); err != nil {
		t.Fatalf("Register(NewStorageCollector(nil)) failed: %v", err)
	}
	if mfs, err := nilReg.Gather(); err != nil || len(mfs) != 0 {
		t.Fatalf("expected 0 metrics from nil provider collector, got len=%d err=%v", len(mfs), err)
	}

	reg := prometheus.NewRegistry()
	col := NewStorageCollectorWithLabels(staticStorageMetrics{
		snap: storage.MetricsSnapshot{
			ActiveWatchers: 3,
			Ops: map[string]storage.OperationStats{
				"get":    {SuccessTotal: 10, ErrorTotal: 1, DurationSeconds: 0.25},
				"update": {SuccessTotal: 4, ErrorTotal: 0, DurationSeconds: 0.12},
			},
		},
	}, prometheus.Labels{"env": "test"})
	if err := reg.Register(col); err != nil {
		t.Fatalf("Register failed: %v", err)
	}

	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather failed: %v", err)
	}

	opsVals := make(map[string]float64)
	durVals := make(map[string]float64)
	var activeVal float64
	activeCount := 0
	for _, mf := range mfs {
		for _, m := range mf.GetMetric() {
			lbls := make(map[string]string, len(m.GetLabel()))
			for _, lp := range m.GetLabel() {
				lbls[lp.GetName()] = lp.GetValue()
			}
			if lbls["env"] != "test" {
				t.Errorf("metric %s missing const label env=test: %+v", mf.GetName(), lbls)
			}
			switch mf.GetName() {
			case "cbgo_storage_operations_total":
				opsVals[lbls["op"]+"/"+lbls["status"]] = m.GetCounter().GetValue()
			case "cbgo_storage_operation_duration_seconds_total":
				durVals[lbls["op"]] = m.GetCounter().GetValue()
			case "cbgo_storage_active_watchers":
				activeCount++
				activeVal = m.GetGauge().GetValue()
			}
		}
	}
	if opsVals["get/success"] != 10 || opsVals["get/error"] != 1 ||
		opsVals["update/success"] != 4 || opsVals["update/error"] != 0 || len(opsVals) != 4 {
		t.Errorf("unexpected operation counters: %+v", opsVals)
	}
	if durVals["get"] != 0.25 || durVals["update"] != 0.12 || len(durVals) != 2 {
		t.Errorf("unexpected duration counters: %+v", durVals)
	}
	if activeCount != 1 || activeVal != 3 {
		t.Errorf("expected active_watchers=3, got count=%d val=%v", activeCount, activeVal)
	}

	// Invalid UTF-8 op label must NOT panic Collect (uses emitConstMetric instead of MustNewConstMetric).
	badCol := NewStorageCollector(staticStorageMetrics{
		snap: storage.MetricsSnapshot{
			Ops: map[string]storage.OperationStats{
				"\xff": {SuccessTotal: 1},
			},
		},
	})
	badCh := make(chan prometheus.Metric, 8)
	badCol.Collect(badCh)
}
