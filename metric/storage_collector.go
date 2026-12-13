package metric

import (
	"slices"

	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/storage"
	"github.com/prometheus/client_golang/prometheus"
)

type storageCollector struct {
	provider             storage.MetricProvider
	operationsTotal      *prometheus.Desc
	operationDurationSec *prometheus.Desc
	activeWatchers       *prometheus.Desc
}

// NewStorageCollector creates a Prometheus collector exposing internal connector storage metrics.
func NewStorageCollector(provider storage.MetricProvider) prometheus.Collector {
	return NewStorageCollectorWithLabels(provider, nil)
}

// NewStorageCollectorWithLabels creates a storage Prometheus collector with optional constant labels.
func NewStorageCollectorWithLabels(provider storage.MetricProvider, constLabels prometheus.Labels) prometheus.Collector {
	return &storageCollector{
		provider: provider,
		operationsTotal: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "storage", "operations_total"),
			"Total internal connector storage operations by op and status",
			[]string{"op", "status"},
			constLabels,
		),
		operationDurationSec: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "storage", "operation_duration_seconds_total"),
			"Cumulative duration of internal connector storage operations in seconds by op",
			[]string{"op"},
			constLabels,
		),
		activeWatchers: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "storage", "active_watchers"),
			"Current number of active internal connector storage key watchers",
			nil,
			constLabels,
		),
	}
}

func (c *storageCollector) Describe(ch chan<- *prometheus.Desc) {
	if c == nil {
		return
	}
	ch <- c.operationsTotal
	ch <- c.operationDurationSec
	ch <- c.activeWatchers
}

func (c *storageCollector) Collect(ch chan<- prometheus.Metric) {
	if c == nil || c.provider == nil {
		return
	}
	snap := c.provider.SnapshotMetrics()
	emitConstMetric(ch, c.activeWatchers, prometheus.GaugeValue, float64(snap.ActiveWatchers))

	ops := make([]string, 0, len(snap.Ops))
	for op := range snap.Ops {
		ops = append(ops, op)
	}
	slices.Sort(ops)
	for _, op := range ops {
		stats := snap.Ops[op]
		emitConstMetric(ch, c.operationsTotal, prometheus.CounterValue, float64(stats.SuccessTotal), op, "success")
		emitConstMetric(ch, c.operationsTotal, prometheus.CounterValue, float64(stats.ErrorTotal), op, "error")
		emitConstMetric(ch, c.operationDurationSec, prometheus.CounterValue, stats.DurationSeconds, op)
	}
}
