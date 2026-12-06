package metric

import (
	"cmp"
	"slices"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/proto"
)

type labelEntry struct {
	name  string
	value string
}

type labeledGatherer struct {
	gatherer prometheus.Gatherer
	labels   []labelEntry
}

// NewLabeledGatherer wraps a prometheus.Gatherer so every gathered metric
// includes the supplied constant labels unless a label with the same name is
// already present on that metric.
func NewLabeledGatherer(gatherer prometheus.Gatherer, labels prometheus.Labels) prometheus.Gatherer {
	if gatherer == nil || len(labels) == 0 {
		return gatherer
	}

	entries := make([]labelEntry, 0, len(labels))
	for k, v := range labels {
		entries = append(entries, labelEntry{name: k, value: v})
	}
	slices.SortFunc(entries, func(a, b labelEntry) int {
		return cmp.Compare(a.name, b.name)
	})

	return &labeledGatherer{
		gatherer: gatherer,
		labels:   entries,
	}
}

func (g *labeledGatherer) Gather() ([]*dto.MetricFamily, error) {
	mfs, err := g.gatherer.Gather()
	if len(g.labels) == 0 || len(mfs) == 0 {
		return mfs, err
	}

	out := make([]*dto.MetricFamily, 0, len(mfs))
	for _, mf := range mfs {
		if mf == nil {
			continue
		}
		mfCopy := &dto.MetricFamily{
			Name: mf.Name,
			Help: mf.Help,
			Type: mf.Type,
			Unit: mf.Unit,
		}
		if len(mf.Metric) > 0 {
			metrics := make([]*dto.Metric, 0, len(mf.Metric))
			for _, m := range mf.Metric {
				if m == nil {
					continue
				}
				mCopy := proto.CloneOf(m)
				mCopy.Label = mergeMetricLabels(mCopy.Label, g.labels)
				metrics = append(metrics, mCopy)
			}
			mfCopy.Metric = metrics
		}
		out = append(out, mfCopy)
	}

	return out, err
}

func mergeMetricLabels(existing []*dto.LabelPair, extra []labelEntry) []*dto.LabelPair {
	merged := make([]*dto.LabelPair, 0, len(existing)+len(extra))
	merged = append(merged, existing...)

	for _, entry := range extra {
		if hasLabel(existing, entry.name) {
			continue
		}
		name := entry.name
		val := entry.value
		merged = append(merged, &dto.LabelPair{
			Name:  &name,
			Value: &val,
		})
	}

	slices.SortFunc(merged, func(a, b *dto.LabelPair) int {
		return cmp.Compare(a.GetName(), b.GetName())
	})

	return merged
}

func hasLabel(pairs []*dto.LabelPair, name string) bool {
	for _, lp := range pairs {
		if lp.GetName() == name {
			return true
		}
	}
	return false
}
