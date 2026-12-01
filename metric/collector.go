package metric

import (
	"strconv"

	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/stream"
	"github.com/Trendyol/go-dcp/wrapper"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/singleflight"
)

type metricCollector struct {
	stream           stream.Stream
	client           couchbase.Client
	vBucketDiscovery stream.VBucketDiscovery
	seqNoFlight      singleflight.Group

	mutation   *prometheus.Desc
	deletion   *prometheus.Desc
	expiration *prometheus.Desc

	agentQueueCurrent *prometheus.Desc
	agentQueueMax     *prometheus.Desc

	currentSeqNo *prometheus.Desc
	startSeqNo   *prometheus.Desc
	endSeqNo     *prometheus.Desc
	persistSeqNo *prometheus.Desc

	processLatency *prometheus.Desc
	dcpLatency     *prometheus.Desc
	rebalance      *prometheus.Desc

	lag      *prometheus.Desc
	totalLag *prometheus.Desc

	activeStream      *prometheus.Desc
	totalMembers      *prometheus.Desc
	memberNumber      *prometheus.Desc
	membershipType    *prometheus.Desc
	vBucketCount      *prometheus.Desc
	vBucketRangeStart *prometheus.Desc
	vBucketRangeEnd   *prometheus.Desc

	offsetWrite        *prometheus.Desc
	offsetWriteLatency *prometheus.Desc

	collectionEvent       *prometheus.Desc
	collectionManifestUID *prometheus.Desc
	activeCollectionCount *prometheus.Desc
}

type collectionMetricProvider interface {
	GetCollectionMetric() *couchbase.CollectionRegistryMetric
}

func (s *metricCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- s.mutation
	ch <- s.deletion
	ch <- s.expiration
	ch <- s.agentQueueCurrent
	ch <- s.agentQueueMax
	ch <- s.currentSeqNo
	ch <- s.startSeqNo
	ch <- s.endSeqNo
	ch <- s.persistSeqNo
	ch <- s.processLatency
	ch <- s.dcpLatency
	ch <- s.rebalance
	ch <- s.lag
	ch <- s.totalLag
	ch <- s.activeStream
	ch <- s.totalMembers
	ch <- s.memberNumber
	ch <- s.membershipType
	ch <- s.vBucketCount
	ch <- s.vBucketRangeStart
	ch <- s.vBucketRangeEnd
	ch <- s.offsetWrite
	ch <- s.offsetWriteLatency
	ch <- s.collectionEvent
	ch <- s.collectionManifestUID
	ch <- s.activeCollectionCount
}

func emitConstMetric(ch chan<- prometheus.Metric, desc *prometheus.Desc, valueType prometheus.ValueType, val float64, labels ...string) {
	m, err := prometheus.NewConstMetric(desc, valueType, val, labels...)
	if err != nil {
		logger.Log.Warn("failed to create prometheus metric", "error", err)
		return
	}
	ch <- m
}

func (s *metricCollector) collectObservers(ch chan<- prometheus.Metric) bool {
	if s.stream == nil {
		return false
	}
	observers := s.stream.GetObservers()
	if observers == nil {
		return false
	}

	observers.Range(func(vbID uint16, observer couchbase.Observer) bool {
		if observer == nil {
			return true
		}
		vbLabel := strconv.Itoa(int(vbID))
		emitConstMetric(ch, s.persistSeqNo, prometheus.GaugeValue, float64(observer.GetPersistSeqNo()), vbLabel)

		if metrics := observer.GetMetrics(); metrics != nil {
			emitConstMetric(ch, s.mutation, prometheus.CounterValue, metrics.TotalMutations, vbLabel)
			emitConstMetric(ch, s.deletion, prometheus.CounterValue, metrics.TotalDeletions, vbLabel)
			emitConstMetric(ch, s.expiration, prometheus.CounterValue, metrics.TotalExpirations, vbLabel)
		}

		return true
	})
	return true
}

func (s *metricCollector) fetchSeqNos() (*wrapper.ConcurrentSwissMap[uint16, uint64], error) {
	v, err, _ := s.seqNoFlight.Do("seqnos", func() (interface{}, error) {
		return s.client.GetVBucketSeqNos(true)
	})
	if err != nil {
		return nil, err
	}
	if m, ok := v.(*wrapper.ConcurrentSwissMap[uint16, uint64]); ok {
		return m, nil
	}
	return nil, nil
}

func (s *metricCollector) collectOffsets(ch chan<- prometheus.Metric) {
	seqNoMap, err := s.fetchSeqNos()
	if err != nil {
		logger.Log.Warn("failed to fetch vbucket seqNos for lag metrics", "error", err)
	}

	offsets, _, _ := s.stream.GetOffsets()
	if offsets == nil {
		return
	}

	var totalLag float64
	hasLagData := err == nil && seqNoMap != nil

	offsets.Range(func(vbID uint16, offset *models.Offset) bool {
		if offset == nil {
			return true
		}
		vbLabel := strconv.Itoa(int(vbID))
		emitConstMetric(ch, s.currentSeqNo, prometheus.GaugeValue, float64(offset.SeqNo), vbLabel)

		var startSeq, endSeq uint64
		if offset.SnapshotMarker != nil {
			startSeq = offset.StartSeqNo
			endSeq = offset.EndSeqNo
		}
		emitConstMetric(ch, s.startSeqNo, prometheus.GaugeValue, float64(startSeq), vbLabel)
		emitConstMetric(ch, s.endSeqNo, prometheus.GaugeValue, float64(endSeq), vbLabel)

		if hasLagData {
			var lag float64
			seqNo, _ := seqNoMap.Load(vbID)
			if seqNo > offset.SeqNo {
				lag = float64(seqNo - offset.SeqNo)
			}
			totalLag += lag
			emitConstMetric(ch, s.lag, prometheus.GaugeValue, lag, vbLabel)
		}

		return true
	})

	if hasLagData {
		emitConstMetric(ch, s.totalLag, prometheus.GaugeValue, totalLag)
	}
}

func (s *metricCollector) Collect(ch chan<- prometheus.Metric) {
	hasObservers := s.collectObservers(ch)

	if hasObservers {
		for _, queue := range s.client.GetAgentQueues() {
			if queue == nil {
				continue
			}
			isDcpLabel := strconv.FormatBool(queue.IsDcp)
			emitConstMetric(ch, s.agentQueueCurrent, prometheus.GaugeValue, float64(queue.Current), queue.Address, isDcpLabel)
			emitConstMetric(ch, s.agentQueueMax, prometheus.GaugeValue, float64(queue.Max), queue.Address, isDcpLabel)
		}

		s.collectOffsets(ch)
	}

	if s.stream != nil {
		streamMetric, activeStream := s.stream.GetMetric()
		emitConstMetric(ch, s.activeStream, prometheus.GaugeValue, float64(activeStream))
		if streamMetric != nil {
			emitConstMetric(ch, s.processLatency, prometheus.GaugeValue, float64(streamMetric.ProcessLatency))
			emitConstMetric(ch, s.dcpLatency, prometheus.GaugeValue, float64(streamMetric.DcpLatency))
			emitConstMetric(ch, s.rebalance, prometheus.CounterValue, float64(streamMetric.Rebalance))
		}
	}

	if s.vBucketDiscovery != nil {
		if vbdMetric := s.vBucketDiscovery.GetMetric(); vbdMetric != nil {
			emitConstMetric(ch, s.totalMembers, prometheus.GaugeValue, float64(vbdMetric.TotalMembers))
			emitConstMetric(ch, s.memberNumber, prometheus.GaugeValue, float64(vbdMetric.MemberNumber))
			emitConstMetric(ch, s.membershipType, prometheus.GaugeValue, 0, vbdMetric.Type)
			emitConstMetric(ch, s.vBucketCount, prometheus.GaugeValue, float64(vbdMetric.VBucketCount))
			emitConstMetric(ch, s.vBucketRangeStart, prometheus.GaugeValue, float64(vbdMetric.VBucketRangeStart))
			emitConstMetric(ch, s.vBucketRangeEnd, prometheus.GaugeValue, float64(vbdMetric.VBucketRangeEnd))
		}
	}

	if s.stream != nil {
		if checkpointMetric := s.stream.GetCheckpointMetric(); checkpointMetric != nil {
			emitConstMetric(ch, s.offsetWrite, prometheus.GaugeValue, float64(checkpointMetric.OffsetWrite))
			emitConstMetric(ch, s.offsetWriteLatency, prometheus.GaugeValue, float64(checkpointMetric.OffsetWriteLatency))
		}
		if provider, ok := s.stream.(collectionMetricProvider); ok {
			if colMetric := provider.GetCollectionMetric(); colMetric != nil {
				emitConstMetric(ch, s.collectionManifestUID, prometheus.GaugeValue, float64(colMetric.ManifestUID))
				emitConstMetric(ch, s.activeCollectionCount, prometheus.GaugeValue, float64(colMetric.ActiveCollections))
				emitConstMetric(ch, s.collectionEvent, prometheus.CounterValue, float64(colMetric.CollectionCreated), "collection_created")
				emitConstMetric(ch, s.collectionEvent, prometheus.CounterValue, float64(colMetric.CollectionDeleted), "collection_deleted")
				emitConstMetric(ch, s.collectionEvent, prometheus.CounterValue, float64(colMetric.CollectionFlushed), "collection_flushed")
				emitConstMetric(ch, s.collectionEvent, prometheus.CounterValue, float64(colMetric.CollectionModified), "collection_modified")
				emitConstMetric(ch, s.collectionEvent, prometheus.CounterValue, float64(colMetric.ScopeCreated), "scope_created")
				emitConstMetric(ch, s.collectionEvent, prometheus.CounterValue, float64(colMetric.ScopeDeleted), "scope_deleted")
			}
		}
	}
}

//nolint:funlen
func NewMetricCollector(client couchbase.Client, stream stream.Stream, vBucketDiscovery stream.VBucketDiscovery) *metricCollector {
	return &metricCollector{
		stream:           stream,
		client:           client,
		vBucketDiscovery: vBucketDiscovery,

		mutation: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "mutation", "total"),
			"Mutation count",
			[]string{"vbId"},
			nil,
		),
		deletion: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "deletion", "total"),
			"Deletion count",
			[]string{"vbId"},
			nil,
		),
		expiration: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "expiration", "total"),
			"Expiration count",
			[]string{"vbId"},
			nil,
		),
		agentQueueCurrent: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "agent_queue", "current"),
			"Client queue current",
			[]string{"address", "is_dcp"},
			nil,
		),
		agentQueueMax: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "agent_queue", "max"),
			"Client queue max",
			[]string{"address", "is_dcp"},
			nil,
		),
		currentSeqNo: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "seq_no", "current"),
			"Current seq no",
			[]string{"vbId"},
			nil,
		),
		startSeqNo: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "start_seq_no", "current"),
			"Start seq no",
			[]string{"vbId"},
			nil,
		),
		endSeqNo: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "end_seq_no", "current"),
			"End seq no",
			[]string{"vbId"},
			nil,
		),
		persistSeqNo: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "persist_seq_no", "current"),
			"Persist seq no",
			[]string{"vbId"},
			nil,
		),
		lag: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "lag", "current"),
			"Lag",
			[]string{"vbId"},
			nil,
		),
		totalLag: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "total_lag", "current"),
			"Total Lag",
			[]string{},
			nil,
		),
		processLatency: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "process_latency_ms", "current"),
			"Latest process latency ms",
			[]string{},
			nil,
		),
		dcpLatency: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "dcp_latency_ms", "current"),
			"Latest consumed dcp message latency ms",
			[]string{},
			nil,
		),
		rebalance: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "rebalance", "current"),
			"Rebalance count",
			[]string{},
			nil,
		),
		activeStream: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "active_stream", "current"),
			"Active stream",
			[]string{},
			nil,
		),
		totalMembers: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "total_members", "current"),
			"Total members",
			[]string{},
			nil,
		),
		memberNumber: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "member_number", "current"),
			"Member number",
			[]string{},
			nil,
		),
		membershipType: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "membership_type", "current"),
			"Membership type",
			[]string{"type"},
			nil,
		),
		vBucketCount: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "vbucket_count", "current"),
			"VBucket count",
			[]string{},
			nil,
		),
		vBucketRangeStart: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "vbucket_range_start", "current"),
			"VBucket range start",
			[]string{},
			nil,
		),
		vBucketRangeEnd: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "vbucket_range_end", "current"),
			"VBucket range end",
			[]string{},
			nil,
		),
		offsetWrite: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "offset_write", "current"),
			"Latest checkpoint offset write count",
			[]string{},
			nil,
		),
		offsetWriteLatency: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "offset_write_latency_ms", "current"),
			"Latest checkpoint offset write latency ms",
			[]string{},
			nil,
		),
		collectionEvent: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "collection_event", "total"),
			"Cluster-deduplicated Couchbase scope and collection lifecycle events",
			[]string{"type"},
			nil,
		),
		collectionManifestUID: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "collection_manifest_uid", "current"),
			"Latest observed Couchbase collection manifest UID",
			[]string{},
			nil,
		),
		activeCollectionCount: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "active_collection_count", "current"),
			"Number of active subscribed collections",
			[]string{},
			nil,
		),
	}
}
