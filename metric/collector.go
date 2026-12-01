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
	streamRollback    *prometheus.Desc

	currentSeqNo *prometheus.Desc
	startSeqNo   *prometheus.Desc
	endSeqNo     *prometheus.Desc
	persistSeqNo *prometheus.Desc

	processLatency    *prometheus.Desc
	dcpLatency        *prometheus.Desc
	rebalance         *prometheus.Desc
	rebalancing       *prometheus.Desc
	rebalanceDuration *prometheus.Desc
	unackedEvent      *prometheus.Desc
	streamEnd         *prometheus.Desc
	osoSnapshot       *prometheus.Desc

	lag      *prometheus.Desc
	totalLag *prometheus.Desc

	activeStream         *prometheus.Desc
	totalMembers         *prometheus.Desc
	memberNumber         *prometheus.Desc
	membershipType       *prometheus.Desc
	vBucketCount         *prometheus.Desc
	assignedVBucketCount *prometheus.Desc
	vBucketRangeStart    *prometheus.Desc
	vBucketRangeEnd      *prometheus.Desc

	membershipDeadPruned     *prometheus.Desc
	membershipSelfReregister *prometheus.Desc
	membershipError          *prometheus.Desc

	offsetWrite              *prometheus.Desc
	offsetWriteLatency       *prometheus.Desc
	checkpointSave           *prometheus.Desc
	checkpointCorruptedReset *prometheus.Desc

	collectionEvent       *prometheus.Desc
	collectionManifestUID *prometheus.Desc
	activeCollectionCount *prometheus.Desc
}

type collectionMetricProvider interface {
	GetCollectionMetric() *couchbase.CollectionRegistryMetric
}

type membershipMetricProvider interface {
	GetMembershipMetric() *couchbase.MembershipMetric
}

func (s *metricCollector) Describe(ch chan<- *prometheus.Desc) {
	descs := []*prometheus.Desc{
		s.mutation,
		s.deletion,
		s.expiration,
		s.agentQueueCurrent,
		s.agentQueueMax,
		s.streamRollback,
		s.currentSeqNo,
		s.startSeqNo,
		s.endSeqNo,
		s.persistSeqNo,
		s.processLatency,
		s.dcpLatency,
		s.rebalance,
		s.rebalancing,
		s.rebalanceDuration,
		s.unackedEvent,
		s.streamEnd,
		s.osoSnapshot,
		s.lag,
		s.totalLag,
		s.activeStream,
		s.totalMembers,
		s.memberNumber,
		s.membershipType,
		s.vBucketCount,
		s.assignedVBucketCount,
		s.vBucketRangeStart,
		s.vBucketRangeEnd,
		s.membershipDeadPruned,
		s.membershipSelfReregister,
		s.membershipError,
		s.offsetWrite,
		s.offsetWriteLatency,
		s.checkpointSave,
		s.checkpointCorruptedReset,
		s.collectionEvent,
		s.collectionManifestUID,
		s.activeCollectionCount,
	}
	for _, d := range descs {
		ch <- d
	}
}

func emitConstMetric(ch chan<- prometheus.Metric, desc *prometheus.Desc, valueType prometheus.ValueType, val float64, labels ...string) {
	m, err := prometheus.NewConstMetric(desc, valueType, val, labels...)
	if err != nil {
		logger.Log.Warn("failed to create prometheus metric", "error", err)
		return
	}
	ch <- m
}

func (s *metricCollector) collectObservers(ch chan<- prometheus.Metric) {
	if s.stream == nil {
		return
	}
	observers := s.stream.GetObservers()
	if observers == nil {
		return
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
}

func (s *metricCollector) collectClient(ch chan<- prometheus.Metric) {
	if s.client == nil {
		return
	}
	for _, queue := range s.client.GetAgentQueues() {
		if queue == nil {
			continue
		}
		isDcpLabel := strconv.FormatBool(queue.IsDcp)
		emitConstMetric(ch, s.agentQueueCurrent, prometheus.GaugeValue, float64(queue.Current), queue.Address, isDcpLabel)
		emitConstMetric(ch, s.agentQueueMax, prometheus.GaugeValue, float64(queue.Max), queue.Address, isDcpLabel)
	}
	if provider, ok := s.client.(couchbase.ClientMetricProvider); ok {
		if clientMetric := provider.GetMetric(); clientMetric != nil {
			emitConstMetric(ch, s.streamRollback, prometheus.CounterValue, float64(clientMetric.StreamRollbacks))
		}
	}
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
	if s.stream == nil {
		return
	}
	offsets, _, _ := s.stream.GetOffsets()
	if offsets == nil || offsets.Count() == 0 {
		return
	}

	var (
		seqNoMap *wrapper.ConcurrentSwissMap[uint16, uint64]
		err      error
	)
	if s.client != nil {
		seqNoMap, err = s.fetchSeqNos()
		if err != nil {
			logger.Log.Warn("failed to fetch vbucket seqNos for lag metrics", "error", err)
		}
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

func (s *metricCollector) collectStream(ch chan<- prometheus.Metric) {
	if s.stream == nil {
		return
	}
	streamMetric, activeStream := s.stream.GetMetric()
	emitConstMetric(ch, s.activeStream, prometheus.GaugeValue, float64(activeStream))
	if streamMetric == nil {
		return
	}

	emitConstMetric(ch, s.processLatency, prometheus.GaugeValue, float64(streamMetric.ProcessLatency))
	emitConstMetric(ch, s.dcpLatency, prometheus.GaugeValue, float64(streamMetric.DcpLatency))
	emitConstMetric(ch, s.rebalance, prometheus.CounterValue, float64(streamMetric.Rebalance))

	var rebalancing float64
	if streamMetric.Rebalancing {
		rebalancing = 1
	}
	emitConstMetric(ch, s.rebalancing, prometheus.GaugeValue, rebalancing)
	emitConstMetric(ch, s.rebalanceDuration, prometheus.GaugeValue, float64(streamMetric.RebalanceDurationMs))
	emitConstMetric(ch, s.unackedEvent, prometheus.GaugeValue, float64(streamMetric.UnackedEvents))
	emitConstMetric(ch, s.streamEnd, prometheus.CounterValue, float64(streamMetric.StreamEndOk), "ok")
	emitConstMetric(ch, s.streamEnd, prometheus.CounterValue, float64(streamMetric.StreamEndClosed), "closed")
	emitConstMetric(ch, s.streamEnd, prometheus.CounterValue, float64(streamMetric.StreamEndFilterEmpty), "filter_empty")
	emitConstMetric(ch, s.streamEnd, prometheus.CounterValue, float64(streamMetric.StreamEndError), "error")
	emitConstMetric(ch, s.osoSnapshot, prometheus.CounterValue, float64(streamMetric.OSOSnapshots))
}

func (s *metricCollector) collectDiscovery(ch chan<- prometheus.Metric) {
	if s.vBucketDiscovery == nil {
		return
	}
	if vbdMetric := s.vBucketDiscovery.GetMetric(); vbdMetric != nil {
		emitConstMetric(ch, s.totalMembers, prometheus.GaugeValue, float64(vbdMetric.TotalMembers))
		emitConstMetric(ch, s.memberNumber, prometheus.GaugeValue, float64(vbdMetric.MemberNumber))
		emitConstMetric(ch, s.membershipType, prometheus.GaugeValue, 1, vbdMetric.Type)
		emitConstMetric(ch, s.vBucketCount, prometheus.GaugeValue, float64(vbdMetric.VBucketCount))
		emitConstMetric(ch, s.assignedVBucketCount, prometheus.GaugeValue, float64(vbdMetric.AssignedVBucketCount))
		emitConstMetric(ch, s.vBucketRangeStart, prometheus.GaugeValue, float64(vbdMetric.VBucketRangeStart))
		emitConstMetric(ch, s.vBucketRangeEnd, prometheus.GaugeValue, float64(vbdMetric.VBucketRangeEnd))
	}
	if provider, ok := s.vBucketDiscovery.(membershipMetricProvider); ok {
		if m := provider.GetMembershipMetric(); m != nil {
			emitConstMetric(ch, s.membershipDeadPruned, prometheus.CounterValue, float64(m.DeadPruned))
			emitConstMetric(ch, s.membershipSelfReregister, prometheus.CounterValue, float64(m.SelfReregister))
			emitConstMetric(ch, s.membershipError, prometheus.CounterValue, float64(m.ErrorHeartbeat), "heartbeat")
			emitConstMetric(ch, s.membershipError, prometheus.CounterValue, float64(m.ErrorMonitor), "monitor")
			emitConstMetric(ch, s.membershipError, prometheus.CounterValue, float64(m.ErrorPrune), "prune")
			emitConstMetric(ch, s.membershipError, prometheus.CounterValue, float64(m.ErrorRegister), "register")
		}
	}
}

func (s *metricCollector) collectCheckpointAndCollections(ch chan<- prometheus.Metric) {
	if s.stream == nil {
		return
	}
	if checkpointMetric := s.stream.GetCheckpointMetric(); checkpointMetric != nil {
		emitConstMetric(ch, s.offsetWrite, prometheus.GaugeValue, float64(checkpointMetric.OffsetWrite))
		emitConstMetric(ch, s.offsetWriteLatency, prometheus.GaugeValue, float64(checkpointMetric.OffsetWriteLatency))
		emitConstMetric(ch, s.checkpointSave, prometheus.CounterValue, float64(checkpointMetric.SaveSuccess), "success")
		emitConstMetric(ch, s.checkpointSave, prometheus.CounterValue, float64(checkpointMetric.SaveError), "error")
		emitConstMetric(ch, s.checkpointCorruptedReset, prometheus.CounterValue, float64(checkpointMetric.CorruptedReset))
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

func (s *metricCollector) Collect(ch chan<- prometheus.Metric) {
	s.collectObservers(ch)
	s.collectClient(ch)
	s.collectOffsets(ch)
	s.collectStream(ch)
	s.collectDiscovery(ch)
	s.collectCheckpointAndCollections(ch)
}

func newMetricDesc(subsystem, name, help string, labels ...string) *prometheus.Desc {
	if labels == nil {
		labels = []string{}
	}
	return prometheus.NewDesc(prometheus.BuildFQName(helpers.Name, subsystem, name), help, labels, nil)
}

func NewMetricCollector(client couchbase.Client, stream stream.Stream, vBucketDiscovery stream.VBucketDiscovery) *metricCollector {
	return &metricCollector{
		stream:               stream,
		client:               client,
		vBucketDiscovery:     vBucketDiscovery,
		mutation:             newMetricDesc("mutation", "total", "Mutation count", "vbId"),
		deletion:             newMetricDesc("deletion", "total", "Deletion count", "vbId"),
		expiration:           newMetricDesc("expiration", "total", "Expiration count", "vbId"),
		agentQueueCurrent:    newMetricDesc("agent_queue", "current", "Client queue current", "address", "is_dcp"),
		agentQueueMax:        newMetricDesc("agent_queue", "max", "Client queue max", "address", "is_dcp"),
		streamRollback:       newMetricDesc("stream_rollback", "total", "Total DCP stream rollbacks encountered while opening streams"),
		currentSeqNo:         newMetricDesc("seq_no", "current", "Current seq no", "vbId"),
		startSeqNo:           newMetricDesc("start_seq_no", "current", "Start seq no", "vbId"),
		endSeqNo:             newMetricDesc("end_seq_no", "current", "End seq no", "vbId"),
		persistSeqNo:         newMetricDesc("persist_seq_no", "current", "Persist seq no", "vbId"),
		lag:                  newMetricDesc("lag", "current", "Lag", "vbId"),
		totalLag:             newMetricDesc("total_lag", "current", "Total Lag"),
		processLatency:       newMetricDesc("process_latency_ms", "current", "Latest process latency ms"),
		dcpLatency:           newMetricDesc("dcp_latency_ms", "current", "Latest consumed dcp message latency ms"),
		rebalance:            newMetricDesc("rebalance", "current", "Rebalance count"),
		rebalancing:          newMetricDesc("rebalancing", "current", "Whether a rebalance is currently in progress (1=yes, 0=no)"),
		rebalanceDuration:    newMetricDesc("rebalance_duration_ms", "current", "Duration of the last completed rebalance in ms"),
		unackedEvent:         newMetricDesc("unacked_event", "current", "Current number of delivered events awaiting consumer Ack"),
		streamEnd:            newMetricDesc("stream_end", "total", "Total organic DCP stream end events by reason", "reason"),
		osoSnapshot:          newMetricDesc("oso_snapshot", "total", "Total completed OSO backfill snapshots"),
		activeStream:         newMetricDesc("active_stream", "current", "Active stream"),
		totalMembers:         newMetricDesc("total_members", "current", "Total members"),
		memberNumber:         newMetricDesc("member_number", "current", "Member number"),
		membershipType:       newMetricDesc("membership_type", "current", "Membership type", "type"),
		vBucketCount:         newMetricDesc("vbucket_count", "current", "Total bucket vBucket count"),
		assignedVBucketCount: newMetricDesc("assigned_vbucket_count", "current", "Number of vBuckets assigned to this member"),
		vBucketRangeStart:    newMetricDesc("vbucket_range_start", "current", "VBucket range start"),
		vBucketRangeEnd:      newMetricDesc("vbucket_range_end", "current", "VBucket range end"),
		membershipDeadPruned: newMetricDesc(
			"membership_dead_pruned", "total", "Total dead member entries pruned from Couchbase membership",
		),
		membershipSelfReregister: newMetricDesc(
			"membership_self_reregister", "total", "Total times this member re-registered itself in Couchbase membership",
		),
		membershipError: newMetricDesc(
			"membership_error", "total", "Total Couchbase membership operation errors by operation", "op",
		),
		offsetWrite:              newMetricDesc("offset_write", "current", "Latest checkpoint offset write count"),
		offsetWriteLatency:       newMetricDesc("offset_write_latency_ms", "current", "Latest checkpoint offset write latency ms"),
		checkpointSave:           newMetricDesc("checkpoint_save", "total", "Total checkpoint save attempts by status", "status"),
		checkpointCorruptedReset: newMetricDesc("checkpoint_corrupted_reset", "total", "Total corrupted checkpoint resets to seqNo 0"),
		collectionEvent: newMetricDesc(
			"collection_event", "total", "Cluster-deduplicated Couchbase scope and collection lifecycle events", "type",
		),
		collectionManifestUID: newMetricDesc("collection_manifest_uid", "current", "Latest observed Couchbase collection manifest UID"),
		activeCollectionCount: newMetricDesc("active_collection_count", "current", "Number of active subscribed collections"),
	}
}
