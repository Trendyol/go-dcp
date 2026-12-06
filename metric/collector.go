package metric

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/stream"
	"github.com/Trendyol/go-dcp/wrapper"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/singleflight"
)

const (
	defaultMetricSeqNoTimeout  = 3 * time.Second
	defaultMetricSeqNoCacheTTL = 2 * time.Second
)

type metricCollector struct {
	stream           stream.Stream
	client           couchbase.Client
	vBucketDiscovery stream.VBucketDiscovery
	seqNoFlight      singleflight.Group
	seqNoTimeout     time.Duration
	seqNoCacheMu     sync.Mutex
	seqNoCache       *wrapper.ConcurrentSwissMap[uint16, uint64]
	seqNoCacheUntil  time.Time
	seqNoCacheTTL    time.Duration
	stopCh           chan struct{}
	stopOnce         sync.Once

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

	processLatency        *prometheus.Desc
	dcpLatency            *prometheus.Desc
	processLatencySeconds *prometheus.Desc
	dcpLatencySeconds     *prometheus.Desc
	processedBytes        *prometheus.Desc
	rebalance             *prometheus.Desc
	rebalancing           *prometheus.Desc
	rebalanceDuration     *prometheus.Desc
	unackedEvent          *prometheus.Desc
	oldestUnackedAge      *prometheus.Desc
	streamEnd             *prometheus.Desc
	osoSnapshot           *prometheus.Desc
	prefetchQueueEvents   *prometheus.Desc
	prefetchQueueBytes    *prometheus.Desc
	prefetchQueueMaxBytes *prometheus.Desc

	lag      *prometheus.Desc
	totalLag *prometheus.Desc

	activeStream         *prometheus.Desc
	totalMembers         *prometheus.Desc
	memberNumber         *prometheus.Desc
	membershipType       *prometheus.Desc
	assignmentStrategy   *prometheus.Desc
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
		s.processLatencySeconds,
		s.dcpLatencySeconds,
		s.processedBytes,
		s.rebalance,
		s.rebalancing,
		s.rebalanceDuration,
		s.unackedEvent,
		s.oldestUnackedAge,
		s.streamEnd,
		s.osoSnapshot,
		s.prefetchQueueEvents,
		s.prefetchQueueBytes,
		s.prefetchQueueMaxBytes,
		s.lag,
		s.totalLag,
		s.activeStream,
		s.totalMembers,
		s.memberNumber,
		s.membershipType,
		s.assignmentStrategy,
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

func emitConstHistogram(ch chan<- prometheus.Metric, desc *prometheus.Desc, snap *stream.HistogramSnapshot, labels ...string) {
	if snap == nil {
		return
	}
	m, err := prometheus.NewConstHistogram(desc, snap.Count, snap.Sum, snap.Buckets, labels...)
	if err != nil {
		logger.Log.Warn("failed to create prometheus histogram", "error", err)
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

func (s *metricCollector) effectiveSeqNoTimeout() time.Duration {
	if s.seqNoTimeout > 0 {
		return s.seqNoTimeout
	}
	return defaultMetricSeqNoTimeout
}

// Close cancels any in-flight lag seqNo fetches during shutdown.
func (s *metricCollector) Close() {
	s.stopOnce.Do(func() {
		if s.stopCh != nil {
			close(s.stopCh)
		}
	})
}

func (s *metricCollector) effectiveSeqNoCacheTTL() time.Duration {
	if s.seqNoCacheTTL > 0 {
		return s.seqNoCacheTTL
	}
	return defaultMetricSeqNoCacheTTL
}

func (s *metricCollector) isStopped() bool {
	if s.stopCh == nil {
		return false
	}
	select {
	case <-s.stopCh:
		return true
	default:
		return false
	}
}

func (s *metricCollector) fetchSeqNos() (*wrapper.ConcurrentSwissMap[uint16, uint64], error) {
	if s.isStopped() {
		return nil, context.Canceled
	}
	now := time.Now()
	s.seqNoCacheMu.Lock()
	if s.seqNoCache != nil && now.Before(s.seqNoCacheUntil) {
		cached := s.seqNoCache
		s.seqNoCacheMu.Unlock()
		return cached, nil
	}
	s.seqNoCacheMu.Unlock()

	v, err, _ := s.seqNoFlight.Do("seqnos", func() (interface{}, error) {
		if s.isStopped() {
			return nil, context.Canceled
		}
		s.seqNoCacheMu.Lock()
		if s.seqNoCache != nil && time.Now().Before(s.seqNoCacheUntil) {
			cached := s.seqNoCache
			s.seqNoCacheMu.Unlock()
			return cached, nil
		}
		s.seqNoCacheMu.Unlock()
		var (
			m        *wrapper.ConcurrentSwissMap[uint16, uint64]
			fetchErr error
		)
		if ctxClient, ok := s.client.(couchbase.VBucketSeqNosContextClient); ok {
			ctx, cancel := context.WithTimeout(context.Background(), s.effectiveSeqNoTimeout())
			defer cancel()
			if s.stopCh != nil {
				done := make(chan struct{})
				defer close(done)
				go func() {
					select {
					case <-s.stopCh:
						cancel()
					case <-done:
					}
				}()
			}
			m, fetchErr = ctxClient.GetVBucketSeqNosWithContext(ctx, true)
		} else {
			m, fetchErr = s.client.GetVBucketSeqNos(true)
		}
		if fetchErr != nil {
			return nil, fetchErr
		}
		if m != nil && !s.isStopped() {
			s.seqNoCacheMu.Lock()
			s.seqNoCache = m
			s.seqNoCacheUntil = time.Now().Add(s.effectiveSeqNoCacheTTL())
			s.seqNoCacheMu.Unlock()
		}
		return m, nil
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
	procHist := streamMetric.ProcessLatencyHistogram
	if procHist == nil {
		procHist = stream.EmptyHistogramSnapshot(stream.ProcessLatencyBucketsSeconds)
	}
	emitConstHistogram(ch, s.processLatencySeconds, procHist)
	dcpHist := streamMetric.DcpLatencyHistogram
	if dcpHist == nil {
		dcpHist = stream.EmptyHistogramSnapshot(stream.DcpLatencyBucketsSeconds)
	}
	emitConstHistogram(ch, s.dcpLatencySeconds, dcpHist)
	emitConstMetric(ch, s.processedBytes, prometheus.CounterValue, float64(streamMetric.ProcessedMutationBytes), "mutation")
	emitConstMetric(ch, s.processedBytes, prometheus.CounterValue, float64(streamMetric.ProcessedDeletionBytes), "deletion")
	emitConstMetric(ch, s.processedBytes, prometheus.CounterValue, float64(streamMetric.ProcessedExpirationBytes), "expiration")
	emitConstMetric(ch, s.rebalance, prometheus.CounterValue, float64(streamMetric.Rebalance))

	var rebalancing float64
	if streamMetric.Rebalancing {
		rebalancing = 1
	}
	emitConstMetric(ch, s.rebalancing, prometheus.GaugeValue, rebalancing)
	emitConstMetric(ch, s.rebalanceDuration, prometheus.GaugeValue, float64(streamMetric.RebalanceDurationMs))
	emitConstMetric(ch, s.unackedEvent, prometheus.GaugeValue, float64(streamMetric.UnackedEvents))
	emitConstMetric(ch, s.oldestUnackedAge, prometheus.GaugeValue, streamMetric.OldestUnackedAgeSeconds)
	emitConstMetric(ch, s.streamEnd, prometheus.CounterValue, float64(streamMetric.StreamEndOk), "ok")
	emitConstMetric(ch, s.streamEnd, prometheus.CounterValue, float64(streamMetric.StreamEndClosed), "closed")
	emitConstMetric(ch, s.streamEnd, prometheus.CounterValue, float64(streamMetric.StreamEndFilterEmpty), "filter_empty")
	emitConstMetric(ch, s.streamEnd, prometheus.CounterValue, float64(streamMetric.StreamEndError), "error")
	emitConstMetric(ch, s.osoSnapshot, prometheus.CounterValue, float64(streamMetric.OSOSnapshots))
	emitConstMetric(ch, s.prefetchQueueEvents, prometheus.GaugeValue, float64(streamMetric.PrefetchQueueEvents))
	emitConstMetric(ch, s.prefetchQueueBytes, prometheus.GaugeValue, float64(streamMetric.PrefetchQueueBytes))
	emitConstMetric(ch, s.prefetchQueueMaxBytes, prometheus.GaugeValue, float64(streamMetric.PrefetchQueueMaxBytes))
}

func (s *metricCollector) collectDiscovery(ch chan<- prometheus.Metric) {
	if s.vBucketDiscovery == nil {
		return
	}
	if vbdMetric := s.vBucketDiscovery.GetMetric(); vbdMetric != nil {
		emitConstMetric(ch, s.totalMembers, prometheus.GaugeValue, float64(vbdMetric.TotalMembers))
		emitConstMetric(ch, s.memberNumber, prometheus.GaugeValue, float64(vbdMetric.MemberNumber))
		emitConstMetric(ch, s.membershipType, prometheus.GaugeValue, 1, vbdMetric.Type)
		if vbdMetric.AssignmentStrategy != "" {
			emitConstMetric(ch, s.assignmentStrategy, prometheus.GaugeValue, 1, vbdMetric.AssignmentStrategy)
		}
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

func newMetricDesc(subsystem, name, help string, constLabels prometheus.Labels, labels ...string) *prometheus.Desc {
	if labels == nil {
		labels = []string{}
	}
	return prometheus.NewDesc(prometheus.BuildFQName(helpers.Name, subsystem, name), help, labels, constLabels)
}

func NewMetricCollector(client couchbase.Client, stream stream.Stream, vBucketDiscovery stream.VBucketDiscovery) *metricCollector {
	return NewMetricCollectorWithLabels(client, stream, vBucketDiscovery, nil)
}

func NewMetricCollectorWithLabels(
	client couchbase.Client,
	stream stream.Stream,
	vBucketDiscovery stream.VBucketDiscovery,
	constLabels prometheus.Labels,
) *metricCollector {
	desc := func(subsystem, name, help string, labels ...string) *prometheus.Desc {
		return newMetricDesc(subsystem, name, help, constLabels, labels...)
	}

	return &metricCollector{
		stream:                stream,
		client:                client,
		vBucketDiscovery:      vBucketDiscovery,
		stopCh:                make(chan struct{}),
		mutation:              desc("mutation", "total", "Mutation count", "vbId"),
		deletion:              desc("deletion", "total", "Deletion count", "vbId"),
		expiration:            desc("expiration", "total", "Expiration count", "vbId"),
		agentQueueCurrent:     desc("agent_queue", "current", "Client queue current", "address", "is_dcp"),
		agentQueueMax:         desc("agent_queue", "max", "Client queue max", "address", "is_dcp"),
		streamRollback:        desc("stream_rollback", "total", "Total DCP stream rollbacks encountered while opening streams"),
		currentSeqNo:          desc("seq_no", "current", "Current seq no", "vbId"),
		startSeqNo:            desc("start_seq_no", "current", "Start seq no", "vbId"),
		endSeqNo:              desc("end_seq_no", "current", "End seq no", "vbId"),
		persistSeqNo:          desc("persist_seq_no", "current", "Persist seq no", "vbId"),
		lag:                   desc("lag", "current", "Lag", "vbId"),
		totalLag:              desc("total_lag", "current", "Total Lag"),
		processLatency:        desc("process_latency_ms", "current", "Latest process latency ms"),
		dcpLatency:            desc("dcp_latency_ms", "current", "Latest consumed dcp message latency ms"),
		processLatencySeconds: desc("process_latency", "seconds", "Histogram of consumer event processing latency in seconds"),
		dcpLatencySeconds:     desc("dcp_latency", "seconds", "Histogram of end-to-end DCP event delivery latency in seconds"),
		processedBytes:        desc("processed_bytes", "total", "Total processed event key and payload bytes by event type", "type"),
		rebalance:             desc("rebalance", "current", "Rebalance count"),
		rebalancing:           desc("rebalancing", "current", "Whether a rebalance is currently in progress (1=yes, 0=no)"),
		rebalanceDuration:     desc("rebalance_duration_ms", "current", "Duration of the last completed rebalance in ms"),
		unackedEvent:          desc("unacked_event", "current", "Current number of delivered events awaiting consumer Ack"),
		oldestUnackedAge:      desc("oldest_unacked_age", "seconds", "Age in seconds of the oldest delivered event awaiting consumer Ack"),
		streamEnd:             desc("stream_end", "total", "Total organic DCP stream end events by reason", "reason"),
		osoSnapshot:           desc("oso_snapshot", "total", "Total completed OSO backfill snapshots"),
		prefetchQueueEvents:   desc("prefetch_queue_events", "current", "Current number of events queued in the prefetch buffer"),
		prefetchQueueBytes:    desc("prefetch_queue_bytes", "current", "Current number of bytes held in the prefetch buffer"),
		prefetchQueueMaxBytes: desc("prefetch_queue_bytes", "max", "Configured maximum byte capacity of the prefetch buffer"),
		activeStream:          desc("active_stream", "current", "Active stream"),
		totalMembers:          desc("total_members", "current", "Total members"),
		memberNumber:          desc("member_number", "current", "Member number"),
		membershipType:        desc("membership_type", "current", "Membership type", "type"),
		assignmentStrategy:    desc("vbucket_assignment_strategy", "current", "Effective vBucket assignment strategy", "strategy"),
		vBucketCount:          desc("vbucket_count", "current", "Total bucket vBucket count"),
		assignedVBucketCount:  desc("assigned_vbucket_count", "current", "Number of vBuckets assigned to this member"),
		vBucketRangeStart:     desc("vbucket_range_start", "current", "VBucket range start"),
		vBucketRangeEnd:       desc("vbucket_range_end", "current", "VBucket range end"),
		membershipDeadPruned: desc(
			"membership_dead_pruned", "total", "Total dead member entries pruned from Couchbase membership",
		),
		membershipSelfReregister: desc(
			"membership_self_reregister", "total", "Total times this member re-registered itself in Couchbase membership",
		),
		membershipError: desc(
			"membership_error", "total", "Total Couchbase membership operation errors by operation", "op",
		),
		offsetWrite:              desc("offset_write", "current", "Latest checkpoint offset write count"),
		offsetWriteLatency:       desc("offset_write_latency_ms", "current", "Latest checkpoint offset write latency ms"),
		checkpointSave:           desc("checkpoint_save", "total", "Total checkpoint save attempts by status", "status"),
		checkpointCorruptedReset: desc("checkpoint_corrupted_reset", "total", "Total corrupted checkpoint resets to seqNo 0"),
		collectionEvent: desc(
			"collection_event", "total", "Cluster-deduplicated Couchbase scope and collection lifecycle events", "type",
		),
		collectionManifestUID: desc("collection_manifest_uid", "current", "Latest observed Couchbase collection manifest UID"),
		activeCollectionCount: desc("active_collection_count", "current", "Number of active subscribed collections"),
	}
}
