package stream

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Trendyol/go-dcp/stream/offset"

	"github.com/Trendyol/go-dcp/tracing"

	"github.com/Trendyol/go-dcp/membership"

	"github.com/couchbase/gocbcore/v10"

	"github.com/Trendyol/go-dcp/wrapper"

	"github.com/Trendyol/go-dcp/config"

	"github.com/Trendyol/go-dcp/metadata"

	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/models"

	"github.com/Trendyol/go-dcp/logger"

	"github.com/Trendyol/go-dcp/helpers"
)

type Stream interface {
	Open()
	Rebalance()
	Save()
	Close(bool)
	GetOffsets() (*wrapper.ConcurrentSwissMap[uint16, *models.Offset], *wrapper.ConcurrentSwissMap[uint16, bool], bool)
	GetObservers() *wrapper.ConcurrentSwissMap[uint16, couchbase.Observer]
	GetMetric() (*Metric, int32)
	UnmarkDirtyOffsets()
	GetCheckpointMetric() *CheckpointMetric
	IsOpen() bool
}

type Metric struct {
	ProcessLatency int64
	DcpLatency     int64
	Rebalance      int
}

type stream struct {
	client                    couchbase.Client
	metadata                  metadata.Metadata
	checkpoint                Checkpoint
	rollbackMitigation        couchbase.RollbackMitigation
	vBucketDiscovery          VBucketDiscovery
	eventHandler              models.EventHandler
	config                    *config.Dcp
	metric                    *Metric
	rebalanceTimer            *time.Timer
	vbIDRange                 *models.VbIDRange
	dirtyOffsets              *wrapper.ConcurrentSwissMap[uint16, bool]
	stopCh                    chan struct{}
	consumer                  models.Consumer
	bucketInfo                *couchbase.BucketInfo
	lifecycle                 *streamLifecycle
	offsets                   *wrapper.ConcurrentSwissMap[uint16, *models.Offset]
	observers                 *wrapper.ConcurrentSwissMap[uint16, couchbase.Observer]
	collectionIDs             map[uint32]string
	streamEndNotSupportedData *streamEndNotSupportedData
	tracerComponent           *tracing.TracerComponent
	reopenRetryDelay          time.Duration
	rebalanceLock             sync.Mutex
	rebalanceStateMu          sync.Mutex
	stateMu                   sync.RWMutex
	metricMu                  sync.RWMutex
	stopOnce                  sync.Once
	activeStreams             atomic.Int32
	anyDirtyOffset            bool
	balancing                 bool
	closeWithCancel           bool
	open                      bool
}

// Each opening owns its completion. Neither a late callback nor a delayed
// waiter from an earlier opening may terminate a stream opened by rebalance.
type streamLifecycle struct {
	done          chan bool
	mu            sync.Mutex
	finishOnce    sync.Once
	closing       bool
	activeStreams atomic.Int32
}

func newStreamLifecycle() *streamLifecycle {
	return &streamLifecycle{done: make(chan bool, 1)}
}

func (l *streamLifecycle) finish(terminal bool) {
	l.finishOnce.Do(func() { l.done <- terminal })
}

type streamEndNotSupportedData struct {
	queue  chan struct{}
	ending atomic.Bool
}

func (s *stream) setOffset(vbID uint16, offset *models.Offset, dirty bool) {
	s.stateMu.RLock()
	vbIDRange := s.vbIDRange
	offsets := s.offsets
	dirtyOffsets := s.dirtyOffsets
	s.stateMu.RUnlock()

	if vbIDRange != nil && vbIDRange.In(vbID) {
		if current, ok := offsets.Load(vbID); ok && current.SeqNo > offset.SeqNo {
			return
		}
		offsets.Store(vbID, offset)
		s.consumer.TrackOffset(vbID, offset)
		if !dirty {
			return
		}

		dirtyOffsets.StoreIf(vbID, func(p bool, f bool) (v bool, s bool) {
			if !f || (f && !p) {
				return true, true
			}

			return p, false
		})
	} else {
		logger.Log.Warn("vbID does not belong to our range", "vbID", vbID)
	}
}

func (s *stream) waitAndForward(
	payload interface{},
	spanCtx tracing.RequestSpanContext,
	offset *models.Offset,
	vbID uint16,
	eventTime time.Time,
) {
	if helpers.IsMetadata(payload) {
		s.setOffset(vbID, offset, false)
		return
	}

	s.metricMu.Lock()
	if s.metric != nil {
		s.metric.DcpLatency = time.Since(eventTime).Milliseconds()
	}
	s.metricMu.Unlock()

	s.stateMu.RLock()
	cp := s.checkpoint
	s.stateMu.RUnlock()

	var commitFn func()
	if cp != nil {
		commitFn = cp.Save
	}

	ctx := &models.ListenerContext{
		Commit: commitFn,
		Event:  payload,
		Ack: func() {
			s.setOffset(vbID, offset, true)
			s.stateMu.Lock()
			s.anyDirtyOffset = true
			s.stateMu.Unlock()
		},
		ListenerTracerComponent: s.tracerComponent.NewListenerTracerComponent(spanCtx),
	}

	start := time.Now()

	s.consumer.ConsumeEvent(ctx)

	s.metricMu.Lock()
	if s.metric != nil {
		s.metric.ProcessLatency = time.Since(start).Milliseconds()
	}
	s.metricMu.Unlock()
}

func (s *stream) listen(args models.ListenerArgs) {
	switch v := args.Event.(type) {
	case models.DcpMutation:
		s.waitAndForward(v, args.TraceContext, v.Offset, v.VbID, v.EventTime)
	case models.DcpDeletion:
		s.waitAndForward(v, args.TraceContext, v.Offset, v.VbID, v.EventTime)
	case models.DcpExpiration:
		s.waitAndForward(v, args.TraceContext, v.Offset, v.VbID, v.EventTime)
	case models.DcpSeqNoAdvanced:
		s.setOffset(v.VbID, v.Offset, true)
	case models.DcpCollectionCreation:
		s.setOffset(v.VbID, v.Offset, true)
	case models.DcpCollectionDeletion:
		s.setOffset(v.VbID, v.Offset, true)
	case models.DcpCollectionFlush:
		s.setOffset(v.VbID, v.Offset, true)
	case models.DcpScopeCreation:
		s.setOffset(v.VbID, v.Offset, true)
	case models.DcpScopeDeletion:
		s.setOffset(v.VbID, v.Offset, true)
	case models.DcpCollectionModification:
		s.setOffset(v.VbID, v.Offset, true)
	default:
	}
}

func (s *stream) reopenStream(vbID uint16) {
	retry := 5
	delay := s.reopenRetryDelay
	if delay == 0 {
		delay = time.Second
	}

	for {
		err := s.openStream(vbID)
		if err == nil {
			logger.Log.Info("re-open stream", "vbID", vbID)
			break
		} else {
			logger.Log.Warn("cannot re-open stream", "vbID", vbID, "error", err)
		}

		retry--
		if retry == 0 {
			logger.Log.Error("error while re-open stream", "vbID", vbID, "error", err)
			panic(err)
		}

		time.Sleep(delay)
	}
}

func (s *stream) listenEnd(endContext models.DcpStreamEndContext, lifecycle *streamLifecycle) {
	if s.streamEndNotSupportedData != nil && s.streamEndNotSupportedData.ending.Load() {
		<-s.streamEndNotSupportedData.queue
	}
	lifecycle.mu.Lock()
	defer lifecycle.mu.Unlock()
	if lifecycle.closing {
		return
	}

	s.stateMu.RLock()
	closeWithCancel := s.closeWithCancel
	s.stateMu.RUnlock()

	if !closeWithCancel && endContext.Err != nil {
		if !errors.Is(endContext.Err, gocbcore.ErrDCPStreamClosed) {
			logger.Log.Warn("end stream got error", "vbID", endContext.Event.VbID, "error", endContext.Err)
		} else {
			logger.Log.Debug("end stream got error", "vbID", endContext.Event.VbID, "error", endContext.Err)
		}
	}

	if endContext.Err == nil {
		logger.Log.Debug("end stream", "vbID", endContext.Event.VbID)
	}

	if endContext.Err != nil &&
		!errors.Is(endContext.Err, gocbcore.ErrDCPStreamClosed) {
		go s.reopenStream(endContext.Event.VbID)
	} else {
		activeStreams := lifecycle.activeStreams.Add(-1)
		s.activeStreams.Store(activeStreams)
		if activeStreams == 0 {
			lifecycle.finish(true)
		}
	}
}

func (s *stream) Open() {
	lifecycle := newStreamLifecycle()
	s.stateMu.Lock()
	s.lifecycle = lifecycle
	s.stateMu.Unlock()

	s.eventHandler.BeforeStreamStart()

	vBuckets := s.client.GetNumVBuckets()
	vbIDs := s.vBucketDiscovery.Get()
	vbIDRange := &models.VbIDRange{
		Start: vbIDs[0],
		End:   vbIDs[len(vbIDs)-1],
	}

	lifecycle.activeStreams.Store(int32(len(vbIDs)))
	s.activeStreams.Store(int32(len(vbIDs)))

	latestSeqNoInitializer := offset.NewOffsetLatestSeqNoInit(s.config)

	cp := NewCheckpoint(s, vbIDs, s.client, s.metadata, s.config, latestSeqNoInitializer)
	offsets, dirtyOffsets, anyDirtyOffset := cp.Load()

	observers := wrapper.CreateConcurrentSwissMap[uint16, couchbase.Observer](uint64(vBuckets))
	offsets.Range(func(vbID uint16, offset *models.Offset) bool {
		observers.Store(
			vbID,
			couchbase.NewObserver(s.config,
				vbID, offset.LatestSeqNo, s.listen,
				func(ctx models.DcpStreamEndContext) { s.listenEnd(ctx, lifecycle) },
				s.collectionIDs, s.tracerComponent,
			),
		)

		return true
	})

	s.stateMu.Lock()
	s.vbIDRange = vbIDRange
	s.checkpoint = cp
	s.offsets = offsets
	s.dirtyOffsets = dirtyOffsets
	s.anyDirtyOffset = anyDirtyOffset
	s.observers = observers
	s.stateMu.Unlock()

	if !s.config.RollbackMitigation.Disabled {
		if s.bucketInfo.IsEphemeral() {
			logger.Log.Info("rollback mitigation is disabled for ephemeral bucket")
			s.config.RollbackMitigation.Disabled = true
		} else {
			s.rollbackMitigation = couchbase.NewRollbackMitigation(s.client, s.config, vbIDs, s.dispatchPersistSeqNo)
			s.rollbackMitigation.Start()
		}
	}

	s.openAllStreams(vbIDs)

	logger.Log.Info("stream started")
	s.eventHandler.AfterStreamStart()

	cp.StartSchedule()

	go s.wait(lifecycle)
	s.stateMu.Lock()
	s.open = true
	s.stateMu.Unlock()
}

func (s *stream) IsOpen() bool {
	s.stateMu.RLock()
	open := s.open
	s.stateMu.RUnlock()
	return open
}

func (s *stream) Rebalance() {
	s.rebalanceStateMu.Lock()
	if s.balancing && s.rebalanceTimer != nil {
		// Is rebalance timer triggered already
		if s.rebalanceTimer.Stop() {
			s.rebalanceTimer.Reset(s.config.Dcp.Group.Membership.RebalanceDelay)
			logger.Log.Info("latest rebalance time is resetted")
		} else {
			s.rebalanceTimer = time.AfterFunc(s.config.Dcp.Group.Membership.RebalanceDelay, s.Rebalance)
			logger.Log.Info("latest rebalance time is reassigned")
		}
		s.rebalanceStateMu.Unlock()
		return
	}
	s.rebalanceStateMu.Unlock()

	logger.Log.Info("rebalance starting")
	s.rebalanceLock.Lock()
	s.stateMu.RLock()
	lifecycle := s.lifecycle
	s.stateMu.RUnlock()
	lifecycle.mu.Lock()
	lifecycle.closing = true
	lifecycle.mu.Unlock()

	s.eventHandler.BeforeRebalanceStart()

	s.rebalanceStateMu.Lock()
	wasBalancing := s.balancing
	if !wasBalancing {
		s.balancing = true
	}
	s.rebalanceStateMu.Unlock()
	if !wasBalancing {
		s.Close(false)
	}

	s.eventHandler.AfterRebalanceStart()

	s.rebalanceStateMu.Lock()
	if s.config.Dcp.Group.Membership.Type == membership.DynamicMembershipType {
		s.rebalanceTimer = time.AfterFunc(0, s.rebalance)
		logger.Log.Info("rebalance delay is disabled on dynamic membership")
	} else {
		s.rebalanceTimer = time.AfterFunc(s.config.Dcp.Group.Membership.RebalanceDelay, s.rebalance)
		logger.Log.Info("rebalance will start", "delay", s.config.Dcp.Group.Membership.RebalanceDelay)
	}
	s.rebalanceStateMu.Unlock()
}

func (s *stream) rebalance() {
	logger.Log.Info("reassigning vbuckets and opening stream is starting")

	defer s.rebalanceLock.Unlock()

	s.eventHandler.BeforeRebalanceEnd()
	s.Open()

	s.metricMu.Lock()
	if s.metric != nil {
		s.metric.Rebalance++
	}
	s.metricMu.Unlock()

	logger.Log.Info("rebalance is finished")
	s.rebalanceStateMu.Lock()
	s.balancing = false
	s.rebalanceStateMu.Unlock()
	s.eventHandler.AfterRebalanceEnd()
}

func (s *stream) Save() {
	s.stateMu.RLock()
	cp := s.checkpoint
	s.stateMu.RUnlock()
	if cp != nil {
		cp.Save()
	}
}

func (s *stream) dispatchPersistSeqNo(persistSeqNo *models.PersistSeqNo) {
	s.stateMu.RLock()
	observers := s.observers
	s.stateMu.RUnlock()
	if observers != nil {
		if observer, ok := observers.Load(persistSeqNo.VbID); ok {
			observer.SetPersistSeqNo(persistSeqNo.SeqNo)
		}
	}
}

func (s *stream) openStream(vbID uint16) error {
	s.stateMu.RLock()
	offsets := s.offsets
	observers := s.observers
	s.stateMu.RUnlock()

	offset, exist := offsets.Load(vbID)
	if !exist {
		err := fmt.Errorf("vbID %d not found on offset map", vbID)
		logger.Log.Error("error while opening stream", "vbID", vbID, "error", err)
		return err
	}
	var observer couchbase.Observer
	if observers != nil {
		observer, _ = observers.Load(vbID)
	}
	return s.client.OpenStream(vbID, s.collectionIDs, offset, observer)
}

func (s *stream) openAllStreams(vbIDs []uint16) {
	openWg := &sync.WaitGroup{}
	openWg.Add(len(vbIDs))

	for _, vbID := range vbIDs {
		go func(innerVbId uint16) {
			err := s.openStream(innerVbId)
			if err != nil {
				logger.Log.Error("error while open stream", "vbID", innerVbId, "error", err)
				panic(err)
			}
			openWg.Done()
		}(vbID)
	}

	openWg.Wait()
}

func (s *stream) closeAllStreams() {
	s.stateMu.RLock()
	vbIDRange := s.vbIDRange
	offsets := s.offsets
	s.stateMu.RUnlock()

	// We need to do this without async when couchbase version below v5.5.0.
	// Because "gocbcore - memdopmap.go - FindOpenStream" is not thread safe.
	// BTW We cannot use ConcurrentSwissMap either. You know it's concurrent :/
	if s.streamEndNotSupportedData != nil {
		s.streamEndNotSupportedData.ending.Store(true)
		for vbID := vbIDRange.Start; vbID <= vbIDRange.End; vbID++ {
			s.streamEndNotSupportedData.queue <- struct{}{}
			if err := s.client.CloseStream(vbID); err != nil {
				logger.Log.Error(
					"cannot close stream on stream end not supporting mode",
					"vbID", vbID,
					"error", err,
				)
			}
		}
		s.streamEndNotSupportedData.ending.Store(false)
	} else {
		var wg sync.WaitGroup
		wg.Add(offsets.Count())
		offsets.Range(func(vbID uint16, _ *models.Offset) bool {
			go func(vbID uint16) {
				if err := s.client.CloseStream(vbID); err != nil {
					logger.Log.Error("cannot close stream", "vbID", vbID, "error", err)
				}

				wg.Done()
			}(vbID)

			return true
		})

		wg.Wait()
	}
}

func (s *stream) wait(lifecycle *streamLifecycle) {
	if <-lifecycle.done {
		s.stopOnce.Do(func() {
			close(s.stopCh)
		})
	}
}

func (s *stream) Close(closeWithCancel bool) {
	vBuckets := s.client.GetNumVBuckets()
	s.stateMu.Lock()
	lifecycle := s.lifecycle
	s.closeWithCancel = closeWithCancel
	observers := s.observers
	cp := s.checkpoint
	s.stateMu.Unlock()

	lifecycle.mu.Lock()
	lifecycle.closing = true
	lifecycle.mu.Unlock()

	s.eventHandler.BeforeStreamStop()

	if !s.config.RollbackMitigation.Disabled && s.rollbackMitigation != nil {
		s.rollbackMitigation.Stop()
	}

	if observers != nil {
		observers.Range(func(_ uint16, observer couchbase.Observer) bool {
			observer.Close()
			return true
		})
	}

	if cp != nil {
		cp.StopSchedule()
	}

	s.closeAllStreams()

	if observers != nil {
		observers.Range(func(_ uint16, observer couchbase.Observer) bool {
			observer.CloseEnd()
			return true
		})
	}

	s.stateMu.Lock()
	s.observers = nil
	s.offsets = wrapper.CreateConcurrentSwissMap[uint16, *models.Offset](uint64(vBuckets))
	s.dirtyOffsets = wrapper.CreateConcurrentSwissMap[uint16, bool](uint64(vBuckets))
	s.open = false
	s.stateMu.Unlock()

	logger.Log.Info("stream stopped")
	s.eventHandler.AfterStreamStop()
	lifecycle.activeStreams.Store(0)
	s.activeStreams.Store(0)

	s.rebalanceStateMu.Lock()
	balancing := s.balancing
	s.rebalanceStateMu.Unlock()

	lifecycle.finish(!balancing)
}

func (s *stream) GetOffsets() (*wrapper.ConcurrentSwissMap[uint16, *models.Offset], *wrapper.ConcurrentSwissMap[uint16, bool], bool) {
	s.stateMu.RLock()
	offsets, dirtyOffsets, anyDirty := s.offsets, s.dirtyOffsets, s.anyDirtyOffset
	s.stateMu.RUnlock()
	return offsets, dirtyOffsets, anyDirty
}

func (s *stream) GetObservers() *wrapper.ConcurrentSwissMap[uint16, couchbase.Observer] {
	s.stateMu.RLock()
	observers := s.observers
	s.stateMu.RUnlock()
	return observers
}

func (s *stream) GetMetric() (*Metric, int32) {
	s.metricMu.RLock()
	var m Metric
	if s.metric != nil {
		m = *s.metric
	}
	s.metricMu.RUnlock()
	return &m, s.activeStreams.Load()
}

func (s *stream) GetCheckpointMetric() *CheckpointMetric {
	s.stateMu.RLock()
	cp := s.checkpoint
	s.stateMu.RUnlock()
	if cp == nil {
		return &CheckpointMetric{}
	}
	return cp.GetMetric()
}

func (s *stream) UnmarkDirtyOffsets() {
	vBuckets := s.client.GetNumVBuckets()
	dirtyOffsets := wrapper.CreateConcurrentSwissMap[uint16, bool](uint64(vBuckets))
	s.stateMu.Lock()
	s.anyDirtyOffset = false
	s.dirtyOffsets = dirtyOffsets
	s.stateMu.Unlock()
}

func NewStream(client couchbase.Client,
	metadata metadata.Metadata,
	config *config.Dcp,
	version *couchbase.Version,
	bucketInfo *couchbase.BucketInfo,
	vBucketDiscovery VBucketDiscovery,
	consumer models.Consumer,
	collectionIDs map[uint32]string,
	stopCh chan struct{},
	eventHandler models.EventHandler,
	tc *tracing.TracerComponent,
) Stream {
	stream := &stream{
		client:           client,
		metadata:         metadata,
		consumer:         consumer,
		config:           config,
		bucketInfo:       bucketInfo,
		vBucketDiscovery: vBucketDiscovery,
		collectionIDs:    collectionIDs,
		lifecycle:        newStreamLifecycle(),
		stopCh:           stopCh,
		eventHandler:     eventHandler,
		metric:           &Metric{},
		tracerComponent:  tc,
	}

	if version.Lower(couchbase.SrvVer550) {
		stream.streamEndNotSupportedData = &streamEndNotSupportedData{
			queue: make(chan struct{}, 1),
		}
	}

	return stream
}
