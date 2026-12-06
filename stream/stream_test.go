package stream

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/membership"
	"github.com/Trendyol/go-dcp/metadata"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/stream/offset"
	"github.com/Trendyol/go-dcp/tracing"
	"github.com/Trendyol/go-dcp/wrapper"
	"github.com/asaskevich/EventBus"
	"github.com/couchbase/gocbcore/v10"
)

// Embedding an uninitialized interface makes unexpected network calls fail
// immediately. CloseStream delivers the same end notification as the SDK.
type streamTestClient struct {
	couchbase.Client
	observer couchbase.Observer
	opened   chan uint16
}

func (c *streamTestClient) GetNumVBuckets() int { return 1 }

func (c *streamTestClient) CloseStream(vbID uint16) error {
	c.observer.End(models.DcpStreamEnd{VbID: vbID}, gocbcore.ErrDCPStreamClosed)
	return nil
}

func (c *streamTestClient) OpenStream(
	vbID uint16, _ map[uint32]string, _ *models.Offset, _ couchbase.Observer,
) error {
	c.opened <- vbID
	return nil
}

func newTestStream() *stream {
	cfg := &config.Dcp{}
	cfg.RollbackMitigation.Disabled = true
	client := &streamTestClient{}
	s := &stream{
		client: client, config: cfg, eventHandler: &models.EmptyEventHandler{},
		lifecycle: newStreamLifecycle(),
		stopCh:    make(chan struct{}),
		offsets:   wrapper.CreateConcurrentSwissMap[uint16, *models.Offset](1),
		observers: wrapper.CreateConcurrentSwissMap[uint16, couchbase.Observer](1),
	}
	s.lifecycle.activeStreams.Store(1)
	s.activeStreams.Store(1)
	s.offsets.Store(0, &models.Offset{})
	lifecycle := s.lifecycle
	client.observer = couchbase.NewObserver(cfg, 0, 0, s.listen,
		func(ctx models.DcpStreamEndContext) { s.listenEnd(ctx, lifecycle) }, nil, tracing.NewTracerComponent())
	s.observers.Store(0, client.observer)
	return s
}

func TestStream_RebalanceCompletionDoesNotStopReopenedStream(t *testing.T) {
	s := newTestStream()
	s.balancing = true
	s.Close(false)

	// The waiter can be scheduled after rebalance completes. Its old completion
	// must not be interpreted using the new stream's balancing state.
	s.balancing = false
	s.wait(s.lifecycle)
	select {
	case <-s.stopCh:
		t.Fatal("rebalance completion stopped the consumer after the stream reopened")
	default:
	}
}

func TestStream_LateEndDoesNotCompleteReopenedStream(t *testing.T) {
	s := newTestStream()
	for range 3 {
		old := s.lifecycle
		s.balancing = true
		s.Close(false)
		s.lifecycle = newStreamLifecycle()
		s.lifecycle.activeStreams.Store(1)
		s.balancing = false
		s.listenEnd(models.DcpStreamEndContext{Event: models.DcpStreamEnd{VbID: 0}}, old)
		s.wait(old)
		select {
		case <-s.stopCh:
			t.Fatal("old completion terminated the consumer")
		case <-s.lifecycle.done:
			t.Fatal("old callback completed the new stream")
		default:
		}
		if got := s.lifecycle.activeStreams.Load(); got != 1 {
			t.Fatalf("old callback changed new active streams: %d", got)
		}
		// Restore transport fixtures for the next opening without DB access.
		s.offsets.Store(0, &models.Offset{})
		s.observers = wrapper.CreateConcurrentSwissMap[uint16, couchbase.Observer](1)
	}
}

func TestStream_EndCompletesConsumer(t *testing.T) {
	for _, err := range []error{nil, gocbcore.ErrDCPStreamFilterEmpty} {
		s := newTestStream()
		s.listenEnd(models.DcpStreamEndContext{Event: models.DcpStreamEnd{VbID: 0}, Err: err}, s.lifecycle)
		s.wait(s.lifecycle)
		select {
		case <-s.stopCh:
		default:
			t.Fatal("last stream end did not stop the consumer")
		}
	}
}

func TestStream_FiniteModeStopsOnlyAfterLastVBucketEnds(t *testing.T) {
	s := newTestStream()
	s.config.Dcp.Mode = config.DcpModeFinite
	s.lifecycle.activeStreams.Store(3)
	s.activeStreams.Store(3)
	for vbID := range uint16(3) {
		s.listenEnd(models.DcpStreamEndContext{Event: models.DcpStreamEnd{VbID: vbID}}, s.lifecycle)
		_, active := s.GetMetric()
		if want := int32(2 - vbID); active != want {
			t.Fatalf("after vbucket %d ended: active=%d, want %d", vbID, active, want)
		}
		if vbID < 2 {
			select {
			case <-s.lifecycle.done:
				t.Fatal("finite consumer completed while vbucket streams remained")
			default:
			}
		}
	}
	select {
	case terminal := <-s.lifecycle.done:
		if !terminal {
			t.Fatal("last finite vbucket did not request terminal completion")
		}
		// Restore the real notification so the waiter performs the shutdown.
		s.lifecycle.done <- terminal
	case <-time.After(time.Second):
		t.Fatal("finite consumer did not complete after the last vbucket ended")
	}
	s.wait(s.lifecycle)
	select {
	case <-s.stopCh:
	default:
		t.Fatal("finite consumer did not stop after the last vbucket ended")
	}
}

func TestStream_CloseStopsConsumer(t *testing.T) {
	s := newTestStream()
	s.Close(true)
	s.wait(s.lifecycle)
	select {
	case <-s.stopCh:
	default:
		t.Fatal("terminal close did not stop the consumer")
	}
}

func TestStreamLifecycle_ConcurrentCompletionIsDeliveredOnce(t *testing.T) {
	lifecycle := newStreamLifecycle()
	var wg sync.WaitGroup
	for range 10 {
		wg.Add(1)
		go func() { defer wg.Done(); lifecycle.finish(true) }()
	}
	wg.Wait()
	if !<-lifecycle.done {
		t.Fatal("terminal completion was lost")
	}
	select {
	case <-lifecycle.done:
		t.Fatal("completion was delivered more than once")
	default:
	}
}

func TestStream_UnexpectedEndReopensStream(t *testing.T) {
	for _, endErr := range []error{gocbcore.ErrDCPStreamDisconnected, gocbcore.ErrDCPStreamClosed} {
		s := newTestStream()
		client := s.client.(*streamTestClient)
		client.opened = make(chan uint16, 1)
		s.listenEnd(models.DcpStreamEndContext{
			Event: models.DcpStreamEnd{VbID: 0}, Err: endErr,
		}, s.lifecycle)
		select {
		case vbID := <-client.opened:
			if vbID != 0 {
				t.Fatalf("err=%v: reopened wrong vbucket: %d", endErr, vbID)
			}
		case <-time.After(time.Second):
			t.Fatalf("err=%v: unexpected end did not reopen the stream", endErr)
		}
		select {
		case <-s.lifecycle.done:
			t.Fatalf("err=%v: recoverable error completed the stream", endErr)
		default:
		}
		s.lifecycle.wg.Wait()
	}
}

func TestStream_CloseClearsActiveStreamMetric(t *testing.T) {
	for _, rebalance := range []bool{false, true} {
		s := newTestStream()
		s.balancing = rebalance
		s.Close(!rebalance)
		_, active := s.GetMetric()
		if active != 0 {
			t.Fatalf("closed stream reports %d active streams", active)
		}
	}
}

type rebalanceEndHandler struct {
	models.EmptyEventHandler
	before func()
}

func (h *rebalanceEndHandler) BeforeRebalanceStart() { h.before() }

func TestStream_EndDuringRebalanceStartDoesNotStopConsumer(t *testing.T) {
	s := newTestStream()
	old := s.lifecycle
	s.config.Dcp.Group.Membership.RebalanceDelay = time.Hour
	s.eventHandler = &rebalanceEndHandler{before: func() {
		s.listenEnd(models.DcpStreamEndContext{Event: models.DcpStreamEnd{VbID: 0}}, old)
	}}
	s.Rebalance()
	s.rebalanceTimer.Stop()
	s.balancing = false
	s.wait(old)
	select {
	case <-s.stopCh:
		t.Fatal("end during rebalance start stopped the consumer")
	default:
	}
}

func TestStream_MetricDuringLifecycleReplacement(t *testing.T) {
	s := newTestStream()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 1000 {
			s.GetMetric()
		}
	}()
	for range 1000 {
		s.lifecycle = newStreamLifecycle()
	}
	wg.Wait()
}

type fullStreamMockClient struct {
	couchbase.Client
	mu          sync.Mutex
	numVBuckets int
	openErr     error
	openCalls   atomic.Int32
	closeErr    error
	closeCalls  atomic.Int32
	observers   map[uint16]couchbase.Observer
	seqNos      *wrapper.ConcurrentSwissMap[uint16, uint64]
	onOpen      func(vbID uint16, obs couchbase.Observer) error
}

func (c *fullStreamMockClient) GetNumVBuckets() int { return c.numVBuckets }

func (c *fullStreamMockClient) GetDcpAgentConfigSnapshot() (*gocbcore.ConfigSnapshot, error) {
	return nil, nil
}

func (c *fullStreamMockClient) GetVBucketSeqNos(bool) (*wrapper.ConcurrentSwissMap[uint16, uint64], error) {
	return c.seqNos, nil
}

func (c *fullStreamMockClient) OpenStream(
	vbID uint16, _ map[uint32]string, _ *models.Offset, obs couchbase.Observer,
) error {
	c.openCalls.Add(1)
	c.mu.Lock()
	if c.observers == nil {
		c.observers = map[uint16]couchbase.Observer{}
	}
	c.observers[vbID] = obs
	onOpen := c.onOpen
	openErr := c.openErr
	c.mu.Unlock()
	if onOpen != nil {
		return onOpen(vbID, obs)
	}
	return openErr
}

func (c *fullStreamMockClient) CloseStream(vbID uint16) error {
	c.closeCalls.Add(1)
	c.mu.Lock()
	obs := c.observers[vbID]
	err := c.closeErr
	c.mu.Unlock()
	if obs != nil {
		obs.End(models.DcpStreamEnd{VbID: vbID}, gocbcore.ErrDCPStreamClosed)
	}
	return err
}

type recordingConsumer struct {
	mu      sync.Mutex
	events  []interface{}
	tracked map[uint16]uint64
	ack     bool
}

func (r *recordingConsumer) ConsumeEvent(ctx *models.ListenerContext) {
	r.mu.Lock()
	r.events = append(r.events, ctx.Event)
	ack := r.ack
	r.mu.Unlock()
	if ack {
		ctx.Ack()
	}
}

func (r *recordingConsumer) TrackOffset(vbID uint16, off *models.Offset) {
	r.mu.Lock()
	if r.tracked == nil {
		r.tracked = map[uint16]uint64{}
	}
	r.tracked[vbID] = off.SeqNo
	r.mu.Unlock()
}

func newFullTestStream(ver *couchbase.Version, bucketInfo *couchbase.BucketInfo) (*stream, *fullStreamMockClient, *recordingConsumer) {
	cfg := &config.Dcp{
		Metadata: config.Metadata{Type: config.MetadataTypeNoop},
		Checkpoint: config.Checkpoint{
			Type:      "manual",
			AutoReset: "earliest",
		},
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
	}
	cfg.Dcp.Group.Membership.Type = membership.StaticMembershipType
	cfg.Dcp.Group.Membership.MemberNumber = 1
	cfg.Dcp.Group.Membership.TotalMembers = 1
	cfg.Dcp.Group.Membership.RebalanceDelay = 15 * time.Millisecond

	seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](2)
	seqNos.Store(0, 10)
	seqNos.Store(1, 10)

	mc := &fullStreamMockClient{numVBuckets: 2, seqNos: seqNos}
	consumer := &recordingConsumer{ack: true}
	vbd := NewVBucketDiscovery(mc, cfg, 2, EventBus.New())
	meta := metadata.NewNoopMetadata(cfg, 2)

	st := NewStream(
		mc, meta, cfg, ver, bucketInfo, vbd, consumer,
		map[uint32]string{}, make(chan struct{}), models.DefaultEventHandler, tracing.NewTracerComponent(),
	).(*stream)
	return st, mc, consumer
}

func feedControlEvents(st *stream) {
	mkOff := func(seq uint64) *models.Offset {
		return &models.Offset{SnapshotMarker: &models.SnapshotMarker{}, SeqNo: seq}
	}
	st.listen(models.ListenerArgs{Event: models.DcpSeqNoAdvanced{
		DcpSeqNoAdvanced: &gocbcore.DcpSeqNoAdvanced{VbID: 0}, Offset: mkOff(8),
	}})
	st.listen(models.ListenerArgs{Event: models.DcpCollectionCreation{
		DcpCollectionCreation: &gocbcore.DcpCollectionCreation{VbID: 0}, Offset: mkOff(9),
	}})
	st.listen(models.ListenerArgs{Event: models.DcpCollectionDeletion{
		DcpCollectionDeletion: &gocbcore.DcpCollectionDeletion{VbID: 0}, Offset: mkOff(10),
	}})
	st.listen(models.ListenerArgs{Event: models.DcpCollectionFlush{
		DcpCollectionFlush: &gocbcore.DcpCollectionFlush{VbID: 0}, Offset: mkOff(11),
	}})
	st.listen(models.ListenerArgs{Event: models.DcpScopeCreation{
		DcpScopeCreation: &gocbcore.DcpScopeCreation{VbID: 0}, Offset: mkOff(12),
	}})
	st.listen(models.ListenerArgs{Event: models.DcpScopeDeletion{
		DcpScopeDeletion: &gocbcore.DcpScopeDeletion{VbID: 0}, Offset: mkOff(13),
	}})
	st.listen(models.ListenerArgs{Event: models.DcpCollectionModification{
		DcpCollectionModification: &gocbcore.DcpCollectionModification{VbID: 0}, Offset: mkOff(14),
	}})
	st.listen(models.ListenerArgs{Event: "unknown-event"})
}

func TestStream_OpenListenSaveAndClose(t *testing.T) {
	st, mc, consumer := newFullTestStream(couchbase.SrvVer720, &couchbase.BucketInfo{BucketType: "ephemeral"})
	st.config.RollbackMitigation.Disabled = false

	st.Open()
	if !st.IsOpen() || !st.isRollbackMitigationDisabled() {
		t.Fatal("expected stream to be open and rollback mitigation disabled for ephemeral bucket")
	}
	if st.config.RollbackMitigation.Disabled {
		t.Fatal("stream.Open must not mutate caller config.RollbackMitigation.Disabled")
	}
	if st.GetObservers().Count() != 2 || st.GetCheckpointMetric() == nil {
		t.Fatal("unexpected observers or checkpoint metric")
	}

	off := &models.Offset{
		SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 1, EndSeqNo: 20},
		VbUUID:         1,
		SeqNo:          5,
	}
	now := time.Now()

	st.listen(models.ListenerArgs{Event: models.DcpMutation{
		DcpMutation: &gocbcore.DcpMutation{VbID: 0, Key: []byte(helpers.Prefix + "meta")},
		Offset:      &models.Offset{SnapshotMarker: &models.SnapshotMarker{}, SeqNo: 2},
		EventTime:   now,
	}})
	st.listen(models.ListenerArgs{Event: models.DcpMutation{
		DcpMutation: &gocbcore.DcpMutation{VbID: 0, Key: []byte("doc-1")},
		Offset:      off,
		EventTime:   now,
	}})
	st.setOffset(0, &models.Offset{SnapshotMarker: &models.SnapshotMarker{}, SeqNo: 1}, true)
	st.setOffset(99, off, true)

	st.listen(models.ListenerArgs{Event: models.DcpDeletion{
		DcpDeletion: &gocbcore.DcpDeletion{VbID: 0, Key: []byte("doc-2")},
		Offset:      &models.Offset{SnapshotMarker: &models.SnapshotMarker{}, SeqNo: 6},
		EventTime:   now,
	}})
	st.listen(models.ListenerArgs{Event: models.DcpExpiration{
		DcpExpiration: &gocbcore.DcpExpiration{VbID: 0, Key: []byte("doc-3")},
		Offset:        &models.Offset{SnapshotMarker: &models.SnapshotMarker{}, SeqNo: 7},
		EventTime:     now,
	}})
	feedControlEvents(st)

	st.dispatchPersistSeqNo(&models.PersistSeqNo{VbID: 0, SeqNo: 14})
	st.dispatchPersistSeqNo(&models.PersistSeqNo{VbID: 99, SeqNo: 14})

	_, _, anyDirty := st.GetOffsets()
	if !anyDirty {
		t.Fatal("expected anyDirty to be true after Ack")
	}
	st.Save()
	_, _, anyDirty = st.GetOffsets()
	if anyDirty || len(consumer.events) != 3 {
		t.Fatalf("unexpected post-save state: anyDirty=%v events=%d", anyDirty, len(consumer.events))
	}

	mc.closeErr = errors.New("close err")
	st.Close(true)
	if st.IsOpen() {
		t.Fatal("expected stream closed")
	}
}

func TestStream_LegacyVersionCloseAndFullRebalance(t *testing.T) {
	// Version < 5.5.0 enables streamEndNotSupportedData sequential close path.
	st, mc, _ := newFullTestStream(&couchbase.Version{Major: 5, Minor: 0}, &couchbase.BucketInfo{})
	st.Open()
	mc.closeErr = errors.New("legacy close err")

	// Trigger rebalance and reset pending timer before it fires.
	st.config.Dcp.Group.Membership.RebalanceDelay = 40 * time.Millisecond
	st.Rebalance()
	st.Rebalance() // stops and resets pending rebalanceTimer

	// Wait for rebalance to complete and reopen stream.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		m, _ := st.GetMetric()
		if m.Rebalance >= 1 && st.IsOpen() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	m, _ := st.GetMetric()
	if m.Rebalance < 1 || !st.IsOpen() {
		t.Fatalf("rebalance did not finish: metric=%+v open=%v", m, st.IsOpen())
	}

	// Dynamic membership rebalance path (0 delay).
	st.config.Dcp.Group.Membership.Type = membership.DynamicMembershipType
	st.Rebalance()
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		m, _ = st.GetMetric()
		if m.Rebalance >= 2 && st.IsOpen() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if m.Rebalance < 2 {
		t.Fatalf("dynamic rebalance did not finish: %+v", m)
	}

	st.Close(true)
}

func TestStream_ReopenStreamRetriesAndPanics(t *testing.T) {
	st, mc, _ := newFullTestStream(couchbase.SrvVer720, &couchbase.BucketInfo{})
	st.reopenRetryDelay = time.Millisecond
	st.Open()
	defer st.Close(true)

	// Missing vbID returns error from openStream.
	if err := st.openStream(999); err == nil {
		t.Fatal("expected error opening missing vbID")
	}

	// Succeeds on 2nd attempt.
	var attempts atomic.Int32
	mc.onOpen = func(uint16, couchbase.Observer) error {
		if attempts.Add(1) == 1 {
			return errors.New("transient")
		}
		return nil
	}
	st.reopenStreamAtEpoch(0, nil, st.lifecycle, 0, 0)
	if attempts.Load() != 2 {
		t.Fatalf("expected 2 reopen attempts, got %d", attempts.Load())
	}

	// Aborts cleanly without panicking when lifecycle is marked closing during retries.
	closingLC := newStreamLifecycle()
	closingLC.markClosing()
	mc.onOpen = func(uint16, couchbase.Observer) error {
		return errors.New("permanent")
	}
	st.reopenStreamAtEpoch(0, nil, closingLC, 0, 0)

	// Exhausting all 5 retries while active panics.
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic after 5 failed reopen attempts")
		}
	}()
	st.reopenStreamAtEpoch(0, nil, st.lifecycle, 0, st.lifecycle.reopenEpoch[0])
}

type slowCheckpointMetadata struct {
	mu      sync.Mutex
	started chan struct{}
	release chan struct{}
	saves   []map[uint16]uint64
}

func (m *slowCheckpointMetadata) Save(state map[uint16]*models.CheckpointDocument, dirty map[uint16]bool, _ string) error {
	snapshot := map[uint16]uint64{}
	for vbID, doc := range state {
		if dirty[vbID] {
			snapshot[vbID] = doc.Checkpoint.SeqNo
		}
	}
	m.mu.Lock()
	first := len(m.saves) == 0
	m.saves = append(m.saves, snapshot)
	m.mu.Unlock()
	if first && m.started != nil {
		close(m.started)
		<-m.release
	}
	return nil
}

func (m *slowCheckpointMetadata) Load(vbIds []uint16, bucketUUID string) (
	*wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument], bool, error,
) {
	st := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](uint64(len(vbIds)))
	for _, vb := range vbIds {
		st.Store(vb, models.NewEmptyCheckpointDocument(bucketUUID))
	}
	return st, false, nil
}

func (m *slowCheckpointMetadata) Clear([]uint16) error { return nil }

func TestStream_DirtyOffsetTOCTOUAndControlEventsE2E(t *testing.T) {
	st, _, _ := newFullTestStream(couchbase.SrvVer720, &couchbase.BucketInfo{})
	slowMeta := &slowCheckpointMetadata{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	st.metadata = slowMeta
	st.Open()
	defer st.Close(true)

	// Control event (DcpSeqNoAdvanced) MUST mark anyDirtyOffset=true and persist.
	st.listen(models.ListenerArgs{Event: models.DcpSeqNoAdvanced{
		DcpSeqNoAdvanced: &gocbcore.DcpSeqNoAdvanced{VbID: 0},
		Offset:           &models.Offset{SnapshotMarker: &models.SnapshotMarker{}, VbUUID: 1, SeqNo: 10},
	}})

	saveDone := make(chan struct{})
	go func() {
		defer close(saveDone)
		st.Save()
	}()

	<-slowMeta.started

	// While Save(seqNo=10) is in flight, a newer event (seqNo=11) is acknowledged!
	st.listen(models.ListenerArgs{Event: models.DcpMutation{
		DcpMutation: &gocbcore.DcpMutation{VbID: 0, Key: []byte("doc")},
		Offset:      &models.Offset{SnapshotMarker: &models.SnapshotMarker{}, VbUUID: 1, SeqNo: 11},
		EventTime:   time.Now(),
	}})

	close(slowMeta.release)
	<-saveDone

	// vb 0 MUST STILL BE DIRTY because seqNo=11 arrived after seqNo=10 was snapshotted!
	_, _, anyDirty := st.GetOffsets()
	if !anyDirty {
		t.Fatal("dirty offset acknowledged during in-flight Save was silently lost")
	}

	st.Save()
	if len(slowMeta.saves) != 2 || slowMeta.saves[0][0] != 10 || slowMeta.saves[1][0] != 11 {
		t.Fatalf("expected two saves (10 then 11), got %+v", slowMeta.saves)
	}
}

func TestStream_CloseDuringPendingRebalanceAndLegacyCloseErrorNoDeadlock(t *testing.T) {
	// Rebalance followed immediately by terminal Close(true) must stop timer & never panic.
	st, _, _ := newFullTestStream(couchbase.SrvVer720, &couchbase.BucketInfo{})
	st.config.Dcp.Group.Membership.RebalanceDelay = 40 * time.Millisecond
	st.Open()
	st.Rebalance()
	st.Close(true)
	time.Sleep(80 * time.Millisecond)
	if st.IsOpen() {
		t.Fatal("rebalance timer reopened stream after terminal Close")
	}

	// Legacy < 5.5.0 mode must not deadlock if CloseStream returns an error without delivering End.
	legacy, mc, _ := newFullTestStream(&couchbase.Version{Major: 5, Minor: 0}, &couchbase.BucketInfo{})
	legacy.Open()
	mc.observers = nil // suppress End callback
	mc.closeErr = errors.New("legacy close failed")

	done := make(chan struct{})
	go func() {
		defer close(done)
		legacy.Close(true)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("legacy closeAllStreams deadlocked on CloseStream error")
	}
}

func TestStream_EphemeralObserverDoesNotDeadlockAndAsyncAckSafety(t *testing.T) {
	// C1 repro: Ephemeral bucket with default RollbackMitigation.Disabled=false must forward events immediately.
	st, _, consumer := newFullTestStream(couchbase.SrvVer720, &couchbase.BucketInfo{BucketType: "ephemeral"})
	st.config.RollbackMitigation.Disabled = false
	st.Open()
	defer st.Close(true)

	obs, ok := st.GetObservers().Load(0)
	if !ok {
		t.Fatal("expected observer for vb 0")
	}
	fwdDone := make(chan struct{})
	go func() {
		defer close(fwdDone)
		obs.SnapshotMarker(models.DcpSnapshotMarker{StartSeqNo: 1, EndSeqNo: 20})
		obs.Mutation(gocbcore.DcpMutation{VbID: 0, Key: []byte("eph-key"), SeqNo: 5, Cas: uint64(time.Now().UnixNano())})
	}()
	select {
	case <-fwdDone:
	case <-time.After(time.Second):
		t.Fatal("ephemeral bucket observer deadlocked in waitRollbackMitigation")
	}
	if len(consumer.events) != 1 {
		t.Fatalf("expected 1 forwarded event on ephemeral bucket, got %d", len(consumer.events))
	}
}

func TestStream_AsyncConsumerDefersControlOffsetAndRollbackDirtyTracking(t *testing.T) {
	// M1 repro: metadata/control events must NOT advance offsets past unacked async consumer mutations.
	st, _, _ := newFullTestStream(couchbase.SrvVer720, &couchbase.BucketInfo{})
	var pendingAck func()
	st.consumer = &asyncTestConsumer{onEvent: func(ctx *models.ListenerContext) {
		pendingAck = ctx.Ack
	}}
	st.Open()
	defer st.Close(true)

	st.listen(models.ListenerArgs{Event: models.DcpMutation{
		DcpMutation: &gocbcore.DcpMutation{VbID: 0, Key: []byte("user-doc")},
		Offset:      &models.Offset{SnapshotMarker: &models.SnapshotMarker{}, VbUUID: 1, SeqNo: 10},
		EventTime:   time.Now(),
	}})
	st.listen(models.ListenerArgs{Event: models.DcpSeqNoAdvanced{
		DcpSeqNoAdvanced: &gocbcore.DcpSeqNoAdvanced{VbID: 0},
		Offset:           &models.Offset{SnapshotMarker: &models.SnapshotMarker{}, VbUUID: 1, SeqNo: 12},
	}})

	offsets, _, _ := st.GetOffsets()
	if off, _ := offsets.Load(0); off.SeqNo >= 10 {
		t.Fatalf("control event jumped offset to %d before unacked user mutation 10 acked", off.SeqNo)
	}

	pendingAck()
	if off, _ := offsets.Load(0); off.SeqNo != 12 {
		t.Fatalf("after user mutation 10 acked, deferred control offset should advance to 12, got %d", off.SeqNo)
	}

	// M2 repro: unmarkSavedOffsets keeps vb dirty if a rollback lowered SeqNo with a new VbUUID.
	st.setOffset(0, &models.Offset{SnapshotMarker: &models.SnapshotMarker{}, VbUUID: 2, SeqNo: 5}, true)
	st.unmarkSavedOffsets(map[uint16]savedOffset{0: {vbUUID: 1, seqNo: 12}})
	_, dirty, anyDirty := st.GetOffsets()
	if d, _ := dirty.Load(0); !d || !anyDirty {
		t.Fatal("unmarkSavedOffsets cleared dirty flag across VbUUID rollback branch change")
	}
}

type asyncTestConsumer struct {
	onEvent func(*models.ListenerContext)
}

func (a *asyncTestConsumer) ConsumeEvent(ctx *models.ListenerContext) { a.onEvent(ctx) }
func (a *asyncTestConsumer) TrackOffset(uint16, *models.Offset)       {}

func TestStream_ConcurrentRebalanceAndStopPermanentlyNoWaitGroupRace(t *testing.T) {
	for range 10 {
		st, _, _ := newFullTestStream(couchbase.SrvVer720, &couchbase.BucketInfo{})
		st.config.Dcp.Group.Membership.RebalanceDelay = 5 * time.Millisecond
		st.Open()

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			st.Rebalance()
		}()
		go func() {
			defer wg.Done()
			st.StopPermanently(true)
		}()
		wg.Wait()
	}
}

func TestStream_ConcurrentOperations(t *testing.T) {
	st, _, _ := newFullTestStream(couchbase.SrvVer720, &couchbase.BucketInfo{})
	st.Open()

	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for i := range uint64(30) {
			st.listen(models.ListenerArgs{Event: models.DcpMutation{
				DcpMutation: &gocbcore.DcpMutation{VbID: 0, Key: []byte("k")},
				Offset:      &models.Offset{SnapshotMarker: &models.SnapshotMarker{}, SeqNo: i + 1},
				EventTime:   time.Now(),
			}})
		}
	}()
	go func() {
		defer wg.Done()
		for i := range uint64(30) {
			st.dispatchPersistSeqNo(&models.PersistSeqNo{VbID: 0, SeqNo: gocbcore.SeqNo(i)})
			_, _, _ = st.GetOffsets()
			_ = st.GetObservers()
			_, _ = st.GetMetric()
			_ = st.IsOpen()
			_ = st.GetCheckpointMetric()
		}
	}()
	go func() {
		defer wg.Done()
		for range 10 {
			st.Save()
			st.UnmarkDirtyOffsets()
		}
	}()
	wg.Wait()
	st.Close(true)
}

func TestStream_ActiveStreamStatus_NeverTornAcrossRebalance(t *testing.T) {
	st, _, _ := newFullTestStream(couchbase.SrvVer720, &couchbase.BucketInfo{})
	st.config.Dcp.Group.Membership.Type = "dynamic"

	if open, active, expected := st.ActiveStreamStatus(); open || active != 0 || expected != 0 {
		t.Fatalf("before Open: got (%v, %d, %d), want (false, 0, 0)", open, active, expected)
	}

	st.Open()
	if open, active, expected := st.ActiveStreamStatus(); !open || active != 2 || expected != 2 {
		t.Fatalf("after Open: got (%v, %d, %d), want (true, 2, 2)", open, active, expected)
	}

	stopPoll := make(chan struct{})
	errCh := make(chan string, 1)
	var pollWg sync.WaitGroup
	pollWg.Add(1)
	go func() {
		defer pollWg.Done()
		for {
			select {
			case <-stopPoll:
				return
			default:
				if open, active, expected := st.ActiveStreamStatus(); open && active < expected {
					select {
					case errCh <- "observed torn ActiveStreamStatus during rebalance":
					default:
					}
					return
				}
			}
		}
	}()

	for range 5 {
		st.Rebalance()
		time.Sleep(10 * time.Millisecond)
	}

	close(stopPoll)
	pollWg.Wait()
	select {
	case msg := <-errCh:
		t.Fatal(msg)
	default:
	}

	st.Close(true)
	if open, active, expected := st.ActiveStreamStatus(); open || active != 0 || expected != 0 {
		t.Fatalf("after Close: got (%v, %d, %d), want (false, 0, 0)", open, active, expected)
	}
}

type recordingSystemEventHandler struct {
	mu          sync.Mutex
	order       []string
	createdCols []models.DcpCollectionCreation
	deletedCols []models.DcpCollectionDeletion
	flushedCols []models.DcpCollectionFlush
	modCols     []models.DcpCollectionModification
	createdSc   []models.DcpScopeCreation
	deletedSc   []models.DcpScopeDeletion
}

func (h *recordingSystemEventHandler) OnCollectionCreated(ev models.DcpCollectionCreation) {
	h.mu.Lock()
	h.order = append(h.order, "cc:"+ev.ScopeName+"."+ev.CollectionName)
	h.createdCols = append(h.createdCols, ev)
	h.mu.Unlock()
}

func (h *recordingSystemEventHandler) OnCollectionDeleted(ev models.DcpCollectionDeletion) {
	h.mu.Lock()
	h.order = append(h.order, "cd:"+ev.ScopeName+"."+ev.CollectionName)
	h.deletedCols = append(h.deletedCols, ev)
	h.mu.Unlock()
}

func (h *recordingSystemEventHandler) OnCollectionFlushed(ev models.DcpCollectionFlush) {
	h.mu.Lock()
	h.order = append(h.order, "cf:"+ev.ScopeName+"."+ev.CollectionName)
	h.flushedCols = append(h.flushedCols, ev)
	h.mu.Unlock()
}

func (h *recordingSystemEventHandler) OnCollectionModified(ev models.DcpCollectionModification) {
	h.mu.Lock()
	h.order = append(h.order, "cm:"+ev.ScopeName+"."+ev.CollectionName)
	h.modCols = append(h.modCols, ev)
	h.mu.Unlock()
}

func (h *recordingSystemEventHandler) OnScopeCreated(ev models.DcpScopeCreation) {
	h.mu.Lock()
	h.order = append(h.order, "sc:"+ev.ScopeName)
	h.createdSc = append(h.createdSc, ev)
	h.mu.Unlock()
}

func (h *recordingSystemEventHandler) OnScopeDeleted(ev models.DcpScopeDeletion) {
	h.mu.Lock()
	h.order = append(h.order, "sd:"+ev.ScopeName)
	h.deletedSc = append(h.deletedSc, ev)
	h.mu.Unlock()
}

func TestStream_SystemEventHandler_DeduplicatedOrderedAndFilterEmpty(t *testing.T) {
	st, mc, _ := newFullTestStream(couchbase.SrvVer720, &couchbase.BucketInfo{})
	st.config.ScopeName = config.WildcardScopeName
	reg, err := couchbase.NewCollectionRegistry(st.config, &gocbcore.Manifest{UID: 1}, nil)
	if err != nil {
		t.Fatal(err)
	}
	handler := &recordingSystemEventHandler{}
	st.SetCollectionRegistry(reg)
	st.SetSystemEventHandler(handler)
	st.Open()

	mkOff := func(seq uint64) *models.Offset {
		return &models.Offset{SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 1, EndSeqNo: 20}, SeqNo: seq}
	}

	// Emit each system event across BOTH vBuckets (vb 0 and vb 1) with identical ManifestUIDs.
	for _, vb := range []uint16{0, 1} {
		st.listen(models.ListenerArgs{Event: models.DcpScopeCreation{
			DcpScopeCreation: &gocbcore.DcpScopeCreation{VbID: vb, ManifestUID: 2, ScopeID: 8, Key: []byte("shop")},
			Offset:           mkOff(1),
		}})
		st.listen(models.ListenerArgs{Event: models.DcpCollectionCreation{
			DcpCollectionCreation: &gocbcore.DcpCollectionCreation{
				VbID: vb, ManifestUID: 3, ScopeID: 8, CollectionID: 12, Ttl: 60, Key: []byte("orders"),
			},
			Offset: mkOff(2),
		}})
		st.listen(models.ListenerArgs{Event: models.DcpCollectionModification{
			DcpCollectionModification: &gocbcore.DcpCollectionModification{VbID: vb, ManifestUID: 4, CollectionID: 12, Ttl: 120},
			Offset:                    mkOff(3),
		}})
		st.listen(models.ListenerArgs{Event: models.DcpCollectionFlush{
			DcpCollectionFlush: &gocbcore.DcpCollectionFlush{VbID: vb, ManifestUID: 5, CollectionID: 12},
			Offset:             mkOff(4),
		}})
		st.listen(models.ListenerArgs{Event: models.DcpCollectionDeletion{
			DcpCollectionDeletion: &gocbcore.DcpCollectionDeletion{VbID: vb, ManifestUID: 6, ScopeID: 8, CollectionID: 12},
			Offset:                mkOff(5),
		}})
		st.listen(models.ListenerArgs{Event: models.DcpScopeDeletion{
			DcpScopeDeletion: &gocbcore.DcpScopeDeletion{VbID: vb, ManifestUID: 7, ScopeID: 8},
			Offset:           mkOff(6),
		}})
	}

	// ErrDCPStreamFilterEmpty must be handled cleanly without spawning reopenStream.
	openBefore := mc.openCalls.Load()
	st.listenEnd(models.DcpStreamEndContext{
		Event: models.DcpStreamEnd{VbID: 0},
		Err:   gocbcore.ErrDCPStreamFilterEmpty,
	}, st.lifecycle)
	if mc.openCalls.Load() != openBefore {
		t.Fatal("ErrDCPStreamFilterEmpty unexpectedly triggered reopenStream")
	}
	if got := st.activeStreams.Load(); got != 1 {
		t.Fatalf("activeStreams = %d after ErrDCPStreamFilterEmpty on 1 of 2 vbs, want 1", got)
	}

	// Close drains all queued system event callbacks deterministically.
	st.Close(true)

	want := []string{"sc:shop", "cc:shop.orders", "cm:shop.orders", "cf:shop.orders", "cd:shop.orders", "sd:shop"}
	if len(handler.order) != len(want) {
		t.Fatalf("got %d callbacks %v, want %v", len(handler.order), handler.order, want)
	}
	for i := range want {
		if handler.order[i] != want[i] {
			t.Fatalf("callback[%d] = %q, want %q (all: %v)", i, handler.order[i], want[i], handler.order)
		}
	}
	if m := st.GetCollectionMetric(); m == nil || m.ManifestUID != 7 || m.CollectionCreated != 1 || m.ScopeDeleted != 1 {
		t.Fatalf("unexpected collection metric: %+v", m)
	}
}

func TestStream_CloseSkipsCloseStreamWhenAllStreamsEnded(t *testing.T) {
	for _, tc := range []struct {
		name string
		ver  *couchbase.Version
	}{
		{name: "modern", ver: couchbase.SrvVer720},
		{name: "legacy", ver: &couchbase.Version{Major: 5, Minor: 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, mc, _ := newFullTestStream(tc.ver, &couchbase.BucketInfo{})
			st.Open()
			for vbID := range uint16(2) {
				st.listenEnd(models.DcpStreamEndContext{Event: models.DcpStreamEnd{VbID: vbID}}, st.lifecycle)
			}
			st.Close(true)
			if got := mc.closeCalls.Load(); got != 0 {
				t.Fatalf("expected 0 CloseStream calls after all streams already ended, got %d", got)
			}
		})
	}

	// If some streams are still active, Close must still invoke CloseStream.
	st, mc, _ := newFullTestStream(couchbase.SrvVer720, &couchbase.BucketInfo{})
	st.Open()
	st.listenEnd(models.DcpStreamEndContext{Event: models.DcpStreamEnd{VbID: 0}}, st.lifecycle)
	st.Close(true)
	if got := mc.closeCalls.Load(); got == 0 {
		t.Fatal("expected CloseStream calls while active streams remain")
	}
}

func TestStream_CloseStreamErrorSeverity(t *testing.T) {
	t.Cleanup(func() { logger.InitDefaultLogger(logger.INFO) })

	cases := []struct {
		name      string
		err       error
		wantLevel string
	}{
		{
			name:      "key_enoent_kv_error",
			err:       &gocbcore.KeyValueError{InnerError: gocbcore.ErrDocumentNotFound, StatusCode: 1},
			wantLevel: "DEBUG",
		},
		{name: "dcp_stream_closed", err: gocbcore.ErrDCPStreamClosed, wantLevel: "DEBUG"},
		{name: "shutdown", err: gocbcore.ErrShutdown, wantLevel: "DEBUG"},
		{name: "socket_closed", err: gocbcore.ErrSocketClosed, wantLevel: "DEBUG"},
		{name: "socket_closed_by_client", err: gocbcore.ErrSocketClosedByClient, wantLevel: "DEBUG"},
		{name: "request_canceled", err: gocbcore.ErrRequestCanceled, wantLevel: "DEBUG"},
		{name: "unexpected_timeout", err: gocbcore.ErrTimeout, wantLevel: "WARN"},
		{name: "unexpected_generic", err: errors.New("boom"), wantLevel: "WARN"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			logger.Set(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))

			logCloseStreamError("cannot close stream", 42, tc.err)

			var entry map[string]any
			if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
				t.Fatalf("unmarshal log line %q: %v", buf.String(), err)
			}
			if got := entry["level"]; got != tc.wantLevel {
				t.Fatalf("log level for %s = %v, want %s (raw: %s)", tc.name, got, tc.wantLevel, buf.String())
			}
		})
	}
}

func TestStream_OSOSnapshot_SyncMidSnapshotAndCompletion(t *testing.T) {
	st, _, rec := newFullTestStream(couchbase.SrvVer720, &couchbase.BucketInfo{})
	st.Open()
	defer st.Close(true)

	obs, ok := st.observers.Load(0)
	if !ok || obs == nil {
		t.Fatal("missing observer for vbID 0")
	}
	obs.SetVbUUID(77)
	nowCas := uint64(time.Now().UnixNano())

	obs.OSOSnapshot(gocbcore.DcpOSOSnapshot{VbID: 0, SnapshotType: models.OSOSnapshotStart})
	obs.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 80, Cas: nowCas, Key: []byte("k1")})
	obs.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 12, Cas: nowCas, Key: []byte("k2")})
	obs.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 90, Cas: nowCas, Key: []byte(helpers.Prefix + "meta")})
	obs.SeqNoAdvanced(gocbcore.DcpSeqNoAdvanced{VbID: 0, SeqNo: 100})

	// Before OSOSnapshotEnd, even though mutations were acked and SeqNoAdvanced arrived,
	// the resumable offset MUST stay at Y=0 so mid-OSO restart/disconnect never loses lower seqNos.
	if off, _ := st.offsets.Load(0); off.SeqNo != 0 {
		t.Fatalf("offset advanced mid-OSO snapshot: got SeqNo=%d, want 0", off.SeqNo)
	}
	rec.mu.Lock()
	gotEvents := len(rec.events)
	rec.mu.Unlock()
	if gotEvents != 2 {
		t.Fatalf("expected 2 user events delivered mid-OSO, got %d", gotEvents)
	}

	// Upon OSOSnapshotEnd, offset advances atomically to X=100 with snapshot [100, 100].
	obs.OSOSnapshot(gocbcore.DcpOSOSnapshot{VbID: 0, SnapshotType: models.OSOSnapshotEnd})
	off, _ := st.offsets.Load(0)
	if off.SeqNo != 100 || off.VbUUID != 77 || off.StartSeqNo != 100 || off.EndSeqNo != 100 {
		t.Fatalf("unexpected post-OSO offset: %+v (snap=%+v)", off, off.SnapshotMarker)
	}
	if dirty, _ := st.dirtyOffsets.Load(0); !dirty {
		t.Fatal("expected vbID 0 marked dirty after OSO completion")
	}
}

func TestStream_OSOSnapshot_AsyncDefersEndUntilAllOSOItemsAcked(t *testing.T) {
	var ctxs []*models.ListenerContext
	st, _, _ := newFullTestStream(couchbase.SrvVer720, &couchbase.BucketInfo{})
	st.consumer = &asyncTestConsumer{
		onEvent: func(ctx *models.ListenerContext) {
			ctxs = append(ctxs, ctx)
		},
	}
	st.Open()
	defer st.Close(true)

	obs, _ := st.observers.Load(0)
	obs.SetVbUUID(88)
	nowCas := uint64(time.Now().UnixNano())

	obs.OSOSnapshot(gocbcore.DcpOSOSnapshot{VbID: 0, SnapshotType: models.OSOSnapshotStart})
	obs.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 50, Cas: nowCas, Key: []byte("a")})
	obs.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 10, Cas: nowCas, Key: []byte("b")})
	obs.SeqNoAdvanced(gocbcore.DcpSeqNoAdvanced{VbID: 0, SeqNo: 75})
	obs.OSOSnapshot(gocbcore.DcpOSOSnapshot{VbID: 0, SnapshotType: models.OSOSnapshotEnd})

	if len(ctxs) != 2 {
		t.Fatalf("expected 2 unacked OSO contexts, got %d", len(ctxs))
	}
	if off, _ := st.offsets.Load(0); off.SeqNo != 0 {
		t.Fatalf("offset advanced before OSO items acked: got %d, want 0", off.SeqNo)
	}

	// Acking only the first OSO item must still hold offset at 0 until the second is acked.
	ctxs[0].Ack()
	if off, _ := st.offsets.Load(0); off.SeqNo != 0 {
		t.Fatalf("offset advanced with 1 OSO item still unacked: got %d, want 0", off.SeqNo)
	}

	// Acking the final OSO item commits the deferred OSO end offset (75).
	ctxs[1].Ack()
	off, _ := st.offsets.Load(0)
	if off.SeqNo != 75 || off.VbUUID != 88 || off.StartSeqNo != 75 || off.EndSeqNo != 75 {
		t.Fatalf("expected deferred OSO end offset 75 after final ack, got %+v (snap=%+v)", off, off.SnapshotMarker)
	}
}

func TestStream_OSOSnapshot_DisconnectMidSnapshotResumesFromY(t *testing.T) {
	st, _, _ := newFullTestStream(couchbase.SrvVer720, &couchbase.BucketInfo{})
	st.Open()
	defer st.Close(true)

	obs, _ := st.observers.Load(0)
	obs.SetVbUUID(99)
	nowCas := uint64(time.Now().UnixNano())

	obs.OSOSnapshot(gocbcore.DcpOSOSnapshot{VbID: 0, SnapshotType: models.OSOSnapshotStart})
	obs.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 60, Cas: nowCas, Key: []byte("k1")})
	obs.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 20, Cas: nowCas, Key: []byte("k2")})

	// Simulate abrupt disconnect before OSOSnapshotEnd.
	obs.End(models.DcpStreamEnd{VbID: 0}, errors.New("connection reset"))

	off, _ := st.offsets.Load(0)
	if off.SeqNo != 0 {
		t.Fatalf("after mid-OSO disconnect offset must stay at Y=0 for safe resume, got %d", off.SeqNo)
	}
}

func TestStream_LatencyClampUnackedAndStreamEndMetrics(t *testing.T) {
	st, _, _ := newFullTestStream(couchbase.SrvVer720, &couchbase.BucketInfo{})
	var heldCtxs []*models.ListenerContext
	st.consumer = &asyncTestConsumer{
		onEvent: func(ctx *models.ListenerContext) {
			heldCtxs = append(heldCtxs, ctx)
		},
	}
	st.Open()
	defer st.Close(true)

	// Zero and future EventTime clamp DcpLatency to 0; UnackedEvents tracks in-flight events.
	st.waitAndForward(models.DcpMutation{}, tracing.RequestSpanContext{}, &models.Offset{SeqNo: 1}, 0, time.Time{}, []byte("k0"), false)
	st.waitAndForward(
		models.DcpMutation{}, tracing.RequestSpanContext{}, &models.Offset{SeqNo: 2}, 0, time.Now().Add(time.Minute), []byte("k1"), false,
	)
	if m, _ := st.GetMetric(); m.DcpLatency != 0 || m.UnackedEvents != 2 {
		t.Fatalf("expected DcpLatency=0 UnackedEvents=2, got %+v", m)
	}
	for _, ctx := range heldCtxs {
		ctx.Ack()
	}
	if m, _ := st.GetMetric(); m.UnackedEvents != 0 {
		t.Fatalf("expected UnackedEvents=0 after Ack, got %+v", m)
	}

	// OSO snapshot end + organic stream end counters (ignoring closing lifecycle).
	obs0, _ := st.observers.Load(0)
	obs0.OSOSnapshot(gocbcore.DcpOSOSnapshot{VbID: 0, SnapshotType: models.OSOSnapshotEnd})

	lc := newStreamLifecycle()
	lc.activeStreams.Store(4)
	st.listenEnd(models.DcpStreamEndContext{Event: models.DcpStreamEnd{VbID: 0}, Err: nil}, lc)
	st.listenEnd(models.DcpStreamEndContext{Event: models.DcpStreamEnd{VbID: 0}, Err: gocbcore.ErrDCPStreamClosed}, lc)
	st.listenEnd(models.DcpStreamEndContext{Event: models.DcpStreamEnd{VbID: 0}, Err: gocbcore.ErrDCPStreamFilterEmpty}, lc)
	st.listenEnd(models.DcpStreamEndContext{Event: models.DcpStreamEnd{VbID: 0}, Err: errors.New("server reset")}, lc)
	lc.markClosing()
	st.listenEnd(models.DcpStreamEndContext{Event: models.DcpStreamEnd{VbID: 0}, Err: gocbcore.ErrDCPStreamClosed}, lc)
	lc.wg.Wait()

	m, _ := st.GetMetric()
	if m.OSOSnapshots != 1 || m.StreamEndOk != 1 || m.StreamEndClosed != 1 || m.StreamEndFilterEmpty != 1 || m.StreamEndError != 1 {
		t.Fatalf("unexpected OSO/stream end counters: %+v", m)
	}
}

func emitSampleObserverEvents(obs couchbase.Observer, startSeq uint64) {
	obs.SnapshotMarker(models.DcpSnapshotMarker{StartSeqNo: startSeq, EndSeqNo: startSeq + 10})
	nowCas := uint64(time.Now().UnixNano())
	obs.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: startSeq + 1, Cas: nowCas, Key: []byte("m1")})
	obs.Deletion(gocbcore.DcpDeletion{VbID: 0, SeqNo: startSeq + 2, Cas: nowCas, Key: []byte("d1")})
	obs.Expiration(gocbcore.DcpExpiration{VbID: 0, SeqNo: startSeq + 3, Cas: nowCas, Key: []byte("e1")})
}

func TestStream_CountersMonotonicAcrossRebalance(t *testing.T) {
	st, _, _ := newFullTestStream(couchbase.SrvVer720, &couchbase.BucketInfo{})
	meta := &fakeCheckpointMetadata{
		loadState: wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](2),
	}
	meta.loadState.Store(0, models.NewEmptyCheckpointDocument(""))
	meta.loadState.Store(1, models.NewEmptyCheckpointDocument(""))
	st.metadata = meta
	st.Open()
	defer st.Close(true)

	obs0, _ := st.observers.Load(0)
	emitSampleObserverEvents(obs0, 1)

	meta.saveErr = errors.New("boom")
	st.Save()
	meta.saveErr = nil
	st.Save()
	if cm := st.GetCheckpointMetric(); cm.SaveSuccess != 1 || cm.SaveError != 1 {
		t.Fatalf("pre-rebalance checkpoint metrics unexpected: %+v", cm)
	}

	st.config.Dcp.Group.Membership.RebalanceDelay = 25 * time.Millisecond
	st.Rebalance()
	if m, _ := st.GetMetric(); !m.Rebalancing {
		t.Fatal("expected Rebalancing=true while rebalance delay is active")
	}
	if cm := st.GetCheckpointMetric(); cm.SaveSuccess < 1 || cm.SaveError < 1 {
		t.Fatalf("checkpoint counters dropped during rebalance: %+v", cm)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if m, _ := st.GetMetric(); m.Rebalance >= 1 && !m.Rebalancing && st.IsOpen() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	obs0After, _ := st.observers.Load(0)
	emitSampleObserverEvents(obs0After, 5)
	if om := obs0After.GetMetrics(); om.TotalMutations != 2 || om.TotalDeletions != 2 || om.TotalExpirations != 2 {
		t.Fatalf("observer counters reset across rebalance: got %+v, want (2,2,2)", om)
	}

	st.Save()
	if cm := st.GetCheckpointMetric(); cm.SaveSuccess < 2 || cm.SaveError != 1 {
		t.Fatalf("checkpoint counters did not accumulate across rebalance: %+v", cm)
	}
}

func TestStream_OnStreamOpenSyncsVbUUIDAndRollbackOffsets(t *testing.T) {
	st, _, _ := newFullTestStream(couchbase.SrvVer720, &couchbase.BucketInfo{})
	meta := &fakeCheckpointMetadata{
		loadState: wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](2),
	}
	meta.loadState.Store(0, models.NewEmptyCheckpointDocument(""))
	meta.loadState.Store(1, models.NewEmptyCheckpointDocument(""))
	st.metadata = meta
	st.Open()
	defer st.Close(true)

	// 1. Non-rollback open populates empty (0, 0) offset's VbUUID without marking dirty.
	st.onStreamOpen(couchbase.StreamOpenResult{VbID: 0, VbUUID: 111, SeqNo: 0, RolledBack: false})
	if off, _ := st.offsets.Load(0); off.VbUUID != 111 || off.SeqNo != 0 {
		t.Fatalf("expected VbUUID=111 SeqNo=0 after initial open, got %+v", off)
	}
	if _, _, anyDirty := st.GetOffsets(); anyDirty {
		t.Fatal("non-rollback initial open on earliest must not mark dirty")
	}

	// 2. Advance vb 0 to (VbUUID=111, SeqNo=500), then simulate same-VbUUID rollback to SeqNo=300.
	st.setOffset(0, &models.Offset{SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 1, EndSeqNo: 500}, VbUUID: 111, SeqNo: 500}, true)
	st.Save()
	st.onStreamOpen(couchbase.StreamOpenResult{VbID: 0, VbUUID: 111, SeqNo: 300, RolledBack: true})
	if off, _ := st.offsets.Load(0); off.VbUUID != 111 || off.SeqNo != 300 || off.StartSeqNo != 300 || off.EndSeqNo != 300 {
		t.Fatalf("expected rollback reset to (111, 300), got %+v", off)
	}
	// Rollback must mark dirty and persist even if no further events arrive.
	st.Save()
	if saved := meta.savedDump[0]; saved == nil || saved.Checkpoint.SeqNo != 300 || saved.Checkpoint.VbUUID != 111 {
		t.Fatalf("expected persisted post-rollback checkpoint (111, 300), got %+v", saved)
	}
	// Post-rollback events (301 < old 500) on same VbUUID must advance normally.
	st.setOffset(0, &models.Offset{SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 301, EndSeqNo: 350}, VbUUID: 111, SeqNo: 301}, true)
	if off, _ := st.offsets.Load(0); off.SeqNo != 301 {
		t.Fatalf("expected post-rollback seqNo 301 to advance, got %+v", off)
	}
}

func TestStream_AsyncOutOfOrderAckAcrossFailoverEpochDoesNotRegress(t *testing.T) {
	st, _, _ := newFullTestStream(couchbase.SrvVer720, &couchbase.BucketInfo{})
	var held []*models.ListenerContext
	st.consumer = &asyncTestConsumer{onEvent: func(ctx *models.ListenerContext) { held = append(held, ctx) }}
	st.Open()
	defer st.Close(true)

	obs0, _ := st.observers.Load(0)
	nowCas := uint64(time.Now().UnixNano())

	// Event from pre-failover epoch U1=100 is dispatched asynchronously before failover.
	obs0.SetVbUUID(100)
	obs0.(couchbase.FailoverLogAware).SetFailoverLog([]gocbcore.FailoverEntry{
		{VbUUID: 100, SeqNo: 0},
	})
	obs0.SnapshotMarker(models.DcpSnapshotMarker{StartSeqNo: 1, EndSeqNo: 500})
	obs0.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 499, Cas: nowCas, Key: []byte("old-epoch")})

	// Failover reopens the stream on U2=200 with newest-first failover log [{200, 500}, {100, 0}].
	obs0.SetVbUUID(200)
	obs0.(couchbase.FailoverLogAware).SetFailoverLog([]gocbcore.FailoverEntry{
		{VbUUID: 200, SeqNo: 500},
		{VbUUID: 100, SeqNo: 0},
	})
	obs0.SnapshotMarker(models.DcpSnapshotMarker{StartSeqNo: 500, EndSeqNo: 600})
	obs0.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 500, Cas: nowCas, Key: []byte("new-epoch")})

	if len(held) != 2 {
		t.Fatalf("expected 2 events, got %d", len(held))
	}
	// Ack newer epoch (200, 500) first, then older ancestor epoch (100, 499).
	held[1].Ack()
	held[0].Ack()

	off, _ := st.offsets.Load(0)
	if off.VbUUID != 200 || off.SeqNo != 500 {
		t.Fatalf("out-of-order Ack across failover epochs regressed offset: got %+v, want (200, 500)", off)
	}
}

type contextStreamMockClient struct {
	*fullStreamMockClient
	onOpenCtx func(ctx context.Context, vbID uint16) error
}

func (c *contextStreamMockClient) OpenStreamWithContext(
	ctx context.Context,
	vbID uint16,
	_ map[uint32]string,
	_ *models.Offset,
	_ couchbase.Observer,
) error {
	if c.onOpenCtx != nil {
		return c.onOpenCtx(ctx, vbID)
	}
	return nil
}

func (c *contextStreamMockClient) OpenStreamWithFilterContext(
	ctx context.Context,
	vbID uint16,
	_ couchbase.StreamFilter,
	_ *models.Offset,
	_ couchbase.Observer,
) error {
	if c.onOpenCtx != nil {
		return c.onOpenCtx(ctx, vbID)
	}
	return nil
}

func TestStream_ReopenStreamSurvivesFailoverWindow(t *testing.T) {
	st, baseClient, _ := newFullTestStream(couchbase.SrvVer720, &couchbase.BucketInfo{})
	ctxClient := &contextStreamMockClient{fullStreamMockClient: baseClient}
	st.client = ctxClient
	st.reopenRetryDelay = time.Millisecond
	st.Open()
	defer st.Close(true)

	// Default retry budget survives more than the old 5-retry cap during failover windows.
	var attempts atomic.Int32
	ctxClient.onOpenCtx = func(_ context.Context, _ uint16) error {
		if attempts.Add(1) <= 8 {
			return gocbcore.ErrSocketClosed
		}
		return nil
	}
	st.reopenStreamAtEpoch(0, nil, st.lifecycle, 0, 0)
	if attempts.Load() != 9 {
		t.Fatalf("expected reopenStream to succeed on attempt 9, got %d", attempts.Load())
	}
}

func TestStream_OpenAndReopenCancelOnLifecycleClose(t *testing.T) {
	st, baseClient, _ := newFullTestStream(couchbase.SrvVer720, &couchbase.BucketInfo{})
	ctxClient := &contextStreamMockClient{fullStreamMockClient: baseClient}
	st.client = ctxClient
	st.reopenRetryDelay = time.Millisecond
	st.Open()
	defer st.Close(true)

	// 1. Marking lifecycle closing cancels an in-flight OpenStreamWithContext immediately.
	started := make(chan struct{}, 1)
	ctxClient.onOpenCtx = func(ctx context.Context, _ uint16) error {
		select {
		case started <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return ctx.Err()
	}

	lc := newStreamLifecycle()
	done := make(chan struct{})
	go func() {
		defer close(done)
		st.reopenStreamAtEpoch(0, nil, lc, 0, 0)
	}()

	<-started
	lc.markClosing()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("reopenStream did not cancel in-flight OpenStreamWithContext promptly")
	}

	// 2. openAllStreams cancelled while closing does not panic.
	lc2 := newStreamLifecycle()
	started2 := make(chan struct{}, 2)
	ctxClient.onOpenCtx = func(ctx context.Context, _ uint16) error {
		started2 <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	}
	allDone := make(chan struct{})
	go func() {
		defer close(allDone)
		st.openAllStreams([]uint16{0, 1}, lc2)
	}()
	<-started2
	<-started2
	lc2.markClosing()

	select {
	case <-allDone:
	case <-time.After(time.Second):
		t.Fatal("openAllStreams did not abort promptly when lifecycle closed")
	}
}

type resyncStreamMockClient struct {
	*fullStreamMockClient
	mu         sync.Mutex
	openCount  int
	closeCount int
	onOpen     func(ctx context.Context, vbID uint16, off *models.Offset, obs couchbase.Observer) error
	onClose    func(ctx context.Context, vbID uint16) error
}

func (c *resyncStreamMockClient) OpenStreamWithContext(
	ctx context.Context,
	vbID uint16,
	_ map[uint32]string,
	off *models.Offset,
	obs couchbase.Observer,
) error {
	return c.handleOpen(ctx, vbID, off, obs)
}

func (c *resyncStreamMockClient) OpenStreamWithFilterContext(
	ctx context.Context,
	vbID uint16,
	_ couchbase.StreamFilter,
	off *models.Offset,
	obs couchbase.Observer,
) error {
	return c.handleOpen(ctx, vbID, off, obs)
}

func (c *resyncStreamMockClient) handleOpen(ctx context.Context, vbID uint16, off *models.Offset, obs couchbase.Observer) error {
	c.fullStreamMockClient.mu.Lock()
	if c.observers == nil {
		c.observers = map[uint16]couchbase.Observer{}
	}
	c.observers[vbID] = obs
	c.fullStreamMockClient.mu.Unlock()

	c.mu.Lock()
	c.openCount++
	fn := c.onOpen
	c.mu.Unlock()
	if fn != nil {
		return fn(ctx, vbID, off, obs)
	}
	return nil
}

func (c *resyncStreamMockClient) CloseStreamWithContext(ctx context.Context, vbID uint16) error {
	c.mu.Lock()
	c.closeCount++
	fn := c.onClose
	c.mu.Unlock()
	if fn != nil {
		return fn(ctx, vbID)
	}
	return nil
}

func setupBranchResyncStream() (*stream, *[]string, *sync.Mutex, *models.Offset, chan uint16) {
	st, baseClient, _ := newFullTestStream(couchbase.SrvVer720, &couchbase.BucketInfo{})
	st.reopenRetryDelay = time.Millisecond

	var (
		mu         sync.Mutex
		delivered  []string
		reopenOff  models.Offset
		reopenedCh = make(chan uint16, 4)
		obsByVb    = make(map[uint16]couchbase.Observer)
		openSeq    = make(map[uint16]int)
	)
	st.consumer = &asyncTestConsumer{
		onEvent: func(ctx *models.ListenerContext) {
			if m, ok := ctx.Event.(models.DcpMutation); ok {
				mu.Lock()
				delivered = append(delivered, string(m.Key))
				mu.Unlock()
			}
			ctx.Ack()
		},
	}

	mockClient := &resyncStreamMockClient{fullStreamMockClient: baseClient}
	mockClient.onOpen = func(_ context.Context, vbID uint16, off *models.Offset, obs couchbase.Observer) error {
		mu.Lock()
		obsByVb[vbID] = obs
		openSeq[vbID]++
		n := openSeq[vbID]
		if vbID == 0 && n > 1 && off != nil {
			reopenOff = *off
		}
		mu.Unlock()
		if vbID == 0 && n > 1 {
			obs.SetVbUUID(200)
			reopenedCh <- vbID
		} else {
			obs.SetVbUUID(100)
		}
		return nil
	}
	mockClient.onClose = func(_ context.Context, vbID uint16) error {
		mu.Lock()
		obs := obsByVb[vbID]
		mu.Unlock()
		if obs != nil {
			go obs.End(models.DcpStreamEnd{VbID: vbID}, gocbcore.ErrDCPStreamClosed)
		}
		return nil
	}
	st.client = mockClient
	return st, &delivered, &mu, &reopenOff, reopenedCh
}

func TestStream_BranchInvalidationResyncsStaleUUIDStreamWithoutDataLoss(t *testing.T) {
	st, delivered, mu, reopenOff, reopenedCh := setupBranchResyncStream()
	st.Open()
	defer st.Close(true)

	obs0, _ := st.observers.Load(0)
	obs0.SetPersistSeqNo(1)
	obs0.SnapshotMarker(models.DcpSnapshotMarker{VbID: 0, StartSeqNo: 0, EndSeqNo: 1})
	obs0.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 1, Key: []byte("doc-w1"), Cas: uint64(time.Now().UnixNano())})

	// RollbackMitigation observes new failover branch U2=200 while vb 0 still has stale U1=100.
	st.dispatchPersistSeqNo(&models.PersistSeqNo{VbID: 0, VbUUID: 200, SeqNo: 2})

	select {
	case <-reopenedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for branch-invalidated stream to resync and reopen on U2=200")
	}

	if got := st.activeStreams.Load(); got != 2 {
		t.Fatalf("activeStreams = %d, want 2 after resync reopen", got)
	}
	select {
	case <-st.stopCh:
		t.Fatal("resync CloseStream unexpectedly triggered terminal stream stop")
	default:
	}

	obs0.SnapshotMarker(models.DcpSnapshotMarker{VbID: 0, StartSeqNo: 2, EndSeqNo: 2})
	obs0.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 2, Key: []byte("doc-w2"), Cas: uint64(time.Now().UnixNano())})

	mu.Lock()
	defer mu.Unlock()
	if reopenOff.VbUUID != 100 || reopenOff.SeqNo != 1 {
		t.Fatalf("expected resync reopen to resume from (VbUUID=100, SeqNo=1), got %+v", reopenOff)
	}
	if len(*delivered) != 2 || (*delivered)[0] != "doc-w1" || (*delivered)[1] != "doc-w2" {
		t.Fatalf("unexpected delivered docs: %v", *delivered)
	}
	off0, _ := st.offsets.Load(0)
	if off0 == nil || off0.VbUUID != 200 || off0.SeqNo != 2 {
		t.Fatalf("expected vb 0 offset (VbUUID=200, SeqNo=2), got %+v", off0)
	}
}

func TestStream_BranchInvalidationResyncSkipsAlreadyReopenedAndRetriesOnCloseError(t *testing.T) {
	st, baseClient, _ := newFullTestStream(couchbase.SrvVer720, &couchbase.BucketInfo{})
	st.reopenRetryDelay = time.Millisecond

	var (
		mu            sync.Mutex
		obsByVb       = make(map[uint16]couchbase.Observer)
		closeAttempts atomic.Int32
		reopenedCh    = make(chan struct{}, 2)
	)
	mockClient := &resyncStreamMockClient{fullStreamMockClient: baseClient}
	mockClient.onOpen = func(_ context.Context, vbID uint16, _ *models.Offset, obs couchbase.Observer) error {
		mu.Lock()
		obsByVb[vbID] = obs
		mu.Unlock()
		if closeAttempts.Load() == 0 {
			obs.SetVbUUID(100)
		} else {
			obs.SetVbUUID(200)
			select {
			case reopenedCh <- struct{}{}:
			default:
			}
		}
		return nil
	}
	mockClient.onClose = func(_ context.Context, vbID uint16) error {
		if closeAttempts.Add(1) == 1 {
			return gocbcore.ErrSocketClosed
		}
		mu.Lock()
		obs := obsByVb[vbID]
		mu.Unlock()
		if obs != nil {
			go obs.End(models.DcpStreamEnd{VbID: vbID}, gocbcore.ErrDCPStreamClosed)
		}
		return nil
	}
	st.client = mockClient
	st.Open()
	defer st.Close(true)

	// 1. Stale generation notification (stream already advanced past gen 1) must NOT call CloseStream.
	obs1, _ := st.observers.Load(1)
	obs1.SetVbUUID(200) // advances streamGen to 2 and clears branchInvalidated
	st.resyncBranchInvalidated(1, 1, st.lifecycle)
	if closeAttempts.Load() != 0 {
		t.Fatalf("expected 0 CloseStream calls for already-reopened stream, got %d", closeAttempts.Load())
	}

	// 2. First ObserveVb tick hits transient CloseStream error; second tick retries and heals.
	st.dispatchPersistSeqNo(&models.PersistSeqNo{VbID: 0, VbUUID: 200, SeqNo: 5})
	deadline := time.Now().Add(time.Second)
	for closeAttempts.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	// Wait until first resync goroutine clears resyncInFlight.
	st.lifecycle.wg.Wait()

	// Next ObserveVb tick retries resync and succeeds.
	st.dispatchPersistSeqNo(&models.PersistSeqNo{VbID: 0, VbUUID: 200, SeqNo: 5})
	select {
	case <-reopenedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("expected second ObserveVb tick to retry resync and reopen stream")
	}
	if closeAttempts.Load() != 2 {
		t.Fatalf("expected 2 CloseStream attempts, got %d", closeAttempts.Load())
	}
}

func TestStream_LegacyBranchResyncSyntheticClosedAfterCloseErrorReopens(t *testing.T) {
	// Simulates Couchbase < 5.5.0 (gocbcore MB-26363): CloseStream returns ErrDocumentNotFound
	// (e.g. after NotMyVbucket requeue or already-dead vBucket) BEFORE dcpBufferQ delivers the
	// synthesized StreamEndClosed (ErrDCPStreamClosed). Even though resyncClosing was cleared on
	// the CloseStream error, listenEnd must still reopen the vBucket instead of killing it.
	st, baseClient, _ := newFullTestStream(&couchbase.Version{Major: 5, Minor: 0}, &couchbase.BucketInfo{})
	st.reopenRetryDelay = time.Millisecond
	st.streamEndNotSupportedData.resyncQuietWindow = time.Millisecond
	st.streamEndNotSupportedData.resyncCloseGap = time.Millisecond
	st.streamEndNotSupportedData.resyncQuietWindow = time.Millisecond
	st.streamEndNotSupportedData.resyncCloseGap = time.Millisecond

	var (
		mu          sync.Mutex
		delivered   []string
		obsByVb     = make(map[uint16]couchbase.Observer)
		openSeq     = make(map[uint16]int)
		reopenedCh  = make(chan uint16, 4)
		closeErrCh  = make(chan struct{}, 1)
		deliverEndC = make(chan struct{})
	)
	st.consumer = &asyncTestConsumer{
		onEvent: func(ctx *models.ListenerContext) {
			if m, ok := ctx.Event.(models.DcpMutation); ok {
				mu.Lock()
				delivered = append(delivered, string(m.Key))
				mu.Unlock()
			}
			ctx.Ack()
		},
	}

	mockClient := &resyncStreamMockClient{fullStreamMockClient: baseClient}
	mockClient.onOpen = func(_ context.Context, vbID uint16, _ *models.Offset, obs couchbase.Observer) error {
		mu.Lock()
		obsByVb[vbID] = obs
		openSeq[vbID]++
		n := openSeq[vbID]
		mu.Unlock()
		if vbID == 0 && n > 1 {
			obs.SetVbUUID(200)
			reopenedCh <- vbID
		} else {
			obs.SetVbUUID(100)
		}
		return nil
	}
	mockClient.onClose = func(_ context.Context, vbID uint16) error {
		mu.Lock()
		obs := obsByVb[vbID]
		mu.Unlock()
		go func() {
			<-deliverEndC
			if obs != nil {
				obs.End(models.DcpStreamEnd{VbID: vbID}, gocbcore.ErrDCPStreamClosed)
			}
		}()
		select {
		case closeErrCh <- struct{}{}:
		default:
		}
		return gocbcore.ErrDocumentNotFound
	}
	st.client = mockClient
	st.Open()
	defer st.Close(true)

	obs0, _ := st.observers.Load(0)
	obs0.SetPersistSeqNo(1)
	obs0.SnapshotMarker(models.DcpSnapshotMarker{VbID: 0, StartSeqNo: 0, EndSeqNo: 1})
	obs0.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 1, Key: []byte("doc-w1"), Cas: uint64(time.Now().UnixNano())})

	st.dispatchPersistSeqNo(&models.PersistSeqNo{VbID: 0, VbUUID: 200, SeqNo: 2})
	select {
	case <-closeErrCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for resync CloseStream error")
	}
	// Wait until resyncBranchInvalidated exits and deletes lifecycle.resyncClosing[0].
	st.lifecycle.wg.Wait()

	// Now deliver the delayed synthetic StreamEndClosed from dcpBufferQ.
	close(deliverEndC)

	select {
	case <-reopenedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for vb 0 to reopen after delayed synthetic ErrDCPStreamClosed")
	}

	if got := st.activeStreams.Load(); got != 2 {
		t.Fatalf("activeStreams = %d, want 2 after synthetic ErrDCPStreamClosed reopen", got)
	}
	select {
	case <-st.stopCh:
		t.Fatal("delayed synthetic ErrDCPStreamClosed unexpectedly stopped consumer")
	default:
	}

	obs0.SnapshotMarker(models.DcpSnapshotMarker{VbID: 0, StartSeqNo: 2, EndSeqNo: 2})
	obs0.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 2, Key: []byte("doc-w2"), Cas: uint64(time.Now().UnixNano())})

	mu.Lock()
	defer mu.Unlock()
	if len(delivered) != 2 || delivered[0] != "doc-w1" || delivered[1] != "doc-w2" {
		t.Fatalf("unexpected delivered docs: %v", delivered)
	}
}

func TestStream_LegacyBranchResyncWaitsForStreamEndQuietWindow(t *testing.T) {
	st, baseClient, _ := newFullTestStream(&couchbase.Version{Major: 5, Minor: 0}, &couchbase.BucketInfo{})
	st.reopenRetryDelay = time.Millisecond
	st.streamEndNotSupportedData.resyncQuietWindow = 60 * time.Millisecond
	st.streamEndNotSupportedData.resyncCloseGap = 20 * time.Millisecond

	var (
		mu            sync.Mutex
		obsByVb       = make(map[uint16]couchbase.Observer)
		closeCalls    atomic.Int32
		reopenedVb0Ch = make(chan struct{}, 1)
	)
	mockClient := &resyncStreamMockClient{fullStreamMockClient: baseClient}
	mockClient.onOpen = func(_ context.Context, vbID uint16, _ *models.Offset, obs couchbase.Observer) error {
		mu.Lock()
		prev := obsByVb[vbID]
		obsByVb[vbID] = obs
		mu.Unlock()
		if prev == nil {
			obs.SetVbUUID(100)
		} else {
			obs.SetVbUUID(200)
			if vbID == 0 {
				select {
				case reopenedVb0Ch <- struct{}{}:
				default:
				}
			}
		}
		return nil
	}
	mockClient.onClose = func(_ context.Context, _ uint16) error {
		closeCalls.Add(1)
		return nil
	}
	st.client = mockClient
	st.Open()
	defer st.Close(true)

	// Trigger branch invalidation on vb 0 (simulating ObserveVb during graceful failover).
	st.dispatchPersistSeqNo(&models.PersistSeqNo{VbID: 0, VbUUID: 200, SeqNo: 2})

	// Before the quiet window expires, server sends DCP_STREAM_END (StateChanged) and vb 0 reopens on VbUUID 200.
	time.Sleep(15 * time.Millisecond)
	mu.Lock()
	obs0 := obsByVb[0]
	mu.Unlock()
	obs0.End(models.DcpStreamEnd{VbID: 0}, gocbcore.ErrDCPStreamStateChanged)

	select {
	case <-reopenedVb0Ch:
	case <-time.After(time.Second):
		t.Fatal("vb 0 did not reopen after server-initiated StreamEnd")
	}

	// Wait past the quiet window: resyncBranchInvalidated must observe vb 0 is already healed and issue 0 CloseStream calls.
	st.lifecycle.wg.Wait()
	if got := closeCalls.Load(); got != 0 {
		t.Fatalf("expected 0 CloseStream calls when server StreamEnd healed stream during quiet window, got %d", got)
	}
}

func TestStream_LegacyBranchResyncSerializesCloseStream(t *testing.T) {
	const numVBs = 16
	cfg := &config.Dcp{
		Metadata: config.Metadata{Type: config.MetadataTypeNoop},
		Checkpoint: config.Checkpoint{
			Type:      "manual",
			AutoReset: "earliest",
		},
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
	}
	cfg.Dcp.Group.Membership.Type = membership.StaticMembershipType
	cfg.Dcp.Group.Membership.MemberNumber = 1
	cfg.Dcp.Group.Membership.TotalMembers = 1

	seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](numVBs)
	for vb := range uint16(numVBs) {
		seqNos.Store(vb, 10)
	}
	baseClient := &fullStreamMockClient{numVBuckets: numVBs, seqNos: seqNos}
	consumer := &recordingConsumer{ack: true}
	vbd := NewVBucketDiscovery(baseClient, cfg, numVBs, EventBus.New())
	meta := metadata.NewNoopMetadata(cfg, numVBs)

	st := NewStream(
		baseClient, meta, cfg, &couchbase.Version{Major: 5, Minor: 0}, &couchbase.BucketInfo{},
		vbd, consumer, map[uint32]string{}, make(chan struct{}),
		&models.EmptyEventHandler{}, tracing.NewTracerComponent(),
	).(*stream)
	st.reopenRetryDelay = time.Millisecond
	st.streamEndNotSupportedData.resyncQuietWindow = time.Millisecond
	st.streamEndNotSupportedData.resyncCloseGap = time.Millisecond

	var (
		mu              sync.Mutex
		obsByVb         = make(map[uint16]couchbase.Observer, numVBs)
		openSeq         = make(map[uint16]int, numVBs)
		inFlightClose   atomic.Int32
		inFlightOpen    atomic.Int32
		maxConcClose    atomic.Int32
		overlapDetected atomic.Bool
		reopenedCount   atomic.Int32
		allReopenedCh   = make(chan struct{})
		allReopenOnce   sync.Once
	)

	mockClient := &resyncStreamMockClient{fullStreamMockClient: baseClient}
	mockClient.onOpen = func(_ context.Context, vbID uint16, _ *models.Offset, obs couchbase.Observer) error {
		inFlightOpen.Add(1)
		defer inFlightOpen.Add(-1)
		if inFlightClose.Load() > 0 {
			overlapDetected.Store(true)
		}
		time.Sleep(time.Millisecond)

		mu.Lock()
		obsByVb[vbID] = obs
		openSeq[vbID]++
		n := openSeq[vbID]
		mu.Unlock()
		if n > 1 {
			obs.SetVbUUID(200)
			if reopenedCount.Add(1) == numVBs {
				allReopenOnce.Do(func() { close(allReopenedCh) })
			}
		} else {
			obs.SetVbUUID(100)
		}
		return nil
	}
	mockClient.onClose = func(_ context.Context, vbID uint16) error {
		cur := inFlightClose.Add(1)
		defer inFlightClose.Add(-1)
		for {
			prev := maxConcClose.Load()
			if cur <= prev || maxConcClose.CompareAndSwap(prev, cur) {
				break
			}
		}
		if inFlightOpen.Load() > 0 {
			overlapDetected.Store(true)
		}
		time.Sleep(2 * time.Millisecond)

		mu.Lock()
		obs := obsByVb[vbID]
		mu.Unlock()
		if obs != nil {
			go obs.End(models.DcpStreamEnd{VbID: vbID}, gocbcore.ErrDCPStreamClosed)
		}
		return nil
	}
	st.client = mockClient
	st.Open()
	defer st.Close(true)

	for vb := range uint16(numVBs) {
		st.dispatchPersistSeqNo(&models.PersistSeqNo{VbID: vb, VbUUID: 200, SeqNo: 5})
	}

	select {
	case <-allReopenedCh:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for all %d vbuckets to reopen (got %d)", numVBs, reopenedCount.Load())
	}

	if got := maxConcClose.Load(); got > 1 {
		t.Fatalf("expected legacy CloseStream calls to be serialized (max concurrency 1), got %d", got)
	}
	if overlapDetected.Load() {
		t.Fatal("detected concurrent CloseStream and OpenStream overlap in legacy < 5.5.0 mode")
	}
	if got := st.activeStreams.Load(); got != numVBs {
		t.Fatalf("activeStreams = %d, want %d", got, numVBs)
	}
}

type inMemoryCheckpointMetadata struct {
	mu        sync.Mutex
	docs      map[uint16]*models.CheckpointDocument
	saveCalls atomic.Int32
}

func (m *inMemoryCheckpointMetadata) Save(
	state map[uint16]*models.CheckpointDocument, dirty map[uint16]bool, _ string,
) error {
	m.saveCalls.Add(1)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.docs == nil {
		m.docs = make(map[uint16]*models.CheckpointDocument)
	}
	for vbID, doc := range state {
		if dirty[vbID] {
			m.docs[vbID] = doc
		}
	}
	return nil
}

func (m *inMemoryCheckpointMetadata) Load(
	vbIDs []uint16, bucketUUID string,
) (*wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument], bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	res := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](uint64(max(len(vbIDs), 1)))
	exist := len(m.docs) > 0
	for _, vbID := range vbIDs {
		if doc, ok := m.docs[vbID]; ok {
			res.Store(vbID, doc)
		} else {
			res.Store(vbID, models.NewEmptyCheckpointDocument(bucketUUID))
		}
	}
	return res, exist, nil
}

func (m *inMemoryCheckpointMetadata) Clear(vbIDs []uint16) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, vbID := range vbIDs {
		delete(m.docs, vbID)
	}
	return nil
}

func TestStream_IncrementalRebalance_DiffOpenCloseAndConsistent(t *testing.T) {
	for _, strategy := range []string{config.VBucketAssignmentRange, config.VBucketAssignmentConsistent} {
		t.Run(strategy, func(t *testing.T) {
			const numVBs = 8
			bus := EventBus.New()
			cfg := &config.Dcp{
				Dcp: config.ExternalDcp{
					Group: config.DCPGroup{
						Membership: config.DCPGroupMembership{
							Type:               membership.DynamicMembershipType,
							AssignmentStrategy: strategy,
						},
					},
				},
				Checkpoint:         config.Checkpoint{Type: CheckpointTypeAuto, Interval: time.Hour},
				RollbackMitigation: config.RollbackMitigation{Disabled: true},
			}
			cfg.ApplyDefaults()

			vbd := NewVBucketDiscovery(nil, cfg, numVBs, bus)
			defer vbd.Close()

			bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{MemberNumber: 1, TotalMembers: 2})
			bus.WaitAsync()

			var (
				mu          sync.Mutex
				openCounts  = make(map[uint16]int)
				closeCounts = make(map[uint16]int)
				obsByVB     = make(map[uint16]couchbase.Observer)
			)

			seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](numVBs)
			for vb := range uint16(numVBs) {
				seqNos.Store(vb, 10)
			}
			baseClient := &fullStreamMockClient{numVBuckets: numVBs, seqNos: seqNos}
			wrapClient := &resyncStreamMockClient{fullStreamMockClient: baseClient}
			wrapClient.onOpen = func(_ context.Context, vbID uint16, _ *models.Offset, obs couchbase.Observer) error {
				mu.Lock()
				openCounts[vbID]++
				obsByVB[vbID] = obs
				mu.Unlock()
				return nil
			}
			wrapClient.onClose = func(_ context.Context, vbID uint16) error {
				mu.Lock()
				closeCounts[vbID]++
				obs := obsByVB[vbID]
				mu.Unlock()
				if obs != nil {
					go obs.End(models.DcpStreamEnd{VbID: vbID}, gocbcore.ErrDCPStreamClosed)
				}
				return nil
			}

			meta := &inMemoryCheckpointMetadata{}

			st := NewStream(
				wrapClient,
				meta,
				cfg,
				couchbase.SrvVer720,
				&couchbase.BucketInfo{},
				vbd,
				&recordingConsumer{ack: true},
				map[uint32]string{},
				make(chan struct{}),
				&models.EmptyEventHandler{},
				tracing.NewTracerComponent(),
			).(*stream)

			st.Open()
			defer st.Close(true)

			initialVBs := st.currentAssignedVBIDsLocked()
			initialObservers := make(map[uint16]couchbase.Observer, len(initialVBs))
			for _, vb := range initialVBs {
				obs, ok := st.observers.Load(vb)
				if !ok {
					t.Fatalf("missing initial observer for vb %d", vb)
				}
				initialObservers[vb] = obs
				st.setOffset(vb, &models.Offset{
					SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 1, EndSeqNo: 10},
					VbUUID:         42,
					SeqNo:          10,
				}, true)
			}

			// Scale up 2 -> 4: member 1 shrinks its assigned set; kept vBuckets must stay open untouched.
			bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{MemberNumber: 1, TotalMembers: 4})
			bus.WaitAsync()
			st.Rebalance()

			deadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) {
				if m, _ := st.GetMetric(); m.Rebalance >= 1 && !m.Rebalancing {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}

			afterShrink := st.currentAssignedVBIDsLocked()
			kept, removed, added := diffVBuckets(initialVBs, afterShrink)
			if len(kept) == 0 || len(removed) == 0 || len(added) != 0 {
				t.Fatalf("unexpected diff on 2->4 (%s): kept=%v removed=%v added=%v", strategy, kept, removed, added)
			}

			mu.Lock()
			for _, vb := range kept {
				if openCounts[vb] != 1 || closeCounts[vb] != 0 {
					t.Fatalf("kept vb %d was disrupted: opens=%d closes=%d", vb, openCounts[vb], closeCounts[vb])
				}
				obsAfter, ok := st.observers.Load(vb)
				if !ok || obsAfter != initialObservers[vb] {
					t.Fatalf("kept vb %d observer was replaced during incremental rebalance", vb)
				}
			}
			for _, vb := range removed {
				if closeCounts[vb] != 1 {
					t.Fatalf("removed vb %d closeCount=%d want=1", vb, closeCounts[vb])
				}
				if _, ok := st.observers.Load(vb); ok {
					t.Fatalf("removed vb %d still present in observers", vb)
				}
			}
			mu.Unlock()

			// Verify removed vBuckets had their dirty offset checkpoint-saved before eviction.
			if cm := st.GetCheckpointMetric(); cm.SaveSuccess < 1 {
				t.Fatalf("expected checkpoint save before releasing removed vBuckets, metric=%+v", cm)
			}
			if open, active, expected := st.ActiveStreamStatus(); !open || int(active) != len(afterShrink) || int(expected) != len(afterShrink) {
				t.Fatalf("ActiveStreamStatus mismatch after shrink: open=%v active=%d expected=%d want=%d", open, active, expected, len(afterShrink))
			}

			// Late offset update for a removed vBucket must be safely ignored.
			st.setOffset(removed[0], &models.Offset{SnapshotMarker: &models.SnapshotMarker{}, VbUUID: 42, SeqNo: 99}, true)
			if _, ok := st.offsets.Load(removed[0]); ok {
				t.Fatalf("late setOffset resurrected removed vb %d", removed[0])
			}

			// Scale back down 4 -> 2: kept vBuckets STILL untouched, removed vBuckets re-acquired & reopened.
			bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{MemberNumber: 1, TotalMembers: 2})
			bus.WaitAsync()
			st.Rebalance()

			deadline = time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) {
				if m, _ := st.GetMetric(); m.Rebalance >= 2 && !m.Rebalancing {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}

			mu.Lock()
			for _, vb := range kept {
				if openCounts[vb] != 1 || closeCounts[vb] != 0 {
					t.Fatalf("kept vb %d disrupted on scale-back: opens=%d closes=%d", vb, openCounts[vb], closeCounts[vb])
				}
			}
			for _, vb := range removed {
				if openCounts[vb] != 2 {
					t.Fatalf("re-acquired vb %d openCount=%d want=2", vb, openCounts[vb])
				}
				if off, ok := st.offsets.Load(vb); !ok || off.SeqNo != 10 {
					t.Fatalf("re-acquired vb %d did not reload saved checkpoint seqNo=10, got %+v", vb, off)
				}
			}
			mu.Unlock()

			if open, active, expected := st.ActiveStreamStatus(); !open || int(active) != len(initialVBs) || int(expected) != len(initialVBs) {
				t.Fatalf("ActiveStreamStatus mismatch after scale-back: open=%v active=%d expected=%d want=%d", open, active, expected, len(initialVBs))
			}
		})
	}
}

func TestStream_PointInTimeFiniteMode_HistoricalAndFutureEndTime(t *testing.T) {
	t.Run("historical startTime to endTime closes stream early on event past endTime", func(t *testing.T) {
		startTime := time.Unix(2000, 0)
		endTime := time.Unix(3000, 0)
		cfg := &config.Dcp{
			Metadata: config.Metadata{Type: config.MetadataTypeNoop},
			Checkpoint: config.Checkpoint{
				Type:      "manual",
				AutoReset: config.CheckpointAutoResetTimestamp,
				StartTime: &startTime,
			},
			Dcp: config.ExternalDcp{
				Mode:    config.DcpModeFinite,
				EndTime: &endTime,
				Group: config.DCPGroup{
					Membership: config.DCPGroupMembership{
						Type:         membership.StaticMembershipType,
						MemberNumber: 1,
						TotalMembers: 1,
					},
				},
			},
			RollbackMitigation: config.RollbackMitigation{Disabled: true},
		}

		seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](1)
		seqNos.Store(0, 100)
		baseClient := &fullStreamMockClient{numVBuckets: 1, seqNos: seqNos}
		var obs0 couchbase.Observer
		var mu sync.Mutex
		mockClient := &resyncStreamMockClient{fullStreamMockClient: baseClient}
		mockClient.onOpen = func(_ context.Context, _ uint16, _ *models.Offset, obs couchbase.Observer) error {
			mu.Lock()
			obs0 = obs
			mu.Unlock()
			return nil
		}
		mockClient.onClose = func(_ context.Context, vbID uint16) error {
			mu.Lock()
			o := obs0
			mu.Unlock()
			if o != nil {
				go o.End(models.DcpStreamEnd{VbID: vbID}, gocbcore.ErrDCPStreamClosed)
			}
			return nil
		}

		consumer := &recordingConsumer{ack: true}
		stopCh := make(chan struct{})
		vbd := NewVBucketDiscovery(mockClient, cfg, 1, EventBus.New())
		defer vbd.Close()

		st := NewStream(
			mockClient, metadata.NewNoopMetadata(cfg, 1), cfg, couchbase.SrvVer720, &couchbase.BucketInfo{},
			vbd, consumer, map[uint32]string{}, stopCh, &models.EmptyEventHandler{}, tracing.NewTracerComponent(),
		).(*stream)
		st.Open()
		defer st.Close(true)

		mu.Lock()
		o := obs0
		mu.Unlock()

		o.SnapshotMarker(models.DcpSnapshotMarker{VbID: 0, StartSeqNo: 1, EndSeqNo: 10})
		o.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 1, Key: []byte("too-early"), Cas: 1000 * 1_000_000_000})
		o.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 2, Key: []byte("in-window"), Cas: 2500 * 1_000_000_000})
		o.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 3, Key: []byte("past-end"), Cas: 3500 * 1_000_000_000})

		select {
		case <-stopCh:
		case <-time.After(2 * time.Second):
			t.Fatal("finite stream did not stop after event exceeded endTime")
		}

		if len(consumer.events) != 1 {
			t.Fatalf("expected 1 in-window event delivered, got %d", len(consumer.events))
		}
		if off, _ := st.offsets.Load(0); off == nil || off.SeqNo != 2 {
			t.Fatalf("expected final offset seqNo=2, got %+v", off)
		}
	})

	t.Run("future endTime terminates finite stream when deadline elapses", func(t *testing.T) {
		endTime := time.Now().Add(60 * time.Millisecond)
		cfg := &config.Dcp{
			Metadata:   config.Metadata{Type: config.MetadataTypeNoop},
			Checkpoint: config.Checkpoint{Type: "manual", AutoReset: config.CheckpointAutoResetEarliest},
			Dcp: config.ExternalDcp{
				Mode:    config.DcpModeFinite,
				EndTime: &endTime,
				Group: config.DCPGroup{
					Membership: config.DCPGroupMembership{
						Type:         membership.StaticMembershipType,
						MemberNumber: 1,
						TotalMembers: 1,
					},
				},
			},
			RollbackMitigation: config.RollbackMitigation{Disabled: true},
		}

		seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](1)
		seqNos.Store(0, 10)
		mockClient := &fullStreamMockClient{numVBuckets: 1, seqNos: seqNos}
		stopCh := make(chan struct{})
		vbd := NewVBucketDiscovery(mockClient, cfg, 1, EventBus.New())
		defer vbd.Close()

		st := NewStream(
			mockClient, metadata.NewNoopMetadata(cfg, 1), cfg, couchbase.SrvVer720, &couchbase.BucketInfo{},
			vbd, &recordingConsumer{ack: true}, map[uint32]string{}, stopCh, &models.EmptyEventHandler{}, tracing.NewTracerComponent(),
		).(*stream)
		st.Open()
		defer st.Close(true)

		if off, _ := st.offsets.Load(0); off == nil || off.LatestSeqNo != helpers.MaxIntValue {
			t.Fatalf("expected future finite endTime to keep LatestSeqNo=MaxIntValue, got %+v", off)
		}

		select {
		case <-stopCh:
		case <-time.After(2 * time.Second):
			t.Fatal("finite stream did not stop when future endTime elapsed")
		}
	})
}

type fakeRebalanceCoordinator struct {
	mu           sync.Mutex
	markedEpochs []uint64
	waitFn       func(ctx context.Context, epoch uint64) bool
	onMark       func(epoch uint64)
}

func (f *fakeRebalanceCoordinator) MarkReleased(_ context.Context, epoch uint64) error {
	f.mu.Lock()
	f.markedEpochs = append(f.markedEpochs, epoch)
	cb := f.onMark
	f.mu.Unlock()
	if cb != nil {
		cb(epoch)
	}
	return nil
}

func (f *fakeRebalanceCoordinator) WaitAllReleased(ctx context.Context, epoch uint64) bool {
	if f.waitFn != nil {
		return f.waitFn(ctx, epoch)
	}
	return true
}

func TestStream_CoordinatedRebalanceBarrier(t *testing.T) {
	t.Run("fast barrier completes far below rebalanceDelay and marks released after closing dropped vbs", func(t *testing.T) {
		bus := EventBus.New()
		cfg := &config.Dcp{
			Metadata:   config.Metadata{Type: config.MetadataTypeNoop},
			Checkpoint: config.Checkpoint{Type: CheckpointTypeAuto, AutoReset: config.CheckpointAutoResetEarliest, Interval: time.Hour},
			Dcp: config.ExternalDcp{
				Group: config.DCPGroup{
					Membership: config.DCPGroupMembership{
						Type:               membership.KubernetesHaMembershipType,
						AssignmentStrategy: config.VBucketAssignmentConsistent,
						RebalanceDelay:     5 * time.Second,
					},
				},
			},
			RollbackMitigation: config.RollbackMitigation{Disabled: true},
		}

		const numVBs = 8
		seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](numVBs)
		for i := range numVBs {
			seqNos.Store(uint16(i), 0)
		}
		mockClient := &fullStreamMockClient{numVBuckets: numVBs, seqNos: seqNos}
		vbd := NewVBucketDiscovery(mockClient, cfg, numVBs, bus).(*vBucketDiscovery)
		defer vbd.Close()

		releaseCh := make(chan struct{})
		var markCount atomic.Int32
		coord := &fakeRebalanceCoordinator{
			onMark: func(_ uint64) { markCount.Add(1) },
			waitFn: func(ctx context.Context, _ uint64) bool {
				select {
				case <-releaseCh:
					return true
				case <-ctx.Done():
					return false
				}
			},
		}
		vbd.SetRebalanceCoordinator(coord)

		e1 := membership.ComputeTopologyEpoch(config.VBucketAssignmentConsistent, []string{"pod-a"})
		bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{
			MemberNumber:       1,
			TotalMembers:       1,
			MemberID:           "pod-a",
			MemberIDs:          []string{"pod-a"},
			Epoch:              e1,
			AssignmentStrategy: config.VBucketAssignmentConsistent,
		})
		bus.WaitAsync()

		stopCh := make(chan struct{})
		st := NewStream(
			mockClient, metadata.NewNoopMetadata(cfg, numVBs), cfg, couchbase.SrvVer720, &couchbase.BucketInfo{},
			vbd, &recordingConsumer{ack: true}, map[uint32]string{}, stopCh, &models.EmptyEventHandler{}, tracing.NewTracerComponent(),
		).(*stream)
		st.Open()
		defer st.StopPermanently(true)

		// Scale up to 2 members -> releaseForRebalance drops pod-b's vBuckets and calls MarkReleased(e2).
		e2 := membership.ComputeTopologyEpoch(config.VBucketAssignmentConsistent, []string{"pod-a", "pod-b"})
		bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{
			MemberNumber:       1,
			TotalMembers:       2,
			MemberID:           "pod-a",
			MemberIDs:          []string{"pod-a", "pod-b"},
			Epoch:              e2,
			AssignmentStrategy: config.VBucketAssignmentConsistent,
		})
		bus.WaitAsync()

		start := time.Now()
		st.Rebalance()

		go func() {
			time.Sleep(25 * time.Millisecond)
			close(releaseCh)
		}()

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if m, _ := st.GetMetric(); m.Rebalance == 1 && !m.Rebalancing {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		elapsed := time.Since(start)
		if m, _ := st.GetMetric(); m.Rebalance != 1 || m.Rebalancing {
			t.Fatalf("expected rebalance finished, got metric=%+v", m)
		}
		if elapsed >= time.Second {
			t.Fatalf("coordinated rebalance took %s, expected far below 5s rebalanceDelay", elapsed)
		}

		coord.mu.Lock()
		marked := slices.Clone(coord.markedEpochs)
		coord.mu.Unlock()
		if !slices.Contains(marked, e2) {
			t.Fatalf("expected MarkReleased(%d), got %v", e2, marked)
		}
	})

	t.Run("superseded topology and shutdown cancel active barrier wait cleanly", func(t *testing.T) {
		bus := EventBus.New()
		cfg := &config.Dcp{
			Metadata:   config.Metadata{Type: config.MetadataTypeNoop},
			Checkpoint: config.Checkpoint{Type: CheckpointTypeAuto, AutoReset: config.CheckpointAutoResetEarliest, Interval: time.Hour},
			Dcp: config.ExternalDcp{
				Group: config.DCPGroup{
					Membership: config.DCPGroupMembership{
						Type:               membership.KubernetesHaMembershipType,
						AssignmentStrategy: config.VBucketAssignmentConsistent,
						RebalanceDelay:     5 * time.Second,
					},
				},
			},
			RollbackMitigation: config.RollbackMitigation{Disabled: true},
		}

		const numVBs = 8
		seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](numVBs)
		for i := range numVBs {
			seqNos.Store(uint16(i), 0)
		}
		mockClient := &fullStreamMockClient{numVBuckets: numVBs, seqNos: seqNos}
		vbd := NewVBucketDiscovery(mockClient, cfg, numVBs, bus).(*vBucketDiscovery)
		defer vbd.Close()

		e1 := membership.ComputeTopologyEpoch(config.VBucketAssignmentConsistent, []string{"pod-a"})
		e2 := membership.ComputeTopologyEpoch(config.VBucketAssignmentConsistent, []string{"pod-a", "pod-b"})
		e3 := membership.ComputeTopologyEpoch(config.VBucketAssignmentConsistent, []string{"pod-a", "pod-b", "pod-c"})

		waitingE2 := make(chan struct{})
		waitingE3 := make(chan struct{})
		coord := &fakeRebalanceCoordinator{
			waitFn: func(ctx context.Context, epoch uint64) bool {
				switch epoch {
				case e2:
					close(waitingE2)
					<-ctx.Done()
					return false
				case e3:
					close(waitingE3)
					<-ctx.Done()
					return false
				default:
					return true
				}
			},
		}
		vbd.SetRebalanceCoordinator(coord)

		bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{
			MemberNumber: 1, TotalMembers: 1, MemberID: "pod-a",
			MemberIDs: []string{"pod-a"}, Epoch: e1, AssignmentStrategy: config.VBucketAssignmentConsistent,
		})
		bus.WaitAsync()

		st := NewStream(
			mockClient, metadata.NewNoopMetadata(cfg, numVBs), cfg, couchbase.SrvVer720, &couchbase.BucketInfo{},
			vbd, &recordingConsumer{ack: true}, map[uint32]string{}, make(chan struct{}), &models.EmptyEventHandler{}, tracing.NewTracerComponent(),
		).(*stream)
		st.Open()

		// Trigger e2 rebalance and wait until barrier wait is active.
		bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{
			MemberNumber: 1, TotalMembers: 2, MemberID: "pod-a",
			MemberIDs: []string{"pod-a", "pod-b"}, Epoch: e2, AssignmentStrategy: config.VBucketAssignmentConsistent,
		})
		bus.WaitAsync()
		st.Rebalance()
		select {
		case <-waitingE2:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for e2 barrier wait")
		}

		// Supersede with e3 -> e2 wait must cancel immediately and transition to e3 wait without finishing e2.
		bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{
			MemberNumber: 1, TotalMembers: 3, MemberID: "pod-a",
			MemberIDs: []string{"pod-a", "pod-b", "pod-c"}, Epoch: e3, AssignmentStrategy: config.VBucketAssignmentConsistent,
		})
		bus.WaitAsync()
		st.Rebalance()
		select {
		case <-waitingE3:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for superseded transition to e3 barrier wait")
		}
		if m, _ := st.GetMetric(); m.Rebalance != 0 {
			t.Fatalf("superseded e2 should not have completed, got Rebalance=%d", m.Rebalance)
		}

		// Shutdown while blocked on e3 barrier must cancel immediately.
		stopStart := time.Now()
		st.StopPermanently(true)
		if elapsed := time.Since(stopStart); elapsed > time.Second {
			t.Fatalf("StopPermanently took too long during barrier wait: %s", elapsed)
		}
	})

	t.Run("initial Open on multi-member cluster marks released and waits for peer barrier", func(t *testing.T) {
		bus := EventBus.New()
		cfg := &config.Dcp{
			Metadata:   config.Metadata{Type: config.MetadataTypeNoop},
			Checkpoint: config.Checkpoint{Type: CheckpointTypeAuto, AutoReset: config.CheckpointAutoResetEarliest, Interval: time.Hour},
			Dcp: config.ExternalDcp{
				Group: config.DCPGroup{
					Membership: config.DCPGroupMembership{
						Type:               membership.KubernetesHaMembershipType,
						AssignmentStrategy: config.VBucketAssignmentConsistent,
						RebalanceDelay:     5 * time.Second,
					},
				},
			},
			RollbackMitigation: config.RollbackMitigation{Disabled: true},
		}

		const numVBs = 8
		seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](numVBs)
		for i := range numVBs {
			seqNos.Store(uint16(i), 0)
		}
		mockClient := &fullStreamMockClient{numVBuckets: numVBs, seqNos: seqNos}
		vbd := NewVBucketDiscovery(mockClient, cfg, numVBs, bus).(*vBucketDiscovery)
		defer vbd.Close()

		e2 := membership.ComputeTopologyEpoch(config.VBucketAssignmentConsistent, []string{"pod-a", "pod-b"})
		barrierGate := make(chan struct{})
		waitEntered := make(chan struct{})
		coord := &fakeRebalanceCoordinator{
			waitFn: func(ctx context.Context, epoch uint64) bool {
				if epoch == e2 {
					close(waitEntered)
					select {
					case <-barrierGate:
						return true
					case <-ctx.Done():
						return false
					}
				}
				return true
			},
		}
		vbd.SetRebalanceCoordinator(coord)

		bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{
			MemberNumber: 2, TotalMembers: 2, MemberID: "pod-b",
			MemberIDs: []string{"pod-a", "pod-b"}, Epoch: e2, AssignmentStrategy: config.VBucketAssignmentConsistent,
		})
		bus.WaitAsync()

		st := NewStream(
			mockClient, metadata.NewNoopMetadata(cfg, numVBs), cfg, couchbase.SrvVer720, &couchbase.BucketInfo{},
			vbd, &recordingConsumer{ack: true}, map[uint32]string{}, make(chan struct{}), &models.EmptyEventHandler{}, tracing.NewTracerComponent(),
		).(*stream)

		openDone := make(chan struct{})
		go func() {
			st.Open()
			close(openDone)
		}()

		select {
		case <-waitEntered:
		case <-time.After(time.Second):
			t.Fatal("initial Open did not wait on peer release barrier")
		}

		// Streams must not be opened before the barrier clears.
		if st.IsOpen() {
			t.Fatal("stream opened before peer release barrier cleared")
		}

		close(barrierGate)
		select {
		case <-openDone:
		case <-time.After(time.Second):
			t.Fatal("initial Open did not finish after barrier cleared")
		}
		defer st.StopPermanently(true)

		coord.mu.Lock()
		marked := slices.Clone(coord.markedEpochs)
		coord.mu.Unlock()
		if !slices.Contains(marked, e2) {
			t.Fatalf("initial Open did not call MarkReleased(%d), got %v", e2, marked)
		}
	})
}

type fnTypedConsumer struct {
	onMut func(ev *models.MutationEvent) bool
}

func (c *fnTypedConsumer) OnMutation(ev *models.MutationEvent) bool    { return c.onMut(ev) }
func (c *fnTypedConsumer) OnDeletion(_ *models.DeletionEvent) bool     { return true }
func (c *fnTypedConsumer) OnExpiration(_ *models.ExpirationEvent) bool { return true }

type fnLegacyConsumer struct {
	fn func(ctx *models.ListenerContext)
}

func (c *fnLegacyConsumer) ConsumeEvent(ctx *models.ListenerContext) { c.fn(ctx) }
func (c *fnLegacyConsumer) TrackOffset(uint16, *models.Offset)       {}

func newAssignedUnitTestStream(numVBs int) *stream {
	offsets := wrapper.CreateConcurrentSwissMap[uint16, *models.Offset](uint64(numVBs))
	dirty := wrapper.CreateConcurrentSwissMap[uint16, bool](uint64(numVBs))
	assigned := make([]bool, numVBs)
	for i := range numVBs {
		vb := uint16(i)
		assigned[i] = true
		offsets.Store(vb, &models.Offset{SnapshotMarker: &models.SnapshotMarker{}})
		dirty.Store(vb, false)
	}
	return &stream{
		offsets:            offsets,
		dirtyOffsets:       dirty,
		assignedVBs:        assigned,
		pendingAcks:        newPendingAckState(),
		tracerComponent:    tracing.NewTracerComponent(),
		processLatencyHist: newLatencyHistogram(ProcessLatencyBucketsSeconds, processLatencyBoundsNs),
		dcpLatencyHist:     newLatencyHistogram(DcpLatencyBucketsSeconds, dcpLatencyBoundsNs),
		closedCh:           make(chan struct{}),
		config:             &config.Dcp{},
	}
}

func TestStream_OutOfOrderDeferredAckDoesNotAdvanceCheckpointAheadOfUnacked(t *testing.T) {
	t.Run("typed consumer out-of-order AckToken preserves contiguous prefix", func(t *testing.T) {
		var tok1, tok2 models.AckToken
		tc := &fnTypedConsumer{
			onMut: func(ev *models.MutationEvent) bool {
				if ev.SeqNo == 100 {
					tok1 = ev.AckToken()
					return false // defer event 1
				}
				if ev.SeqNo == 101 {
					return true // sync ack event 2 while event 1 is still unacked
				}
				tok2 = ev.AckToken()
				return false
			},
		}

		st := newAssignedUnitTestStream(4)
		st.typedConsumer = tc
		st.offsetTable = initOffsetTable(4, st.offsets, st.dirtyOffsets)
		ack := &streamAcknowledger{s: st}

		ev1 := &models.MutationEvent{
			DcpMutation: gocbcore.DcpMutation{VbID: 0, SeqNo: 100, Key: []byte("k1"), Value: []byte("v1")},
			Offset:      models.EventOffset{VbUUID: 10, SeqNo: 100, StartSeqNo: 100, EndSeqNo: 102},
		}
		ev2 := &models.MutationEvent{
			DcpMutation: gocbcore.DcpMutation{VbID: 0, SeqNo: 101, Key: []byte("k2"), Value: []byte("v2")},
			Offset:      models.EventOffset{VbUUID: 10, SeqNo: 101, StartSeqNo: 100, EndSeqNo: 102},
		}
		ev3 := &models.MutationEvent{
			DcpMutation: gocbcore.DcpMutation{VbID: 0, SeqNo: 102, Key: []byte("k3"), Value: []byte("v3")},
			Offset:      models.EventOffset{VbUUID: 10, SeqNo: 102, StartSeqNo: 100, EndSeqNo: 102},
		}

		st.handleTypedMutation(ev1, false)
		st.handleTypedMutation(ev2, false)
		st.handleTypedMutation(ev3, false)
		ack.Ack(&tok2) // ack event 3 while event 1 is still unacked

		offsets, _, _ := st.GetOffsets()
		if off, _ := offsets.Load(0); off != nil && off.SeqNo != 0 {
			t.Fatalf("checkpoint offset advanced to %d while earlier seqNo 100 is unacked", off.SeqNo)
		}

		// Now ack event 1: contiguous prefix (100, 101, 102) must advance to 102.
		ack.Ack(&tok1)
		offsets, _, anyDirty := st.GetOffsets()
		if off, _ := offsets.Load(0); off == nil || off.SeqNo != 102 || !anyDirty {
			t.Fatalf("expected offset to advance contiguously to 102 after head ack, got off=%+v dirty=%v", off, anyDirty)
		}
	})

	t.Run("legacy consumer out-of-order Ack preserves contiguous prefix", func(t *testing.T) {
		var ctxs []*models.ListenerContext
		st := newAssignedUnitTestStream(4)
		st.consumer = &fnLegacyConsumer{
			fn: func(ctx *models.ListenerContext) {
				ctxs = append(ctxs, ctx)
			},
		}

		off1 := &models.Offset{SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 10, EndSeqNo: 20}, VbUUID: 5, SeqNo: 10}
		off2 := &models.Offset{SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 10, EndSeqNo: 20}, VbUUID: 5, SeqNo: 11}
		st.waitAndForward(models.DcpMutation{DcpMutation: &gocbcore.DcpMutation{VbID: 0, Key: []byte("a")}}, tracing.RequestSpanContext{}, off1, 0, time.Now(), []byte("a"), false)
		st.waitAndForward(models.DcpMutation{DcpMutation: &gocbcore.DcpMutation{VbID: 0, Key: []byte("b")}}, tracing.RequestSpanContext{}, off2, 0, time.Now(), []byte("b"), false)

		// Ack second event before first.
		ctxs[1].Ack()
		offsets, _, _ := st.GetOffsets()
		if off, _ := offsets.Load(0); off != nil && off.SeqNo != 0 {
			t.Fatalf("legacy offset advanced to %d while seqNo 10 is unacked", off.SeqNo)
		}

		// Ack first event -> advances contiguously to 11.
		ctxs[0].Ack()
		offsets, _, _ = st.GetOffsets()
		if off, _ := offsets.Load(0); off == nil || off.SeqNo != 11 {
			t.Fatalf("expected legacy offset to advance to 11 after head ack, got %+v", off)
		}
	})
}

func TestStream_ListenEndAndCanIncrementalRebalance_NoThreeWayDeadlock(t *testing.T) {
	st := newAssignedUnitTestStream(4)
	lifecycle := newStreamLifecycle()
	lifecycle.activeStreams.Store(4)
	st.lifecycle = lifecycle
	st.open = true
	st.checkpoint = &checkpoint{}
	st.observers = wrapper.CreateConcurrentSwissMap[uint16, couchbase.Observer](4)

	done := make(chan struct{})
	go func() {
		defer close(done)
		var wg sync.WaitGroup
		// Goroutine 1: repeated canIncrementalRebalanceLocked (stateMu.RLock -> lifecycle.isClosing).
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 500 {
				_ = st.canIncrementalRebalanceLocked()
			}
		}()
		// Goroutine 2: repeated listenEnd (lifecycle.mu -> closeWithCancel).
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 500 {
				st.listenEnd(models.DcpStreamEndContext{Event: models.DcpStreamEnd{VbID: 0}, Err: nil}, lifecycle)
			}
		}()
		// Goroutine 3: repeated stateMu.Lock writer (e.g., unmarkSavedOffsets).
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 500 {
				st.unmarkSavedOffsets(map[uint16]savedOffset{0: {vbUUID: 1, seqNo: 1}})
			}
		}()
		wg.Wait()
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("detected deadlock between listenEnd, canIncrementalRebalanceLocked, and stateMu writer")
	}
}

func TestStream_UnmarkSavedOffsetsPreservesDirtyOnSameVbUUIDRollback(t *testing.T) {
	st := newAssignedUnitTestStream(4)
	st.offsetTable = initOffsetTable(4, st.offsets, st.dirtyOffsets)

	st.setOffsetValue(0, models.EventOffset{VbUUID: 100, SeqNo: 100, StartSeqNo: 100, EndSeqNo: 100}, true)
	// Simulate rollback to lower seqNo on the SAME VbUUID while checkpoint save of seqNo 100 was in flight.
	st.onStreamOpen(couchbase.StreamOpenResult{VbID: 0, VbUUID: 100, SeqNo: 50, RolledBack: true})

	st.unmarkSavedOffsets(map[uint16]savedOffset{0: {vbUUID: 100, seqNo: 100}})

	_, dirty, anyDirty := st.GetOffsets()
	d0, _ := dirty.Load(0)
	if !d0 || !anyDirty {
		t.Fatalf("expected vb 0 to remain dirty after same-VbUUID rollback (100 -> 50), d0=%v anyDirty=%v", d0, anyDirty)
	}
}

func TestStream_StaleReopenGoroutineAbortedAfterRemoveReadd(t *testing.T) {
	st, client, _ := newFullTestStream(couchbase.SrvVer720, nil)
	st.reopenMaxRetries = 2
	st.reopenRetryDelay = time.Millisecond

	lifecycle := newStreamLifecycle()
	st.stateMu.Lock()
	st.lifecycle = lifecycle
	st.stateMu.Unlock()

	// Capture generation 0 before remove + re-add.
	staleGen := uint64(0)
	lifecycle.markVBRemoved(0)
	lifecycle.clearVBRemoved(0)

	// Make OpenStream return ErrDocumentExists if erroneously called by stale reopen goroutine.
	client.openErr = gocbcore.ErrDocumentExists

	// Must abort cleanly without calling OpenStream or panicking.
	st.reopenStreamAtEpoch(0, gocbcore.ErrSocketClosed, lifecycle, staleGen, 0)
	if client.openCalls.Load() != 0 {
		t.Fatalf("expected stale reopenStreamAt to abort without calling OpenStream, got %d calls", client.openCalls.Load())
	}
}

func TestStream_ReleaseForRebalance_MarksAppliedEpochNotNewerLiveEpoch(t *testing.T) {
	const numVBs = 4
	bus := EventBus.New()
	cfg := &config.Dcp{
		Metadata:           config.Metadata{Type: config.MetadataTypeNoop},
		Checkpoint:         config.Checkpoint{Type: "manual", AutoReset: config.CheckpointAutoResetEarliest},
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
		Dcp: config.ExternalDcp{
			Group: config.DCPGroup{
				Membership: config.DCPGroupMembership{
					Type:               membership.KubernetesHaMembershipType,
					AssignmentStrategy: config.VBucketAssignmentConsistent,
					RebalanceDelay:     50 * time.Millisecond,
				},
			},
		},
	}

	seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](numVBs)
	baseClient := &fullStreamMockClient{numVBuckets: numVBs, seqNos: seqNos}
	mockClient := &resyncStreamMockClient{fullStreamMockClient: baseClient}

	vbd := NewVBucketDiscovery(mockClient, cfg, numVBs, bus)
	defer vbd.Close()

	e1 := membership.ComputeTopologyEpoch(config.VBucketAssignmentConsistent, []string{"pod-a"})
	e2 := membership.ComputeTopologyEpoch(config.VBucketAssignmentConsistent, []string{"pod-a", "pod-b"})
	e3 := membership.ComputeTopologyEpoch(config.VBucketAssignmentConsistent, []string{"pod-a", "pod-b", "pod-c"})

	coord := &fakeRebalanceCoordinator{
		waitFn: func(_ context.Context, _ uint64) bool { return true },
	}
	vbd.(interface {
		SetRebalanceCoordinator(membership.RebalanceCoordinator)
	}).SetRebalanceCoordinator(coord)

	bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{
		MemberNumber: 1, TotalMembers: 1, MemberID: "pod-a",
		MemberIDs: []string{"pod-a"}, Epoch: e1, AssignmentStrategy: config.VBucketAssignmentConsistent,
	})
	bus.WaitAsync()

	st := NewStream(
		mockClient, metadata.NewNoopMetadata(cfg, numVBs), cfg, couchbase.SrvVer720, &couchbase.BucketInfo{},
		vbd, &recordingConsumer{ack: true}, map[uint32]string{}, make(chan struct{}), &models.EmptyEventHandler{}, tracing.NewTracerComponent(),
	).(*stream)
	st.Open()
	defer st.StopPermanently(true)

	// While E2's CloseStream runs, publish E3 into membership so live epoch becomes E3 mid-release.
	var injectedE3 atomic.Bool
	mockClient.onClose = func(_ context.Context, _ uint16) error {
		if injectedE3.CompareAndSwap(false, true) {
			bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{
				MemberNumber: 1, TotalMembers: 3, MemberID: "pod-a",
				MemberIDs: []string{"pod-a", "pod-b", "pod-c"}, Epoch: e3, AssignmentStrategy: config.VBucketAssignmentConsistent,
			})
			bus.WaitAsync()
		}
		return nil
	}

	bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{
		MemberNumber: 1, TotalMembers: 2, MemberID: "pod-a",
		MemberIDs: []string{"pod-a", "pod-b"}, Epoch: e2, AssignmentStrategy: config.VBucketAssignmentConsistent,
	})
	bus.WaitAsync()

	gotEpoch := st.releaseForRebalance()
	if gotEpoch != e2 {
		t.Fatalf("releaseForRebalance returned epoch %d, want E2 (%d) rather than newer live E3 (%d)", gotEpoch, e2, e3)
	}
	coord.mu.Lock()
	marked := slices.Clone(coord.markedEpochs)
	coord.mu.Unlock()
	if slices.Contains(marked, e3) {
		t.Fatalf("releaseForRebalance must not falsely MarkReleased(E3=%d) while releasing E2, marked=%v", e3, marked)
	}
	if !slices.Contains(marked, e2) {
		t.Fatalf("expected MarkReleased(E2=%d), got %v", e2, marked)
	}
}

func TestStream_FiniteModeEndTimeStartupOvershootAndPrefetchDrain(t *testing.T) {
	// EndTime already passed before startEndTimeTimer is invoked, while hasOpenEndedVBs == true
	// and an event is queued in eventDispatcher: must drain the event and finish without hanging.
	endTime := time.Now().Add(-10 * time.Millisecond)
	cfg := &config.Dcp{
		Metadata:           config.Metadata{Type: config.MetadataTypeNoop},
		Checkpoint:         config.Checkpoint{Type: "manual", AutoReset: config.CheckpointAutoResetEarliest},
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
		Dcp: config.ExternalDcp{
			Mode:    config.DcpModeFinite,
			EndTime: &endTime,
		},
	}

	var delivered atomic.Int32
	disp := newEventDispatcher(1, 64*1024, func(args models.ListenerArgs) {
		time.Sleep(30 * time.Millisecond)
		delivered.Add(1)
	}, nil)
	defer func() {
		disp.abort()
		disp.wait()
	}()

	disp.enqueueEvent(models.ListenerArgs{
		Event: models.DcpMutation{
			DcpMutation: &gocbcore.DcpMutation{VbID: 0, SeqNo: 1, Key: []byte("k"), Value: []byte("v")},
		},
	})

	lifecycle := newStreamLifecycle()
	st := &stream{
		config:          cfg,
		closedCh:        make(chan struct{}),
		eventDispatcher: disp,
	}
	st.startEndTimeTimer(lifecycle, true)

	select {
	case <-lifecycle.done:
	case <-time.After(2 * time.Second):
		t.Fatal("startEndTimeTimer hung when EndTime already elapsed with open-ended vBuckets")
	}
	if delivered.Load() != 1 {
		t.Fatalf("expected queued prefetch event to drain before finish, delivered=%d", delivered.Load())
	}
}

func TestStream_StalePostResetAckRollbackResetAndDirtyMetaRace(t *testing.T) {
	// 1. Stale async AckToken after pendingAcks.reset() (e.g. rebalance) must NOT
	// bypass tracking and jump the checkpoint past unacked events.
	offsets := wrapper.CreateConcurrentSwissMap[uint16, *models.Offset](4)
	dirtyOffsets := wrapper.CreateConcurrentSwissMap[uint16, bool](4)
	offsets.Store(0, &models.Offset{
		SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 0, EndSeqNo: 50},
		VbUUID:         100,
		SeqNo:          50,
		LatestSeqNo:    200,
	})
	dirtyOffsets.Store(0, false)

	var savedTok models.AckToken
	var gotTok bool
	st := &stream{
		config:             &config.Dcp{},
		offsets:            offsets,
		dirtyOffsets:       dirtyOffsets,
		offsetTable:        initOffsetTable(4, offsets, dirtyOffsets),
		assignedVBs:        []bool{true, false, false, false},
		pendingAcks:        newPendingAckState(),
		typedConsumer:      &fnTypedConsumer{onMut: func(ev *models.MutationEvent) bool { savedTok = ev.AckToken(); gotTok = true; return false }},
		processLatencyHist: newLatencyHistogram(ProcessLatencyBucketsSeconds, processLatencyBoundsNs),
		dcpLatencyHist:     newLatencyHistogram(DcpLatencyBucketsSeconds, dcpLatencyBoundsNs),
	}

	ev100 := &models.MutationEvent{
		DcpMutation: gocbcore.DcpMutation{VbID: 0, SeqNo: 100, Key: []byte("doc100")},
		Offset:      models.EventOffset{VbUUID: 100, SeqNo: 100, StartSeqNo: 51, EndSeqNo: 100},
	}
	st.handleTypedMutation(ev100, false)
	// Simulate rebalance/reset clearing pendingAcks while savedTok is still held by an async worker.
	st.pendingAcks.reset()
	st.completeEventAckValueWithEpoch(0, ev100.Offset, false, 0, false)

	syncedOffsets, _, _ := st.GetOffsets()
	if off, _ := syncedOffsets.Load(0); off.SeqNo != 50 {
		t.Fatalf("stale post-reset ack jumped checkpoint from 50 to %d", off.SeqNo)
	}
	if !gotTok {
		t.Fatal("expected savedTok captured")
	}
	_ = savedTok

	// 2. onStreamOpen(RolledBack: true) resets pendingAcks and propagates clamped LatestSeqNo.
	ev101 := &models.MutationEvent{
		DcpMutation: gocbcore.DcpMutation{VbID: 0, SeqNo: 101, Key: []byte("doc101")},
		Offset:      models.EventOffset{VbUUID: 100, SeqNo: 101, StartSeqNo: 100, EndSeqNo: 110},
	}
	st.handleTypedMutation(ev101, false)
	st.setControlOrMetaOffsetValue(0, models.EventOffset{VbUUID: 100, SeqNo: 105, StartSeqNo: 100, EndSeqNo: 110}, true, false)

	st.onStreamOpen(couchbase.StreamOpenResult{
		VbID: 0, VbUUID: 100, SeqNo: 80, LatestSeqNo: 85, RolledBack: true,
	})
	// Late pre-rollback ack on same VbUUID must NOT apply 101 or deferred 105 over rolled-back 80!
	st.completeEventAckValueWithEpoch(0, ev101.Offset, false, 0, false)

	syncedOffsets, _, _ = st.GetOffsets()
	off0, _ := syncedOffsets.Load(0)
	if off0.SeqNo != 80 || off0.LatestSeqNo != 85 {
		t.Fatalf("expected rolled-back offset SeqNo=80 LatestSeqNo=85, got %+v", off0)
	}
	if st.pendingAcks.count() != 0 {
		t.Fatalf("expected pendingAcks cleared on rollback, got %d", st.pendingAcks.count())
	}

	// 3. Same-VbUUID higher non-dirty metadata offset racing ahead of async ack preserves dirty=true.
	st.UnmarkDirtyOffsets()
	st.setOffsetValue(0, models.EventOffset{VbUUID: 100, SeqNo: 90}, false) // metadata-key non-dirty advance
	st.setOffsetValue(0, models.EventOffset{VbUUID: 100, SeqNo: 85}, true)  // late user ack on same VbUUID
	_, dirtyMap, anyDirty := st.GetOffsets()
	d0, _ := dirtyMap.Load(0)
	if !d0 || !anyDirty {
		t.Fatalf("expected dirty=true preserved when metadata offset raced ahead of async ack: d0=%v anyDirty=%v", d0, anyDirty)
	}
}

func TestStream_ReconcileForRebalanceRejectsSupersededEpoch(t *testing.T) {
	const numVBs = 4
	bus := EventBus.New()
	cfg := &config.Dcp{
		Metadata:           config.Metadata{Type: config.MetadataTypeNoop},
		Checkpoint:         config.Checkpoint{Type: "manual", AutoReset: config.CheckpointAutoResetEarliest},
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
		Dcp: config.ExternalDcp{
			Group: config.DCPGroup{
				Membership: config.DCPGroupMembership{
					Type:               membership.KubernetesHaMembershipType,
					AssignmentStrategy: config.VBucketAssignmentConsistent,
					RebalanceDelay:     50 * time.Millisecond,
				},
			},
		},
	}

	seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](numVBs)
	fc := &fullStreamMockClient{numVBuckets: numVBs, seqNos: seqNos}
	vbd := NewVBucketDiscovery(fc, cfg, numVBs, bus)
	defer vbd.Close()

	e1 := membership.ComputeTopologyEpoch(config.VBucketAssignmentConsistent, []string{"pod-a", "pod-b"})
	e2 := membership.ComputeTopologyEpoch(config.VBucketAssignmentConsistent, []string{"pod-a"})
	bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{
		MemberNumber: 1, TotalMembers: 2, MemberID: "pod-a",
		MemberIDs: []string{"pod-a", "pod-b"}, Epoch: e1, AssignmentStrategy: config.VBucketAssignmentConsistent,
	})
	bus.WaitAsync()

	st := NewStream(
		fc, metadata.NewNoopMetadata(cfg, numVBs), cfg, couchbase.SrvVer720, &couchbase.BucketInfo{},
		vbd, &recordingConsumer{ack: true}, map[uint32]string{}, make(chan struct{}), &models.EmptyEventHandler{}, tracing.NewTracerComponent(),
	).(*stream)

	st.Open()
	defer st.StopPermanently(true)
	initialCount := st.offsets.Count()

	// Topology advances to E2 (all 4 vBuckets) before reconcileForRebalance(approvedEpoch=E1) runs.
	bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{
		MemberNumber: 1, TotalMembers: 1, MemberID: "pod-a",
		MemberIDs: []string{"pod-a"}, Epoch: e2, AssignmentStrategy: config.VBucketAssignmentConsistent,
	})
	bus.WaitAsync()

	if superseded := st.reconcileForRebalance(e1); !superseded {
		t.Fatal("expected reconcileForRebalance(e1) to detect superseded epoch e2")
	}
	if st.offsets.Count() != initialCount {
		t.Fatalf("expected vBucket count unchanged (%d) after superseded reconcile, got %d", initialCount, st.offsets.Count())
	}
}

type staticTestVBD struct {
	vbIDs []uint16
}

func (v *staticTestVBD) Get() []uint16                      { return v.vbIDs }
func (v *staticTestVBD) Close()                             {}
func (v *staticTestVBD) GetMetric() *VBucketDiscoveryMetric { return &VBucketDiscoveryMetric{} }

type panicBeforeRebalanceHandler struct {
	models.EmptyEventHandler
}

func (*panicBeforeRebalanceHandler) BeforeRebalanceStart() {
	panic("boom in BeforeRebalanceStart")
}

func TestStream_FilterEmptyOpenZeroVBsAndPanicRebalanceNoDeadlock(t *testing.T) {
	t.Run("ErrDCPStreamFilterEmpty in openAllStreams marks terminal without panicking", func(t *testing.T) {
		cfg := &config.Dcp{Metadata: config.Metadata{Type: config.MetadataTypeNoop}}
		cfg.ApplyDefaults()
		cfg.RollbackMitigation.Disabled = true

		seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](2)
		fc := &fullStreamMockClient{
			numVBuckets: 2,
			seqNos:      seqNos,
			openErr:     gocbcore.ErrDCPStreamFilterEmpty,
		}
		vbd := &staticTestVBD{vbIDs: []uint16{0, 1}}
		stopCh := make(chan struct{})
		st := NewStream(
			fc, metadata.NewNoopMetadata(cfg, 2), cfg, couchbase.SrvVer720, &couchbase.BucketInfo{},
			vbd, &fnLegacyConsumer{fn: func(*models.ListenerContext) {}},
			map[uint32]string{}, stopCh, nil, tracing.NewTracerComponent(),
		).(*stream)

		st.Open()
		select {
		case <-stopCh:
		case <-time.After(2 * time.Second):
			t.Fatal("expected stream to terminate cleanly when all opens return ErrDCPStreamFilterEmpty")
		}
		st.StopPermanently(true)
	})

	t.Run("finite mode with 0 assigned vBuckets terminates immediately", func(t *testing.T) {
		cfg := &config.Dcp{Metadata: config.Metadata{Type: config.MetadataTypeNoop}}
		cfg.ApplyDefaults()
		cfg.Dcp.Mode = config.DcpModeFinite
		cfg.RollbackMitigation.Disabled = true

		seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](2)
		fc := &fullStreamMockClient{numVBuckets: 2, seqNos: seqNos}
		vbd := &staticTestVBD{vbIDs: []uint16{}}
		stopCh := make(chan struct{})
		st := NewStream(
			fc, metadata.NewNoopMetadata(cfg, 2), cfg, couchbase.SrvVer720, &couchbase.BucketInfo{},
			vbd, &fnLegacyConsumer{fn: func(*models.ListenerContext) {}},
			map[uint32]string{}, stopCh, nil, tracing.NewTracerComponent(),
		).(*stream)

		st.Open()
		select {
		case <-stopCh:
		case <-time.After(2 * time.Second):
			t.Fatal("expected finite mode with 0 assigned vBuckets to terminate")
		}
		st.StopPermanently(true)
	})

	t.Run("panic during Rebalance releases rebalanceWg so StopPermanently never deadlocks", func(t *testing.T) {
		cfg := &config.Dcp{Metadata: config.Metadata{Type: config.MetadataTypeNoop}}
		cfg.ApplyDefaults()
		cfg.RollbackMitigation.Disabled = true
		cfg.Checkpoint.Type = "manual"

		seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](2)
		fc := &fullStreamMockClient{numVBuckets: 2, seqNos: seqNos}
		vbd := &staticTestVBD{vbIDs: []uint16{0, 1}}
		st := NewStream(
			fc, metadata.NewNoopMetadata(cfg, 2), cfg, couchbase.SrvVer720, &couchbase.BucketInfo{},
			vbd, &fnLegacyConsumer{fn: func(*models.ListenerContext) {}},
			map[uint32]string{}, make(chan struct{}), &panicBeforeRebalanceHandler{}, tracing.NewTracerComponent(),
		).(*stream)
		st.Open()

		func() {
			defer func() { _ = recover() }()
			st.Rebalance()
		}()

		done := make(chan struct{})
		go func() {
			defer close(done)
			st.StopPermanently(true)
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("StopPermanently deadlocked on rebalanceWg after panic in Rebalance")
		}
	})
}

type coverageTypedConsumer struct {
	muts   atomic.Int32
	dels   atomic.Int32
	exps   atomic.Int32
	tracks atomic.Int32
	ack    models.EventAcknowledger
}

func (c *coverageTypedConsumer) SetAcknowledger(a models.EventAcknowledger) { c.ack = a }
func (c *coverageTypedConsumer) TrackOffset(uint16, models.EventOffset)     { c.tracks.Add(1) }
func (c *coverageTypedConsumer) OnMutation(*models.MutationEvent) bool      { c.muts.Add(1); return true }

func (c *coverageTypedConsumer) OnDeletion(*models.DeletionEvent) bool { c.dels.Add(1); return true }

func (c *coverageTypedConsumer) OnExpiration(*models.ExpirationEvent) bool {
	c.exps.Add(1)
	return true
}

type coverageTypedAdapter struct {
	c models.TypedConsumer
}

func (a *coverageTypedAdapter) ConsumeEvent(*models.ListenerContext)      {}
func (a *coverageTypedAdapter) TrackOffset(uint16, *models.Offset)        {}
func (a *coverageTypedAdapter) UnwrapTypedConsumer() models.TypedConsumer { return a.c }

func TestStream_TypedPrefetchAbortWaitDelayAndPendingAckGrowth(t *testing.T) {
	// 1. Typed consumer + prefetch enabled exercises buildTypedEventHandlers, handleTypedDeletion, handleTypedExpiration.
	cfg := &config.Dcp{
		Metadata:           config.Metadata{Type: config.MetadataTypeNoop},
		Checkpoint:         config.Checkpoint{Type: "manual", AutoReset: config.CheckpointAutoResetEarliest},
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
		Dcp: config.ExternalDcp{
			Prefetch: config.DCPPrefetch{Enabled: true, BufferSize: "64kb", Workers: 2},
			Group:    config.DCPGroup{Membership: config.DCPGroupMembership{Type: "static", MemberNumber: 1, TotalMembers: 1}},
		},
	}
	cfg.ApplyDefaults()

	seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](2)
	fc := &fullStreamMockClient{numVBuckets: 2, seqNos: seqNos}
	tc := &coverageTypedConsumer{}
	vbd := &staticTestVBD{vbIDs: []uint16{0, 1}}
	st := NewStream(
		fc, metadata.NewNoopMetadata(cfg, 2), cfg, couchbase.SrvVer720, &couchbase.BucketInfo{},
		vbd, &coverageTypedAdapter{c: tc}, map[uint32]string{}, make(chan struct{}), nil, tracing.NewTracerComponent(),
	).(*stream)
	st.SetSystemEventHandler(nil) // nil defaults safely

	st.Open()
	obs, ok := st.GetObservers().Load(0)
	if !ok {
		t.Fatal("missing observer for vb 0")
	}
	obs.SetVbUUID(11)
	obs.SnapshotMarker(models.DcpSnapshotMarker{VbID: 0, StartSeqNo: 1, EndSeqNo: 10})
	nowCas := uint64(time.Now().UnixNano())
	obs.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 1, Key: []byte("k1"), Value: []byte("v1"), Cas: nowCas})
	obs.Deletion(gocbcore.DcpDeletion{VbID: 0, SeqNo: 2, Key: []byte("k2"), Cas: nowCas})
	obs.Expiration(gocbcore.DcpExpiration{VbID: 0, SeqNo: 3, Key: []byte("k3"), Cas: nowCas})

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && (tc.muts.Load() < 1 || tc.dels.Load() < 1 || tc.exps.Load() < 1) {
		time.Sleep(10 * time.Millisecond)
	}
	if tc.muts.Load() != 1 || tc.dels.Load() != 1 || tc.exps.Load() != 1 {
		t.Fatalf("typed prefetch counts = mut:%d del:%d exp:%d", tc.muts.Load(), tc.dels.Load(), tc.exps.Load())
	}

	// 2. waitDelayOrClosed (<=0, timer, closed), waitBeforeStateChangedReopen, closeForFollowUpRebalance, Abort.
	if !st.waitDelayOrClosed(0) {
		t.Fatal("expected waitDelayOrClosed(0) true while open")
	}
	if !st.waitDelayOrClosed(5 * time.Millisecond) {
		t.Fatal("expected waitDelayOrClosed(5ms) true while open")
	}
	if !st.waitBeforeStateChangedReopen(context.Background(), gocbcore.ErrDCPStreamStateChanged, 0) {
		t.Fatal("expected waitBeforeStateChangedReopen true with active context")
	}
	cxlCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if st.waitBeforeStateChangedReopen(cxlCtx, gocbcore.ErrDCPStreamStateChanged, 0) {
		t.Fatal("expected waitBeforeStateChangedReopen false with canceled context")
	}
	_ = st.closeForFollowUpRebalance()
	st.Abort()
	st.StopPermanently(true)
	if st.waitDelayOrClosed(time.Second) {
		t.Fatal("expected waitDelayOrClosed false after StopPermanently")
	}

	// 3. pendingAckState overflow map beyond default 1024 slots.
	pa := newPendingAckState()
	slot := pa.slotFor(1500)
	if slot == nil || pa.slotFor(1500) != slot {
		t.Fatalf("expected pendingAckState overflow slot for vbID 1500")
	}
	pa.addUnackedValue(1500, models.EventOffset{VbUUID: 1, SeqNo: 5}, false)
	pa.reset()
	if pa.count() != 0 {
		t.Fatalf("expected 0 unacked after reset, got %d", pa.count())
	}

	// 4. pendingAckState.slotDeferredCoords (empty, defOffset, defValue) & completeEventAckValue nil-pendingAcks branch.
	slot0 := pa.slotFor(0)
	if u, s := pa.slotDeferredCoords(slot0); u != 0 || s != 0 {
		t.Fatalf("expected (0,0) for empty slot, got (%d,%d)", u, s)
	}
	slot0.defOffset = &models.Offset{VbUUID: 9, SeqNo: 42}
	if u, s := pa.slotDeferredCoords(slot0); u != 9 || s != 42 {
		t.Fatalf("expected (9,42) for defOffset slot, got (%d,%d)", u, s)
	}
	slot0.defIsValue = true
	slot0.defValue = models.EventOffset{VbUUID: 7, SeqNo: 99}
	if u, s := pa.slotDeferredCoords(slot0); u != 7 || s != 99 {
		t.Fatalf("expected (7,99) for defValue slot, got (%d,%d)", u, s)
	}

	// completeEventAckValue with nil pendingAcks updates offsetTable directly when not in OSO snapshot.
	stNilPA := &stream{
		vbIDRange:    &models.VbIDRange{Start: 0, End: 1},
		offsetTable:  make([]vbOffsetSlot, 2),
		assignedVBs:  []bool{true, false},
		dirtyOffsets: wrapper.CreateConcurrentSwissMap[uint16, bool](2),
	}
	stNilPA.completeEventAckValueWithEpoch(0, models.EventOffset{VbUUID: 5, SeqNo: 12}, true, 0, false)
	stNilPA.completeEventAckValueWithEpoch(0, models.EventOffset{VbUUID: 5, SeqNo: 13}, false, 0, false)
	if !stNilPA.offsetTable[0].set || stNilPA.offsetTable[0].offset.SeqNo != 13 {
		t.Fatalf("expected offsetTable[0] seqno=13, got set=%v seqno=%d",
			stNilPA.offsetTable[0].set, stNilPA.offsetTable[0].offset.SeqNo)
	}

	// dispatchPersistSeqNo with nil payload, nil observers, missing vb, and valid observer.
	stNilPA.dispatchPersistSeqNo(nil)
	stNilPA.dispatchPersistSeqNo(&models.PersistSeqNo{VbID: 0, VbUUID: 1, SeqNo: 100})
	obsMap := wrapper.CreateConcurrentSwissMap[uint16, couchbase.Observer](2)
	obsMap.Store(0, obs)
	stNilPA.observers = obsMap
	stNilPA.dispatchPersistSeqNo(&models.PersistSeqNo{VbID: 1, VbUUID: 1, SeqNo: 50})
	stNilPA.dispatchPersistSeqNo(&models.PersistSeqNo{VbID: 0, VbUUID: 1, SeqNo: 100})

	// checkpoint shareSaveLockWith(nil), effectiveSaveLock, effectiveSaveSeq, and currentBucketUUID fallback.
	parentCP := &checkpoint{saveLock: &sync.Mutex{}, bucketUUID: "bucket-uuid-1"}
	childCP := &checkpoint{saveLock: &sync.Mutex{}}
	childCP.shareSaveLockWith(nil)
	if childCP.effectiveSaveLock() != childCP.saveLock {
		t.Fatal("expected childCP to keep its own saveLock after shareSaveLockWith(nil)")
	}
	childCP.shareSaveLockWith(parentCP)
	if childCP.effectiveSaveLock() != parentCP.saveLock || childCP.effectiveSaveSeq() != &parentCP.saveSeq {
		t.Fatal("expected childCP to share parentCP saveLock and saveSeq")
	}
	if got := parentCP.currentBucketUUID(); got != "bucket-uuid-1" {
		t.Fatalf("currentBucketUUID() = %q, want bucket-uuid-1", got)
	}
}

func TestStream_StaleStreamEndFencedAcrossRemoveReaddAndDuplicateReopenDeduped(t *testing.T) {
	t.Run("stale StreamEnd with old vbGen ignored after incremental remove and readd", func(t *testing.T) {
		st, _, _ := newFullTestStream(couchbase.SrvVer720, &couchbase.BucketInfo{})
		st.Open()
		defer st.Close(true)

		lc := st.lifecycle
		oldGen := lc.currentVBGen(0)
		lc.markVBRemoved(0)
		lc.clearVBRemoved(0) // simulates re-acquiring vb 0 (removedVBs[0]==false, vbGen bumped)

		beforeActive := lc.activeStreams.Load()
		st.listenEndAt(models.DcpStreamEndContext{Event: models.DcpStreamEnd{VbID: 0}, Err: nil}, lc, oldGen)

		if lc.activeStreams.Load() != beforeActive {
			t.Fatalf("stale StreamEnd decremented activeStreams: got %d, want %d", lc.activeStreams.Load(), beforeActive)
		}
		if lc.isVBEnded(0) {
			t.Fatal("stale StreamEnd marked re-added vb 0 as ended")
		}
	})

	t.Run("duplicate StreamEnd during retrying reopen does not kill recovered stream", func(t *testing.T) {
		seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](1)
		seqNos.Store(0, 10)
		baseClient := &fullStreamMockClient{numVBuckets: 1, seqNos: seqNos}
		mockClient := &resyncStreamMockClient{fullStreamMockClient: baseClient}

		var openCalls atomic.Int32
		var closeCalls atomic.Int32
		attempt1Entered := make(chan struct{})
		releaseAttempt1 := make(chan struct{})
		recovered := make(chan struct{})

		mockClient.onOpen = func(_ context.Context, _ uint16, _ *models.Offset, _ couchbase.Observer) error {
			n := openCalls.Add(1)
			switch n {
			case 1:
				return nil // initial Open
			case 2:
				close(attempt1Entered)
				<-releaseAttempt1
				return gocbcore.ErrDocumentExists
			case 3:
				close(recovered)
				return nil // retry succeeds
			default:
				return gocbcore.ErrDocumentExists // any duplicate reopen after recovery would fail & close!
			}
		}
		mockClient.onClose = func(_ context.Context, _ uint16) error {
			closeCalls.Add(1)
			return nil
		}

		cfg := &config.Dcp{
			Metadata:           config.Metadata{Type: config.MetadataTypeNoop},
			Checkpoint:         config.Checkpoint{Type: "manual", AutoReset: config.CheckpointAutoResetEarliest},
			RollbackMitigation: config.RollbackMitigation{Disabled: true},
			Dcp: config.ExternalDcp{
				Group: config.DCPGroup{
					Membership: config.DCPGroupMembership{
						Type:         membership.StaticMembershipType,
						MemberNumber: 1,
						TotalMembers: 1,
					},
				},
			},
		}
		vbd := NewVBucketDiscovery(mockClient, cfg, 1, EventBus.New())
		defer vbd.Close()

		st := NewStream(
			mockClient, metadata.NewNoopMetadata(cfg, 1), cfg, couchbase.SrvVer720, &couchbase.BucketInfo{},
			vbd, &recordingConsumer{ack: true}, map[uint32]string{}, make(chan struct{}), &models.EmptyEventHandler{}, tracing.NewTracerComponent(),
		).(*stream)
		st.reopenMaxRetries = 5
		st.reopenRetryDelay = 5 * time.Millisecond
		st.Open()
		defer st.Close(true)

		lc := st.lifecycle
		// First StreamEnd triggers G1 which blocks in attempt 1.
		st.listenEnd(models.DcpStreamEndContext{Event: models.DcpStreamEnd{VbID: 0}, Err: gocbcore.ErrDCPStreamClosed}, lc)
		<-attempt1Entered

		// Duplicate StreamEnd arrives while G1 is already mid-reopen; G2 queues behind vbMu.
		st.listenEnd(models.DcpStreamEndContext{Event: models.DcpStreamEnd{VbID: 0}, Err: gocbcore.ErrDCPStreamClosed}, lc)
		time.Sleep(15 * time.Millisecond)
		close(releaseAttempt1)

		select {
		case <-recovered:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for G1 retry to recover stream")
		}
		time.Sleep(40 * time.Millisecond)

		if got := openCalls.Load(); got != 3 {
			t.Fatalf("expected exactly 3 open calls (initial + attempt1 + attempt2), got %d (duplicate reopen ran)", got)
		}
		if got := closeCalls.Load(); got != 1 {
			t.Fatalf("expected only 1 cleanup close (from attempt 1 ErrDocumentExists), got %d", got)
		}
	})
}

func TestStream_NonRollbackFailoverResetsPendingAcksAndRejectsRetiredBranchAck(t *testing.T) {
	st := newAssignedUnitTestStream(2)
	st.config = &config.Dcp{
		Checkpoint:         config.Checkpoint{AutoReset: CheckpointAutoResetTypeLatest},
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
	}
	st.pendingAcks = newPendingAckState()
	st.offsetTable = initOffsetTable(2, st.offsets, st.dirtyOffsets)

	obs := couchbase.NewObserver(st.config, 0, 100, func(models.ListenerArgs) {}, func(models.DcpStreamEndContext) {}, nil, tracing.NewTracerComponent())
	st.observers = wrapper.CreateConcurrentSwissMap[uint16, couchbase.Observer](2)
	st.observers.Store(0, obs)

	// 1. Non-rollback initial (0, 0) open under AutoReset=latest must mark dirty so VbUUID persists.
	st.onStreamOpen(couchbase.StreamOpenResult{VbID: 0, VbUUID: 100, SeqNo: 0, RolledBack: false})
	if d0, _ := st.dirtyOffsets.Load(0); !d0 || !st.anyDirtyOffset.Load() {
		t.Fatal("expected AutoReset=latest non-rollback (0, 0) open to mark vb 0 dirty")
	}

	// 2. Advance vb 0 on branch 100, queue a pending ack on branch 100, then non-rollback failover to branch 200.
	obs.SetVbUUID(100)
	st.setOffset(0, &models.Offset{
		SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 1, EndSeqNo: 10},
		VbUUID:         100,
		SeqNo:          10,
	}, true)
	st.pendingAcks.addUnackedOffset(0, &models.Offset{VbUUID: 100, SeqNo: 11}, false)

	obs.SetVbUUID(200) // retires branch 100
	st.onStreamOpen(couchbase.StreamOpenResult{VbID: 0, VbUUID: 200, SeqNo: 10, RolledBack: false})

	if st.pendingAcks.count() != 0 {
		t.Fatalf("expected non-rollback failover to reset pendingAcks for vb 0, got %d", st.pendingAcks.count())
	}

	// Retired branch 100 offset (seqNo 15 > current 10, same VbUUID=100 as current) must be rejected as stale!
	st.setOffset(0, &models.Offset{
		SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 11, EndSeqNo: 15},
		VbUUID:         100,
		SeqNo:          15,
	}, true)
	if off, _ := st.offsets.Load(0); off.VbUUID != 100 || off.SeqNo != 10 {
		t.Fatalf("retired branch 100 advanced offset past failover: got %+v", off)
	}

	// 3. Rollback to empty active vBucket (SeqNo=0, LatestSeqNo=0) must clamp LatestSeqNo to 0.
	st.onStreamOpen(couchbase.StreamOpenResult{VbID: 0, VbUUID: 200, SeqNo: 0, LatestSeqNo: 0, RolledBack: true})
	if off, _ := st.offsets.Load(0); off.SeqNo != 0 || off.LatestSeqNo != 0 {
		t.Fatalf("expected rollback to (0, 0) to clamp LatestSeqNo=0, got %+v", off)
	}
}

func TestStream_InitialOpenRetriesBarrierOnTopologyChangeAndNonIncrementalSuperseded(t *testing.T) {
	t.Run("initial open retries barrier when topology epoch changes mid-wait", func(t *testing.T) {
		bus := EventBus.New()
		cfg := &config.Dcp{
			Metadata:           config.Metadata{Type: config.MetadataTypeNoop},
			Checkpoint:         config.Checkpoint{Type: "manual", AutoReset: config.CheckpointAutoResetEarliest},
			RollbackMitigation: config.RollbackMitigation{Disabled: true},
			Dcp: config.ExternalDcp{
				Group: config.DCPGroup{
					Membership: config.DCPGroupMembership{
						Type:               membership.KubernetesHaMembershipType,
						AssignmentStrategy: config.VBucketAssignmentConsistent,
						RebalanceDelay:     2 * time.Second,
					},
				},
			},
		}
		const numVBs = 4
		seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](numVBs)
		for i := range numVBs {
			seqNos.Store(uint16(i), 0)
		}
		mockClient := &fullStreamMockClient{numVBuckets: numVBs, seqNos: seqNos}
		vbd := NewVBucketDiscovery(mockClient, cfg, numVBs, bus).(*vBucketDiscovery)
		defer vbd.Close()

		e1 := membership.ComputeTopologyEpoch(config.VBucketAssignmentConsistent, []string{"pod-a", "pod-b"})
		e2 := membership.ComputeTopologyEpoch(config.VBucketAssignmentConsistent, []string{"pod-a", "pod-b", "pod-c"})

		var waitEpochs []uint64
		var mu sync.Mutex
		coord := &fakeRebalanceCoordinator{
			waitFn: func(_ context.Context, epoch uint64) bool {
				mu.Lock()
				waitEpochs = append(waitEpochs, epoch)
				mu.Unlock()
				if epoch == e1 {
					// Simulate topology advancing to e2 mid-barrier, aborting e1 wait.
					bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{
						MemberNumber:       1,
						TotalMembers:       3,
						MemberID:           "pod-a",
						MemberIDs:          []string{"pod-a", "pod-b", "pod-c"},
						Epoch:              e2,
						AssignmentStrategy: config.VBucketAssignmentConsistent,
					})
					bus.WaitAsync()
					return false
				}
				return true
			},
		}
		vbd.SetRebalanceCoordinator(coord)

		bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{
			MemberNumber:       1,
			TotalMembers:       2,
			MemberID:           "pod-a",
			MemberIDs:          []string{"pod-a", "pod-b"},
			Epoch:              e1,
			AssignmentStrategy: config.VBucketAssignmentConsistent,
		})
		bus.WaitAsync()

		st := NewStream(
			mockClient, metadata.NewNoopMetadata(cfg, numVBs), cfg, couchbase.SrvVer720, &couchbase.BucketInfo{},
			vbd, &recordingConsumer{ack: true}, map[uint32]string{}, make(chan struct{}), &models.EmptyEventHandler{}, tracing.NewTracerComponent(),
		).(*stream)
		st.Open()
		defer st.Close(true)

		mu.Lock()
		got := slices.Clone(waitEpochs)
		mu.Unlock()
		if len(got) != 2 || got[0] != e1 || got[1] != e2 {
			t.Fatalf("expected initial open to retry barrier for e2 after e1 interrupted, got waitEpochs=%v", got)
		}
	})

	t.Run("non-incremental reconcileForRebalance returns superseded when epoch changes before open", func(t *testing.T) {
		bus := EventBus.New()
		cfg := &config.Dcp{
			Metadata:           config.Metadata{Type: config.MetadataTypeNoop},
			Checkpoint:         config.Checkpoint{Type: "manual", AutoReset: config.CheckpointAutoResetEarliest},
			RollbackMitigation: config.RollbackMitigation{Disabled: true},
			Dcp: config.ExternalDcp{
				Group: config.DCPGroup{
					Membership: config.DCPGroupMembership{
						Type:               membership.KubernetesHaMembershipType,
						AssignmentStrategy: config.VBucketAssignmentConsistent,
						RebalanceDelay:     time.Second,
					},
				},
			},
		}
		const numVBs = 4
		seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](numVBs)
		for i := range numVBs {
			seqNos.Store(uint16(i), 0)
		}
		mockClient := &fullStreamMockClient{numVBuckets: numVBs, seqNos: seqNos}
		vbd := NewVBucketDiscovery(mockClient, cfg, numVBs, bus).(*vBucketDiscovery)
		defer vbd.Close()

		e1 := membership.ComputeTopologyEpoch(config.VBucketAssignmentConsistent, []string{"pod-a", "pod-b"})
		e2 := membership.ComputeTopologyEpoch(config.VBucketAssignmentConsistent, []string{"pod-a", "pod-b", "pod-c"})
		bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{
			MemberNumber:       1,
			TotalMembers:       3,
			MemberID:           "pod-a",
			MemberIDs:          []string{"pod-a", "pod-b", "pod-c"},
			Epoch:              e2,
			AssignmentStrategy: config.VBucketAssignmentConsistent,
		})
		bus.WaitAsync()

		st := NewStream(
			mockClient, metadata.NewNoopMetadata(cfg, numVBs), cfg, couchbase.SrvVer720, &couchbase.BucketInfo{},
			vbd, &recordingConsumer{ack: true}, map[uint32]string{}, make(chan struct{}), &models.EmptyEventHandler{}, tracing.NewTracerComponent(),
		).(*stream)

		// Stream is not open -> non-incremental path in reconcileForRebalance.
		// approvedEpoch=e1 while current epoch is e2 -> must return superseded=true without opening.
		if !st.reconcileForRebalance(e1) {
			t.Fatal("expected non-incremental reconcileForRebalance to report superseded=true")
		}
		if st.IsOpen() {
			t.Fatal("superseded non-incremental reconcileForRebalance must not open streams")
		}
	})
}

func TestStream_FiniteModeEndTimeRebalanceRaceZeroVBsAndBacklogCatchup(t *testing.T) {
	t.Run("rebalance closing during drainAll must not emit terminal finish", func(t *testing.T) {
		endTime := time.Now().Add(-10 * time.Millisecond)
		cfg := &config.Dcp{
			Metadata:           config.Metadata{Type: config.MetadataTypeNoop},
			Checkpoint:         config.Checkpoint{Type: "manual", AutoReset: config.CheckpointAutoResetEarliest},
			RollbackMitigation: config.RollbackMitigation{Disabled: true},
			Dcp:                config.ExternalDcp{Mode: config.DcpModeFinite, EndTime: &endTime},
		}

		inHandler := make(chan struct{})
		releaseHandler := make(chan struct{})
		disp := newEventDispatcher(1, 64*1024, func(_ models.ListenerArgs) {
			close(inHandler)
			<-releaseHandler
		}, nil)
		defer func() {
			disp.abort()
			disp.wait()
		}()

		disp.enqueueEvent(models.ListenerArgs{
			Event: models.DcpMutation{DcpMutation: &gocbcore.DcpMutation{VbID: 0, SeqNo: 1, Key: []byte("k")}},
		})
		<-inHandler

		lc := newStreamLifecycle()
		st := &stream{config: cfg, closedCh: make(chan struct{}), eventDispatcher: disp}
		st.startEndTimeTimer(lc, true)
		time.Sleep(20 * time.Millisecond)

		// Simulate rebalance marking lifecycle closing and aborting dispatcher before handler finishes.
		lc.markClosing()
		disp.abort()
		close(releaseHandler)
		lc.wg.Wait()

		select {
		case terminal := <-lc.done:
			t.Fatalf("startEndTimeTimer must not call lifecycle.finish(%v) after lifecycle.markClosing()", terminal)
		default:
		}
	})

	t.Run("zero assigned vBuckets with elapsed EndTime finishes immediately", func(t *testing.T) {
		past := time.Now().Add(-time.Second)
		cfg := &config.Dcp{
			Dcp: config.ExternalDcp{Mode: config.DcpModeFinite, EndTime: &past},
		}
		lc := newStreamLifecycle()
		st := &stream{config: cfg}
		st.openAssignedStreamsLocked(nil, lc, time.Now())

		select {
		case terminal := <-lc.done:
			if !terminal {
				t.Fatal("expected terminal=true finish for 0 vBuckets with elapsed EndTime")
			}
		default:
			t.Fatal("expected 0 assigned vBuckets with elapsed EndTime to finish immediately")
		}
	})

	t.Run("startEndTimeTimer waits for active backlog catchup to endTime seqNo", func(t *testing.T) {
		endTime := time.Now().Add(20 * time.Millisecond)
		cfg := &config.Dcp{
			Metadata:           config.Metadata{Type: config.MetadataTypeNoop},
			Checkpoint:         config.Checkpoint{Type: "manual", AutoReset: config.CheckpointAutoResetEarliest},
			RollbackMitigation: config.RollbackMitigation{Disabled: true},
			Dcp:                config.ExternalDcp{Mode: config.DcpModeFinite, EndTime: &endTime},
		}

		seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](1)
		seqNos.Store(0, 5)
		mockClient := &fullStreamMockClient{numVBuckets: 1, seqNos: seqNos}

		offsets := wrapper.CreateConcurrentSwissMap[uint16, *models.Offset](1)
		offsets.Store(0, &models.Offset{
			SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 0, EndSeqNo: 0},
			VbUUID:         10,
			SeqNo:          0,
			LatestSeqNo:    helpers.MaxIntValue,
		})
		dirty := wrapper.CreateConcurrentSwissMap[uint16, bool](1)

		lc := newStreamLifecycle()
		st := &stream{
			config:       cfg,
			client:       mockClient,
			offsets:      offsets,
			dirtyOffsets: dirty,
			assignedVBs:  []bool{true},
			closedCh:     make(chan struct{}),
		}
		st.startEndTimeTimer(lc, true)

		// Advance seqNo 1 -> 5 over ~100ms (past endTime) and confirm finish only occurs after reaching 5.
		for seq := uint64(1); seq <= 5; seq++ {
			time.Sleep(25 * time.Millisecond)
			if seq < 5 {
				select {
				case <-lc.done:
					t.Fatalf("startEndTimeTimer terminated prematurely at seqNo=%d before backlog seqNo=5", seq-1)
				default:
				}
			}
			st.setOffset(0, &models.Offset{
				SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 1, EndSeqNo: 5},
				VbUUID:         10,
				SeqNo:          seq,
				LatestSeqNo:    helpers.MaxIntValue,
			}, true)
		}

		select {
		case <-lc.done:
		case <-time.After(2 * time.Second):
			t.Fatal("startEndTimeTimer did not finish after backlog caught up to target seqNo=5")
		}
	})
}

func TestStream_IncrementalFullStateConcurrentSaveMarksAddedDirtyAndForceFullRebalanceSkipsSave(t *testing.T) {
	t.Run("concurrent Save during incremental full-state Load marks added vBuckets dirty", func(t *testing.T) {
		seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](2)
		seqNos.Store(0, 10)
		seqNos.Store(1, 20)
		mockClient := &fullStreamMockClient{numVBuckets: 2, seqNos: seqNos}

		loadState := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](2)
		loadState.Store(0, &models.CheckpointDocument{
			Checkpoint: &models.CheckpointDocumentCheckpoint{
				VbUUID:   11,
				SeqNo:    10,
				Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 1, EndSeqNo: 10},
			},
		})
		loadState.Store(1, &models.CheckpointDocument{
			Checkpoint: &models.CheckpointDocumentCheckpoint{
				VbUUID:   22,
				SeqNo:    20,
				Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 1, EndSeqNo: 20},
			},
		})

		var stRef *stream
		var injectedSave atomic.Bool
		meta := &hookedFullStateMetadata{
			loadState: loadState,
			onLoad: func(vbIDs []uint16) {
				if len(vbIDs) == 1 && vbIDs[0] == 1 && injectedSave.CompareAndSwap(false, true) {
					// Simulate scheduled parent Save() racing while addedCP.Load() runs.
					stRef.setOffset(0, &models.Offset{
						SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 1, EndSeqNo: 12},
						VbUUID:         11,
						SeqNo:          12,
					}, true)
					stRef.Save()
				}
			},
		}

		cfg := &config.Dcp{
			Metadata:           config.Metadata{Type: config.MetadataTypeNoop},
			Checkpoint:         config.Checkpoint{Type: CheckpointTypeAuto, AutoReset: config.CheckpointAutoResetEarliest, Interval: time.Hour},
			RollbackMitigation: config.RollbackMitigation{Disabled: true},
			Dcp: config.ExternalDcp{
				Group: config.DCPGroup{
					Membership: config.DCPGroupMembership{
						Type:               membership.StaticMembershipType,
						AssignmentStrategy: config.VBucketAssignmentRange,
						MemberNumber:       1,
						TotalMembers:       2,
					},
				},
			},
		}
		vbd := NewVBucketDiscovery(mockClient, cfg, 2, EventBus.New())
		defer vbd.Close()

		st := NewStream(
			mockClient, meta, cfg, couchbase.SrvVer720, &couchbase.BucketInfo{},
			vbd, &recordingConsumer{ack: true}, map[uint32]string{}, make(chan struct{}), &models.EmptyEventHandler{}, tracing.NewTracerComponent(),
		).(*stream)
		stRef = st
		st.Open()
		defer st.Close(true)

		st.opMu.Lock()
		st.acquireAddedVBucketsLocked([]uint16{1}, []uint16{0, 1})
		st.opMu.Unlock()

		// Immediate full-state recovery Save() restores vb 1 alongside vb 0 right away.
		meta.mu.Lock()
		saved := meta.savedDump
		saveCount := meta.saveCalls
		meta.mu.Unlock()
		if saveCount < 2 {
			t.Fatalf("expected immediate recovery full-state Save after concurrent Save, got %d save calls", saveCount)
		}
		if saved[0] == nil || saved[0].Checkpoint.SeqNo != 12 {
			t.Fatalf("expected saved vb 0 seqNo=12, got %+v", saved[0])
		}
		if saved[1] == nil || saved[1].Checkpoint.SeqNo != 20 {
			t.Fatalf("expected saved vb 1 seqNo=20 after immediate recovery Save, got %+v", saved[1])
		}
		_, dirty, anyDirty := st.GetOffsets()
		d1, _ := dirty.Load(1)
		if d1 || anyDirty {
			t.Fatalf("expected dirty flags cleared after successful recovery Save, d1=%v anyDirty=%v", d1, anyDirty)
		}
		if open, active, assigned := st.ActiveStreamStatus(); !open || active != 2 || assigned != 2 {
			t.Fatalf("expected atomic ActiveStreamStatus (true, 2, 2), got (%v, %d, %d)", open, active, assigned)
		}
	})

	t.Run("failed immediate full-state recovery Save keeps added vBucket dirty", func(t *testing.T) {
		seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](2)
		seqNos.Store(0, 10)
		seqNos.Store(1, 20)
		mockClient := &fullStreamMockClient{numVBuckets: 2, seqNos: seqNos}
		loadState := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](2)
		loadState.Store(0, &models.CheckpointDocument{
			Checkpoint: &models.CheckpointDocumentCheckpoint{
				VbUUID:   11,
				SeqNo:    10,
				Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 1, EndSeqNo: 10},
			},
		})
		loadState.Store(1, &models.CheckpointDocument{
			Checkpoint: &models.CheckpointDocumentCheckpoint{
				VbUUID:   22,
				SeqNo:    20,
				Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 1, EndSeqNo: 20},
			},
		})

		var stRef *stream
		var injectedSave atomic.Bool
		meta := &hookedFullStateMetadata{
			loadState: loadState,
			failOn:    2,
			onLoad: func(vbIDs []uint16) {
				if len(vbIDs) == 1 && vbIDs[0] == 1 && injectedSave.CompareAndSwap(false, true) {
					stRef.setOffset(0, &models.Offset{
						SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 1, EndSeqNo: 12},
						VbUUID:         11,
						SeqNo:          12,
					}, true)
					stRef.Save()
				}
			},
		}
		cfg := &config.Dcp{
			Metadata:           config.Metadata{Type: config.MetadataTypeNoop},
			Checkpoint:         config.Checkpoint{Type: CheckpointTypeAuto, AutoReset: config.CheckpointAutoResetEarliest, Interval: time.Hour},
			RollbackMitigation: config.RollbackMitigation{Disabled: true},
			Dcp: config.ExternalDcp{
				Group: config.DCPGroup{
					Membership: config.DCPGroupMembership{
						Type:               membership.StaticMembershipType,
						AssignmentStrategy: config.VBucketAssignmentRange,
						MemberNumber:       1,
						TotalMembers:       2,
					},
				},
			},
		}
		vbd := NewVBucketDiscovery(mockClient, cfg, 2, EventBus.New())
		defer vbd.Close()
		st := NewStream(
			mockClient, meta, cfg, couchbase.SrvVer720, &couchbase.BucketInfo{},
			vbd, &recordingConsumer{ack: true}, map[uint32]string{}, make(chan struct{}), &models.EmptyEventHandler{}, tracing.NewTracerComponent(),
		).(*stream)
		stRef = st
		st.Open()
		defer st.Close(true)

		st.opMu.Lock()
		st.acquireAddedVBucketsLocked([]uint16{1}, []uint16{0, 1})
		st.opMu.Unlock()

		_, dirty, anyDirty := st.GetOffsets()
		d1, _ := dirty.Load(1)
		if !d1 || !anyDirty {
			t.Fatalf("expected added vb 1 to remain dirty after failed recovery Save, d1=%v anyDirty=%v", d1, anyDirty)
		}
	})

	t.Run("MarkForceFullRebalance closes without saving stale pre-eviction offsets", func(t *testing.T) {
		seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](2)
		seqNos.Store(0, 10)
		seqNos.Store(1, 20)
		mockClient := &fullStreamMockClient{numVBuckets: 2, seqNos: seqNos}
		loadState := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](2)
		loadState.Store(0, models.NewEmptyCheckpointDocument(""))
		loadState.Store(1, models.NewEmptyCheckpointDocument(""))
		meta := &fakeCheckpointMetadata{loadState: loadState, loadExist: true}

		cfg := &config.Dcp{
			Metadata:           config.Metadata{Type: config.MetadataTypeNoop},
			Checkpoint:         config.Checkpoint{Type: CheckpointTypeAuto, AutoReset: config.CheckpointAutoResetEarliest, Interval: time.Hour},
			RollbackMitigation: config.RollbackMitigation{Disabled: true},
			Dcp: config.ExternalDcp{
				Group: config.DCPGroup{
					Membership: config.DCPGroupMembership{
						Type:         membership.StaticMembershipType,
						MemberNumber: 1,
						TotalMembers: 1,
					},
				},
			},
		}
		vbd := NewVBucketDiscovery(mockClient, cfg, 2, EventBus.New())
		defer vbd.Close()

		st := NewStream(
			mockClient, meta, cfg, couchbase.SrvVer720, &couchbase.BucketInfo{},
			vbd, &recordingConsumer{ack: true}, map[uint32]string{}, make(chan struct{}), &models.EmptyEventHandler{}, tracing.NewTracerComponent(),
		).(*stream)
		st.Open()
		defer st.Close(true)

		// Dirty local offset before forced self-eviction rebalance.
		st.setOffset(0, &models.Offset{
			SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 1, EndSeqNo: 5},
			VbUUID:         100,
			SeqNo:          5,
		}, true)

		st.MarkForceFullRebalance()
		_ = st.releaseForRebalance()

		if st.IsOpen() {
			t.Fatal("expected forced full rebalance release to close stream completely")
		}
		if calls := meta.saveCalls.Load(); calls != 0 {
			t.Fatalf("expected forced full rebalance release to skip checkpoint Save (prevent clobbering peer offsets), got %d saves", calls)
		}
	})
}

type hookedFullStateMetadata struct {
	mu        sync.Mutex
	loadState *wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument]
	onLoad    func(vbIDs []uint16)
	savedDump map[uint16]*models.CheckpointDocument
	saveCalls int
	failOn    int
}

func (m *hookedFullStateMetadata) Save(state map[uint16]*models.CheckpointDocument, _ map[uint16]bool, _ string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.saveCalls++
	if m.failOn > 0 && m.saveCalls == m.failOn {
		return errors.New("injected save failure")
	}
	m.savedDump = state
	return nil
}

func (m *hookedFullStateMetadata) Load(vbIDs []uint16, _ string) (*wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument], bool, error) {
	if m.onLoad != nil {
		m.onLoad(vbIDs)
	}
	res := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](uint64(len(vbIDs)))
	for _, vb := range vbIDs {
		if doc, ok := m.loadState.Load(vb); ok {
			res.Store(vb, doc)
		}
	}
	return res, true, nil
}

func (m *hookedFullStateMetadata) Clear(_ []uint16) error { return nil }

type mockBarrierCoord struct {
	membership.RebalanceCoordinator
	onWait func()
}

func (m *mockBarrierCoord) ReportReleased(_ context.Context, _ uint64) error { return nil }

func (m *mockBarrierCoord) WaitAllReleased(_ context.Context, _ uint64) bool {
	if m.onWait != nil {
		m.onWait()
	}
	return false
}

type mockAppliedZeroVBD struct {
	VBucketDiscovery
	applied uint64
	current atomic.Uint64
}

func (m *mockAppliedZeroVBD) CurrentEpoch() uint64       { return m.current.Load() }
func (m *mockAppliedZeroVBD) AppliedEpoch() uint64       { return m.applied }
func (m *mockAppliedZeroVBD) AppliedTotalMembers() int   { return 1 }
func (m *mockAppliedZeroVBD) HasAppliedAssignment() bool { return true }
func (m *mockAppliedZeroVBD) Get() []uint16              { return nil }

type ctxSeqNoClient struct {
	fullStreamMockClient
	started chan struct{}
}

func (c *ctxSeqNoClient) GetVBucketSeqNosWithContext(ctx context.Context, _ bool) (*wrapper.ConcurrentSwissMap[uint16, uint64], error) {
	select {
	case c.started <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestStream_FencingDirtyGenInvalidationBarrierAndEndTime(t *testing.T) {
	t.Run("onStreamOpenAt rejects stale generation and preserves pendingAcks and offset", func(t *testing.T) {
		seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](2)
		seqNos.Store(0, 10)
		mockClient := &fullStreamMockClient{numVBuckets: 1, seqNos: seqNos}
		loadState := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](1)
		loadState.Store(0, models.NewEmptyCheckpointDocument(""))
		meta := &fakeCheckpointMetadata{loadState: loadState, loadExist: true}
		cfg := &config.Dcp{
			Metadata:           config.Metadata{Type: config.MetadataTypeNoop},
			Checkpoint:         config.Checkpoint{Type: CheckpointTypeAuto, AutoReset: config.CheckpointAutoResetEarliest, Interval: time.Hour},
			RollbackMitigation: config.RollbackMitigation{Disabled: true},
			Dcp: config.ExternalDcp{
				Group: config.DCPGroup{
					Membership: config.DCPGroupMembership{
						Type:         membership.StaticMembershipType,
						MemberNumber: 1,
						TotalMembers: 1,
					},
				},
			},
		}
		vbd := NewVBucketDiscovery(mockClient, cfg, 1, EventBus.New())
		defer vbd.Close()
		st := NewStream(
			mockClient, meta, cfg, couchbase.SrvVer720, &couchbase.BucketInfo{},
			vbd, &recordingConsumer{ack: true}, map[uint32]string{}, make(chan struct{}), &models.EmptyEventHandler{}, tracing.NewTracerComponent(),
		).(*stream)
		st.Open()
		defer st.Close(true)

		st.setOffset(0, &models.Offset{
			SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 1, EndSeqNo: 10},
			VbUUID:         100,
			SeqNo:          10,
		}, false)
		st.pendingAcks.addUnackedOffset(0, &models.Offset{
			SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 1, EndSeqNo: 11},
			VbUUID:         100,
			SeqNo:          11,
		}, false)
		st.stateMu.RLock()
		lc := st.lifecycle
		curObs, _ := st.observers.Load(0)
		st.stateMu.RUnlock()
		gen := lc.currentVBGen(0)

		// Remove + re-clear vBucket to bump generation so previous gen is stale.
		lc.markVBRemoved(0)
		lc.clearVBRemoved(0)
		st.onStreamOpenAt(couchbase.StreamOpenResult{VbID: 0, VbUUID: 999, SeqNo: 0, RolledBack: true}, lc, gen, curObs)

		off, _ := st.offsets.Load(0)
		if off.VbUUID != 100 || off.SeqNo != 10 {
			t.Fatalf("stale onStreamOpenAt overwrote offset: got %+v", off)
		}
		if st.pendingAcks.count() == 0 {
			t.Fatal("stale onStreamOpenAt unexpectedly reset pendingAcks")
		}

		// Evicted/mismatched observer is also rejected even at current gen.
		curGen := lc.currentVBGen(0)
		otherObs := &struct{ couchbase.Observer }{}
		st.onStreamOpenAt(couchbase.StreamOpenResult{VbID: 0, VbUUID: 888, SeqNo: 0, RolledBack: true}, lc, curGen, otherObs)
		off, _ = st.offsets.Load(0)
		if off.VbUUID != 100 {
			t.Fatalf("mismatched observer onStreamOpenAt overwrote offset: got %+v", off)
		}

		// Stale onEndTimeReachedAt and onBranchInvalidatedAt are ignored.
		st.onEndTimeReachedAt(0, lc, gen)
		st.onBranchInvalidatedAt(0, 1, lc, gen)
		if lc.isVBEnded(0) {
			t.Fatal("stale onEndTimeReachedAt unexpectedly ended vBucket")
		}
	})

	t.Run("MarkForceFullRebalance immediately invalidates checkpoint before Save", func(t *testing.T) {
		seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](1)
		seqNos.Store(0, 10)
		mockClient := &fullStreamMockClient{numVBuckets: 1, seqNos: seqNos}
		loadState := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](1)
		loadState.Store(0, models.NewEmptyCheckpointDocument(""))
		meta := &fakeCheckpointMetadata{loadState: loadState, loadExist: true}
		cfg := &config.Dcp{
			Metadata:           config.Metadata{Type: config.MetadataTypeNoop},
			Checkpoint:         config.Checkpoint{Type: CheckpointTypeAuto, AutoReset: config.CheckpointAutoResetEarliest, Interval: time.Hour},
			RollbackMitigation: config.RollbackMitigation{Disabled: true},
			Dcp: config.ExternalDcp{
				Group: config.DCPGroup{
					Membership: config.DCPGroupMembership{
						Type:         membership.StaticMembershipType,
						MemberNumber: 1,
						TotalMembers: 1,
					},
				},
			},
		}
		vbd := NewVBucketDiscovery(mockClient, cfg, 1, EventBus.New())
		defer vbd.Close()
		st := NewStream(
			mockClient, meta, cfg, couchbase.SrvVer720, &couchbase.BucketInfo{},
			vbd, &recordingConsumer{ack: true}, map[uint32]string{}, make(chan struct{}), &models.EmptyEventHandler{}, tracing.NewTracerComponent(),
		).(*stream)
		st.Open()
		defer st.Close(true)

		st.setOffset(0, &models.Offset{
			SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 1, EndSeqNo: 5},
			VbUUID:         100,
			SeqNo:          5,
		}, true)
		st.MarkForceFullRebalance()
		st.Save()
		if calls := meta.saveCalls.Load(); calls != 0 {
			t.Fatalf("expected Save() after MarkForceFullRebalance() to be skipped, got %d", calls)
		}
	})

	t.Run("unmarkSavedOffsets clears dirty on dirty=false metadata advance and keeps dirty on dirty=true", func(t *testing.T) {
		seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](1)
		seqNos.Store(0, 20)
		mockClient := &fullStreamMockClient{numVBuckets: 1, seqNos: seqNos}
		loadState := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](1)
		loadState.Store(0, models.NewEmptyCheckpointDocument(""))
		meta := &fakeCheckpointMetadata{loadState: loadState, loadExist: true}
		cfg := &config.Dcp{
			Metadata:           config.Metadata{Type: config.MetadataTypeNoop},
			Checkpoint:         config.Checkpoint{Type: CheckpointTypeAuto, AutoReset: config.CheckpointAutoResetEarliest, Interval: time.Hour},
			RollbackMitigation: config.RollbackMitigation{Disabled: true},
			Dcp: config.ExternalDcp{
				Group: config.DCPGroup{
					Membership: config.DCPGroupMembership{
						Type:         membership.StaticMembershipType,
						MemberNumber: 1,
						TotalMembers: 1,
					},
				},
			},
		}
		vbd := NewVBucketDiscovery(mockClient, cfg, 1, EventBus.New())
		defer vbd.Close()
		st := NewStream(
			mockClient, meta, cfg, couchbase.SrvVer720, &couchbase.BucketInfo{},
			vbd, &recordingConsumer{ack: true}, map[uint32]string{}, make(chan struct{}), &models.EmptyEventHandler{}, tracing.NewTracerComponent(),
		).(*stream)
		st.Open()
		defer st.Close(true)

		st.setOffset(0, &models.Offset{
			SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 1, EndSeqNo: 10},
			VbUUID:         50,
			SeqNo:          10,
		}, true)
		gen := st.snapshotDirtyGen(0, st.usesOffsetTable())

		// Concurrent dirty=false metadata advance should NOT pin dirty forever.
		st.setOffset(0, &models.Offset{
			SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 1, EndSeqNo: 12},
			VbUUID:         50,
			SeqNo:          12,
		}, false)
		st.unmarkSavedOffsets(map[uint16]savedOffset{
			0: {vbUUID: 50, seqNo: 10, dirtyGen: gen, hasDirtyGen: true},
		})
		if d, _ := st.dirtyOffsets.Load(0); d {
			t.Fatal("expected dirty=false advance during Save to clear dirty flag")
		}

		// Concurrent dirty=true advance MUST keep dirty flag set.
		st.setOffset(0, &models.Offset{
			SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 1, EndSeqNo: 15},
			VbUUID:         50,
			SeqNo:          15,
		}, true)
		gen2 := st.snapshotDirtyGen(0, st.usesOffsetTable())
		st.setOffset(0, &models.Offset{
			SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 1, EndSeqNo: 16},
			VbUUID:         50,
			SeqNo:          16,
		}, true)
		st.unmarkSavedOffsets(map[uint16]savedOffset{
			0: {vbUUID: 50, seqNo: 15, dirtyGen: gen2, hasDirtyGen: true},
		})
		if d, _ := st.dirtyOffsets.Load(0); !d {
			t.Fatal("expected dirty=true advance during Save to preserve dirty flag")
		}
	})

	t.Run("appliedMembershipEpoch preserves zero and waitBarrierLoop delays on epoch 0", func(t *testing.T) {
		vbd := &mockAppliedZeroVBD{applied: 0}
		vbd.current.Store(7)
		cfg := &config.Dcp{
			Dcp: config.ExternalDcp{
				Group: config.DCPGroup{
					Membership: config.DCPGroupMembership{
						RebalanceDelay: 40 * time.Millisecond,
					},
				},
			},
		}
		st := &stream{
			config:           cfg,
			vBucketDiscovery: vbd,
			eventHandler:     &models.EmptyEventHandler{},
			closedCh:         make(chan struct{}),
		}
		if got := st.appliedMembershipEpoch(); got != 0 {
			t.Fatalf("appliedMembershipEpoch() = %d, want 0", got)
		}

		coord := &mockBarrierCoord{
			onWait: func() {
				vbd.current.Store(0)
				st.rebalanceStateMu.Lock()
				st.rebalancePending = true
				st.rebalanceStateMu.Unlock()
			},
		}
		start := time.Now()
		ok, ep := st.waitBarrierLoop(coord, 7, 40*time.Millisecond)
		elapsed := time.Since(start)
		if !ok || ep != 0 {
			t.Fatalf("waitBarrierLoop() = (%v, %d), want (true, 0)", ok, ep)
		}
		if elapsed < 30*time.Millisecond {
			t.Fatalf("expected waitBarrierLoop to delay on supersede to epoch 0, elapsed=%v", elapsed)
		}
	})

	t.Run("openAllStreams retries ErrDocumentExists after closing stale stream", func(t *testing.T) {
		seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](1)
		seqNos.Store(0, 5)
		var attempts atomic.Int32
		mockClient := &fullStreamMockClient{
			numVBuckets: 1,
			seqNos:      seqNos,
			onOpen: func(_ uint16, _ couchbase.Observer) error {
				if attempts.Add(1) == 1 {
					return gocbcore.ErrDocumentExists
				}
				return nil
			},
		}
		loadState := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](1)
		loadState.Store(0, models.NewEmptyCheckpointDocument(""))
		meta := &fakeCheckpointMetadata{loadState: loadState, loadExist: true}
		cfg := &config.Dcp{
			Metadata:           config.Metadata{Type: config.MetadataTypeNoop},
			Checkpoint:         config.Checkpoint{Type: CheckpointTypeAuto, AutoReset: config.CheckpointAutoResetEarliest, Interval: time.Hour},
			RollbackMitigation: config.RollbackMitigation{Disabled: true},
			Dcp: config.ExternalDcp{
				Group: config.DCPGroup{
					Membership: config.DCPGroupMembership{
						Type:         membership.StaticMembershipType,
						MemberNumber: 1,
						TotalMembers: 1,
					},
				},
			},
		}
		vbd := NewVBucketDiscovery(mockClient, cfg, 1, EventBus.New())
		defer vbd.Close()
		st := NewStream(
			mockClient, meta, cfg, couchbase.SrvVer720, &couchbase.BucketInfo{},
			vbd, &recordingConsumer{ack: true}, map[uint32]string{}, make(chan struct{}), &models.EmptyEventHandler{}, tracing.NewTracerComponent(),
		).(*stream)
		st.Open()
		defer st.Close(true)

		if got := attempts.Load(); got < 2 {
			t.Fatalf("expected at least 2 open attempts on ErrDocumentExists, got %d", got)
		}
		if got := mockClient.closeCalls.Load(); got < 1 {
			t.Fatalf("expected CloseStream call before ErrDocumentExists retry, got %d", got)
		}
	})

	t.Run("collectEndTimeCatchupTargets cancels promptly and hasInFlight reports active shard", func(t *testing.T) {
		started := make(chan struct{}, 1)
		cc := &ctxSeqNoClient{
			fullStreamMockClient: fullStreamMockClient{numVBuckets: 1},
			started:              started,
		}
		lc := newStreamLifecycle()
		closedCh := make(chan struct{})
		offsets := wrapper.CreateConcurrentSwissMap[uint16, *models.Offset](1)
		offsets.Store(0, &models.Offset{VbUUID: 1, SeqNo: 0})
		st := &stream{
			client:   cc,
			config:   &config.Dcp{},
			offsets:  offsets,
			closedCh: closedCh,
		}
		done := make(chan map[uint16]uint64, 1)
		go func() {
			_, _, targets, _ := st.collectEndTimeCatchupTargets(lc)
			done <- targets
		}()
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("GetVBucketSeqNosWithContext was not invoked")
		}
		close(closedCh)
		select {
		case res := <-done:
			if res != nil {
				t.Fatalf("expected nil catchup targets on cancel, got %+v", res)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("collectEndTimeCatchupTargets did not exit promptly after closedCh closed")
		}

		disp := &eventDispatcher{
			shards: []*dispatchShard{{inFlight: true}},
		}
		if !disp.hasInFlight() {
			t.Fatal("expected hasInFlight() == true when shard is inFlight with queuedEvents == 0")
		}
		disp.shards[0].inFlight = false
		if disp.hasInFlight() {
			t.Fatal("expected hasInFlight() == false when idle")
		}
	})

	t.Run("zero vBuckets with openNow before EndTime sets hasOpenEndedVBs even if wall clock crosses EndTime", func(t *testing.T) {
		endTime := time.Now().Add(-5 * time.Millisecond)
		openNow := endTime.Add(-10 * time.Millisecond)
		cfg := &config.Dcp{
			Dcp: config.ExternalDcp{Mode: config.DcpModeFinite, EndTime: &endTime},
		}
		lc := newStreamLifecycle()
		st := &stream{config: cfg, closedCh: make(chan struct{})}
		st.openAssignedStreamsLocked(nil, lc, openNow)
		select {
		case <-lc.done:
			t.Fatal("expected openAssignedStreamsLocked not to finish early when EndTime.After(openNow)")
		default:
		}
		// Arming startEndTimeTimer with hasOpenEndedVBs=true completes cleanly even after wall clock crosses EndTime.
		st.startEndTimeTimer(lc, true)
		select {
		case terminal := <-lc.done:
			if !terminal {
				t.Fatal("expected terminal finish from end-time timer")
			}
		case <-time.After(time.Second):
			t.Fatal("expected end-time timer with hasOpenEndedVBs=true to finish lifecycle")
		}
	})

	t.Run("infinite mode reconcile finishes when all desired streams are inactive", func(t *testing.T) {
		seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](2)
		seqNos.Store(0, 1)
		seqNos.Store(1, 1)
		mockClient := &fullStreamMockClient{
			numVBuckets: 2,
			seqNos:      seqNos,
			onOpen: func(vbID uint16, _ couchbase.Observer) error {
				if vbID == 0 {
					return gocbcore.ErrDCPStreamFilterEmpty
				}
				return nil
			},
		}
		loadState := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](2)
		loadState.Store(0, models.NewEmptyCheckpointDocument(""))
		loadState.Store(1, models.NewEmptyCheckpointDocument(""))
		meta := &fakeCheckpointMetadata{loadState: loadState, loadExist: true}
		mm := &mutableTestMembership{
			info: &membership.Model{MemberNumber: 1, TotalMembers: 1, Epoch: 1},
		}
		cfg := &config.Dcp{
			Metadata:           config.Metadata{Type: config.MetadataTypeNoop},
			Checkpoint:         config.Checkpoint{Type: CheckpointTypeAuto, AutoReset: config.CheckpointAutoResetEarliest, Interval: time.Hour},
			RollbackMitigation: config.RollbackMitigation{Disabled: true},
			Dcp: config.ExternalDcp{
				Mode: config.DcpModeInfinite,
				Group: config.DCPGroup{
					Membership: config.DCPGroupMembership{
						Type:               membership.StaticMembershipType,
						AssignmentStrategy: config.VBucketAssignmentRange,
						MemberNumber:       1,
						TotalMembers:       1,
					},
				},
			},
		}
		vbd := &vBucketDiscovery{
			membership:             mm,
			vBucketDiscoveryMetric: &VBucketDiscoveryMetric{},
			vBucketNumber:          2,
			assignmentStrategy:     config.VBucketAssignmentRange,
			closedCh:               make(chan struct{}),
		}
		finishCh := make(chan struct{})
		st := NewStream(
			mockClient, meta, cfg, couchbase.SrvVer720, &couchbase.BucketInfo{},
			vbd, &recordingConsumer{ack: true}, map[uint32]string{}, finishCh, &models.EmptyEventHandler{}, tracing.NewTracerComponent(),
		).(*stream)
		st.Open()
		defer st.Close(true)

		// Verify stream is still alive with vb 1 active before rebalance drops vb 1.
		select {
		case <-finishCh:
			t.Fatal("stream finished prematurely while vb 1 was still active")
		default:
		}

		// Scale to 2 members (range: member 1 keeps only ended vb 0, drops active vb 1).
		mm.set(&membership.Model{MemberNumber: 1, TotalMembers: 2, Epoch: 2})
		st.reconcileForRebalance(2)

		select {
		case <-finishCh:
		case <-time.After(time.Second):
			t.Fatal("expected infinite-mode reconcile leaving 0 active streams to close finishStreamWithCloseCh")
		}
	})
}

func TestStream_LegacyEndTimeCloseNoDeadlockAndSameUUIDReset(t *testing.T) {
	// 1. closeEndedStreamWithRetry must pass vbMu into closeStreamLegacySafe on Couchbase < 5.5.0.
	cli := &fullStreamMockClient{numVBuckets: 2}
	st := &stream{
		client:   cli,
		closedCh: make(chan struct{}),
		streamEndNotSupportedData: &streamEndNotSupportedData{
			closeSem: make(chan struct{}, 1),
		},
	}
	lc := newStreamLifecycle()
	done := make(chan struct{})
	go func() {
		defer close(done)
		st.closeEndedStreamWithRetry(0, lc, 0)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("closeEndedStreamWithRetry deadlocked on legacy closeSem/vbMu")
	}
	if cli.closeCalls.Load() != 1 {
		t.Fatalf("expected 1 closeStream call, got %d", cli.closeCalls.Load())
	}

	// 2. Same-VbUUID non-rollback reopen clears prior unacked pendingAcks so replay cannot stall FIFO.
	pa := newPendingAckState()
	pa.addUnackedOffset(0, &models.Offset{VbUUID: 100, SeqNo: 10}, false)
	if pa.count() != 1 {
		t.Fatalf("expected 1 unacked event, got %d", pa.count())
	}
	obs := couchbase.NewObserver(
		&config.Dcp{RollbackMitigation: config.RollbackMitigation{Disabled: true}},
		0, 100,
		func(models.ListenerArgs) {},
		func(models.DcpStreamEndContext) {},
		map[uint32]string{},
		tracing.NewTracerComponent(),
	)
	offsets := wrapper.CreateConcurrentSwissMap[uint16, *models.Offset](2)
	offsets.Store(0, &models.Offset{VbUUID: 100, SeqNo: 9, SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 0, EndSeqNo: 9}})
	dirty := wrapper.CreateConcurrentSwissMap[uint16, bool](2)
	observers := wrapper.CreateConcurrentSwissMap[uint16, couchbase.Observer](2)
	observers.Store(0, obs)
	st2 := &stream{
		lifecycle:    lc,
		offsets:      offsets,
		dirtyOffsets: dirty,
		observers:    observers,
		assignedVBs:  []bool{true, false},
		pendingAcks:  pa,
		closedCh:     make(chan struct{}),
	}
	st2.onStreamOpenAt(couchbase.StreamOpenResult{VbID: 0, VbUUID: 100, SeqNo: 9, RolledBack: false}, lc, 0, obs)
	if pa.count() != 0 {
		t.Fatalf("expected pendingAcks reset on same-VbUUID reopen, got count=%d", pa.count())
	}

	// 3. cancelPendingRebalance clears rebalancing gauge when stopping an armed timer.
	st3 := &stream{closedCh: make(chan struct{})}
	st3.rebalanceWg.Add(1)
	st3.balancing = true
	st3.rebalancing.Store(true)
	st3.rebalanceTimer = time.AfterFunc(time.Hour, func() {})
	st3.cancelPendingRebalance()
	if st3.rebalancing.Load() {
		t.Fatal("expected rebalancing=false after cancelPendingRebalance stopped armed timer")
	}
}

func TestStream_Iteration1HardeningRegressions(t *testing.T) {
	// 1. Stale pre-reset AckToken and listenerAckCtx are rejected on replayed (VbUUID, SeqNo).
	pa := newPendingAckState()
	off10 := models.EventOffset{VbUUID: 100, SeqNo: 10, StartSeqNo: 1, EndSeqNo: 10}
	ep1 := pa.addUnackedValue(0, off10, false)
	tok1 := models.NewAckTokenWithEpoch(0, off10, false, ep1)
	pa.reset()
	ep2 := pa.addUnackedValue(0, off10, false)
	if ep2 == ep1 {
		t.Fatalf("expected epoch bump on reset, both=%d", ep1)
	}
	vbID, off, inOSO, tokEp, hasEp, ok := tok1.ConsumeWithEpoch()
	if !ok || !hasEp {
		t.Fatalf("expected valid epoch token, ok=%v hasEp=%v", ok, hasEp)
	}
	res := pa.ackEventWithEpoch(vbID, off.VbUUID, off.SeqNo, inOSO, tokEp, hasEp)
	if res.hasData || pa.count() != 1 {
		t.Fatalf("stale pre-reset AckToken must not ack replayed event: res=%+v count=%d", res, pa.count())
	}
	res2 := pa.ackEventWithEpoch(0, off10.VbUUID, off10.SeqNo, false, ep2, true)
	if !res2.hasData || pa.count() != 0 {
		t.Fatalf("current-epoch ack must drain event: res=%+v count=%d", res2, pa.count())
	}

	// 2. updateOffsetSlotLocked stale branch must NOT bump syncedDirtyGen before slot.offset syncs.
	st := newAssignedUnitTestStream(1)
	st.offsets.Store(0, &models.Offset{VbUUID: 10, SeqNo: 10, SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 1, EndSeqNo: 10}})
	st.dirtyOffsets.Store(0, true)
	st.offsetTable = initOffsetTable(1, st.offsets, st.dirtyOffsets)
	st.offsetTable[0].dirtyGen = 1
	st.offsetTable[0].syncedDirtyGen = 1
	// Lazy higher non-dirty update (s.offsets[0] still holds seqNo 10).
	st.setOffsetValue(0, models.EventOffset{VbUUID: 10, SeqNo: 20, StartSeqNo: 1, EndSeqNo: 20}, false)
	// Lower dirty update enters stale branch.
	st.setOffset(0, &models.Offset{VbUUID: 10, SeqNo: 15, SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 1, EndSeqNo: 15}}, true)
	if st.offsetTable[0].syncedDirtyGen == st.offsetTable[0].dirtyGen {
		t.Fatalf("syncedDirtyGen (%d) must lag dirtyGen (%d) while s.offsets holds stale seqNo 10",
			st.offsetTable[0].syncedDirtyGen, st.offsetTable[0].dirtyGen)
	}

	// 3. rebalanceForEpoch clears rebalanceTimer before rebalanceLoop runs so reopenAfterResetLocked sets rebalancePending.
	stTimer := &stream{closedCh: make(chan struct{})}
	stTimer.closed.Store(true)
	stTimer.rebalanceWg.Add(1)
	stTimer.balancing = true
	stTimer.rebalanceTimerGen = 1
	tm := time.AfterFunc(time.Hour, func() {})
	defer tm.Stop()
	stTimer.rebalanceTimer = tm
	stTimer.rebalanceForEpoch(0, 1)
	if stTimer.rebalanceTimer != nil {
		t.Fatal("expected rebalanceForEpoch to clear rebalanceTimer")
	}

	// 4. Finite-mode finishLifecycleIfNotBalancing defers while balancing and finishEndedOpenLifecycle completes after.
	lc := newStreamLifecycle()
	lc.activeStreams.Store(0)
	stFin := newAssignedUnitTestStream(1)
	stFin.closedCh = make(chan struct{})
	stFin.open = true
	stFin.lifecycle = lc
	stFin.balancing = true
	stFin.finishLifecycleIfNotBalancing(lc)
	select {
	case <-lc.done:
		t.Fatal("lifecycle must not finish while balancing is active")
	default:
	}
	stFin.balancing = false
	stFin.finishEndedOpenLifecycle()
	select {
	case <-lc.done:
	default:
		t.Fatal("expected finishEndedOpenLifecycle to finish ended open lifecycle once balancing ended")
	}

	// 5. pendingForceFullRebalance makes isRebalanceEpochSuperseded return true.
	stFin.pendingForceFullRebalance.Store(true)
	if !stFin.isRebalanceEpochSuperseded(1) {
		t.Fatal("expected pendingForceFullRebalance to supersede rebalance epoch")
	}

	// 6. stepEndTimeCatchupTargets tracks unacked delivered progress and clears seenVBs on removal.
	stCatch := newAssignedUnitTestStream(2)
	stCatch.pendingAcks = newPendingAckState()
	lcCatch := newStreamLifecycle()
	stCatch.pendingAcks.addUnackedValue(0, models.EventOffset{VbUUID: 1, SeqNo: 5}, false)
	seen := map[uint16]bool{0: true, 1: true}
	targets := map[uint16]uint64{0: 10, 1: 10}
	lastSeen := map[uint16]uint64{0: 0, 1: 0}
	lcCatch.mu.Lock()
	lcCatch.removedVBs = map[uint16]bool{1: true}
	lcCatch.mu.Unlock()
	if !stCatch.stepEndTimeCatchupTargets(lcCatch, seen, targets, lastSeen) {
		t.Fatal("expected delivered unacked event and removal to report progress")
	}
	if lastSeen[0] != 5 {
		t.Fatalf("expected lastSeen[0]=5 from pendingAcks, got %d", lastSeen[0])
	}
	if seen[1] {
		t.Fatal("expected removed vb 1 cleared from seenVBs")
	}

	// 7. listenEndAtDispatched does not double-drain streamEndNotSupportedData.queue.
	legacyQ := make(chan struct{}, 2)
	legacyQ <- struct{}{}
	stLeg := &stream{
		closedCh: make(chan struct{}),
		streamEndNotSupportedData: &streamEndNotSupportedData{
			queue: legacyQ,
		},
	}
	stLeg.streamEndNotSupportedData.ending.Store(true)
	lcLeg := newStreamLifecycle()
	lcLeg.markClosing()
	stLeg.listenEndAtDispatched(models.DcpStreamEndContext{Event: models.DcpStreamEnd{VbID: 0}}, lcLeg, 0)
	if len(legacyQ) != 1 {
		t.Fatalf("expected listenEndAtDispatched not to drain legacy queue token, remaining=%d", len(legacyQ))
	}

	// 8. Graceful shutdown during checkpoint.Load returns (nil, nil, false) instead of panicking.
	closedCh := make(chan struct{})
	close(closedCh)
	cpShut := NewCheckpoint(nil, []uint16{0}, &fakeCheckpointClient{
		numVBuckets: 1,
		seqNosErr:   context.Canceled,
	}, metadata.NewNoopMetadata(&config.Dcp{Metadata: config.Metadata{Type: config.MetadataTypeNoop}}, 1),
		&config.Dcp{}, offset.NewOffsetLatestSeqNoInit(&config.Dcp{})).(*checkpoint)
	cpShut.bindCloseChannel(closedCh)
	offs, _, _ := cpShut.Load()
	if offs != nil {
		t.Fatalf("expected nil offsets on closed checkpoint.Load, got %v", offs)
	}

	// 9. typedEventPrefetchBytes charges cap(*snappyBuf) so oversized buffers cannot bypass budget.
	bigBuf := make([]byte, 0, 256*1024)
	if got := typedEventPrefetchBytes(10, 32, 0, &bigBuf); got < 256*1024 {
		t.Fatalf("expected typedEventPrefetchBytes >= 256 KiB, got %d", got)
	}
}

type testTypedAdapter struct {
	tc models.TypedConsumer
}

func (*testTypedAdapter) ConsumeEvent(*models.ListenerContext)        {}
func (*testTypedAdapter) TrackOffset(uint16, *models.Offset)          {}
func (a *testTypedAdapter) UnwrapTypedConsumer() models.TypedConsumer { return a.tc }

func TestStream_BatchConsumerLifecycleWiredThroughTypedAdapter(t *testing.T) {
	var flushed atomic.Int32
	bc := models.NewBatchConsumer(models.BatchConfig{MaxEvents: 100}, func(b *models.Batch) error {
		flushed.Add(int32(b.Len()))
		return nil
	})
	st := NewStream(
		nil, nil, &config.Dcp{}, nil, nil, nil,
		&testTypedAdapter{tc: bc}, nil, make(chan struct{}), bc.WrapEventHandler(nil), nil,
	).(*stream)

	if st.batchLifecycle() != bc {
		t.Fatal("expected stream.batchLifecycle() to resolve wrapped *models.BatchConsumer via s.typedConsumer")
	}

	// Forced-full rebalance / skipCheckpointSave discards buffered items without invoking BatchHandler.
	bc.OnMutation(&models.MutationEvent{DcpMutation: gocbcore.DcpMutation{VbID: 0, Key: []byte("stale")}, Offset: models.EventOffset{SeqNo: 1}})
	st.notifyBeforeRebalanceStart(true)
	if flushed.Load() != 0 {
		t.Fatalf("expected forced-full BeforeRebalanceStart to discard stale items, flushed=%d", flushed.Load())
	}

	bc.OnMutation(&models.MutationEvent{DcpMutation: gocbcore.DcpMutation{VbID: 0, Key: []byte("stale2")}, Offset: models.EventOffset{SeqNo: 2}})
	st.notifyBeforeStreamStop(true)
	bc.OnMutation(&models.MutationEvent{DcpMutation: gocbcore.DcpMutation{VbID: 0, Key: []byte("stale3")}, Offset: models.EventOffset{SeqNo: 3}})
	st.finalizeBatchConsumerOnClose(true)
	if flushed.Load() != 0 {
		t.Fatalf("expected skipCheckpointSave close hooks to discard stale items, flushed=%d", flushed.Load())
	}

	// Normal close flushes tail items after eventDisp.wait() before cp.Save().
	bc.OnMutation(&models.MutationEvent{DcpMutation: gocbcore.DcpMutation{VbID: 1, Key: []byte("tail")}, Offset: models.EventOffset{SeqNo: 4}})
	st.finalizeBatchConsumerOnClose(false)
	if flushed.Load() != 1 {
		t.Fatalf("expected normal finalizeBatchConsumerOnClose to flush 1 tail item, got %d", flushed.Load())
	}
}
