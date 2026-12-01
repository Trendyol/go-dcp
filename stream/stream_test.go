package stream

import (
	"bytes"
	"encoding/json"
	"errors"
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
	"github.com/Trendyol/go-dcp/tracing"
	"github.com/Trendyol/go-dcp/wrapper"
	"github.com/asaskevich/EventBus"
	"github.com/couchbase/gocbcore/v10"
	"github.com/rs/zerolog"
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
	for _, err := range []error{nil, gocbcore.ErrDCPStreamClosed} {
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
	s := newTestStream()
	client := s.client.(*streamTestClient)
	client.opened = make(chan uint16, 1)
	s.listenEnd(models.DcpStreamEndContext{
		Event: models.DcpStreamEnd{VbID: 0}, Err: gocbcore.ErrDCPStreamDisconnected,
	}, s.lifecycle)
	select {
	case vbID := <-client.opened:
		if vbID != 0 {
			t.Fatalf("reopened wrong vbucket: %d", vbID)
		}
	case <-time.After(time.Second):
		t.Fatal("unexpected end did not reopen the stream")
	}
	select {
	case <-s.lifecycle.done:
		t.Fatal("recoverable error completed the stream")
	default:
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
	st.reopenStream(0, st.lifecycle)
	if attempts.Load() != 2 {
		t.Fatalf("expected 2 reopen attempts, got %d", attempts.Load())
	}

	// Aborts cleanly without panicking when lifecycle is marked closing during retries.
	closingLC := newStreamLifecycle()
	closingLC.markClosing()
	mc.onOpen = func(uint16, couchbase.Observer) error {
		return errors.New("permanent")
	}
	st.reopenStream(0, closingLC)

	// Exhausting all 5 retries while active panics.
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic after 5 failed reopen attempts")
		}
	}()
	st.reopenStream(0, st.lifecycle)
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
			wantLevel: "debug",
		},
		{name: "dcp_stream_closed", err: gocbcore.ErrDCPStreamClosed, wantLevel: "debug"},
		{name: "shutdown", err: gocbcore.ErrShutdown, wantLevel: "debug"},
		{name: "socket_closed", err: gocbcore.ErrSocketClosed, wantLevel: "debug"},
		{name: "socket_closed_by_client", err: gocbcore.ErrSocketClosedByClient, wantLevel: "debug"},
		{name: "request_canceled", err: gocbcore.ErrRequestCanceled, wantLevel: "debug"},
		{name: "unexpected_timeout", err: gocbcore.ErrTimeout, wantLevel: "warn"},
		{name: "unexpected_generic", err: errors.New("boom"), wantLevel: "warn"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			logger.Set(zerolog.New(&buf).Level(zerolog.DebugLevel))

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
	obs0.SetVbUUID(200)
	obs0.(couchbase.FailoverLogAware).SetFailoverLog([]gocbcore.FailoverEntry{
		{VbUUID: 200, SeqNo: 500},
		{VbUUID: 100, SeqNo: 0},
	})
	obs0.SnapshotMarker(models.DcpSnapshotMarker{StartSeqNo: 1, EndSeqNo: 600})
	nowCas := uint64(time.Now().UnixNano())
	obs0.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 499, Cas: nowCas, Key: []byte("old-epoch")})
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
