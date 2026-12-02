package stream

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/metadata"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/tracing"
	"github.com/Trendyol/go-dcp/wrapper"
	"github.com/asaskevich/EventBus"
	"github.com/couchbase/gocbcore/v10"
)

func makeMutationArgs(vbID uint16, seqNo uint64, payloadSize int) models.ListenerArgs {
	val := make([]byte, payloadSize)
	return models.ListenerArgs{
		Event: models.DcpMutation{
			DcpMutation: &gocbcore.DcpMutation{
				VbID:  vbID,
				SeqNo: seqNo,
				Key:   []byte(fmt.Sprintf("k-%d-%d", vbID, seqNo)),
				Value: val,
			},
			Offset: &models.Offset{
				SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 1, EndSeqNo: seqNo + 10},
				SeqNo:          seqNo,
			},
		},
	}
}

func TestDispatchRing_WrapGrowAndClear(t *testing.T) {
	var r dispatchRing
	// Push, partially pop, then push more to force wrap-around + grow.
	for i := range 20 {
		r.push(dispatchItem{bytes: int64(i + 1)})
	}
	for i := range 10 {
		got := r.pop()
		if got.bytes != int64(i+1) {
			t.Fatalf("pop %d = %d, want %d", i, got.bytes, i+1)
		}
	}
	for i := 20; i < 60; i++ {
		r.push(dispatchItem{bytes: int64(i + 1)})
	}
	if r.len() != 50 {
		t.Fatalf("len = %d, want 50", r.len())
	}
	for i := 10; i < 40; i++ {
		got := r.pop()
		if got.bytes != int64(i+1) {
			t.Fatalf("pop %d = %d, want %d", i, got.bytes, i+1)
		}
	}
	// Mix an end item and verify clear skips end items in droppedEvents.
	r.push(dispatchItem{kind: dispatchKindEnd})
	droppedEvents, droppedBytes := r.clear()
	if droppedEvents != 20 {
		t.Fatalf("droppedEvents = %d, want 20", droppedEvents)
	}
	var wantBytes int64
	for i := 40; i < 60; i++ {
		wantBytes += int64(i + 1)
	}
	if droppedBytes != wantBytes {
		t.Fatalf("droppedBytes = %d, want %d", droppedBytes, wantBytes)
	}
	if r.len() != 0 || r.buf != nil {
		t.Fatalf("expected empty cleared ring, len=%d buf=%v", r.len(), r.buf)
	}
}

func TestEventDispatcher_SlidingPrefetchAndByteBackpressure(t *testing.T) {
	startedFirst := make(chan struct{})
	releaseFirst := make(chan struct{})
	var processed atomic.Int32

	// Budget holds 2 events of ~1024+256 bytes (< 3 events).
	const payloadSize = 1024
	const budget = 3000

	disp := newEventDispatcher(1, budget, func(args models.ListenerArgs) {
		n := processed.Add(1)
		if n == 1 {
			close(startedFirst)
			<-releaseFirst
		}
	}, nil)
	defer func() {
		disp.abort()
		disp.wait()
	}()

	// Event 1 is picked up by the worker and blocks inside ConsumeEvent.
	if !disp.enqueueEvent(makeMutationArgs(0, 1, payloadSize)) {
		t.Fatal("failed to enqueue event 1")
	}
	<-startedFirst

	// Event 2 fits inside the remaining prefetch byte budget and MUST return immediately
	// while event 1 is still being processed (overlapping fetch with processing).
	ev2Done := make(chan bool, 1)
	go func() {
		ev2Done <- disp.enqueueEvent(makeMutationArgs(0, 2, payloadSize))
	}()
	select {
	case ok := <-ev2Done:
		if !ok {
			t.Fatal("expected event 2 enqueue to succeed")
		}
	case <-time.After(time.Second):
		t.Fatal("event 2 blocked instead of prefetching while event 1 was processing")
	}

	qEvents, curBytes, maxBytes := disp.metrics()
	if qEvents != 1 || curBytes <= payloadSize*2 || maxBytes != budget {
		t.Fatalf("unexpected metrics while event 1 in-flight & event 2 queued: events=%d bytes=%d max=%d",
			qEvents, curBytes, maxBytes)
	}

	// Event 3 exceeds the byte budget and MUST apply backpressure (block producer).
	ev3Done := make(chan bool, 1)
	go func() {
		ev3Done <- disp.enqueueEvent(makeMutationArgs(0, 3, payloadSize))
	}()
	select {
	case <-ev3Done:
		t.Fatal("event 3 should have blocked on byte budget backpressure")
	case <-time.After(40 * time.Millisecond):
	}

	// Releasing event 1 frees its bytes and slides event 3 into the buffer.
	close(releaseFirst)
	select {
	case ok := <-ev3Done:
		if !ok {
			t.Fatal("expected event 3 to succeed after event 1 completed")
		}
	case <-time.After(time.Second):
		t.Fatal("event 3 did not unblock after event 1 completed")
	}

	deadline := time.Now().Add(time.Second)
	for processed.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := processed.Load(); got != 3 {
		t.Fatalf("processed = %d, want 3", got)
	}

	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		qEvents, curBytes, _ = disp.metrics()
		if qEvents == 0 && curBytes == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if qEvents != 0 || curBytes != 0 {
		t.Fatalf("expected metrics drained to 0, got events=%d bytes=%d", qEvents, curBytes)
	}
}

func TestEventDispatcher_OversizedSingleEventDoesNotDeadlock(t *testing.T) {
	done := make(chan uint64, 2)
	// Budget is 1024 bytes, but event 1 is 8192 bytes (> maxBytes).
	disp := newEventDispatcher(1, 1024, func(args models.ListenerArgs) {
		m := args.Event.(models.DcpMutation)
		done <- m.SeqNo
	}, nil)
	defer func() {
		disp.abort()
		disp.wait()
	}()

	if !disp.enqueueEvent(makeMutationArgs(0, 1, 8192)) {
		t.Fatal("oversized event should be admitted when buffer is empty")
	}
	if !disp.enqueueEvent(makeMutationArgs(0, 2, 128)) {
		t.Fatal("subsequent event should succeed once oversized event completes")
	}

	for _, want := range []uint64{1, 2} {
		select {
		case got := <-done:
			if got != want {
				t.Fatalf("seqNo = %d, want %d", got, want)
			}
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for seqNo %d", want)
		}
	}
}

func TestEventDispatcher_PerVBucketStrictOrderingAndWorkerParallelism(t *testing.T) {
	const (
		numWorkers      = 4
		numVBuckets     = 16
		eventsPerBucket = 50
	)

	var mu sync.Mutex
	lastSeq := make(map[uint16]uint64, numVBuckets)
	var inFlight atomic.Int32
	var maxInFlight atomic.Int32
	var total atomic.Int32
	allDone := make(chan struct{})

	disp := newEventDispatcher(numWorkers, 64*1024, func(args models.ListenerArgs) {
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		time.Sleep(200 * time.Microsecond)

		m := args.Event.(models.DcpMutation)
		mu.Lock()
		if m.SeqNo != lastSeq[m.VbID]+1 {
			t.Errorf("vb %d out of order: got seqNo %d after %d", m.VbID, m.SeqNo, lastSeq[m.VbID])
		}
		lastSeq[m.VbID] = m.SeqNo
		mu.Unlock()

		inFlight.Add(-1)
		if total.Add(1) == numVBuckets*eventsPerBucket {
			close(allDone)
		}
	}, nil)
	defer func() {
		disp.abort()
		disp.wait()
	}()

	// Interleave events across all vBuckets from a single producer.
	for seq := uint64(1); seq <= eventsPerBucket; seq++ {
		for vb := range uint16(numVBuckets) {
			if !disp.enqueueEvent(makeMutationArgs(vb, seq, 64)) {
				t.Fatalf("enqueue failed for vb=%d seq=%d", vb, seq)
			}
		}
	}

	select {
	case <-allDone:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for all events; processed=%d", total.Load())
	}

	if maxInFlight.Load() < 2 {
		t.Fatalf("expected parallel execution across workers, maxInFlight=%d", maxInFlight.Load())
	}
}

func TestEventDispatcher_StreamEndDrainsPrecedingEventsEvenUnderFullBudget(t *testing.T) {
	blockFirst := make(chan struct{})
	firstEntered := make(chan struct{})
	endOrder := make(chan []uint64, 1)

	var seen []uint64
	const payloadSize = 1024

	disp := newEventDispatcher(1, 2000, func(args models.ListenerArgs) {
		m := args.Event.(models.DcpMutation)
		if m.SeqNo == 1 {
			close(firstEntered)
			<-blockFirst
		}
		seen = append(seen, m.SeqNo)
	}, func(ctx models.DcpStreamEndContext, _ *streamLifecycle) {
		copied := append([]uint64(nil), seen...)
		endOrder <- copied
	})
	defer func() {
		disp.abort()
		disp.wait()
	}()

	// Event 1 fills the byte budget (> 1280 bytes, so a 2nd data event wouldn't fit,
	// yet StreamEnd has 0 byte cost and must enqueue immediately without blocking).
	disp.enqueueEvent(makeMutationArgs(3, 1, payloadSize))
	<-firstEntered

	endEnqueued := make(chan bool, 1)
	go func() {
		endEnqueued <- disp.enqueueEnd(models.DcpStreamEndContext{Event: models.DcpStreamEnd{VbID: 3}}, nil)
	}()

	select {
	case ok := <-endEnqueued:
		if !ok {
			t.Fatal("expected enqueueEnd to succeed")
		}
	case <-time.After(time.Second):
		t.Fatal("enqueueEnd blocked on full byte budget")
	}

	// StreamEnd must NOT fire before event 1 finishes.
	select {
	case got := <-endOrder:
		t.Fatalf("StreamEnd fired prematurely before event 1 finished: %v", got)
	case <-time.After(30 * time.Millisecond):
	}

	close(blockFirst)
	select {
	case got := <-endOrder:
		if len(got) != 1 || got[0] != 1 {
			t.Fatalf("expected [1] processed before StreamEnd, got %v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for StreamEnd after event 1 finished")
	}
}

func TestEventDispatcher_AbortUnblocksBlockedProducerAndDrainsCleanly(t *testing.T) {
	inConsume := make(chan struct{})
	releaseConsume := make(chan struct{})

	disp := newEventDispatcher(1, 1500, func(args models.ListenerArgs) {
		close(inConsume)
		<-releaseConsume
	}, nil)

	// Event 1 enters ConsumeEvent and saturates the byte budget.
	disp.enqueueEvent(makeMutationArgs(0, 1, 1200))
	<-inConsume

	// Event 2 blocks waiting for byte budget.
	blockedRes := make(chan bool, 1)
	go func() {
		blockedRes <- disp.enqueueEvent(makeMutationArgs(0, 2, 1200))
	}()

	select {
	case <-blockedRes:
		t.Fatal("expected event 2 to block before abort")
	case <-time.After(30 * time.Millisecond):
	}

	// Abort must immediately unblock event 2 (returning false).
	disp.abort()
	select {
	case ok := <-blockedRes:
		if ok {
			t.Fatal("expected blocked enqueue to return false after abort")
		}
	case <-time.After(time.Second):
		t.Fatal("abort did not unblock waiting producer")
	}

	// Wait blocks until the in-flight ConsumeEvent finishes, then returns with 0 bytes.
	waitDone := make(chan struct{})
	go func() {
		disp.wait()
		close(waitDone)
	}()

	select {
	case <-waitDone:
		t.Fatal("wait returned while in-flight ConsumeEvent was still running")
	case <-time.After(30 * time.Millisecond):
	}

	close(releaseConsume)
	select {
	case <-waitDone:
	case <-time.After(time.Second):
		t.Fatal("wait did not return after in-flight ConsumeEvent finished")
	}

	qEvents, curBytes, _ := disp.metrics()
	if qEvents != 0 || curBytes != 0 {
		t.Fatalf("expected 0 queued events and 0 bytes after abort+wait, got events=%d bytes=%d", qEvents, curBytes)
	}
}

func TestEventDispatcher_SkipsSnapshotMarkerAndNilPayloads(t *testing.T) {
	var called atomic.Int32
	disp := newEventDispatcher(1, 4096, func(args models.ListenerArgs) {
		called.Add(1)
	}, nil)
	defer func() {
		disp.abort()
		disp.wait()
	}()

	if disp.enqueueEvent(models.ListenerArgs{Event: models.DcpSnapshotMarker{VbID: 0, StartSeqNo: 1, EndSeqNo: 10}}) {
		t.Fatal("expected DcpSnapshotMarker to be skipped")
	}
	if disp.enqueueEvent(models.ListenerArgs{Event: models.DcpMutation{DcpMutation: nil}}) {
		t.Fatal("expected nil DcpMutation to be skipped")
	}
	if disp.enqueueEvent(models.ListenerArgs{Event: nil}) {
		t.Fatal("expected nil event to be skipped")
	}
	if called.Load() != 0 {
		t.Fatalf("expected 0 callbacks for skipped events, got %d", called.Load())
	}
}

type prefetchFuncConsumer struct {
	fn func(ctx *models.ListenerContext)
}

func (c *prefetchFuncConsumer) ConsumeEvent(ctx *models.ListenerContext) { c.fn(ctx) }
func (c *prefetchFuncConsumer) TrackOffset(uint16, *models.Offset)       {}

func TestStream_PrefetchFiniteModeProcessesAllEventsBeforeStop(t *testing.T) {
	const numVBuckets = 4
	const perVB = 10

	cfg := &config.Dcp{
		Metadata:   config.Metadata{Type: config.MetadataTypeNoop},
		Checkpoint: config.Checkpoint{Type: CheckpointTypeAuto, Interval: time.Hour, AutoReset: "earliest"},
		RollbackMitigation: config.RollbackMitigation{
			Disabled: true,
		},
		Dcp: config.ExternalDcp{
			Mode:       config.DcpModeFinite,
			BufferSize: "64kb",
			Prefetch: config.DCPPrefetch{
				Enabled:    true,
				BufferSize: "32kb",
				Workers:    4,
			},
			Group: config.DCPGroup{
				Membership: config.DCPGroupMembership{Type: "static", TotalMembers: 1, MemberNumber: 1},
			},
		},
	}
	cfg.ApplyDefaults()

	seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](numVBuckets)
	for vb := range uint16(numVBuckets) {
		seqNos.Store(vb, perVB)
	}

	client := &fullStreamMockClient{
		numVBuckets: numVBuckets,
		seqNos:      seqNos,
	}

	var mu sync.Mutex
	received := make(map[uint16][]uint64, numVBuckets)
	consumer := &prefetchFuncConsumer{
		fn: func(ctx *models.ListenerContext) {
			// Simulate slower downstream processing so prefetch queue buffers ahead.
			time.Sleep(2 * time.Millisecond)
			if m, ok := ctx.Event.(models.DcpMutation); ok {
				mu.Lock()
				received[m.VbID] = append(received[m.VbID], m.SeqNo)
				mu.Unlock()
			}
			ctx.Ack()
		},
	}

	vbd := NewVBucketDiscovery(client, cfg, numVBuckets, EventBus.New())
	stopCh := make(chan struct{})
	st := NewStream(
		client,
		metadata.NewNoopMetadata(cfg, numVBuckets),
		cfg,
		couchbase.SrvVer720,
		nil,
		vbd,
		consumer,
		map[uint32]string{},
		stopCh,
		&models.EmptyEventHandler{},
		tracing.NewTracerComponent(),
	).(*stream)

	st.Open()

	m, _ := st.GetMetric()
	if m.PrefetchQueueMaxBytes != 32*1024 {
		t.Fatalf("PrefetchQueueMaxBytes = %d, want %d", m.PrefetchQueueMaxBytes, 32*1024)
	}

	// Emit all snapshots, mutations, and normal StreamEnds immediately from each vBucket observer.
	for vb := range uint16(numVBuckets) {
		obs, ok := st.GetObservers().Load(vb)
		if !ok {
			t.Fatalf("observer missing for vb %d", vb)
		}
		obs.SnapshotMarker(models.DcpSnapshotMarker{VbID: vb, StartSeqNo: 1, EndSeqNo: perVB})
		for seq := uint64(1); seq <= perVB; seq++ {
			obs.Mutation(gocbcore.DcpMutation{
				VbID:  vb,
				SeqNo: seq,
				Key:   []byte(fmt.Sprintf("doc-%d-%d", vb, seq)),
				Value: []byte(`{"ok":true}`),
			})
		}
		obs.End(models.DcpStreamEnd{VbID: vb}, nil)
	}

	select {
	case <-stopCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for finite-mode stream with prefetch to finish")
	}

	st.StopPermanently(false)

	mu.Lock()
	defer mu.Unlock()
	for vb := range uint16(numVBuckets) {
		got := received[vb]
		if len(got) != perVB {
			t.Fatalf("vb %d received %d events, want %d", vb, len(got), perVB)
		}
		for i, seq := range got {
			if seq != uint64(i+1) {
				t.Fatalf("vb %d event %d seqNo = %d, want %d", vb, i, seq, i+1)
			}
		}
	}
}

func TestStream_PrefetchCloseDoesNotDeadlockWhenBufferFull(t *testing.T) {
	cfg := &config.Dcp{
		Metadata:   config.Metadata{Type: config.MetadataTypeNoop},
		Checkpoint: config.Checkpoint{Type: CheckpointTypeAuto, Interval: time.Hour, AutoReset: "earliest"},
		RollbackMitigation: config.RollbackMitigation{
			Disabled: true,
		},
		Dcp: config.ExternalDcp{
			BufferSize: "16kb",
			Prefetch: config.DCPPrefetch{
				Enabled:    true,
				BufferSize: 1500,
				Workers:    1,
			},
			Group: config.DCPGroup{
				Membership: config.DCPGroupMembership{Type: "static", TotalMembers: 1, MemberNumber: 1},
			},
		},
	}
	cfg.ApplyDefaults()

	seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](1)
	seqNos.Store(0, 10)
	client := &fullStreamMockClient{numVBuckets: 1, seqNos: seqNos}
	inConsume := make(chan struct{})
	releaseConsume := make(chan struct{})
	var firstOnce sync.Once

	consumer := &prefetchFuncConsumer{
		fn: func(ctx *models.ListenerContext) {
			firstOnce.Do(func() {
				close(inConsume)
				<-releaseConsume
			})
			ctx.Ack()
		},
	}

	vbd := NewVBucketDiscovery(client, cfg, 1, EventBus.New())
	st := NewStream(
		client,
		metadata.NewNoopMetadata(cfg, 1),
		cfg,
		couchbase.SrvVer720,
		nil,
		vbd,
		consumer,
		map[uint32]string{},
		make(chan struct{}),
		&models.EmptyEventHandler{},
		tracing.NewTracerComponent(),
	).(*stream)

	st.Open()
	obs, _ := st.GetObservers().Load(0)
	obs.SnapshotMarker(models.DcpSnapshotMarker{VbID: 0, StartSeqNo: 1, EndSeqNo: 10})

	// Event 1 fills the budget and blocks inside ConsumeEvent.
	obs.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 1, Key: []byte("k1"), Value: make([]byte, 1200)})
	<-inConsume

	// Event 2 blocks on the producer side (simulating gocbcore's dcpBufferQ processor goroutine).
	producerDone := make(chan struct{})
	go func() {
		obs.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 2, Key: []byte("k2"), Value: make([]byte, 1200)})
		close(producerDone)
	}()

	time.Sleep(25 * time.Millisecond)

	// Closing the stream must unblock the producer immediately and exit cleanly once event 1 returns.
	closeDone := make(chan struct{})
	go func() {
		st.StopPermanently(true)
		close(closeDone)
	}()

	select {
	case <-producerDone:
	case <-time.After(time.Second):
		t.Fatal("StopPermanently did not unblock producer waiting on full prefetch buffer")
	}

	close(releaseConsume)
	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("StopPermanently did not finish after releasing in-flight consumer")
	}
}

func TestStream_PrefetchDisabledByDefaultHasZeroOverhead(t *testing.T) {
	st, _, _ := newFullTestStream(couchbase.SrvVer720, nil)
	st.Open()
	defer st.StopPermanently(true)

	if st.eventDispatcher != nil {
		t.Fatal("expected eventDispatcher to be nil when dcp.prefetch.enabled is false")
	}
	m, _ := st.GetMetric()
	if m.PrefetchQueueEvents != 0 || m.PrefetchQueueBytes != 0 || m.PrefetchQueueMaxBytes != 0 {
		t.Fatalf("expected zero prefetch metrics when disabled, got %+v", m)
	}
}

func TestEventDispatcher_PurgeAndDrainVBuckets(t *testing.T) {
	inFlightStarted := make(chan struct{})
	releaseInFlight := make(chan struct{})
	var (
		mu       sync.Mutex
		seenVB0  []uint64
		seenVB1  []uint64
		endedVBs []uint16
	)

	// Use 1 worker so vb0 and vb1 share the same shard queue, testing selective purge.
	disp := newEventDispatcher(1, 64*1024, func(args models.ListenerArgs) {
		m := args.Event.(models.DcpMutation)
		if m.VbID == 0 && m.SeqNo == 1 {
			close(inFlightStarted)
			<-releaseInFlight
		}
		mu.Lock()
		if m.VbID == 0 {
			seenVB0 = append(seenVB0, m.SeqNo)
		} else {
			seenVB1 = append(seenVB1, m.SeqNo)
		}
		mu.Unlock()
	}, func(ctx models.DcpStreamEndContext, _ *streamLifecycle) {
		mu.Lock()
		endedVBs = append(endedVBs, ctx.Event.VbID)
		mu.Unlock()
	})
	defer func() {
		disp.abort()
		disp.wait()
	}()

	mkMut := func(vb uint16, seq uint64) models.ListenerArgs {
		return models.ListenerArgs{
			Event: models.DcpMutation{
				DcpMutation: &gocbcore.DcpMutation{VbID: vb, SeqNo: seq, Key: []byte("k"), Value: []byte("v")},
			},
		}
	}

	disp.enqueueEvent(mkMut(0, 1))
	<-inFlightStarted
	// Queue more vb0 events, a stale vb0 StreamEnd, and kept vb1 events behind the in-flight vb0 callback.
	disp.enqueueEvent(mkMut(0, 2))
	disp.enqueueEvent(mkMut(0, 3))
	disp.enqueueEnd(models.DcpStreamEndContext{Event: models.DcpStreamEnd{VbID: 0}, Err: gocbcore.ErrDCPStreamClosed}, nil)
	disp.enqueueEvent(mkMut(1, 10))
	disp.enqueueEvent(mkMut(1, 11))

	purgeDone := make(chan struct{})
	go func() {
		defer close(purgeDone)
		disp.purgeAndDrainVBuckets(map[uint16]bool{0: true})
	}()

	// purgeAndDrainVBuckets must wait while vb0 seq 1 is still in flight.
	select {
	case <-purgeDone:
		t.Fatal("purgeAndDrainVBuckets returned while in-flight vb0 callback was still executing")
	case <-time.After(30 * time.Millisecond):
	}

	close(releaseInFlight)
	select {
	case <-purgeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("purgeAndDrainVBuckets did not finish after in-flight vb0 callback completed")
	}

	// Drain remaining kept vb1 items.
	disp.drainAll()

	mu.Lock()
	defer mu.Unlock()
	if len(seenVB0) != 1 || seenVB0[0] != 1 {
		t.Fatalf("expected only already-in-flight vb0 seq 1 delivered, got %v", seenVB0)
	}
	if len(endedVBs) != 0 {
		t.Fatalf("expected stale vb0 StreamEnd to be purged, got %v", endedVBs)
	}
	if len(seenVB1) != 2 || seenVB1[0] != 10 || seenVB1[1] != 11 {
		t.Fatalf("expected kept vb1 events [10 11] preserved, got %v", seenVB1)
	}
}

func TestEventDispatcher_BlockAndPurgeUnblocksStalledProducerAndRejectsLateEnqueue(t *testing.T) {
	firstEntered := make(chan struct{})
	releaseFirst := make(chan struct{})
	var (
		mu      sync.Mutex
		seenVB0 []uint64
	)

	// Tight byte budget: 1 event of 1024 bytes fills the 1200-byte budget so a second
	// enqueue for removed vb0 blocks inside acquireBytes.
	disp := newEventDispatcher(1, 1200, func(args models.ListenerArgs) {
		m := args.Event.(models.DcpMutation)
		if m.VbID == 1 && m.SeqNo == 1 {
			close(firstEntered)
			<-releaseFirst
		}
		if m.VbID == 0 {
			mu.Lock()
			seenVB0 = append(seenVB0, m.SeqNo)
			mu.Unlock()
		}
	}, nil)
	defer func() {
		disp.abort()
		disp.wait()
	}()

	// Fill byte budget with kept vb1 seq 1.
	if !disp.enqueueEvent(makeMutationArgs(1, 1, 1024)) {
		t.Fatal("expected initial vb1 enqueue to succeed")
	}
	<-firstEntered

	// Producer for removed vb0 blocks inside acquireBytes waiting for budget.
	stalledResult := make(chan bool, 1)
	go func() {
		stalledResult <- disp.enqueueEvent(makeMutationArgs(0, 99, 1024))
	}()
	time.Sleep(25 * time.Millisecond)

	// blockAndPurgeVBuckets must immediately wake and reject the stalled vb0 producer.
	disp.blockAndPurgeVBuckets(map[uint16]bool{0: true})
	select {
	case ok := <-stalledResult:
		if ok {
			t.Fatal("blocked vb0 producer must return false instead of pushing after purge")
		}
	case <-time.After(time.Second):
		t.Fatal("blockAndPurgeVBuckets did not unblock producer stalled in acquireBytes")
	}

	// Late enqueue while vb0 is blocked must also be rejected.
	if disp.enqueueEvent(makeMutationArgs(0, 100, 64)) {
		t.Fatal("expected late enqueue for blocked vb0 to be rejected")
	}

	close(releaseFirst)
	disp.drainAll()

	mu.Lock()
	if len(seenVB0) != 0 {
		mu.Unlock()
		t.Fatalf("removed vb0 must not deliver any events after blockAndPurgeVBuckets, got %v", seenVB0)
	}
	mu.Unlock()

	// Unblocking vb0 on re-acquisition restores normal delivery.
	disp.unblockVBuckets([]uint16{0})
	if !disp.enqueueEvent(makeMutationArgs(0, 200, 64)) {
		t.Fatal("expected re-acquired vb0 enqueue to succeed after unblockVBuckets")
	}
	disp.drainAll()

	mu.Lock()
	defer mu.Unlock()
	if len(seenVB0) != 1 || seenVB0[0] != 200 {
		t.Fatalf("expected re-acquired vb0 seq 200 delivered, got %v", seenVB0)
	}
}

func TestEventDispatcher_InspectAllEventTypesTypedPathsAndNilGuards(t *testing.T) {
	// 1. Inspect every control & data event type (both valid and nil-pointer forms).
	validEvents := []models.ListenerArgs{
		{Event: models.DcpDeletion{DcpDeletion: &gocbcore.DcpDeletion{VbID: 1, Key: []byte("k"), Value: []byte("v")}, Xattrs: map[string][]byte{"_sync": []byte("{}")}}},
		{Event: models.DcpExpiration{DcpExpiration: &gocbcore.DcpExpiration{VbID: 2, Key: []byte("k")}}},
		{Event: models.DcpSeqNoAdvanced{DcpSeqNoAdvanced: &gocbcore.DcpSeqNoAdvanced{VbID: 3}}},
		{Event: models.InternalDcpOSOSnapshot{DcpOSOSnapshot: &gocbcore.DcpOSOSnapshot{VbID: 4}}},
		{Event: models.DcpCollectionCreation{DcpCollectionCreation: &gocbcore.DcpCollectionCreation{VbID: 5}}},
		{Event: models.DcpCollectionDeletion{DcpCollectionDeletion: &gocbcore.DcpCollectionDeletion{VbID: 6}}},
		{Event: models.DcpCollectionFlush{DcpCollectionFlush: &gocbcore.DcpCollectionFlush{VbID: 7}}},
		{Event: models.DcpScopeCreation{DcpScopeCreation: &gocbcore.DcpScopeCreation{VbID: 8}}},
		{Event: models.DcpScopeDeletion{DcpScopeDeletion: &gocbcore.DcpScopeDeletion{VbID: 9}}},
		{Event: models.DcpCollectionModification{DcpCollectionModification: &gocbcore.DcpCollectionModification{VbID: 10}}},
	}
	for i, args := range validEvents {
		vbID, _, ok := inspectListenerArgs(args)
		if !ok || int(vbID) != i+1 {
			t.Fatalf("case %d: inspectListenerArgs = (vb=%d, ok=%v), want (%d, true)", i, vbID, ok, i+1)
		}
	}

	nilEvents := []models.ListenerArgs{
		{Event: models.DcpDeletion{}},
		{Event: models.DcpExpiration{}},
		{Event: models.DcpSeqNoAdvanced{}},
		{Event: models.InternalDcpOSOSnapshot{}},
		{Event: models.DcpCollectionCreation{}},
		{Event: models.DcpCollectionDeletion{}},
		{Event: models.DcpCollectionFlush{}},
		{Event: models.DcpScopeCreation{}},
		{Event: models.DcpScopeDeletion{}},
		{Event: models.DcpCollectionModification{}},
	}
	for i, args := range nilEvents {
		if _, _, ok := inspectListenerArgs(args); ok {
			t.Fatalf("nil case %d: expected ok=false", i)
		}
	}

	// 2. Nil eventDispatcher receiver guards.
	var nilDisp *eventDispatcher
	nilDisp.setTypedHandlers(nil, nil, nil)
	if nilDisp.enqueueEvent(validEvents[0]) || nilDisp.enqueueEnd(models.DcpStreamEndContext{}, nil) {
		t.Fatal("nil eventDispatcher enqueue must return false")
	}
	nilDisp.enqueueTypedMutation(nil, false, nil)
	nilDisp.enqueueTypedDeletion(nil, false, nil)
	nilDisp.enqueueTypedExpiration(nil, false)
	nilDisp.purgeAndDrainVBuckets(map[uint16]bool{0: true})
	nilDisp.wait()
	if q, b, m := nilDisp.metrics(); q != 0 || b != 0 || m != 0 {
		t.Fatalf("nil metrics = (%d, %d, %d)", q, b, m)
	}

	// 3. Typed dispatcher enqueue & delivery for mutation, deletion (with pooled snappy buf), and expiration.
	var muts, dels, exps atomic.Int32
	disp := newEventDispatcherWithTyped(
		2, 64*1024,
		func(models.ListenerArgs) {},
		func(models.DcpStreamEndContext, *streamLifecycle) {},
		func(_ *models.MutationEvent, _ bool) { muts.Add(1) },
		func(_ *models.DeletionEvent, _ bool) { dels.Add(1) },
		func(_ *models.ExpirationEvent, _ bool) { exps.Add(1) },
	)
	defer func() {
		disp.abort()
		disp.wait()
	}()

	disp.enqueueTypedMutation(nil, false, couchbase.AcquireSnappyBuffer())
	disp.enqueueTypedDeletion(nil, false, couchbase.AcquireSnappyBuffer())
	disp.enqueueTypedExpiration(nil, false)

	disp.enqueueTypedMutation(&models.MutationEvent{DcpMutation: gocbcore.DcpMutation{VbID: 0, SeqNo: 1, Key: []byte("m")}}, false, couchbase.AcquireSnappyBuffer())
	disp.enqueueTypedDeletion(&models.DeletionEvent{DcpDeletion: gocbcore.DcpDeletion{VbID: 0, SeqNo: 2, Key: []byte("d")}}, false, couchbase.AcquireSnappyBuffer())
	disp.enqueueTypedExpiration(&models.ExpirationEvent{DcpExpiration: gocbcore.DcpExpiration{VbID: 0, SeqNo: 3, Key: []byte("e")}}, false)
	disp.drainAll()

	if muts.Load() != 1 || dels.Load() != 1 || exps.Load() != 1 {
		t.Fatalf("typed dispatch counts = mut:%d del:%d exp:%d, want 1/1/1", muts.Load(), dels.Load(), exps.Load())
	}

	// Blocked VB drops typed enqueues cleanly and releases snappy buffers.
	disp.blockAndPurgeVBuckets(map[uint16]bool{0: true})
	disp.enqueueTypedMutation(&models.MutationEvent{DcpMutation: gocbcore.DcpMutation{VbID: 0, SeqNo: 4}}, false, couchbase.AcquireSnappyBuffer())
	disp.enqueueTypedDeletion(&models.DeletionEvent{DcpDeletion: gocbcore.DcpDeletion{VbID: 0, SeqNo: 5}}, false, couchbase.AcquireSnappyBuffer())
	disp.enqueueTypedExpiration(&models.ExpirationEvent{DcpExpiration: gocbcore.DcpExpiration{VbID: 0, SeqNo: 6}}, false)
	disp.drainAll()
	if muts.Load() != 1 || dels.Load() != 1 || exps.Load() != 1 {
		t.Fatalf("blocked vb typed enqueues leaked: mut:%d del:%d exp:%d", muts.Load(), dels.Load(), exps.Load())
	}
}

func TestEventDispatcher_DrainAllWakesOnPurgeAndBroadcastsWorker(t *testing.T) {
	// 1. Purging the last queued item on a shard while drainAll is waiting must wake drainAll.
	started := make(chan struct{})
	release := make(chan struct{})
	var processed atomic.Int32

	disp := newEventDispatcher(1, 64*1024, func(args models.ListenerArgs) {
		if processed.Add(1) == 1 {
			close(started)
			<-release
		}
	}, nil)
	defer func() {
		disp.abort()
		disp.wait()
	}()

	// Enqueue vb 0 (in-flight blocking worker) and vb 1 (queued behind it on same shard).
	disp.enqueueEvent(models.ListenerArgs{Event: models.DcpMutation{DcpMutation: &gocbcore.DcpMutation{VbID: 0, SeqNo: 1, Key: []byte("a")}}})
	<-started
	disp.enqueueEvent(models.ListenerArgs{Event: models.DcpMutation{DcpMutation: &gocbcore.DcpMutation{VbID: 1, SeqNo: 1, Key: []byte("b")}}})

	drained := make(chan struct{})
	go func() {
		defer close(drained)
		disp.drainAll()
	}()

	time.Sleep(15 * time.Millisecond)
	close(release)
	disp.blockAndPurgeVBuckets(map[uint16]bool{1: true})

	select {
	case <-drained:
	case <-time.After(2 * time.Second):
		t.Fatal("drainAll hung after blockAndPurgeVBuckets emptied shard queue")
	}

	// 2. Concurrent drainAll waiter + pushShard must broadcast so worker is never starved.
	var delivered atomic.Int32
	disp2 := newEventDispatcher(1, 64*1024, func(args models.ListenerArgs) {
		delivered.Add(1)
	}, nil)
	defer func() {
		disp2.abort()
		disp2.wait()
	}()

	// Manually enqueue an item while holding shard.mu, start drainAll waiting on shard.cond,
	// then call pushShard and verify both worker and drainAll complete cleanly.
	for i := range 20 {
		if !disp2.enqueueEvent(models.ListenerArgs{
			Event: models.DcpMutation{DcpMutation: &gocbcore.DcpMutation{VbID: 0, SeqNo: uint64(i + 1), Key: []byte("k")}},
		}) {
			t.Fatalf("enqueue %d failed", i)
		}
		doneCh := make(chan struct{})
		go func() {
			defer close(doneCh)
			disp2.drainAll()
		}()
		select {
		case <-doneCh:
		case <-time.After(2 * time.Second):
			t.Fatalf("iteration %d: drainAll stalled waiting on worker wake", i)
		}
	}
	if delivered.Load() != 20 {
		t.Fatalf("expected 20 delivered events, got %d", delivered.Load())
	}
}
