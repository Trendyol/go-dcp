package stream

import (
	"bytes"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/tracing"
	"github.com/Trendyol/go-dcp/wrapper"
	"github.com/couchbase/gocbcore/v10"
	"github.com/couchbase/gocbcore/v10/memd"
)

type recordingTypedConsumer struct {
	mu          sync.Mutex
	ack         models.EventAcknowledger
	deferAck    bool
	mutations   []string
	deletions   []string
	expirations []string
	xattrs      map[string]string
	tracked     []models.EventOffset
	tokens      []models.AckToken
}

func (c *recordingTypedConsumer) SetAcknowledger(ack models.EventAcknowledger) {
	c.mu.Lock()
	c.ack = ack
	c.mu.Unlock()
}

func (c *recordingTypedConsumer) TrackOffset(_ uint16, off models.EventOffset) {
	c.mu.Lock()
	c.tracked = append(c.tracked, off)
	c.mu.Unlock()
}

func (c *recordingTypedConsumer) OnMutation(ev *models.MutationEvent) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.mutations = append(c.mutations, string(ev.Key)+"="+string(ev.Value))
	if ev.HasXattrs() {
		if c.xattrs == nil {
			c.xattrs = make(map[string]string)
		}
		ev.ForEachXattr(func(k, v []byte) bool {
			c.xattrs[string(k)] = string(v)
			return true
		})
	}
	if c.deferAck {
		c.tokens = append(c.tokens, ev.AckToken())
		return false
	}
	return true
}

func (c *recordingTypedConsumer) OnDeletion(ev *models.DeletionEvent) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.deletions = append(c.deletions, string(ev.Key))
	if ev.HasXattrs() {
		if c.xattrs == nil {
			c.xattrs = make(map[string]string)
		}
		ev.ForEachXattr(func(k, v []byte) bool {
			c.xattrs[string(k)] = string(v)
			return true
		})
	}
	if c.deferAck {
		c.tokens = append(c.tokens, ev.AckToken())
		return false
	}
	return true
}

func (c *recordingTypedConsumer) OnExpiration(ev *models.ExpirationEvent) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.expirations = append(c.expirations, string(ev.Key))
	if c.deferAck {
		c.tokens = append(c.tokens, ev.AckToken())
		return false
	}
	return true
}

type countingCheckpoint struct {
	benchNoopCheckpoint
	saves atomic.Int64
}

func (c *countingCheckpoint) Save() {
	c.saves.Add(1)
}

func TestTypedConsumer_DirectAllEventsOffsetsAndCheckpointUnmark(t *testing.T) {
	consumer := &recordingTypedConsumer{}
	st, obs, _ := newBenchStream(nil, consumer, false)
	cp := &countingCheckpoint{}
	st.checkpoint = cp
	st.checkpointSaveFn = cp.Save

	cas := uint64(time.Now().UnixNano())
	dtXattrComp := uint8(memd.DatatypeFlagJSON | memd.DatatypeFlagCompressed | memd.DatatypeFlagXattrs)

	// Metadata doc should be filtered out and update offset without dirtying.
	obs.Mutation(gocbcore.DcpMutation{
		SeqNo: 2, Cas: cas, VbID: 300,
		Key:   []byte(helpers.Prefix + "meta"),
		Value: []byte(`{}`),
	})
	if len(consumer.mutations) != 0 {
		t.Fatalf("expected metadata key to be skipped, got %v", consumer.mutations)
	}
	_, _, anyDirty := st.GetOffsets()
	if anyDirty {
		t.Fatal("metadata mutation should not mark anyDirtyOffset")
	}

	// Normal mutation + compressed XATTR mutation + deletion + expiration.
	obs.Mutation(gocbcore.DcpMutation{
		SeqNo: 3, RevNo: 1, Cas: cas, Datatype: uint8(memd.DatatypeFlagJSON), VbID: 300,
		Key: []byte("doc-1"), Value: []byte(`{"a":1}`),
	})
	obs.Mutation(gocbcore.DcpMutation{
		SeqNo: 4, RevNo: 2, Cas: cas, Datatype: dtXattrComp, VbID: 300,
		Key: []byte("doc-2"), Value: buildBenchXattrCompressedPayload(),
	})
	obs.Deletion(gocbcore.DcpDeletion{
		SeqNo: 5, Cas: cas, Datatype: dtXattrComp, VbID: 300,
		Key: []byte("doc-3"), Value: buildBenchXattrCompressedPayload(),
	})
	obs.Expiration(gocbcore.DcpExpiration{
		SeqNo: 6, Cas: cas, VbID: 300, Key: []byte("doc-4"),
	})

	if len(consumer.mutations) != 2 || len(consumer.deletions) != 1 || len(consumer.expirations) != 1 {
		t.Fatalf("unexpected counts: mut=%v del=%v exp=%v", consumer.mutations, consumer.deletions, consumer.expirations)
	}
	if consumer.xattrs["_sync"] != `{"rev":"1-abc"}` {
		t.Fatalf("missing decoded xattr _sync: %v", consumer.xattrs)
	}

	offsets, dirtyOffsets, anyDirty := st.GetOffsets()
	if !anyDirty {
		t.Fatal("expected anyDirtyOffset=true after user events")
	}
	off, ok := offsets.Load(300)
	if !ok || off.SeqNo != 6 || off.VbUUID != 42 {
		t.Fatalf("synced offset = %+v (ok=%v), want seqNo=6 vbUUID=42", off, ok)
	}
	if dirty, _ := dirtyOffsets.Load(300); !dirty {
		t.Fatal("expected vb 300 dirty=true")
	}

	// Verify Commit via EventAcknowledger triggers checkpoint.Save().
	consumer.ack.Commit()
	if cp.saves.Load() != 1 {
		t.Fatalf("expected 1 commit save, got %d", cp.saves.Load())
	}

	// Unmark saved offset and confirm dirty flag clears cleanly.
	st.unmarkSavedOffsets(map[uint16]savedOffset{300: {vbUUID: 42, seqNo: 6}})
	_, dirtyOffsets, anyDirty = st.GetOffsets()
	if anyDirty {
		t.Fatal("expected anyDirtyOffset=false after unmarkSavedOffsets")
	}
	if dirty, _ := dirtyOffsets.Load(300); dirty {
		t.Fatal("expected vb 300 dirty=false after unmarkSavedOffsets")
	}

	// Subsequent mutation must re-dirty vb 300 via offsetTable.
	obs.Mutation(gocbcore.DcpMutation{
		SeqNo: 7, RevNo: 1, Cas: cas, Datatype: uint8(memd.DatatypeFlagJSON), VbID: 300,
		Key: []byte("doc-5"), Value: []byte(`{"b":2}`),
	})
	offsets, dirtyOffsets, anyDirty = st.GetOffsets()
	if !anyDirty {
		t.Fatal("expected anyDirtyOffset=true after post-unmark mutation")
	}
	if dirty, _ := dirtyOffsets.Load(300); !dirty {
		t.Fatal("expected vb 300 re-marked dirty=true")
	}
	if off, _ = offsets.Load(300); off.SeqNo != 7 {
		t.Fatalf("synced offset = %+v, want seqNo=7", off)
	}
}

func TestTypedConsumer_AsyncDeferredAckDefersControlAndIsIdempotent(t *testing.T) {
	consumer := &recordingTypedConsumer{deferAck: true}
	st, obs, _ := newBenchStream(nil, consumer, false)

	cas := uint64(time.Now().UnixNano())
	obs.Mutation(gocbcore.DcpMutation{
		SeqNo: 10, RevNo: 1, Cas: cas, VbID: 300,
		Key: []byte("k1"), Value: []byte(`{"v":1}`),
	})
	obs.Mutation(gocbcore.DcpMutation{
		SeqNo: 11, RevNo: 1, Cas: cas, VbID: 300,
		Key: []byte("k2"), Value: []byte(`{"v":2}`),
	})

	if m, _ := st.GetMetric(); m.UnackedEvents != 2 {
		t.Fatalf("UnackedEvents = %d, want 2", m.UnackedEvents)
	}

	// Control event (SeqNoAdvanced) arriving while events are unacked MUST be deferred.
	obs.SeqNoAdvanced(gocbcore.DcpSeqNoAdvanced{VbID: 300, SeqNo: 20})
	offsets, _, _ := st.GetOffsets()
	if off, _ := offsets.Load(300); off.SeqNo != 0 {
		t.Fatalf("offset advanced prematurely while unacked: seqNo=%d", off.SeqNo)
	}

	// Ack first token twice: second Ack must be a safe no-op and not advance control offset yet.
	consumer.ack.Ack(&consumer.tokens[0])
	consumer.ack.Ack(&consumer.tokens[0])
	if m, _ := st.GetMetric(); m.UnackedEvents != 1 {
		t.Fatalf("UnackedEvents after double-ack of token 0 = %d, want 1", m.UnackedEvents)
	}
	offsets, _, _ = st.GetOffsets()
	if off, _ := offsets.Load(300); off.SeqNo != 10 {
		t.Fatalf("offset after token 0 ack = %d, want 10", off.SeqNo)
	}

	// Ack second token: unacked hits 0 and deferred SeqNoAdvanced(20) flushes!
	consumer.ack.Ack(&consumer.tokens[1])
	if m, _ := st.GetMetric(); m.UnackedEvents != 0 {
		t.Fatalf("UnackedEvents after all acks = %d, want 0", m.UnackedEvents)
	}
	offsets, _, anyDirty := st.GetOffsets()
	if !anyDirty {
		t.Fatal("expected anyDirtyOffset=true after deferred control flush")
	}
	if off, _ := offsets.Load(300); off.SeqNo != 20 {
		t.Fatalf("offset after final ack = %d, want deferred control seqNo=20", off.SeqNo)
	}
}

func TestTypedConsumer_PrefetchAllEventTypesAndCompressedXattrs(t *testing.T) {
	consumer := &recordingTypedConsumer{}
	st, obs, disp := newBenchStream(nil, consumer, true)
	defer func() {
		disp.abort()
		disp.wait()
	}()

	cas := uint64(time.Now().UnixNano())
	dtXattrComp := uint8(memd.DatatypeFlagJSON | memd.DatatypeFlagCompressed | memd.DatatypeFlagXattrs)
	compressed := buildBenchXattrCompressedPayload()

	for i := range 20 {
		obs.Mutation(gocbcore.DcpMutation{
			SeqNo: uint64(i + 1), RevNo: 1, Cas: cas, Datatype: dtXattrComp, VbID: 300,
			Key: []byte("m"), Value: compressed,
		})
	}
	obs.Deletion(gocbcore.DcpDeletion{
		SeqNo: 21, Cas: cas, Datatype: dtXattrComp, VbID: 300,
		Key: []byte("d"), Value: compressed,
	})
	obs.Expiration(gocbcore.DcpExpiration{
		SeqNo: 22, Cas: cas, VbID: 300, Key: []byte("e"),
	})

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		consumer.mu.Lock()
		done := len(consumer.mutations) == 20 && len(consumer.deletions) == 1 && len(consumer.expirations) == 1
		consumer.mu.Unlock()
		if done {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	consumer.mu.Lock()
	mutCount := len(consumer.mutations)
	delCount := len(consumer.deletions)
	expCount := len(consumer.expirations)
	xattrVal := consumer.xattrs["_sync"]
	consumer.mu.Unlock()

	if mutCount != 20 || delCount != 1 || expCount != 1 {
		t.Fatalf("prefetch typed counts = (%d, %d, %d), want (20, 1, 1)", mutCount, delCount, expCount)
	}
	if xattrVal != `{"rev":"1-abc"}` {
		t.Fatalf("prefetch xattr _sync = %q, want %q", xattrVal, `{"rev":"1-abc"}`)
	}
	offsets, _, anyDirty := st.GetOffsets()
	if !anyDirty {
		t.Fatal("expected anyDirtyOffset=true")
	}
	if off, _ := offsets.Load(300); off.SeqNo != 22 {
		t.Fatalf("prefetch final offset = %d, want 22", off.SeqNo)
	}
}

func TestTypedConsumer_ZeroAllocDirectHotPath(t *testing.T) {
	consumer := &benchTypedConsumer{
		tokens: make([]models.AckToken, 0, 16),
	}
	_, obs, _ := newBenchStream(nil, consumer, false)

	key := []byte("order::1234567890")
	val := []byte(`{"id":"order-12345","status":"created"}`)
	compRaw := buildBenchXattrCompressedPayload()
	cas := uint64(time.Now().UnixNano())
	dtJSON := uint8(memd.DatatypeFlagJSON)
	dtXattrComp := uint8(memd.DatatypeFlagJSON | memd.DatatypeFlagCompressed | memd.DatatypeFlagXattrs)

	// Warm steady state (first dirty flip + per-observer Snappy buffer).
	var seq uint64 = 1
	obs.Mutation(gocbcore.DcpMutation{SeqNo: seq, RevNo: 1, Cas: cas, Datatype: dtXattrComp, VbID: 300, Key: key, Value: compRaw})
	seq++

	checkZero := func(name string, fn func()) {
		t.Helper()
		allocs := testing.AllocsPerRun(100, fn)
		if allocs != 0 {
			t.Errorf("%s: got %.2f allocs/run, want 0", name, allocs)
		}
	}

	checkZero("MutationDirect", func() {
		seq++
		obs.Mutation(gocbcore.DcpMutation{SeqNo: seq, RevNo: 1, Cas: cas, Datatype: dtJSON, VbID: 300, Key: key, Value: val})
	})
	checkZero("MutationXattrCompressed", func() {
		seq++
		obs.Mutation(gocbcore.DcpMutation{SeqNo: seq, RevNo: 1, Cas: cas, Datatype: dtXattrComp, VbID: 300, Key: key, Value: compRaw})
	})
	checkZero("DeletionDirect", func() {
		seq++
		obs.Deletion(gocbcore.DcpDeletion{SeqNo: seq, Cas: cas, Datatype: dtJSON, VbID: 300, Key: key, Value: val})
	})
	checkZero("ExpirationDirect", func() {
		seq++
		obs.Expiration(gocbcore.DcpExpiration{SeqNo: seq, Cas: cas, VbID: 300, Key: key})
	})

	consumer.deferAck = true
	checkZero("AsyncDeferredAck", func() {
		seq++
		obs.Mutation(gocbcore.DcpMutation{SeqNo: seq, RevNo: 1, Cas: cas, Datatype: dtJSON, VbID: 300, Key: key, Value: val})
		consumer.ack.Ack(&consumer.tokens[0])
		consumer.tokens = consumer.tokens[:0]
	})

	if !bytes.Equal(key, []byte("order::1234567890")) || consumer.xattrBytes.Load() == 0 {
		t.Fatal("expected xattrs to be visited during compressed zero-alloc runs")
	}
}

func TestStream_NewStreamWiresTypedConsumer(t *testing.T) {
	cfg := &config.Dcp{}
	cfg.RollbackMitigation.Disabled = true

	consumer := &recordingTypedConsumer{}
	adapter := &testTypedProvider{inner: consumer}
	st := NewStream(
		&streamTestClient{},
		nil,
		cfg,
		nil,
		nil,
		nil,
		adapter,
		nil,
		make(chan struct{}),
		models.DefaultEventHandler,
		tracing.NewTracerComponent(),
	).(*stream)

	if st.typedConsumer != consumer {
		t.Fatal("expected NewStream to unwrap TypedConsumer")
	}
	if st.offsetTracker != consumer {
		t.Fatal("expected NewStream to detect OffsetTracker")
	}
	if consumer.ack == nil {
		t.Fatal("expected NewStream to inject EventAcknowledger")
	}

	// UnmarkDirtyOffsets clears offsetTable dirty flags too.
	st.offsets = wrapper.CreateConcurrentSwissMap[uint16, *models.Offset](1)
	st.dirtyOffsets = wrapper.CreateConcurrentSwissMap[uint16, bool](1)
	st.offsets.Store(0, &models.Offset{SnapshotMarker: &models.SnapshotMarker{}, VbUUID: 1, SeqNo: 5})
	st.dirtyOffsets.Store(0, true)
	st.offsetTable = initOffsetTable(1, st.offsets, st.dirtyOffsets)
	st.anyDirtyOffset.Store(true)

	st.UnmarkDirtyOffsets()
	if st.offsetTable[0].dirty || st.anyDirtyOffset.Load() {
		t.Fatal("expected UnmarkDirtyOffsets to clear offsetTable dirty state")
	}
}

type testTypedProvider struct {
	inner models.TypedConsumer
}

func (*testTypedProvider) ConsumeEvent(_ *models.ListenerContext) {}
func (*testTypedProvider) TrackOffset(_ uint16, _ *models.Offset) {}
func (p *testTypedProvider) UnwrapTypedConsumer() models.TypedConsumer {
	return p.inner
}
