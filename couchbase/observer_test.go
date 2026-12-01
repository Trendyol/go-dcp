package couchbase

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/tracing"
	"github.com/couchbase/gocbcore/v10"
	"github.com/couchbase/gocbcore/v10/memd"
	"github.com/golang/snappy"
)

func TestObserverMetric_DirectAdds(t *testing.T) {
	m := &ObserverMetric{}
	m.AddMutation()
	m.AddDeletion()
	m.AddExpiration()
	if m.TotalMutations != 1 || m.TotalDeletions != 1 || m.TotalExpirations != 1 {
		t.Fatalf("unexpected ObserverMetric: %+v", m)
	}
}

func newTestObserver(cfg *config.Dcp, onEvent func(models.ListenerArgs), onEnd func(models.DcpStreamEndContext)) *observer {
	return NewObserver(
		cfg,
		3,
		100,
		onEvent,
		onEnd,
		map[uint32]string{7: "orders"},
		tracing.NewTracerComponent(),
	).(*observer)
}

func TestObserver_AllEventTypesAndCollectionMapping(t *testing.T) {
	cfg := &config.Dcp{
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
	}

	var received []models.ListenerArgs
	var ended []models.DcpStreamEndContext
	obs := newTestObserver(
		cfg,
		func(a models.ListenerArgs) { received = append(received, a) },
		func(e models.DcpStreamEndContext) { ended = append(ended, e) },
	)

	obs.SetVbUUID(999)
	obs.SnapshotMarker(models.DcpSnapshotMarker{StartSeqNo: 1, EndSeqNo: 20})

	nowCas := uint64(time.Now().UnixNano())
	obs.Mutation(gocbcore.DcpMutation{SeqNo: 2, Cas: nowCas, CollectionID: 7})
	obs.Deletion(gocbcore.DcpDeletion{SeqNo: 3, Cas: nowCas, CollectionID: 99})
	obs.Expiration(gocbcore.DcpExpiration{SeqNo: 4, Cas: nowCas, CollectionID: 7})
	obs.CreateCollection(gocbcore.DcpCollectionCreation{SeqNo: 5, CollectionID: 7})
	obs.DeleteCollection(gocbcore.DcpCollectionDeletion{SeqNo: 6, CollectionID: 7})
	obs.FlushCollection(gocbcore.DcpCollectionFlush{SeqNo: 7, CollectionID: 7})
	obs.CreateScope(gocbcore.DcpScopeCreation{SeqNo: 8})
	obs.DeleteScope(gocbcore.DcpScopeDeletion{SeqNo: 9})
	obs.ModifyCollection(gocbcore.DcpCollectionModification{SeqNo: 10, CollectionID: 7})
	obs.OSOSnapshot(gocbcore.DcpOSOSnapshot{})
	obs.SeqNoAdvanced(gocbcore.DcpSeqNoAdvanced{SeqNo: 25})

	if len(received) != 12 {
		t.Fatalf("received %d events, want 12", len(received))
	}

	mut := received[1].Event.(models.InternalDcpMutation)
	if mut.CollectionName != "orders" || mut.Offset.VbUUID != 999 || mut.Offset.LatestSeqNo != 100 {
		t.Fatalf("unexpected mutation: %+v", mut)
	}
	del := received[2].Event.(models.InternalDcpDeletion)
	if del.CollectionName != DefaultCollectionName {
		t.Fatalf("expected default collection name, got %q", del.CollectionName)
	}

	metrics := obs.GetMetrics()
	if metrics.TotalMutations != 1 || metrics.TotalDeletions != 1 || metrics.TotalExpirations != 1 {
		t.Fatalf("unexpected metrics: %+v", metrics)
	}

	obs.End(models.DcpStreamEnd{VbID: 3}, errors.New("eof"))
	obs.CloseEnd()
	obs.End(models.DcpStreamEnd{VbID: 3}, nil)
	if len(ended) != 1 {
		t.Fatalf("expected 1 end event before CloseEnd, got %d", len(ended))
	}
}

func TestObserver_SkipUntilAndCatchup(t *testing.T) {
	skipUntil := time.Unix(2000, 0)
	cfg := &config.Dcp{
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
		Dcp:                config.ExternalDcp{Listener: config.DCPListener{SkipUntil: &skipUntil}},
	}

	var count int
	obs := newTestObserver(cfg, func(models.ListenerArgs) { count++ }, func(models.DcpStreamEndContext) {})

	obs.SnapshotMarker(models.DcpSnapshotMarker{StartSeqNo: 1, EndSeqNo: 20})
	count = 0

	// Events before skipUntil are skipped.
	oldCas := uint64(1000) * 1000000000
	newCas := uint64(3000) * 1000000000
	obs.Mutation(gocbcore.DcpMutation{SeqNo: 2, Cas: oldCas})
	obs.Deletion(gocbcore.DcpDeletion{SeqNo: 3, Cas: oldCas})
	obs.Expiration(gocbcore.DcpExpiration{SeqNo: 4, Cas: oldCas})
	if count != 0 {
		t.Fatalf("expected old events to be skipped, got %d", count)
	}

	// Catchup suppresses data events <= catchupSeqNo, while schema/control events
	// still forward so the live collection registry and offsets stay consistent.
	obs.SetCatchup(10)
	obs.Mutation(gocbcore.DcpMutation{SeqNo: 8, Cas: newCas})
	obs.Deletion(gocbcore.DcpDeletion{SeqNo: 9, Cas: newCas})
	obs.Expiration(gocbcore.DcpExpiration{SeqNo: 10, Cas: newCas}) // completes catchup, seqNo == catchupSeqNo -> skipped
	obs.CreateCollection(gocbcore.DcpCollectionCreation{SeqNo: 5})
	if count != 1 {
		t.Fatalf("unexpected count after catchup: %d", count)
	}

	obs.SetCatchup(12)
	obs.Mutation(gocbcore.DcpMutation{SeqNo: 11, Cas: newCas}) // suppressed by catchup
	obs.Deletion(gocbcore.DcpDeletion{SeqNo: 12, Cas: newCas}) // completes catchup, suppressed
	obs.SetCatchup(12)
	obs.DeleteCollection(gocbcore.DcpCollectionDeletion{SeqNo: 11})
	obs.FlushCollection(gocbcore.DcpCollectionFlush{SeqNo: 11})
	obs.CreateScope(gocbcore.DcpScopeCreation{SeqNo: 11})
	obs.DeleteScope(gocbcore.DcpScopeDeletion{SeqNo: 11})
	obs.ModifyCollection(gocbcore.DcpCollectionModification{SeqNo: 11})
	if count != 6 {
		t.Fatalf("expected 5 control/schema events forwarded during catchup, got count=%d", count)
	}

	// seqNo > catchupSeqNo completes catchup and forwards the data event.
	obs.Mutation(gocbcore.DcpMutation{SeqNo: 13, Cas: newCas})
	if count != 7 {
		t.Fatalf("expected event > catchupSeqNo to be forwarded, got count=%d", count)
	}
}

func TestObserver_OutOfSnapshotPanics(t *testing.T) {
	cfg := &config.Dcp{RollbackMitigation: config.RollbackMitigation{Disabled: true}}
	obs := newTestObserver(cfg, func(models.ListenerArgs) {}, func(models.DcpStreamEndContext) {})

	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic when seqNo is outside snapshot")
		}
	}()
	obs.IsInSnapshotMarker(5)
}

func TestObserver_RollbackMitigationAndConcurrentClose(t *testing.T) {
	cfg := &config.Dcp{
		RollbackMitigation: config.RollbackMitigation{
			Disabled: false,
			Interval: 10 * time.Millisecond,
		},
	}

	var forwarded sync.Map
	obs := newTestObserver(cfg, func(a models.ListenerArgs) {
		forwarded.Store("got", a)
	}, func(models.DcpStreamEndContext) {})

	obs.SetPersistSeqNo(0)  // ignored
	obs.SetPersistSeqNo(10) // accepted
	obs.SetPersistSeqNo(5)  // lower ignored
	if got := obs.GetPersistSeqNo(); got != 10 {
		t.Fatalf("GetPersistSeqNo() = %d, want 10", got)
	}

	obs.SnapshotMarker(models.DcpSnapshotMarker{StartSeqNo: 1, EndSeqNo: 50})

	// Mutation at seqNo 20 blocks until persistSeqNo advances >= 20.
	done := make(chan struct{})
	go func() {
		defer close(done)
		obs.Mutation(gocbcore.DcpMutation{SeqNo: 20, Cas: uint64(time.Now().UnixNano())})
	}()

	time.Sleep(15 * time.Millisecond)
	obs.SetPersistSeqNo(25)

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Mutation did not unblock after SetPersistSeqNo")
	}

	// Mutation at seqNo 30 unblocks on Close and is skipped in sendOrSkip.
	done2 := make(chan struct{})
	go func() {
		defer close(done2)
		obs.Mutation(gocbcore.DcpMutation{SeqNo: 30, Cas: uint64(time.Now().UnixNano())})
	}()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 20 {
			_ = obs.GetMetrics()
			_ = obs.GetPersistSeqNo()
		}
	}()
	go func() {
		defer wg.Done()
		time.Sleep(10 * time.Millisecond)
		obs.Close()
		obs.CloseEnd()
	}()
	wg.Wait()

	select {
	case <-done2:
	case <-time.After(time.Second):
		t.Fatal("Mutation did not unblock after Close")
	}

	// Closed observer does not increment metrics for dropped events.
	if obs.GetMetrics().TotalMutations != 1 {
		t.Fatalf("closed observer overcounted mutations: got %v, want 1", obs.GetMetrics().TotalMutations)
	}
}

func TestObserver_FailoverVbUUIDResetAndClonedSnapshots(t *testing.T) {
	cfg := &config.Dcp{RollbackMitigation: config.RollbackMitigation{Disabled: true}}
	var events []models.ListenerArgs
	obs := newTestObserver(cfg, func(a models.ListenerArgs) { events = append(events, a) }, func(models.DcpStreamEndContext) {})

	obs.SetVbUUID(100)
	obs.SetPersistSeqNo(500)
	if obs.GetPersistSeqNo() != 500 {
		t.Fatalf("expected persistSeqNo 500, got %d", obs.GetPersistSeqNo())
	}

	// Switching to a new vbUUID whose watermark was NOT yet observed resets persistSeqNo to 0.
	obs.SetVbUUID(200)
	if obs.GetPersistSeqNo() != 0 {
		t.Fatalf("expected persistSeqNo reset to 0 after vbUUID change, got %d", obs.GetPersistSeqNo())
	}

	// If rollbackMitigation already observed branch 300 BEFORE OpenStream calls SetVbUUID(300),
	// SetVbUUID(300) preserves the already-observed persistSeqNo (preventing C3 deadlock).
	obs.SetPersistSeqNoWithUUID(300, 75)
	obs.SetVbUUID(300)
	if obs.GetPersistSeqNo() != 75 {
		t.Fatalf("expected persistSeqNo 75 preserved for matching branch 300, got %d", obs.GetPersistSeqNo())
	}

	// SnapshotMarker in emitted Offsets must be cloned (not aliased to observer's pointer).
	obs.SnapshotMarker(models.DcpSnapshotMarker{StartSeqNo: 1, EndSeqNo: 10})
	nowCas := uint64(time.Now().UnixNano())
	obs.Mutation(gocbcore.DcpMutation{SeqNo: 2, Cas: nowCas})
	obs.Mutation(gocbcore.DcpMutation{SeqNo: 3, Cas: nowCas})

	m1 := events[1].Event.(models.InternalDcpMutation)
	m2 := events[2].Event.(models.InternalDcpMutation)
	m1.Offset.EndSeqNo = 9999
	if m2.Offset.EndSeqNo != 10 || obs.currentSnapshot.EndSeqNo != 10 {
		t.Fatal("mutating one event's SnapshotMarker corrupted observer or sibling Offset")
	}

	// Closed observer before any SnapshotMarker must not panic in IsInSnapshotMarker.
	obs2 := newTestObserver(cfg, func(models.ListenerArgs) {}, func(models.DcpStreamEndContext) {})
	obs2.Close()
	obs2.Mutation(gocbcore.DcpMutation{SeqNo: 1, Cas: nowCas})
}

func TestObserver_FailoverBranchChangeUnblocksAndDropsPhantomMutation(t *testing.T) {
	cfg := &config.Dcp{
		RollbackMitigation: config.RollbackMitigation{Disabled: false, Interval: 10 * time.Millisecond},
	}
	var forwarded int
	obs := newTestObserver(cfg, func(models.ListenerArgs) { forwarded++ }, func(models.DcpStreamEndContext) {})
	obs.SetVbUUID(100)
	obs.SetPersistSeqNoWithUUID(100, 100)
	obs.SnapshotMarker(models.DcpSnapshotMarker{StartSeqNo: 1, EndSeqNo: 200})
	forwarded = 0

	// Unpersisted mutation 101 from old branch 100 blocks waiting for persistence.
	done := make(chan struct{})
	go func() {
		defer close(done)
		obs.Mutation(gocbcore.DcpMutation{SeqNo: 101, Cas: uint64(time.Now().UnixNano())})
	}()

	time.Sleep(15 * time.Millisecond)
	// Failover switches active node to new branch 200 (even with seqNo 150 >= 101).
	obs.SetPersistSeqNoWithUUID(200, 150)

	select {
	case <-done:
	case <-time.After(time.Second):
		obs.Close()
		t.Fatal("waitRollbackMitigation deadlocked after failover branch change")
	}
	if forwarded != 0 {
		t.Fatalf("phantom rolled-back mutation from old branch was forwarded (%d times)", forwarded)
	}
}

func TestObserver_StaleRetiredBranchDoesNotLatchInvalidAndStartupPrevZeroResets(t *testing.T) {
	cfg := &config.Dcp{
		RollbackMitigation: config.RollbackMitigation{Disabled: false, Interval: 10 * time.Millisecond},
	}

	// Startup prev == 0: ObserveVb(100, 500) arrives before OpenStream calls SetVbUUID(200),
	// retiring 100 so a subsequent stale ObserveVb(100, 505) cannot invalidate branch 200.
	var forwarded1 int
	obs := newTestObserver(cfg, func(models.ListenerArgs) { forwarded1++ }, func(models.DcpStreamEndContext) {})
	obs.SetPersistSeqNoWithUUID(100, 500)
	obs.SetVbUUID(200)
	if obs.GetPersistSeqNo() != 0 {
		t.Fatalf("startup prev==0 inherited stale branch 100 persistSeqNo=%d, want 0", obs.GetPersistSeqNo())
	}
	obs.SetPersistSeqNoWithUUID(100, 505) // must be ignored as retired
	obs.SetPersistSeqNoWithUUID(200, 10)
	obs.SnapshotMarker(models.DcpSnapshotMarker{StartSeqNo: 1, EndSeqNo: 10})
	obs.Mutation(gocbcore.DcpMutation{SeqNo: 5, Cas: uint64(time.Now().UnixNano())})
	if forwarded1 != 2 {
		t.Fatalf("stale startup branch 100 invalidated branch 200: forwarded=%d, want 2", forwarded1)
	}

	// Double failover (100 -> 200 -> 300): retiring failover ancestors ignores skipped branch 200 too.
	var forwarded int
	obs2 := newTestObserver(cfg, func(models.ListenerArgs) { forwarded++ }, func(models.DcpStreamEndContext) {})
	obs2.SetVbUUID(100)
	obs2.SetPersistSeqNoWithUUID(100, 50)

	obs2.retireFailoverAncestors([]gocbcore.FailoverEntry{{VbUUID: 200}, {VbUUID: 100}})
	obs2.SetVbUUID(300)
	obs2.SetPersistSeqNoWithUUID(200, 55) // skipped ancestor branch must be ignored
	obs2.SetPersistSeqNoWithUUID(100, 55) // retired branch must be ignored
	obs2.SetPersistSeqNoWithUUID(300, 10)

	obs2.SnapshotMarker(models.DcpSnapshotMarker{StartSeqNo: 1, EndSeqNo: 10})
	obs2.Mutation(gocbcore.DcpMutation{SeqNo: 5, Cas: uint64(time.Now().UnixNano())})
	if forwarded != 2 {
		t.Fatalf("stale retired/ancestor branch latched drop on healthy branch 300: forwarded=%d, want 2", forwarded)
	}
}

func TestObserver_DecodesXattrsAndCompressedPayloads(t *testing.T) {
	cfg := &config.Dcp{RollbackMitigation: config.RollbackMitigation{Disabled: true}}
	var received []models.ListenerArgs
	obs := newTestObserver(cfg, func(args models.ListenerArgs) {
		received = append(received, args)
	}, func(models.DcpStreamEndContext) {})

	obs.SnapshotMarker(models.DcpSnapshotMarker{StartSeqNo: 1, EndSeqNo: 10})
	nowCas := uint64(time.Now().UnixNano())

	rawMut := buildRawXattrPayload([]xattrPair{
		{key: "meta", val: []byte(`{"env":"prod"}`)},
		{key: "_app", val: []byte(`{"v":1}`)},
	}, []byte(`{"orderId":42}`))
	obs.Mutation(gocbcore.DcpMutation{
		SeqNo: 2, Cas: nowCas, Key: []byte("order-42"),
		Value:    snappy.Encode(nil, rawMut),
		Datatype: uint8(memd.DatatypeFlagXattrs | memd.DatatypeFlagCompressed | memd.DatatypeFlagJSON),
	})

	rawDel := buildRawXattrPayload([]xattrPair{{key: "_app", val: []byte(`{"deletedBy":"gc"}`)}}, nil)
	obs.Deletion(gocbcore.DcpDeletion{
		SeqNo: 3, Cas: nowCas, Key: []byte("order-42"),
		Value:    snappy.Encode(nil, rawDel),
		Datatype: uint8(memd.DatatypeFlagXattrs | memd.DatatypeFlagCompressed),
	})

	malformed := []byte{0x00, 0x00, 0x00, 0xFF}
	obs.Mutation(gocbcore.DcpMutation{
		SeqNo: 4, Cas: nowCas, Key: []byte("bad-xattr"),
		Value: malformed, Datatype: uint8(memd.DatatypeFlagXattrs),
	})

	mutEv, ok := received[1].Event.(models.DcpMutation)
	if !ok || string(mutEv.Value) != `{"orderId":42}` || !mutEv.HasXattrs() ||
		string(mutEv.Xattrs["meta"]) != `{"env":"prod"}` || string(mutEv.Xattrs["_app"]) != `{"v":1}` ||
		mutEv.Datatype != uint8(memd.DatatypeFlagJSON) {
		t.Fatalf("unexpected decoded mutation: %+v", received[1].Event)
	}

	delEv, ok := received[2].Event.(models.DcpDeletion)
	if !ok || delEv.Value != nil || !delEv.HasXattrs() ||
		string(delEv.Xattrs["_app"]) != `{"deletedBy":"gc"}` || delEv.Datatype != 0 {
		t.Fatalf("unexpected decoded deletion: %+v", received[2].Event)
	}

	badEv, ok := received[3].Event.(models.DcpMutation)
	if !ok || badEv.HasXattrs() || string(badEv.Value) != string(malformed) {
		t.Fatalf("expected malformed event delivered with raw bytes, got %+v", received[3].Event)
	}
}
