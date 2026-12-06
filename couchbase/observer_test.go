package couchbase

import (
	"bytes"
	"errors"
	"sync"
	"sync/atomic"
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

func TestObserver_SetMetricBase(t *testing.T) {
	cfg := &config.Dcp{RollbackMitigation: config.RollbackMitigation{Disabled: true}}
	obs := newTestObserver(cfg, func(models.ListenerArgs) {}, func(models.DcpStreamEndContext) {})
	obs.SetMetricBase(10, 4, 2)
	obs.SnapshotMarker(models.DcpSnapshotMarker{StartSeqNo: 1, EndSeqNo: 10})
	obs.Mutation(gocbcore.DcpMutation{SeqNo: 1, Cas: uint64(time.Now().UnixNano())})
	obs.Deletion(gocbcore.DcpDeletion{SeqNo: 2, Cas: uint64(time.Now().UnixNano())})
	obs.Expiration(gocbcore.DcpExpiration{SeqNo: 3, Cas: uint64(time.Now().UnixNano())})

	m := obs.GetMetrics()
	if m.TotalMutations != 11 || m.TotalDeletions != 5 || m.TotalExpirations != 3 {
		t.Fatalf("expected base+1 metrics (11,5,3), got %+v", m)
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

func TestObserver_OutOfSnapshotInvalidatesInsteadOfPanicking(t *testing.T) {
	cfg := &config.Dcp{RollbackMitigation: config.RollbackMitigation{Disabled: true}}
	obs := newTestObserver(cfg, func(models.ListenerArgs) {}, func(models.DcpStreamEndContext) {})
	var invalidated atomic.Int32
	obs.SetBranchInvalidatedHandler(func(_ uint16, _ uint64) {
		invalidated.Add(1)
	})
	if obs.IsInSnapshotMarker(5) {
		t.Fatal("expected IsInSnapshotMarker(5) to return false outside snapshot")
	}
	if invalidated.Load() != 1 {
		t.Fatalf("expected branchInvalidatedHandler called once, got %d", invalidated.Load())
	}

	// Mid-snapshot SeqNoAdvanced preserves EndSeqNo so subsequent mutations stay inside snapshot.
	var gotMut atomic.Int32
	obs2 := newTestObserver(cfg, func(args models.ListenerArgs) {
		if _, ok := args.Event.(models.DcpMutation); ok {
			gotMut.Add(1)
		}
	}, func(models.DcpStreamEndContext) {})
	obs2.SnapshotMarker(gocbcore.DcpSnapshotMarker{VbID: 0, StartSeqNo: 100, EndSeqNo: 200})
	obs2.SeqNoAdvanced(gocbcore.DcpSeqNoAdvanced{VbID: 0, SeqNo: 150})
	obs2.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 160, Key: []byte("k")})
	if gotMut.Load() != 1 {
		t.Fatalf("expected mutation at seqNo 160 accepted after mid-snapshot SeqNoAdvanced(150), got %d", gotMut.Load())
	}

	// invalidateStreamAttempt returns false when attemptGen was already superseded.
	_, gen1 := obs2.bindStreamAttempt()
	_, gen2 := obs2.bindStreamAttempt()
	if obs2.invalidateStreamAttempt(gen1) {
		t.Fatal("expected superseded gen1 invalidateStreamAttempt to return false")
	}
	if !obs2.invalidateStreamAttempt(gen2) {
		t.Fatal("expected active gen2 invalidateStreamAttempt to return true")
	}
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

	// Startup prev == 0: ObserveVb(100, 500) arrives before OpenStream calls
	// retireFailoverAncestors([100]) + SetVbUUID(200), retiring ancestor 100 so a
	// subsequent stale ObserveVb(100, 505) cannot invalidate branch 200.
	var forwarded1 int
	obs := newTestObserver(cfg, func(models.ListenerArgs) { forwarded1++ }, func(models.DcpStreamEndContext) {})
	obs.SetPersistSeqNoWithUUID(100, 500)
	obs.retireFailoverAncestors([]gocbcore.FailoverEntry{{VbUUID: 100}})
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

func TestObserver_OSOSnapshot_OutOfOrderAndSeqNoAdvanced(t *testing.T) {
	cfg := &config.Dcp{RollbackMitigation: config.RollbackMitigation{Disabled: true}}
	var received []models.ListenerArgs
	obs := newTestObserver(cfg, func(args models.ListenerArgs) {
		received = append(received, args)
	}, func(models.DcpStreamEndContext) {})
	obs.SetVbUUID(777)

	nowCas := uint64(time.Now().UnixNano())

	// OSO snapshot delivers items in arbitrary seqNo order WITHOUT a preceding SnapshotMarker.
	obs.OSOSnapshot(gocbcore.DcpOSOSnapshot{VbID: 3, SnapshotType: models.OSOSnapshotStart})
	obs.Mutation(gocbcore.DcpMutation{VbID: 3, SeqNo: 50, Cas: nowCas, Key: []byte("k1"), CollectionID: 7})
	obs.Deletion(gocbcore.DcpDeletion{VbID: 3, SeqNo: 12, Cas: nowCas, Key: []byte("k2"), CollectionID: 7})
	obs.Expiration(gocbcore.DcpExpiration{VbID: 3, SeqNo: 80, Cas: nowCas, Key: []byte("k3"), CollectionID: 7})
	obs.Mutation(gocbcore.DcpMutation{VbID: 3, SeqNo: 3, Cas: nowCas, Key: []byte("k4"), CollectionID: 7})
	obs.SeqNoAdvanced(gocbcore.DcpSeqNoAdvanced{VbID: 3, SeqNo: 100})
	obs.OSOSnapshot(gocbcore.DcpOSOSnapshot{VbID: 3, SnapshotType: models.OSOSnapshotEnd})

	if len(received) != 7 {
		t.Fatalf("expected 7 events (start + 4 items + seqNoAdv + end), got %d", len(received))
	}
	for i := range 6 {
		if !received[i].InOSOSnapshot {
			t.Fatalf("event %d (%T) expected InOSOSnapshot=true", i, received[i].Event)
		}
	}

	endArgs := received[6]
	if endArgs.InOSOSnapshot {
		t.Fatal("OSOSnapshotEnd must have InOSOSnapshot=false")
	}
	endEv, ok := endArgs.Event.(models.InternalDcpOSOSnapshot)
	if !ok || endEv.SnapshotType != models.OSOSnapshotEnd || endEv.Offset == nil {
		t.Fatalf("unexpected OSO end event: %+v", endArgs.Event)
	}
	if endEv.Offset.SeqNo != 100 || endEv.Offset.VbUUID != 777 ||
		endEv.Offset.StartSeqNo != 100 || endEv.Offset.EndSeqNo != 100 {
		t.Fatalf("unexpected OSO end offset: %+v (snap=%+v)", endEv.Offset, endEv.Offset.SnapshotMarker)
	}

	// Normal SnapshotMarker resumes cleanly after OSO ends.
	obs.SnapshotMarker(models.DcpSnapshotMarker{VbID: 3, StartSeqNo: 101, EndSeqNo: 110})
	obs.Mutation(gocbcore.DcpMutation{VbID: 3, SeqNo: 105, Cas: nowCas, Key: []byte("k5")})
	if received[8].InOSOSnapshot {
		t.Fatal("post-OSO normal mutation must have InOSOSnapshot=false")
	}
}

func TestObserver_OSOSnapshot_NoSeqNoAdvancedAndEmpty(t *testing.T) {
	cfg := &config.Dcp{RollbackMitigation: config.RollbackMitigation{Disabled: true}}
	var received []models.ListenerArgs
	obs := newTestObserver(cfg, func(args models.ListenerArgs) {
		received = append(received, args)
	}, func(models.DcpStreamEndContext) {})
	obs.SetVbUUID(888)
	nowCas := uint64(time.Now().UnixNano())

	// OSO without trailing SeqNoAdvanced uses greatest transmitted item seqNo (X = 80).
	obs.OSOSnapshot(gocbcore.DcpOSOSnapshot{VbID: 3, SnapshotType: models.OSOSnapshotStart})
	obs.Mutation(gocbcore.DcpMutation{VbID: 3, SeqNo: 80, Cas: nowCas})
	obs.Mutation(gocbcore.DcpMutation{VbID: 3, SeqNo: 15, Cas: nowCas})
	obs.OSOSnapshot(gocbcore.DcpOSOSnapshot{VbID: 3, SnapshotType: models.OSOSnapshotEnd})

	endEv := received[len(received)-1].Event.(models.InternalDcpOSOSnapshot)
	if endEv.Offset == nil || endEv.Offset.SeqNo != 80 || endEv.Offset.StartSeqNo != 80 || endEv.Offset.EndSeqNo != 80 {
		t.Fatalf("expected OSO end offset seqNo=80, got %+v", endEv.Offset)
	}

	// Empty OSO snapshot (0 items, no SeqNoAdvanced) produces nil Offset.
	received = nil
	obs.OSOSnapshot(gocbcore.DcpOSOSnapshot{VbID: 3, SnapshotType: models.OSOSnapshotStart})
	obs.OSOSnapshot(gocbcore.DcpOSOSnapshot{VbID: 3, SnapshotType: models.OSOSnapshotEnd})
	emptyEnd := received[len(received)-1].Event.(models.InternalDcpOSOSnapshot)
	if emptyEnd.Offset != nil {
		t.Fatalf("expected nil offset for empty OSO snapshot, got %+v", emptyEnd.Offset)
	}

	// Empty OSO with trailing SeqNoAdvanced still advances to the advanced seqNo.
	received = nil
	obs.OSOSnapshot(gocbcore.DcpOSOSnapshot{VbID: 3, SnapshotType: models.OSOSnapshotStart})
	obs.SeqNoAdvanced(gocbcore.DcpSeqNoAdvanced{VbID: 3, SeqNo: 120})
	obs.OSOSnapshot(gocbcore.DcpOSOSnapshot{VbID: 3, SnapshotType: models.OSOSnapshotEnd})
	advEnd := received[len(received)-1].Event.(models.InternalDcpOSOSnapshot)
	if advEnd.Offset == nil || advEnd.Offset.SeqNo != 120 {
		t.Fatalf("expected OSO end offset seqNo=120, got %+v", advEnd.Offset)
	}
}

func TestObserver_OSOSnapshot_SkipUntilCatchupAndEndReset(t *testing.T) {
	skipUntil := time.Unix(2000, 0)
	cfg := &config.Dcp{
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
		Dcp:                config.ExternalDcp{Listener: config.DCPListener{SkipUntil: &skipUntil}},
	}
	var received []models.ListenerArgs
	obs := newTestObserver(cfg, func(args models.ListenerArgs) {
		received = append(received, args)
	}, func(models.DcpStreamEndContext) {})
	obs.SetVbUUID(555)

	oldCas := uint64(1000) * 1000000000
	newCas := uint64(3000) * 1000000000

	// Catchup must NOT deactivate early when high seqNo arrives before low seqNo in OSO.
	obs.SetCatchup(20)
	obs.OSOSnapshot(gocbcore.DcpOSOSnapshot{VbID: 3, SnapshotType: models.OSOSnapshotStart})
	obs.Mutation(gocbcore.DcpMutation{VbID: 3, SeqNo: 50, Cas: oldCas}) // skipped by SkipUntil, still tracked in osoMaxSeqNo
	obs.Mutation(gocbcore.DcpMutation{VbID: 3, SeqNo: 30, Cas: newCas}) // > catchupSeqNo -> forwarded
	obs.Mutation(gocbcore.DcpMutation{VbID: 3, SeqNo: 10, Cas: newCas}) // <= catchupSeqNo -> still suppressed!
	obs.OSOSnapshot(gocbcore.DcpOSOSnapshot{VbID: 3, SnapshotType: models.OSOSnapshotEnd})

	var mutSeqs []uint64
	for _, r := range received {
		if m, ok := r.Event.(models.InternalDcpMutation); ok {
			mutSeqs = append(mutSeqs, m.SeqNo)
		}
	}
	if len(mutSeqs) != 1 || mutSeqs[0] != 30 {
		t.Fatalf("expected only seqNo=30 forwarded, got %v", mutSeqs)
	}
	endEv := received[len(received)-1].Event.(models.InternalDcpOSOSnapshot)
	if endEv.Offset == nil || endEv.Offset.SeqNo != 50 {
		t.Fatalf("expected OSO end offset to reflect skipped max seqNo=50, got %+v", endEv.Offset)
	}

	// Stream End mid-OSO resets OSO state so subsequent reopened streams enforce SnapshotMarker.
	obs.OSOSnapshot(gocbcore.DcpOSOSnapshot{VbID: 3, SnapshotType: models.OSOSnapshotStart})
	obs.Mutation(gocbcore.DcpMutation{VbID: 3, SeqNo: 70, Cas: newCas})
	obs.End(models.DcpStreamEnd{VbID: 3}, errors.New("disconnect"))
	if obs.inOSOSnapshot || obs.osoMaxSeqNo != 0 {
		t.Fatalf("expected End to clear OSO state, got inOSO=%v max=%d", obs.inOSOSnapshot, obs.osoMaxSeqNo)
	}
}

func TestObserver_OSOSnapshot_BranchInvalidationDropsEndOffset(t *testing.T) {
	cfg := &config.Dcp{
		RollbackMitigation: config.RollbackMitigation{Disabled: false, Interval: 10 * time.Millisecond},
	}
	var received []models.ListenerArgs
	obs := newTestObserver(cfg, func(args models.ListenerArgs) {
		received = append(received, args)
	}, func(models.DcpStreamEndContext) {})
	obs.SetVbUUID(100)
	obs.SetPersistSeqNoWithUUID(100, 100)

	obs.OSOSnapshot(gocbcore.DcpOSOSnapshot{VbID: 3, SnapshotType: models.OSOSnapshotStart})
	obs.Mutation(gocbcore.DcpMutation{VbID: 3, SeqNo: 50, Cas: uint64(time.Now().UnixNano())})

	// Failover invalidates branch 100 before OSOSnapshotEnd arrives.
	obs.SetPersistSeqNoWithUUID(200, 200)
	obs.OSOSnapshot(gocbcore.DcpOSOSnapshot{VbID: 3, SnapshotType: models.OSOSnapshotEnd})

	for _, r := range received {
		if ev, ok := r.Event.(models.InternalDcpOSOSnapshot); ok && ev.SnapshotType == models.OSOSnapshotEnd {
			t.Fatalf("invalidated branch must not emit OSOSnapshotEnd offset: %+v", ev)
		}
	}
}

func TestObserver_FailoverLogVbUUIDResolutionAndOrder(t *testing.T) {
	cfg := &config.Dcp{RollbackMitigation: config.RollbackMitigation{Disabled: true}}
	var offsets []*models.Offset
	obs := newTestObserver(cfg, func(args models.ListenerArgs) {
		switch ev := args.Event.(type) {
		case models.DcpMutation:
			offsets = append(offsets, ev.Offset)
		case models.DcpDeletion:
			offsets = append(offsets, ev.Offset)
		case models.DcpExpiration:
			offsets = append(offsets, ev.Offset)
		case models.DcpSeqNoAdvanced:
			offsets = append(offsets, ev.Offset)
		case models.InternalDcpOSOSnapshot:
			if ev.Offset != nil {
				offsets = append(offsets, ev.Offset)
			}
		}
	}, func(models.DcpStreamEndContext) {})

	entries := []gocbcore.FailoverEntry{
		{VbUUID: 300, SeqNo: 800},
		{VbUUID: 200, SeqNo: 500},
		{VbUUID: 100, SeqNo: 0},
	}
	obs.SetVbUUID(300)
	obs.SetFailoverLog(entries)

	nowCas := uint64(time.Now().UnixNano())
	obs.SnapshotMarker(models.DcpSnapshotMarker{StartSeqNo: 1, EndSeqNo: 1000})
	obs.Mutation(gocbcore.DcpMutation{SeqNo: 100, Cas: nowCas})
	obs.Deletion(gocbcore.DcpDeletion{SeqNo: 500, Cas: nowCas})
	obs.Expiration(gocbcore.DcpExpiration{SeqNo: 900, Cas: nowCas})
	obs.SeqNoAdvanced(gocbcore.DcpSeqNoAdvanced{SeqNo: 499})
	obs.OSOSnapshot(gocbcore.DcpOSOSnapshot{SnapshotType: models.OSOSnapshotStart})
	obs.Mutation(gocbcore.DcpMutation{SeqNo: 600, Cas: nowCas})
	obs.OSOSnapshot(gocbcore.DcpOSOSnapshot{SnapshotType: models.OSOSnapshotEnd})

	// All events on an open stream must use the stream's latest failover log entry (index 0)
	// so checkpoints inside snapshots crossing failover boundaries do not trigger spurious rollbacks.
	wantUUIDs := []gocbcore.VbUUID{300, 300, 300, 300, 300, 300}
	if len(offsets) != len(wantUUIDs) {
		t.Fatalf("expected %d offsets, got %d", len(wantUUIDs), len(offsets))
	}
	for i, want := range wantUUIDs {
		if offsets[i].VbUUID != want {
			t.Fatalf("offset[%d] (seq=%d) VbUUID = %d, want %d", i, offsets[i].SeqNo, offsets[i].VbUUID, want)
		}
	}

	if !obs.IsStaleOffset(200, 500, 100, 499) {
		t.Fatal("expected older ancestor epoch (100, 499) to be treated as stale relative to (200, 500)")
	}
	if obs.IsStaleOffset(100, 499, 200, 500) {
		t.Fatal("forward epoch transition (100, 499) -> (200, 500) must not be treated as stale")
	}
	if obs.IsStaleOffset(200, 500, 999, 5) {
		t.Fatal("diverged rollback branch (999, 5) must not be treated as stale")
	}

	// Direct SetVbUUID to a new branch updates offset VbUUID, clears previous failover log,
	// and retires the previous active branch (300) so late acks from 300 are treated as stale.
	obs.SetVbUUID(400)
	if got := obs.buildOffset(10).VbUUID; got != 400 {
		t.Fatalf("buildOffset(10).VbUUID after SetVbUUID(400) = %d, want 400", got)
	}
	if obs.failoverLog.Load() != nil {
		t.Fatal("SetVbUUID to new branch should clear stale failoverLog until SetFailoverLog is called")
	}
	if obs.IsStaleOffset(200, 500, 100, 499) {
		t.Fatal("expected cleared failoverLog not to mark unretired epochs as stale")
	}
	if !obs.IsStaleOffset(400, 50, 300, 500) {
		t.Fatal("expected retired branch 300 to be treated as stale relative to active branch 400 even with higher seqNo")
	}
}

func TestObserver_LateObserveVbDoesNotClearBranchInvalidationOrClobberWatermark(t *testing.T) {
	cfg := &config.Dcp{
		RollbackMitigation: config.RollbackMitigation{Disabled: false, Interval: 10 * time.Millisecond},
	}
	var mutations []models.InternalDcpMutation
	obs := newTestObserver(cfg, func(args models.ListenerArgs) {
		if m, ok := args.Event.(models.InternalDcpMutation); ok {
			mutations = append(mutations, m)
		}
	}, func(models.DcpStreamEndContext) {})

	obs.SetVbUUID(100)
	obs.SetPersistSeqNoWithUUID(100, 50)

	// Failover introduces new branch U2=200 -> invalidates old stream branch U1=100.
	obs.SetPersistSeqNoWithUUID(200, 80)

	// Late in-flight ObserveVb from the old branch U1=100 arrives before stream reopens.
	// It must NOT clear branchInvalidated and must NOT overwrite persistVbUUID=200 / persistSeqNo=80.
	obs.SetPersistSeqNoWithUUID(100, 60)

	// Old-branch mutation without snapshot marker must be silently dropped, not panic or forward.
	obs.Mutation(gocbcore.DcpMutation{VbID: 3, SeqNo: 55, Cas: uint64(time.Now().UnixNano())})
	if len(mutations) != 0 {
		t.Fatalf("expected old-branch mutation to be dropped after failover invalidation, got %d mutations", len(mutations))
	}

	// Stream reopens on U2=200: previously persisted watermark (200, 80) must be preserved
	// so seqNo=75 passes waitRollbackMitigation immediately without deadlocking.
	obs.SetVbUUID(200)
	obs.SnapshotMarker(models.DcpSnapshotMarker{StartSeqNo: 1, EndSeqNo: 100})

	done := make(chan struct{})
	go func() {
		defer close(done)
		obs.Mutation(gocbcore.DcpMutation{VbID: 3, SeqNo: 75, Cas: uint64(time.Now().UnixNano())})
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		obs.Close()
		t.Fatal("mutation on reopened branch U2 deadlocked waiting for rollback mitigation")
	}
	if len(mutations) != 1 || mutations[0].SeqNo != 75 {
		t.Fatalf("expected 1 mutation (seqNo=75) forwarded on new branch U2, got %d", len(mutations))
	}
}

func TestObserver_DoubleFailoverSetVbUUIDDoesNotRetireNewerBranch(t *testing.T) {
	cfg := &config.Dcp{
		RollbackMitigation: config.RollbackMitigation{Disabled: false, Interval: 10 * time.Millisecond},
	}
	var mutations []models.InternalDcpMutation
	obs := newTestObserver(cfg, func(args models.ListenerArgs) {
		if m, ok := args.Event.(models.InternalDcpMutation); ok {
			mutations = append(mutations, m)
		}
	}, func(models.DcpStreamEndContext) {})

	obs.SetVbUUID(100)
	obs.SetPersistSeqNoWithUUID(100, 50)

	// Double failover: U1=100 -> U2=200 -> U3=300 before stream finishes reopening.
	obs.SetPersistSeqNoWithUUID(200, 80)
	obs.SetPersistSeqNoWithUUID(300, 120)

	// Stale reopen lands on U2=200 while cluster already moved to U3=300.
	// SetVbUUID(200) must retire prev (100) but must NOT retire the newer observed branch U3=300.
	obs.SetVbUUID(200)

	// A snapshot + mutation arriving on stale U2 blocks until the next ObserveVb tick reports U3=300,
	// which must NOT be ignored as retired — it must invalidate U2 and drop the stale events.
	staleDone := make(chan struct{})
	go func() {
		defer close(staleDone)
		obs.SnapshotMarker(models.DcpSnapshotMarker{StartSeqNo: 1, EndSeqNo: 150})
		obs.Mutation(gocbcore.DcpMutation{VbID: 3, SeqNo: 60, Cas: uint64(time.Now().UnixNano())})
	}()
	time.Sleep(15 * time.Millisecond)
	obs.SetPersistSeqNoWithUUID(300, 120)

	select {
	case <-staleDone:
	case <-time.After(time.Second):
		obs.Close()
		t.Fatal("ObserveVb for newer branch U3=300 was retired and failed to wake stale U2 mutation")
	}
	if len(mutations) != 0 {
		t.Fatalf("stale branch U2 mutation should have been dropped when U3=300 invalidated it, got %d mutations", len(mutations))
	}

	// Out-of-order lower ObserveVb for U3=300 while invalidated must not regress persistSeqNo from 120 to 40.
	obs.SetPersistSeqNoWithUUID(300, 40)

	// Stream finally reopens on U3=300 -> watermark (300, 120) must still be intact.
	obs.SetVbUUID(300)
	obs.SnapshotMarker(models.DcpSnapshotMarker{StartSeqNo: 1, EndSeqNo: 150})
	done := make(chan struct{})
	go func() {
		defer close(done)
		obs.Mutation(gocbcore.DcpMutation{VbID: 3, SeqNo: 110, Cas: uint64(time.Now().UnixNano())})
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		obs.Close()
		t.Fatal("mutation on U3=300 deadlocked after double failover")
	}
	if len(mutations) != 1 || mutations[0].SeqNo != 110 {
		t.Fatalf("expected 1 mutation (seqNo=110) on U3=300, got %d", len(mutations))
	}
}

func TestObserver_BranchInvalidatedHandlerAndGenerationTracking(t *testing.T) {
	cfg := &config.Dcp{
		RollbackMitigation: config.RollbackMitigation{Disabled: false, Interval: 10 * time.Millisecond},
	}
	obs := newTestObserver(cfg, func(models.ListenerArgs) {}, func(models.DcpStreamEndContext) {})

	var (
		mu      sync.Mutex
		calls   []uint64
		gotVbID uint16
	)
	obs.SetBranchInvalidatedHandler(func(vbID uint16, streamGen uint64) {
		mu.Lock()
		gotVbID = vbID
		calls = append(calls, streamGen)
		mu.Unlock()
	})

	obs.SetVbUUID(100) // streamGen = 1
	obs.SetPersistSeqNoWithUUID(100, 1)

	// New failover branch U2=200 invalidates streamGen=1 and fires handler.
	obs.SetPersistSeqNoWithUUID(200, 2)
	if !obs.IsBranchInvalidatedAt(1) {
		t.Fatal("expected IsBranchInvalidatedAt(1) to be true after branch change")
	}
	if obs.IsBranchInvalidatedAt(2) {
		t.Fatal("expected IsBranchInvalidatedAt(2) to be false for wrong streamGen")
	}

	// Subsequent ObserveVb ticks on U2=200 while still on stale streamGen=1 re-invoke handler
	// so transient resync close errors can retry.
	obs.SetPersistSeqNoWithUUID(200, 2)

	mu.Lock()
	if gotVbID != 3 || len(calls) != 2 || calls[0] != 1 || calls[1] != 1 {
		mu.Unlock()
		t.Fatalf("unexpected branch invalidated callbacks: vbID=%d calls=%v", gotVbID, calls)
	}
	mu.Unlock()

	// Reopening stream advances streamGen and clears branchInvalidated.
	obs.SetVbUUID(200) // streamGen = 2
	if obs.IsBranchInvalidatedAt(1) || obs.IsBranchInvalidatedAt(2) {
		t.Fatal("expected branchInvalidated to be cleared after SetVbUUID(200)")
	}
}

func TestObserver_NoValueKeyOnlyMutations(t *testing.T) {
	cfg := &config.Dcp{
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
		Dcp: config.ExternalDcp{
			Config: config.ExternalDcpConfig{NoValue: true},
		},
	}

	var legacyEvents []models.InternalDcpMutation
	obs := NewObserver(cfg, 0, 10, func(args models.ListenerArgs) {
		if m, ok := args.Event.(models.InternalDcpMutation); ok {
			legacyEvents = append(legacyEvents, m)
		}
	}, func(models.DcpStreamEndContext) {}, nil, tracing.NewTracerComponent())

	obs.SnapshotMarker(models.DcpSnapshotMarker{VbID: 0, StartSeqNo: 1, EndSeqNo: 10})
	// Key-only mutation with nil body and underlying JSON+Compressed datatype flags.
	obs.Mutation(gocbcore.DcpMutation{
		VbID:     0,
		SeqNo:    1,
		Key:      []byte("cache::user:42"),
		Value:    nil,
		Datatype: uint8(memd.DatatypeFlagJSON | memd.DatatypeFlagCompressed),
		Cas:      uint64(time.Now().UnixNano()),
	})
	// Key-only mutation with XATTR-only payload (no document body).
	xattrOnly := buildRawXattrPayload([]xattrPair{{key: "_sync", val: []byte(`{"rev":"1"}`)}}, nil)
	obs.Mutation(gocbcore.DcpMutation{
		VbID:     0,
		SeqNo:    2,
		Key:      []byte("cache::user:43"),
		Value:    xattrOnly,
		Datatype: uint8(memd.DatatypeFlagXattrs),
		Cas:      uint64(time.Now().UnixNano()),
	})

	if len(legacyEvents) != 2 {
		t.Fatalf("expected 2 legacy noValue mutations, got %d", len(legacyEvents))
	}
	if string(legacyEvents[0].Key) != "cache::user:42" || len(legacyEvents[0].Value) != 0 {
		t.Fatalf("unexpected first noValue event: key=%q valueLen=%d", legacyEvents[0].Key, len(legacyEvents[0].Value))
	}
	if string(legacyEvents[1].Key) != "cache::user:43" || len(legacyEvents[1].Value) != 0 || string(legacyEvents[1].Xattrs["_sync"]) != `{"rev":"1"}` {
		t.Fatalf("unexpected xattr-only noValue event: key=%q valueLen=%d xattrs=%v", legacyEvents[1].Key, len(legacyEvents[1].Value), legacyEvents[1].Xattrs)
	}

	// Verify typed zero-alloc path as well.
	var typedKeys []string
	var typedValLens []int
	typedObs := NewObserver(cfg, 0, 10, func(models.ListenerArgs) {}, func(models.DcpStreamEndContext) {}, nil, tracing.NewTracerComponent())
	typedObs.(TypedEventHandlersSetter).SetTypedEventHandlers(TypedEventHandlers{
		OnMutation: func(ev *models.MutationEvent, _ bool, _ *[]byte) {
			typedKeys = append(typedKeys, string(ev.Key))
			typedValLens = append(typedValLens, len(ev.Value))
		},
	})
	typedObs.SnapshotMarker(models.DcpSnapshotMarker{VbID: 0, StartSeqNo: 1, EndSeqNo: 10})
	typedObs.Mutation(gocbcore.DcpMutation{
		VbID:     0,
		SeqNo:    3,
		Key:      []byte("cache::user:44"),
		Value:    nil,
		Datatype: uint8(memd.DatatypeFlagCompressed),
		Cas:      uint64(time.Now().UnixNano()),
	})
	if len(typedKeys) != 1 || typedKeys[0] != "cache::user:44" || typedValLens[0] != 0 {
		t.Fatalf("unexpected typed noValue event: keys=%v valLens=%v", typedKeys, typedValLens)
	}
}

func TestObserver_TimestampSeekAndEndTimeWindow(t *testing.T) {
	startTime := time.Unix(2000, 0)
	endTime := time.Unix(3000, 0)
	cfg := &config.Dcp{
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
		Checkpoint: config.Checkpoint{
			AutoReset: config.CheckpointAutoResetTimestamp,
			StartTime: &startTime,
		},
		Dcp: config.ExternalDcp{
			Mode:    config.DcpModeFinite,
			EndTime: &endTime,
		},
	}

	var (
		deliveredKeys []string
		advancedSeqs  []uint64
		endTimeHits   int
	)
	obs := newTestObserver(cfg, func(args models.ListenerArgs) {
		switch ev := args.Event.(type) {
		case models.InternalDcpMutation:
			deliveredKeys = append(deliveredKeys, string(ev.Key))
		case models.DcpSeqNoAdvanced:
			advancedSeqs = append(advancedSeqs, ev.SeqNo)
		}
	}, func(models.DcpStreamEndContext) {})
	obs.SetEndTimeReachedHandler(func(uint16) {
		endTimeHits++
	})

	obs.SnapshotMarker(models.DcpSnapshotMarker{VbID: 0, StartSeqNo: 1, EndSeqNo: 10})
	// Before startTime: skipped from consumer, advances offset via SeqNoAdvanced.
	obs.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 1, Key: []byte("before"), Cas: 1500 * 1_000_000_000})
	// Within [startTime, endTime]: delivered (boundaries inclusive).
	obs.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 2, Key: []byte("at-start"), Cas: 2000 * 1_000_000_000})
	obs.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 3, Key: []byte("at-end"), Cas: 3000 * 1_000_000_000})
	// Strictly after endTime: dropped, triggers endTimeReachedHandler once.
	obs.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 4, Key: []byte("after-1"), Cas: 3001 * 1_000_000_000})
	obs.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 5, Key: []byte("after-2"), Cas: 3002 * 1_000_000_000})

	if len(advancedSeqs) != 1 || advancedSeqs[0] != 1 {
		t.Fatalf("expected SeqNoAdvanced for skipped pre-startTime event, got %v", advancedSeqs)
	}
	if len(deliveredKeys) != 2 || deliveredKeys[0] != "at-start" || deliveredKeys[1] != "at-end" {
		t.Fatalf("unexpected delivered keys in [startTime, endTime]: %v", deliveredKeys)
	}
	if endTimeHits != 1 {
		t.Fatalf("expected endTimeReachedHandler called once, got %d", endTimeHits)
	}
}

func TestObserver_IsStaleOffset_PostRollbackHigherSeqNoAndRetiredBranch(t *testing.T) {
	cfg := &config.Dcp{RollbackMitigation: config.RollbackMitigation{Disabled: true}}
	obs := newTestObserver(cfg, func(models.ListenerArgs) {}, func(models.DcpStreamEndContext) {})

	// Post-rollback failover log: active U2@50, ancestor U1@0.
	obs.SetVbUUID(200)
	obs.SetFailoverLog([]gocbcore.FailoverEntry{
		{VbUUID: 200, SeqNo: 50},
		{VbUUID: 100, SeqNo: 0},
	})
	// Late ack from rolled-back branch U1 with higher seqNo (100 > 55) must be rejected as stale.
	if !obs.IsStaleOffset(200, 55, 100, 100) {
		t.Fatal("expected pre-rollback (100, 100) to be stale relative to post-rollback (200, 55)")
	}
	// Diverged branch retired via SetVbUUID (not present in failover log) must also be rejected.
	obs.SetVbUUID(300)
	obs.SetFailoverLog([]gocbcore.FailoverEntry{
		{VbUUID: 300, SeqNo: 50},
		{VbUUID: 50, SeqNo: 0},
	})
	if !obs.IsStaleOffset(300, 120, 200, 60) {
		t.Fatal("expected diverged retired branch (200, 60) to be stale relative to active (300, 120)")
	}
	if !obs.IsStaleOffset(300, 40, 200, 200) {
		t.Fatal("expected diverged retired branch (200, 200) to be stale relative to active (300, 40)")
	}
}

func TestObserver_ConcurrentEndAndReopenWithInFlightOSOAndRollbackWait(t *testing.T) {
	cfg := &config.Dcp{
		RollbackMitigation: config.RollbackMitigation{Disabled: false, Interval: 5 * time.Millisecond},
	}

	var (
		mu      sync.Mutex
		emitted []models.InternalDcpMutation
		nowCas  = uint64(time.Now().UnixNano())
	)
	obs := newTestObserver(cfg, func(args models.ListenerArgs) {
		if m, ok := args.Event.(models.InternalDcpMutation); ok {
			mu.Lock()
			emitted = append(emitted, m)
			mu.Unlock()
		}
	}, func(models.DcpStreamEndContext) {})

	// Part A: Mutation blocked in waitRollbackMitigation on branch 100 must NOT wake up
	// and emit under reopened branch 200 after End() + SetVbUUID(200).
	obs.SetVbUUID(100)
	obs.SetPersistSeqNoWithUUID(100, 10)
	obs.SnapshotMarker(models.DcpSnapshotMarker{StartSeqNo: 1, EndSeqNo: 100})

	staleDone := make(chan struct{})
	go func() {
		defer close(staleDone)
		// Blocks waiting for persistSeqNo >= 50 on branch 100.
		obs.Mutation(gocbcore.DcpMutation{VbID: 3, SeqNo: 50, Key: []byte("stale"), Cas: nowCas})
	}()

	time.Sleep(15 * time.Millisecond)
	obs.End(models.DcpStreamEnd{VbID: 3}, errors.New("graceful close"))
	obs.SetVbUUID(200)
	obs.SetPersistSeqNoWithUUID(200, 100)

	select {
	case <-staleDone:
	case <-time.After(2 * time.Second):
		t.Fatal("stale Mutation goroutine did not exit after End + SetVbUUID")
	}

	mu.Lock()
	for _, m := range emitted {
		if string(m.Key) == "stale" {
			t.Fatalf("stale mutation from branch 100 leaked after End/reopen with VbUUID=%d", m.Offset.VbUUID)
		}
	}
	mu.Unlock()

	// Part B: Concurrent End() during OSO backfill must not race or panic with "seqNo not in snapshot".
	obs2 := newTestObserver(&config.Dcp{
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
	}, func(models.ListenerArgs) {}, func(models.DcpStreamEndContext) {})
	obs2.SetVbUUID(1)
	obs2.OSOSnapshot(gocbcore.DcpOSOSnapshot{VbID: 3, SnapshotType: models.OSOSnapshotStart})

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := range 200 {
			obs2.Mutation(gocbcore.DcpMutation{VbID: 3, SeqNo: uint64(i + 1), Key: []byte("k"), Cas: nowCas})
		}
	}()
	go func() {
		defer wg.Done()
		time.Sleep(time.Millisecond)
		obs2.End(models.DcpStreamEnd{VbID: 3}, errors.New("node removed"))
	}()
	wg.Wait()
}

func TestObserver_StartupFailoverDoesNotRetireNewerBranch(t *testing.T) {
	cfg := &config.Dcp{
		RollbackMitigation: config.RollbackMitigation{Disabled: false, Interval: 10 * time.Millisecond},
	}
	var invalidated atomic.Bool
	obs := newTestObserver(cfg, func(models.ListenerArgs) {}, func(models.DcpStreamEndContext) {})
	obs.SetBranchInvalidatedHandler(func(uint16, uint64) { invalidated.Store(true) })

	// RollbackMitigation observes newer post-failover branch 200 BEFORE stale OpenStream completes on 100.
	obs.SetPersistSeqNoWithUUID(200, 500)
	obs.SetVbUUID(100) // prev == 0; 200 is NOT in failover ancestors of 100!
	if obs.GetPersistSeqNo() != 0 {
		t.Fatalf("expected unverified pre-open persistSeqNo reset to 0, got %d", obs.GetPersistSeqNo())
	}

	// Next RollbackMitigation tick reports live active branch 200 -> must NOT be retired, must invalidate stale 100!
	obs.SetPersistSeqNoWithUUID(200, 505)
	if !invalidated.Load() {
		t.Fatal("expected newer branch 200 to invalidate stale stream branch 100 instead of being blindly retired")
	}
}

func TestObserver_AttemptStreamObserverFencesStaleEventsAndLateEnd(t *testing.T) {
	cfg := &config.Dcp{RollbackMitigation: config.RollbackMitigation{Disabled: true}}
	var (
		mu       sync.Mutex
		emitted  []models.InternalDcpMutation
		endCalls int
	)
	obs := newTestObserver(cfg, func(args models.ListenerArgs) {
		if m, ok := args.Event.(models.InternalDcpMutation); ok {
			mu.Lock()
			emitted = append(emitted, m)
			mu.Unlock()
		}
	}, func(models.DcpStreamEndContext) {
		mu.Lock()
		endCalls++
		mu.Unlock()
	})

	// Bind Stream 1 on VbUUID=100.
	s1, gen1 := obs.bindStreamAttempt()
	if !obs.setVbUUIDForAttempt(gen1, 100) {
		t.Fatal("expected setVbUUIDForAttempt(gen1) to succeed")
	}
	s1.SnapshotMarker(gocbcore.DcpSnapshotMarker{VbID: 3, StartSeqNo: 100, EndSeqNo: 200})
	// Stream 1 ends and Stream 2 opens on rolled-back VbUUID=200 with snapshot [80, 120].
	s1.End(gocbcore.DcpStreamEnd{VbID: 3}, errors.New("failover"))
	s2, gen2 := obs.bindStreamAttempt()
	if !obs.setVbUUIDForAttempt(gen2, 200) {
		t.Fatal("expected setVbUUIDForAttempt(gen2) to succeed")
	}
	s2.SnapshotMarker(gocbcore.DcpSnapshotMarker{VbID: 3, StartSeqNo: 80, EndSeqNo: 120})

	nowCas := uint64(time.Now().UnixNano())
	// Stale Stream 1 packets arriving after Stream 2 opened must be silently dropped (no panic, no phantom emit).
	s1.Mutation(gocbcore.DcpMutation{VbID: 3, SeqNo: 150, Key: []byte("stale-oob"), Cas: nowCas})
	s1.Mutation(gocbcore.DcpMutation{VbID: 3, SeqNo: 95, Key: []byte("stale-phantom"), Cas: nowCas})
	s1.SnapshotMarker(gocbcore.DcpSnapshotMarker{VbID: 3, StartSeqNo: 100, EndSeqNo: 200})
	// Late duplicate End from Stream 1 must NOT kill Stream 2 or fire endListener again.
	s1.End(gocbcore.DcpStreamEnd{VbID: 3}, errors.New("late end"))

	// Healthy Stream 2 mutation must still succeed with VbUUID=200.
	s2.Mutation(gocbcore.DcpMutation{VbID: 3, SeqNo: 85, Key: []byte("live"), Cas: nowCas})

	mu.Lock()
	defer mu.Unlock()
	if endCalls != 1 {
		t.Fatalf("expected late stale End to be ignored (endCalls=1), got %d", endCalls)
	}
	if len(emitted) != 1 || string(emitted[0].Key) != "live" || emitted[0].Offset.VbUUID != 200 {
		t.Fatalf("expected only live mutation under VbUUID=200, got %+v", emitted)
	}
}

func TestObserver_OSOSnapshot_EndTimeClampsMaxSeqAndTriggersHandler(t *testing.T) {
	endTime := time.Unix(2000, 0)
	cfg := &config.Dcp{
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
		Dcp:                config.ExternalDcp{Mode: config.DcpModeFinite, EndTime: &endTime},
	}
	var (
		received       []models.ListenerArgs
		endTimeTrigger atomic.Int32
	)
	obs := newTestObserver(cfg, func(args models.ListenerArgs) {
		received = append(received, args)
	}, func(models.DcpStreamEndContext) {})
	obs.SetEndTimeReachedHandler(func(uint16) { endTimeTrigger.Add(1) })
	obs.SetVbUUID(777)

	beforeCas := uint64(1500) * 1000000000
	afterCas := uint64(2500) * 1000000000

	// Out-of-order OSO delivery: seq 100 (>EndTime), seq 50 (>EndTime), seq 60 (<=EndTime), seq 10 (<=EndTime).
	obs.OSOSnapshot(gocbcore.DcpOSOSnapshot{VbID: 3, SnapshotType: models.OSOSnapshotStart})
	obs.Mutation(gocbcore.DcpMutation{VbID: 3, SeqNo: 100, Cas: afterCas})
	obs.Mutation(gocbcore.DcpMutation{VbID: 3, SeqNo: 50, Cas: afterCas})
	obs.Mutation(gocbcore.DcpMutation{VbID: 3, SeqNo: 60, Cas: beforeCas})
	obs.Mutation(gocbcore.DcpMutation{VbID: 3, SeqNo: 10, Cas: beforeCas})
	obs.OSOSnapshot(gocbcore.DcpOSOSnapshot{VbID: 3, SnapshotType: models.OSOSnapshotEnd})

	endEv := received[len(received)-1].Event.(models.InternalDcpOSOSnapshot)
	// minSkipped is 50 -> maxSeq (60) must be clamped strictly below 50 to 49 so resuming never loses seq 50..100!
	if endEv.Offset == nil || endEv.Offset.SeqNo != 49 {
		t.Fatalf("expected OSO end offset clamped to 49 (< minSkipped 50), got %+v", endEv.Offset)
	}
	if endTimeTrigger.Load() != 1 {
		t.Fatalf("expected endTimeReachedHandler triggered once on OSO End, got %d", endTimeTrigger.Load())
	}
}

func TestObserver_PrefetchHintsResolveNewScopeAndCollectionImmediately(t *testing.T) {
	cfg := &config.Dcp{
		ScopeName:          config.WildcardScopeName,
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
	}
	reg, err := NewCollectionRegistry(cfg, &gocbcore.Manifest{UID: 1}, nil)
	if err != nil {
		t.Fatal(err)
	}

	var gotMut models.InternalDcpMutation
	obs := newTestObserver(cfg, func(args models.ListenerArgs) {
		// Simulate prefetch queue: do NOT invoke reg.ApplyScopeCreated / ApplyCollectionCreated yet!
		if m, ok := args.Event.(models.InternalDcpMutation); ok {
			gotMut = m
		}
	}, func(models.DcpStreamEndContext) {})
	obs.SetCollectionRegistry(reg)
	obs.SetVbUUID(1)
	obs.SnapshotMarker(models.DcpSnapshotMarker{VbID: 3, StartSeqNo: 1, EndSeqNo: 10})

	obs.CreateScope(gocbcore.DcpScopeCreation{VbID: 3, SeqNo: 2, ManifestUID: 2, ScopeID: 9, Key: []byte("sales")})
	obs.CreateCollection(gocbcore.DcpCollectionCreation{VbID: 3, SeqNo: 3, ManifestUID: 3, ScopeID: 9, CollectionID: 15, Key: []byte("orders")})
	obs.Mutation(gocbcore.DcpMutation{VbID: 3, SeqNo: 4, CollectionID: 15, Key: []byte("k1"), Cas: uint64(time.Now().UnixNano())})

	if gotMut.ScopeName != "sales" || gotMut.CollectionName != "orders" {
		t.Fatalf("expected prefetched mutation resolved to sales.orders, got %s.%s", gotMut.ScopeName, gotMut.CollectionName)
	}

	// Worker-side Apply* must still treat both events as first-time deliveries (preserving SystemEventHandler + metrics).
	if _, first := reg.ApplyScopeCreated(models.DcpScopeCreation{
		DcpScopeCreation: &gocbcore.DcpScopeCreation{ManifestUID: 2, ScopeID: 9, Key: []byte("sales")},
	}); !first {
		t.Fatal("expected worker-side ApplyScopeCreated to remain first=true")
	}
	if _, first := reg.ApplyCollectionCreated(models.DcpCollectionCreation{
		DcpCollectionCreation: &gocbcore.DcpCollectionCreation{ManifestUID: 3, ScopeID: 9, CollectionID: 15, Key: []byte("orders")},
	}); !first {
		t.Fatal("expected worker-side ApplyCollectionCreated to remain first=true")
	}
}

type observerTestSpan struct {
	ended atomic.Bool
}

func (s *observerTestSpan) End()                                { s.ended.Store(true) }
func (s *observerTestSpan) Context() tracing.RequestSpanContext { return tracing.RequestSpanContext{} }
func (s *observerTestSpan) SetAttribute(string, interface{})    {}
func (s *observerTestSpan) AddEvent(string, time.Time)          {}

type observerTestTracer struct {
	spans atomic.Int32
}

func (tr *observerTestTracer) RequestSpan(tracing.RequestSpanContext, string) tracing.RequestSpan {
	tr.spans.Add(1)
	return &observerTestSpan{}
}

func TestObserver_TypedHandlersAttemptForwardingAndLifecycleBranches(t *testing.T) {
	// 1. Typed mutation/deletion/expiration with PoolSnappy=true & false, active tracing, decode errors, and closed skip.
	tr := &observerTestTracer{}
	_ = tracing.RegisterRequestTracer(tr)
	t.Cleanup(func() { _ = tracing.RegisterRequestTracer(&tracing.NoopTracer{}) })
	activeTC := tracing.NewTracerComponent()

	cfg := &config.Dcp{
		ScopeName:          "shop",
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
	}

	var mutCount, delCount, expCount int
	var pooledReleaseCount int
	obs := NewObserver(
		cfg, 3, 100,
		func(models.ListenerArgs) {},
		func(models.DcpStreamEndContext) {},
		map[uint32]string{7: "orders"},
		activeTC,
	).(*observer)
	obs.observerLabels = nil // exercises lazy label init inside startActiveTrace

	var openRes StreamOpenResult
	obs.SetStreamOpenHandler(func(res StreamOpenResult) { openRes = res })
	obs.OnStreamOpen(StreamOpenResult{VbID: 3, VbUUID: 99, SeqNo: 5})
	if openRes.VbID != 3 || openRes.VbUUID != 99 {
		t.Fatalf("OnStreamOpen did not invoke handler: %+v", openRes)
	}

	obs.SetTypedEventHandlers(TypedEventHandlers{
		PoolSnappy: true,
		OnMutation: func(ev *models.MutationEvent, _ bool, pooled *[]byte) {
			mutCount++
			if pooled != nil {
				pooledReleaseCount++
				ReleaseSnappyBuffer(pooled)
			}
		},
		OnDeletion: func(ev *models.DeletionEvent, _ bool, pooled *[]byte) {
			delCount++
			if pooled != nil {
				pooledReleaseCount++
				ReleaseSnappyBuffer(pooled)
			}
		},
		OnExpiration: func(ev *models.ExpirationEvent, _ bool) {
			expCount++
		},
	})

	obs.SetVbUUID(99)
	obs.SnapshotMarker(models.DcpSnapshotMarker{VbID: 3, StartSeqNo: 1, EndSeqNo: 50})
	nowCas := uint64(time.Now().UnixNano())
	compressed := snappy.Encode(nil, []byte(`{"ok":true}`))

	// PoolSnappy=true: valid compressed, plain uncompressed, and malformed compressed error path.
	obs.Mutation(gocbcore.DcpMutation{VbID: 3, SeqNo: 1, CollectionID: 7, Value: compressed, Datatype: uint8(memd.DatatypeFlagCompressed), Cas: nowCas})
	obs.Mutation(gocbcore.DcpMutation{VbID: 3, SeqNo: 2, CollectionID: 7, Value: []byte(`{"a":1}`), Cas: nowCas})
	obs.Mutation(gocbcore.DcpMutation{VbID: 3, SeqNo: 3, CollectionID: 7, Value: []byte{0xff, 0xff, 0xff, 0xff}, Datatype: uint8(memd.DatatypeFlagCompressed), Cas: nowCas})
	obs.Deletion(gocbcore.DcpDeletion{VbID: 3, SeqNo: 4, CollectionID: 7, Value: compressed, Datatype: uint8(memd.DatatypeFlagCompressed), Cas: nowCas})
	obs.Expiration(gocbcore.DcpExpiration{VbID: 3, SeqNo: 5, CollectionID: 7, Cas: nowCas})

	// PoolSnappy=false: valid compressed (reuses observer snappyBuf), oversized (>256 KiB resets snappyBuf), and decode error.
	obs.typedHandlers.PoolSnappy = false
	obs.Deletion(gocbcore.DcpDeletion{VbID: 3, SeqNo: 6, CollectionID: 7, Value: compressed, Datatype: uint8(memd.DatatypeFlagCompressed), Cas: nowCas})
	bigCompressed := snappy.Encode(nil, bytes.Repeat([]byte("a"), maxPooledSnappyBufCap+64))
	obs.Deletion(gocbcore.DcpDeletion{VbID: 3, SeqNo: 7, CollectionID: 7, Value: bigCompressed, Datatype: uint8(memd.DatatypeFlagCompressed), Cas: nowCas})
	obs.Deletion(gocbcore.DcpDeletion{VbID: 3, SeqNo: 8, CollectionID: 7, Value: []byte{0xff, 0xff, 0xff, 0xff}, Datatype: uint8(memd.DatatypeFlagCompressed), Cas: nowCas})

	if mutCount != 3 || delCount != 4 || expCount != 1 || pooledReleaseCount != 2 {
		t.Fatalf("unexpected typed counts: mut=%d del=%d exp=%d pooled=%d", mutCount, delCount, expCount, pooledReleaseCount)
	}
	if tr.spans.Load() == 0 {
		t.Fatal("expected active tracer spans from typed events")
	}

	// 2. Exercise all attemptStreamObserver forwarding methods (live + stale generation) and WaitInFlight.
	var legacyCount atomic.Int32
	obs2 := NewObserver(
		cfg, 3, 100,
		func(models.ListenerArgs) { legacyCount.Add(1) },
		func(models.DcpStreamEndContext) {},
		nil,
		tracing.NewTracerComponent(),
	).(*observer)
	attempt1, gen1 := obs2.bindStreamAttempt()
	if !obs2.setVbUUIDForAttempt(gen1, 10) {
		t.Fatal("expected setVbUUIDForAttempt(gen1) true")
	}
	attempt1.SnapshotMarker(gocbcore.DcpSnapshotMarker{VbID: 3, StartSeqNo: 1, EndSeqNo: 50})
	attempt1.Deletion(gocbcore.DcpDeletion{VbID: 3, SeqNo: 1, Cas: nowCas})
	attempt1.Expiration(gocbcore.DcpExpiration{VbID: 3, SeqNo: 2, Cas: nowCas})
	attempt1.CreateScope(gocbcore.DcpScopeCreation{VbID: 3, SeqNo: 3, ScopeID: 2, Key: []byte("s2")})
	attempt1.CreateCollection(gocbcore.DcpCollectionCreation{VbID: 3, SeqNo: 4, ScopeID: 2, CollectionID: 8, Key: []byte("c8")})
	attempt1.ModifyCollection(gocbcore.DcpCollectionModification{VbID: 3, SeqNo: 5, CollectionID: 8})
	attempt1.FlushCollection(gocbcore.DcpCollectionFlush{VbID: 3, SeqNo: 6, CollectionID: 8})
	attempt1.DeleteCollection(gocbcore.DcpCollectionDeletion{VbID: 3, SeqNo: 7, ScopeID: 2, CollectionID: 8})
	attempt1.DeleteScope(gocbcore.DcpScopeDeletion{VbID: 3, SeqNo: 8, ScopeID: 2})
	attempt1.SeqNoAdvanced(gocbcore.DcpSeqNoAdvanced{VbID: 3, SeqNo: 9})
	attempt1.OSOSnapshot(gocbcore.DcpOSOSnapshot{VbID: 3, SnapshotType: models.OSOSnapshotStart})
	attempt1.OSOSnapshot(gocbcore.DcpOSOSnapshot{VbID: 3, SnapshotType: models.OSOSnapshotEnd})

	if legacyCount.Load() < 10 {
		t.Fatalf("expected attemptStreamObserver to forward all events, got %d", legacyCount.Load())
	}

	// Newer generation invalidates gen1 setVbUUIDForAttempt and drops stale events.
	_, gen2 := obs2.bindStreamAttempt()
	if obs2.setVbUUIDForAttempt(gen1, 11) {
		t.Fatal("expected stale gen1 setVbUUIDForAttempt to return false")
	}
	if !obs2.setVbUUIDForAttempt(gen2, 20) {
		t.Fatal("expected current gen2 setVbUUIDForAttempt to return true")
	}

	// Closed observer skips typed events and WaitInFlight drains cleanly.
	obs.Close()
	obs.WaitInFlight()
	obs.handleTypedMutation(gocbcore.DcpMutation{VbID: 3, SeqNo: 9}, time.Now())
	obs.handleTypedDeletion(gocbcore.DcpDeletion{VbID: 3, SeqNo: 10}, time.Now())
	obs.handleTypedExpiration(gocbcore.DcpExpiration{VbID: 3, SeqNo: 11}, time.Now())
	if obs.sendOrSkip(models.ListenerArgs{}, eventNameMutation) {
		t.Fatal("expected sendOrSkip false on closed observer")
	}
}

func TestObserver_SubSecondCASRollbackLatestSeqNoAndAttemptInvalidation(t *testing.T) {
	// 1. Sub-second CAS precision for StartTime and EndTime (no nanosecond truncation).
	startTime := time.Unix(2000, 250_000_000)
	endTime := time.Unix(2000, 750_000_000)
	cfg := &config.Dcp{
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
		Checkpoint:         config.Checkpoint{AutoReset: config.CheckpointAutoResetTimestamp, StartTime: &startTime},
		Dcp:                config.ExternalDcp{Mode: config.DcpModeFinite, EndTime: &endTime},
	}
	var gotMutSeqs []uint64
	obs := NewObserver(cfg, 0, 500, func(args models.ListenerArgs) {
		if m, ok := args.Event.(models.DcpMutation); ok {
			gotMutSeqs = append(gotMutSeqs, m.SeqNo)
		}
	}, func(models.DcpStreamEndContext) {}, map[uint32]string{}, tracing.NewTracerComponent()).(*observer)
	obs.SetVbUUID(10)
	obs.SnapshotMarker(models.DcpSnapshotMarker{VbID: 0, StartSeqNo: 1, EndSeqNo: 10})

	// 2000.200s (< startTime) skipped; 2000.500s (in window) delivered; 2000.800s (> endTime) filtered!
	obs.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 1, Cas: uint64(time.Unix(2000, 200_000_000).UnixNano())})
	obs.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 2, Cas: uint64(time.Unix(2000, 500_000_000).UnixNano())})
	obs.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 3, Cas: uint64(time.Unix(2000, 800_000_000).UnixNano())})
	if len(gotMutSeqs) != 1 || gotMutSeqs[0] != 2 {
		t.Fatalf("expected only in-window seqNo 2 delivered with sub-second CAS, got %v", gotMutSeqs)
	}

	// 2. OnStreamOpen updates observer.latestSeqNo on rollback so buildOffset/buildEventOffset stay clamped.
	obs.OnStreamOpen(StreamOpenResult{VbID: 0, VbUUID: 20, SeqNo: 50, LatestSeqNo: 80, RolledBack: true})
	if off := obs.buildOffset(51); off.LatestSeqNo != 80 {
		t.Fatalf("buildOffset LatestSeqNo = %d, want clamped 80", off.LatestSeqNo)
	}
	if eOff := obs.buildEventOffset(51); eOff.LatestSeqNo != 80 {
		t.Fatalf("buildEventOffset LatestSeqNo = %d, want clamped 80", eOff.LatestSeqNo)
	}

	// 3. IsStaleOffset rejects retired candidateVbUUID even when currentVbUUID == candidateVbUUID.
	obs.SetVbUUID(200) // retires 10
	if !obs.IsStaleOffset(10, 5, 10, 11) {
		t.Fatal("expected IsStaleOffset true for retired VbUUID 10 even when current == candidate")
	}

	// 4. invalidateStreamAttempt fences synthetic End emitted by op.Cancel().
	var endCalls atomic.Int32
	obs3 := NewObserver(&config.Dcp{}, 0, 100, func(models.ListenerArgs) {}, func(models.DcpStreamEndContext) {
		endCalls.Add(1)
	}, map[uint32]string{}, tracing.NewTracerComponent()).(*observer)
	attemptObs, gen := obs3.bindStreamAttempt()
	obs3.invalidateStreamAttempt(gen)
	attemptObs.End(gocbcore.DcpStreamEnd{VbID: 0}, gocbcore.ErrRequestCanceled)
	if endCalls.Load() != 0 {
		t.Fatalf("expected invalidated attempt End to be dropped, got %d end calls", endCalls.Load())
	}
}

func TestObserver_PostEndTimeControlEventsDroppedAndAttemptIsolation(t *testing.T) {
	// 1. After EndTime is reached, SeqNoAdvanced, system events, and OSO snapshots must be dropped
	// so checkpoints never advance past undelivered events while async CloseStream is in flight.
	endTime := time.Unix(100, 0)
	var received []any
	var endTimeHit atomic.Int32
	cfg := &config.Dcp{
		Dcp:                config.ExternalDcp{Mode: config.DcpModeFinite, EndTime: &endTime},
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
	}
	obs := NewObserver(cfg, 0, 1000, func(args models.ListenerArgs) {
		received = append(received, args.Event)
	}, func(models.DcpStreamEndContext) {}, map[uint32]string{}, tracing.NewTracerComponent()).(*observer)
	obs.SetEndTimeReachedHandler(func(uint16) { endTimeHit.Add(1) })

	attempt1, gen1 := obs.bindStreamAttempt()
	if !obs.applyStreamOpenForAttempt(gen1, []gocbcore.FailoverEntry{{VbUUID: 11, SeqNo: 0}}, StreamOpenResult{VbID: 0, VbUUID: 11}) {
		t.Fatal("expected attempt1 open to apply")
	}
	attempt1.SnapshotMarker(gocbcore.DcpSnapshotMarker{VbID: 0, StartSeqNo: 1, EndSeqNo: 200})
	// Mutation at seqNo 101 > EndTime triggers endTimeReached without advancing offset.
	attempt1.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 101, Cas: uint64(endTime.Add(time.Second).UnixNano())})
	if endTimeHit.Load() != 1 {
		t.Fatalf("expected endTimeReached handler called once, got %d", endTimeHit.Load())
	}
	countAtEnd := len(received)

	attempt1.SeqNoAdvanced(gocbcore.DcpSeqNoAdvanced{VbID: 0, SeqNo: 150})
	attempt1.CreateScope(gocbcore.DcpScopeCreation{VbID: 0, SeqNo: 151, ScopeID: 2, Key: []byte("s")})
	attempt1.CreateCollection(gocbcore.DcpCollectionCreation{VbID: 0, SeqNo: 152, ScopeID: 2, CollectionID: 9, Key: []byte("c")})
	attempt1.OSOSnapshot(gocbcore.DcpOSOSnapshot{VbID: 0, SnapshotType: models.OSOSnapshotStart})
	if len(received) != countAtEnd {
		t.Fatalf("expected all post-EndTime control/system/OSO events dropped, got %d extra events", len(received)-countAtEnd)
	}

	// 2. Closed observer must not fire notifyEndTimeReached.
	var closedHit atomic.Int32
	obsClosed := NewObserver(cfg, 0, 100, func(models.ListenerArgs) {}, func(models.DcpStreamEndContext) {}, map[uint32]string{}, tracing.NewTracerComponent()).(*observer)
	obsClosed.SetEndTimeReachedHandler(func(uint16) { closedHit.Add(1) })
	obsClosed.Close()
	obsClosed.notifyEndTimeReached()
	if closedHit.Load() != 0 {
		t.Fatalf("expected closed observer not to invoke endTimeReachedHandler, got %d", closedHit.Load())
	}

	// 3. Stale applyStreamOpenForAttempt must NOT retire active branch ancestors or invoke streamOpenHandler.
	var openHandlerCalls atomic.Int32
	obs2 := NewObserver(&config.Dcp{RollbackMitigation: config.RollbackMitigation{Disabled: false}}, 0, 100,
		func(models.ListenerArgs) {}, func(models.DcpStreamEndContext) {}, map[uint32]string{}, tracing.NewTracerComponent()).(*observer)
	obs2.SetStreamOpenHandler(func(StreamOpenResult) { openHandlerCalls.Add(1) })

	_, staleGen := obs2.bindStreamAttempt()
	_, activeGen := obs2.bindStreamAttempt()
	if !obs2.applyStreamOpenForAttempt(activeGen, []gocbcore.FailoverEntry{{VbUUID: 100, SeqNo: 0}}, StreamOpenResult{VbID: 0, VbUUID: 100}) {
		t.Fatal("expected activeGen to apply")
	}
	// Late stale callback carries [200, 100] (listing active branch 100 as an ancestor).
	if obs2.applyStreamOpenForAttempt(staleGen, []gocbcore.FailoverEntry{{VbUUID: 200, SeqNo: 50}, {VbUUID: 100, SeqNo: 0}}, StreamOpenResult{VbID: 0, VbUUID: 200}) {
		t.Fatal("expected staleGen applyStreamOpenForAttempt to return false")
	}
	if openHandlerCalls.Load() != 1 {
		t.Fatalf("expected streamOpenHandler called only once for activeGen, got %d", openHandlerCalls.Load())
	}
	// Active branch 100 must NOT be retired; persistence watermark must advance cleanly.
	obs2.SetPersistSeqNoWithUUID(100, 77)
	if got := obs2.persistSeqNoAtomic.Load(); got != 77 {
		t.Fatalf("expected persistSeqNo=77 for active branch 100, got %d (branch falsely retired)", got)
	}

	// 4. Aborted attempt's OSO state does NOT leak into reopened attempt even when synthetic End is skipped.
	var attempt2Events []models.ListenerArgs
	obs3 := NewObserver(&config.Dcp{RollbackMitigation: config.RollbackMitigation{Disabled: true}}, 0, 100,
		func(args models.ListenerArgs) { attempt2Events = append(attempt2Events, args) },
		func(models.DcpStreamEndContext) {}, map[uint32]string{}, tracing.NewTracerComponent()).(*observer)
	a1, g1 := obs3.bindStreamAttempt()
	obs3.applyStreamOpenForAttempt(g1, []gocbcore.FailoverEntry{{VbUUID: 1, SeqNo: 0}}, StreamOpenResult{VbID: 0, VbUUID: 1})
	a1.OSOSnapshot(gocbcore.DcpOSOSnapshot{VbID: 0, SnapshotType: models.OSOSnapshotStart})
	a1.Mutation(gocbcore.DcpMutation{VbID: 0, SeqNo: 99})
	// Abort attempt 1 without End resetting OSO state (synthetic End is dropped because gen incremented).
	obs3.invalidateStreamAttempt(g1)
	a1.End(gocbcore.DcpStreamEnd{VbID: 0}, gocbcore.ErrRequestCanceled)

	attempt2Events = nil
	a2, g2 := obs3.bindStreamAttempt()
	obs3.applyStreamOpenForAttempt(g2, []gocbcore.FailoverEntry{{VbUUID: 2, SeqNo: 0}}, StreamOpenResult{VbID: 0, VbUUID: 2})
	a2.SeqNoAdvanced(gocbcore.DcpSeqNoAdvanced{VbID: 0, SeqNo: 10})
	if len(attempt2Events) != 1 || attempt2Events[0].InOSOSnapshot {
		t.Fatalf("expected clean non-OSO SeqNoAdvanced on reopened attempt 2, got %+v", attempt2Events)
	}
}

func TestObserver_EndAtFencesSupersededSnapshotAndListener(t *testing.T) {
	var endCalls atomic.Int32
	obs := NewObserver(&config.Dcp{RollbackMitigation: config.RollbackMitigation{Disabled: true}}, 0, 100,
		func(models.ListenerArgs) {},
		func(models.DcpStreamEndContext) { endCalls.Add(1) },
		map[uint32]string{}, tracing.NewTracerComponent(),
	).(*observer)

	_, g1 := obs.bindStreamAttempt()
	// Hold eventMu so endAt(g1) increments streamGen (g1 -> g1+1), releases persistMu,
	// and blocks before clearing currentSnapshot.
	obs.eventMu.Lock()
	endDone := make(chan struct{})
	go func() {
		defer close(endDone)
		obs.endAt(models.DcpStreamEnd{VbID: 0}, nil, g1)
	}()

	deadline := time.Now().Add(time.Second)
	for obs.streamGenAtomic.Load() == g1 {
		if time.Now().After(deadline) {
			obs.eventMu.Unlock()
			t.Fatal("timed out waiting for endAt to advance streamGen")
		}
		time.Sleep(time.Millisecond)
	}

	// Simulate attempt 2 opening and installing its SnapshotMarker while endAt(g1) is queued.
	_, g2 := obs.bindStreamAttempt()
	obs.lastEventGen = g2
	obs.currentSnapshot = &models.SnapshotMarker{StartSeqNo: 10, EndSeqNo: 20}
	obs.eventMu.Unlock()

	<-endDone

	obs.eventMu.Lock()
	snap := obs.currentSnapshot
	obs.eventMu.Unlock()
	if snap == nil || snap.StartSeqNo != 10 || snap.EndSeqNo != 20 {
		t.Fatalf("superseded endAt wiped attempt 2 snapshot: got %+v", snap)
	}
	if endCalls.Load() != 0 {
		t.Fatalf("superseded endAt invoked endListener %d times, want 0", endCalls.Load())
	}
}
