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

	// Catchup skips events up to and including catchupSeqNo.
	obs.SetCatchup(10)
	obs.Mutation(gocbcore.DcpMutation{SeqNo: 8, Cas: newCas})
	obs.Deletion(gocbcore.DcpDeletion{SeqNo: 9, Cas: newCas})
	obs.Expiration(gocbcore.DcpExpiration{SeqNo: 10, Cas: newCas}) // completes catchup, seqNo == catchupSeqNo -> skipped
	obs.CreateCollection(gocbcore.DcpCollectionCreation{SeqNo: 5})
	if count != 1 { // CreateCollection ran after catchup finished
		t.Fatalf("unexpected count after catchup: %d", count)
	}

	obs.SetCatchup(12)
	obs.DeleteCollection(gocbcore.DcpCollectionDeletion{SeqNo: 11})
	obs.FlushCollection(gocbcore.DcpCollectionFlush{SeqNo: 11})
	obs.CreateScope(gocbcore.DcpScopeCreation{SeqNo: 11})
	obs.DeleteScope(gocbcore.DcpScopeDeletion{SeqNo: 11})
	obs.ModifyCollection(gocbcore.DcpCollectionModification{SeqNo: 11})
	if count != 1 {
		t.Fatalf("expected catchup to suppress events <= 12, got count=%d", count)
	}

	// seqNo > catchupSeqNo completes catchup and forwards the event.
	obs.Mutation(gocbcore.DcpMutation{SeqNo: 13, Cas: newCas})
	if count != 2 {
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
}
