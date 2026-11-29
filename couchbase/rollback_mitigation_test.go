package couchbase

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/wrapper"
	"github.com/couchbase/gocbcore/v10"
)

func TestVbUUIDAndSeqNo(t *testing.T) {
	v := &vbUUIDAndSeqNo{}
	if v.IsAbsent() {
		t.Fatal("expected IsAbsent false initially")
	}
	v.SetVbUUID(10)
	v.SetSeqNo(20)

	if v.IsOutdated(&gocbcore.ObserveVbResult{VbUUID: 10, PersistSeqNo: 20}) {
		t.Fatal("expected IsOutdated false when matching")
	}
	if !v.IsOutdated(&gocbcore.ObserveVbResult{VbUUID: 10, PersistSeqNo: 21}) {
		t.Fatal("expected IsOutdated true when seqNo differs")
	}
	if !v.IsOutdated(&gocbcore.ObserveVbResult{VbUUID: 11, PersistSeqNo: 20}) {
		t.Fatal("expected IsOutdated true when vbUUID differs")
	}

	v.SetAbsent()
	if !v.IsAbsent() {
		t.Fatal("expected IsAbsent true")
	}
	if v.IsOutdated(&gocbcore.ObserveVbResult{VbUUID: 99, PersistSeqNo: 99}) {
		t.Fatal("expected IsOutdated false when absent")
	}
}

func TestRollbackMitigation_GetMinSeqNo(t *testing.T) {
	rm := NewRollbackMitigation(&mockClient{}, &config.Dcp{}, []uint16{0, 1, 2}, nil).(*rollbackMitigation)
	if got := rm.getMinSeqNo(0); got != 0 {
		t.Fatalf("nil map getMinSeqNo = %d, want 0", got)
	}

	m := wrapper.CreateConcurrentSwissMap[uint16, []*vbUUIDAndSeqNo](4)
	// vb 0: all absent
	a0 := &vbUUIDAndSeqNo{}
	a0.SetAbsent()
	m.Store(0, []*vbUUIDAndSeqNo{a0})

	// vb 1: matching vbUUID across active + replica, plus one absent
	r0 := &vbUUIDAndSeqNo{vbUUID: 5, seqNo: 100}
	r1 := &vbUUIDAndSeqNo{vbUUID: 5, seqNo: 80}
	r2 := &vbUUIDAndSeqNo{absent: true}
	m.Store(1, []*vbUUIDAndSeqNo{r0, r1, r2})

	// vb 2: mismatched vbUUID
	m0 := &vbUUIDAndSeqNo{vbUUID: 5, seqNo: 100}
	m1 := &vbUUIDAndSeqNo{vbUUID: 6, seqNo: 90}
	m.Store(2, []*vbUUIDAndSeqNo{m0, m1})

	rm.persistedSeqNos.Store(m)

	if got := rm.getMinSeqNo(0); got != 0 {
		t.Fatalf("vb 0 all absent = %d, want 0", got)
	}
	if got := rm.getMinSeqNo(1); got != 80 {
		t.Fatalf("vb 1 min seqNo = %d, want 80", got)
	}
	if got := rm.getMinSeqNo(2); got != 0 {
		t.Fatalf("vb 2 mismatch = %d, want 0", got)
	}
}

func TestRollbackMitigation_LoadVbUUIDMap(t *testing.T) {
	mc := &mockClient{
		GetFailOverLogsFunc: func(vbID uint16) ([]gocbcore.FailoverEntry, error) {
			return []gocbcore.FailoverEntry{{VbUUID: gocbcore.VbUUID(vbID + 100)}}, nil
		},
	}

	rm := NewRollbackMitigation(mc, &config.Dcp{}, []uint16{0, 1}, nil).(*rollbackMitigation)
	persisted := wrapper.CreateConcurrentSwissMap[uint16, []*vbUUIDAndSeqNo](2)
	persisted.Store(0, []*vbUUIDAndSeqNo{{}})
	persisted.Store(1, []*vbUUIDAndSeqNo{{}})
	rm.persistedSeqNos.Store(persisted)
	rm.vbUUIDMap.Store(wrapper.CreateConcurrentSwissMap[uint16, gocbcore.VbUUID](2))

	if err := rm.loadVbUUIDMap(make(chan struct{})); err != nil {
		t.Fatalf("loadVbUUIDMap failed: %v", err)
	}

	if u, ok := rm.vbUUIDMap.Load().Load(1); !ok || u != 101 {
		t.Fatalf("vbUUID[1] = %d (%v), want 101", u, ok)
	}

	// Empty failover logs returns error without panicking.
	mc.GetFailOverLogsFunc = func(uint16) ([]gocbcore.FailoverEntry, error) {
		return nil, nil
	}
	if err := rm.loadVbUUID(0); err == nil {
		t.Fatal("expected error for empty failover logs")
	}

	// Failure returns error cleanly (does not panic inside background goroutine).
	mc.GetFailOverLogsFunc = func(uint16) ([]gocbcore.FailoverEntry, error) {
		return nil, errors.New("failover log error")
	}
	if err := rm.loadVbUUIDMap(make(chan struct{})); err == nil {
		t.Fatal("expected error from loadVbUUIDMap")
	}

	// Closed stopCh aborts loadVbUUIDMap immediately.
	closedStop := make(chan struct{})
	close(closedStop)
	_ = rm.loadVbUUIDMap(closedStop)
}

func newTestObserveRM(onDispatch models.PersistSeqNoDispatcher) *rollbackMitigation {
	cfg := &config.Dcp{RollbackMitigation: config.RollbackMitigation{Interval: 10 * time.Millisecond}}
	rm := NewRollbackMitigation(&mockClient{}, cfg, []uint16{0}, onDispatch).(*rollbackMitigation)
	rm.activeGroupID.Store(1)
	persisted := wrapper.CreateConcurrentSwissMap[uint16, []*vbUUIDAndSeqNo](2)
	persisted.Store(0, []*vbUUIDAndSeqNo{{vbUUID: 10, seqNo: 0}, {vbUUID: 10, seqNo: 0}})
	rm.persistedSeqNos.Store(persisted)
	rm.vbUUIDMap.Store(wrapper.CreateConcurrentSwissMap[uint16, gocbcore.VbUUID](2))
	return rm
}

func TestRollbackMitigation_ObserveAndConcurrency(t *testing.T) {
	var mu sync.Mutex
	var dispatched []*models.PersistSeqNo
	rm := newTestObserveRM(func(p *models.PersistSeqNo) {
		mu.Lock()
		dispatched = append(dispatched, p)
		mu.Unlock()
	})

	rm.observeVbFn = func(vbID uint16, replica int, _ gocbcore.VbUUID, cb func(*gocbcore.ObserveVbResult, error)) {
		go cb(&gocbcore.ObserveVbResult{VbUUID: 20, PersistSeqNo: gocbcore.SeqNo(50 + replica*10)}, nil)
	}

	var wg sync.WaitGroup
	wg.Add(2)
	rm.observe(0, 0, 1, 10, &wg)
	rm.observe(0, 1, 1, 10, &wg)
	wg.Wait()

	if got := rm.getMinSeqNo(0); got != 50 {
		t.Fatalf("minSeqNo = %d, want 50", got)
	}
	if u, _ := rm.vbUUIDMap.Load().Load(0); u != 20 {
		t.Fatalf("updated vbUUID = %d, want 20", u)
	}

	mu.Lock()
	count := len(dispatched)
	mu.Unlock()
	if count == 0 {
		t.Fatal("expected dispatched persistSeqNo events")
	}
}

func TestRollbackMitigation_ObserveErrorsAndEdgeCases(t *testing.T) {
	rm := newTestObserveRM(func(*models.PersistSeqNo) {})
	var wg sync.WaitGroup

	for _, retryableErr := range []error{gocbcore.ErrUnambiguousTimeout, gocbcore.ErrTemporaryFailure, gocbcore.ErrBusy} {
		rm.observeVbFn = func(_ uint16, _ int, _ gocbcore.VbUUID, cb func(*gocbcore.ObserveVbResult, error)) {
			cb(nil, retryableErr)
		}
		wg.Add(1)
		rm.observe(0, 0, 1, 20, &wg)
		wg.Wait()
	}

	// Stale groupID and missing vbID are handled gracefully.
	rm.observeVbFn = func(_ uint16, _ int, _ gocbcore.VbUUID, cb func(*gocbcore.ObserveVbResult, error)) {
		cb(nil, errors.New("should be ignored"))
	}
	wg.Add(1)
	rm.observe(0, 0, 999, 20, &wg)
	wg.Wait()

	rm.observeVbFn = func(_ uint16, _ int, _ gocbcore.VbUUID, cb func(*gocbcore.ObserveVbResult, error)) {
		cb(&gocbcore.ObserveVbResult{VbUUID: 20, PersistSeqNo: 50}, nil)
	}
	wg.Add(1)
	rm.observe(9, 0, 1, 20, &wg)
	wg.Wait()

	// Non-retryable error is logged cleanly without crashing callback goroutine.
	rm.observeVbFn = func(_ uint16, _ int, _ gocbcore.VbUUID, cb func(*gocbcore.ObserveVbResult, error)) {
		cb(nil, errors.New("topology change error"))
	}
	wg.Add(1)
	rm.observe(0, 0, 1, 20, &wg)
	wg.Wait()

	// Lagging replica (replica == 1) must NOT overwrite vbUUIDMap set by active replica 0.
	rm.vbUUIDMap.Load().Store(0, 20)
	rm.observeVbFn = func(_ uint16, _ int, _ gocbcore.VbUUID, cb func(*gocbcore.ObserveVbResult, error)) {
		cb(&gocbcore.ObserveVbResult{VbUUID: 10, PersistSeqNo: 40}, nil)
	}
	wg.Add(1)
	rm.observe(0, 1, 1, 20, &wg)
	wg.Wait()
	if u, _ := rm.vbUUIDMap.Load().Load(0); u != 20 {
		t.Fatalf("lagging replica overwrote vbUUIDMap: got %d, want 20", u)
	}

	// Nil snapshot in getRevEpochAndID returns (0, 0) without panicking.
	if ep, rev := rm.getRevEpochAndID(nil); ep != 0 || rev != 0 {
		t.Fatalf("getRevEpochAndID(nil) = (%d, %d), want (0, 0)", ep, rev)
	}
}

func TestRollbackMitigation_StartObserveAndStop(t *testing.T) {
	mc := &mockClient{
		GetNumVBucketsFunc: func() int { return 1 },
		GetFailOverLogsFunc: func(uint16) ([]gocbcore.FailoverEntry, error) {
			return []gocbcore.FailoverEntry{{VbUUID: 42}}, nil
		},
	}

	got := make(chan *models.PersistSeqNo, 4)
	cfg := &config.Dcp{
		RollbackMitigation: config.RollbackMitigation{Interval: 10 * time.Millisecond},
	}

	rm := NewRollbackMitigation(mc, cfg, []uint16{0}, func(p *models.PersistSeqNo) {
		select {
		case got <- p:
		default:
		}
	}).(*rollbackMitigation)

	rm.activeGroupID.Store(1)
	persisted := wrapper.CreateConcurrentSwissMap[uint16, []*vbUUIDAndSeqNo](1)
	persisted.Store(0, []*vbUUIDAndSeqNo{{}, {absent: true}})
	rm.persistedSeqNos.Store(persisted)
	rm.observeCount.Store(2)

	rm.observeVbFn = func(_ uint16, _ int, vbUUID gocbcore.VbUUID, cb func(*gocbcore.ObserveVbResult, error)) {
		cb(&gocbcore.ObserveVbResult{VbUUID: vbUUID, PersistSeqNo: 77}, nil)
	}

	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	rm.observeStopCh = stopCh
	rm.observeDoneCh = doneCh

	go rm.startObserve(1, stopCh, doneCh)

	select {
	case p := <-got:
		if p.VbID != 0 || p.SeqNo != 77 {
			t.Fatalf("unexpected PersistSeqNo: %+v", p)
		}
	case <-time.After(time.Second):
		rm.Stop()
		t.Fatal("timed out waiting for startObserve dispatch")
	}

	rm.Stop()
}

func TestIsRevisionNewer(t *testing.T) {
	cases := []struct {
		name                       string
		oldEpoch, oldRev, newE, nR int64
		want                       bool
	}{
		{"lower epoch", 2, 10, 1, 99, false},
		{"higher epoch", 1, 99, 2, 1, true},
		{"same epoch equal rev", 2, 10, 2, 10, false},
		{"same epoch lower rev", 2, 10, 2, 9, false},
		{"same epoch higher rev", 2, 10, 2, 11, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isRevisionNewer(tc.oldEpoch, tc.oldRev, tc.newE, tc.nR); got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}
