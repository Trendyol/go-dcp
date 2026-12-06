package couchbase

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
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

type contextFailoverLogMockClient struct {
	*mockClient
	getFailoverLogCtxFn func(ctx context.Context, vbID uint16) ([]gocbcore.FailoverEntry, error)
}

func (c *contextFailoverLogMockClient) GetFailOverLogsWithContext(ctx context.Context, vbID uint16) ([]gocbcore.FailoverEntry, error) {
	return c.getFailoverLogCtxFn(ctx, vbID)
}

func TestRollbackMitigation_ObserveRedistpatchesUnchangedWatermark(t *testing.T) {
	var dispatchCount atomic.Int32
	rm := newTestObserveRM(func(p *models.PersistSeqNo) {
		if p.VbUUID == 20 && p.SeqNo == 50 {
			dispatchCount.Add(1)
		}
	})

	rm.observeVbFn = func(_ uint16, _ int, _ gocbcore.VbUUID, cb func(*gocbcore.ObserveVbResult, error)) {
		cb(&gocbcore.ObserveVbResult{VbUUID: 20, PersistSeqNo: 50}, nil)
	}

	var wg sync.WaitGroup
	// First sweep caches (20, 50) on both replicas.
	wg.Add(2)
	rm.observe(0, 0, 1, 20, &wg)
	rm.observe(0, 1, 1, 20, &wg)
	wg.Wait()
	firstCount := dispatchCount.Load()
	if firstCount == 0 {
		t.Fatal("expected initial dispatch")
	}

	// Second sweep with identical (20, 50) must still re-dispatch so reopened observers heal.
	wg.Add(1)
	rm.observe(0, 0, 1, 20, &wg)
	wg.Wait()
	if dispatchCount.Load() <= firstCount {
		t.Fatalf("expected re-dispatch for unchanged watermark, count stayed at %d", dispatchCount.Load())
	}
}

func TestRollbackMitigation_PartialFailoverLogLoadHealsMissingVBuckets(t *testing.T) {
	var vb0Calls, vb1Calls atomic.Int32
	mc := &contextFailoverLogMockClient{
		mockClient: &mockClient{GetNumVBucketsFunc: func() int { return 2 }},
		getFailoverLogCtxFn: func(_ context.Context, vbID uint16) ([]gocbcore.FailoverEntry, error) {
			if vbID == 0 {
				vb0Calls.Add(1)
				return []gocbcore.FailoverEntry{{VbUUID: 101}}, nil
			}
			if vb1Calls.Add(1) == 1 {
				return nil, gocbcore.ErrTemporaryFailure
			}
			return []gocbcore.FailoverEntry{{VbUUID: 202}}, nil
		},
	}

	rm := NewRollbackMitigation(mc, &config.Dcp{}, []uint16{0, 1}, func(*models.PersistSeqNo) {}).(*rollbackMitigation)
	persisted := wrapper.CreateConcurrentSwissMap[uint16, []*vbUUIDAndSeqNo](2)
	persisted.Store(0, []*vbUUIDAndSeqNo{{}})
	persisted.Store(1, []*vbUUIDAndSeqNo{{}})
	rm.persistedSeqNos.Store(persisted)

	if err := rm.loadVbUUIDsWithContext(context.Background(), false); err == nil {
		t.Fatal("expected partial load error on first attempt")
	}
	if u0, ok := rm.vbUUIDMap.Load().Load(0); !ok || u0 != 101 {
		t.Fatalf("healthy vb 0 should be cached despite vb 1 failure, got (%d, %v)", u0, ok)
	}
	if _, ok := rm.vbUUIDMap.Load().Load(1); ok {
		t.Fatal("failed vb 1 should not be cached yet")
	}

	// Missing-only retry fetches vb 1 without re-fetching vb 0.
	if err := rm.loadVbUUIDsWithContext(context.Background(), true); err != nil {
		t.Fatalf("expected missing retry to succeed, got %v", err)
	}
	if vb0Calls.Load() != 1 || vb1Calls.Load() != 2 {
		t.Fatalf("unexpected call counts: vb0=%d vb1=%d, want 1 and 2", vb0Calls.Load(), vb1Calls.Load())
	}
	if u1, ok := rm.vbUUIDMap.Load().Load(1); !ok || u1 != 202 {
		t.Fatalf("healed vb 1 = (%d, %v), want (202, true)", u1, ok)
	}
}

func TestRollbackMitigation_StopCancelsSlowFailoverLog(t *testing.T) {
	started := make(chan struct{}, 1)
	mc := &contextFailoverLogMockClient{
		mockClient: &mockClient{GetNumVBucketsFunc: func() int { return 1 }},
		getFailoverLogCtxFn: func(ctx context.Context, _ uint16) ([]gocbcore.FailoverEntry, error) {
			select {
			case started <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}

	rm := NewRollbackMitigation(mc, &config.Dcp{}, []uint16{0}, func(*models.PersistSeqNo) {}).(*rollbackMitigation)
	persisted := wrapper.CreateConcurrentSwissMap[uint16, []*vbUUIDAndSeqNo](1)
	persisted.Store(0, []*vbUUIDAndSeqNo{{}})
	rm.persistedSeqNos.Store(persisted)

	stopCh := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- rm.loadVbUUIDMap(stopCh)
	}()

	<-started
	close(stopCh)

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("loadVbUUIDMap did not cancel promptly when stopCh closed")
	}
}

func waitForRMCount(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal(msg)
}

func TestRollbackMitigation_IncrementalReconfigure_UnchangedTopologySkipsReset(t *testing.T) {
	var failoverCalls atomic.Int32
	mc := &contextFailoverLogMockClient{
		mockClient: &mockClient{GetNumVBucketsFunc: func() int { return 2 }},
		getFailoverLogCtxFn: func(_ context.Context, vbID uint16) ([]gocbcore.FailoverEntry, error) {
			failoverCalls.Add(1)
			return []gocbcore.FailoverEntry{{VbUUID: gocbcore.VbUUID(100 + vbID)}}, nil
		},
	}

	cfg := &config.Dcp{RollbackMitigation: config.RollbackMitigation{Interval: 20 * time.Millisecond}}
	rm := NewRollbackMitigation(mc, cfg, []uint16{0, 1}, func(*models.PersistSeqNo) {}).(*rollbackMitigation)
	defer rm.Stop()

	rm.observeVbFn = func(vbID uint16, _ int, vbUUID gocbcore.VbUUID, cb func(*gocbcore.ObserveVbResult, error)) {
		cb(&gocbcore.ObserveVbResult{VbUUID: vbUUID, PersistSeqNo: gocbcore.SeqNo(50 + vbID*10)}, nil)
	}
	rm.extractTopoFn = func(_ *gocbcore.ConfigSnapshot, _ []uint16) (*vbTopology, bool, error) {
		return &vbTopology{
			numReplicas: 1,
			chains: map[uint16][]string{
				0: {"nodeA:11210", "nodeB:11210"},
				1: {"nodeB:11210", "nodeC:11210"},
			},
		}, true, nil
	}

	if !rm.reconfigureWithSnapshot(&gocbcore.ConfigSnapshot{}) {
		t.Fatal("initial reconfigure failed")
	}
	waitForRMCount(t, time.Second, func() bool {
		return rm.getMinSeqNo(0) == 50 && rm.getMinSeqNo(1) == 60
	}, "initial watermarks did not converge")

	initialGroup := rm.activeGroupID.Load()
	initialFailoverCalls := failoverCalls.Load()

	// Unrelated cluster revision with identical KV server chains must be a no-op.
	if !rm.reconfigureWithSnapshot(&gocbcore.ConfigSnapshot{}) {
		t.Fatal("unchanged reconfigure returned false")
	}
	if rm.activeGroupID.Load() != initialGroup {
		t.Fatalf("activeGroupID bumped on unchanged topology: got %d, want %d", rm.activeGroupID.Load(), initialGroup)
	}
	if failoverCalls.Load() != initialFailoverCalls {
		t.Fatalf("GetFailOverLogs called on unchanged topology: got %d, want %d", failoverCalls.Load(), initialFailoverCalls)
	}
	if rm.getMinSeqNo(0) != 50 || rm.getMinSeqNo(1) != 60 {
		t.Fatalf("watermarks reset on unchanged topology: vb0=%d vb1=%d", rm.getMinSeqNo(0), rm.getMinSeqNo(1))
	}
}

func TestRollbackMitigation_IncrementalReconfigure_ReplicaAndNodeChanges(t *testing.T) {
	var vb0Failovers, vb1Failovers atomic.Int32
	var vb1UUID atomic.Uint64
	vb1UUID.Store(200)

	mc := &contextFailoverLogMockClient{
		mockClient: &mockClient{GetNumVBucketsFunc: func() int { return 2 }},
		getFailoverLogCtxFn: func(_ context.Context, vbID uint16) ([]gocbcore.FailoverEntry, error) {
			if vbID == 0 {
				vb0Failovers.Add(1)
				return []gocbcore.FailoverEntry{{VbUUID: 100}}, nil
			}
			vb1Failovers.Add(1)
			return []gocbcore.FailoverEntry{{VbUUID: gocbcore.VbUUID(vb1UUID.Load())}}, nil
		},
	}

	cfg := &config.Dcp{RollbackMitigation: config.RollbackMitigation{Interval: time.Hour}}
	rm := NewRollbackMitigation(mc, cfg, []uint16{0, 1}, func(*models.PersistSeqNo) {}).(*rollbackMitigation)
	defer rm.Stop()

	// Pause ObserveVb callbacks selectively to verify exact preserved vs reset slots.
	var blockObserve atomic.Bool
	rm.observeVbFn = func(vbID uint16, replica int, vbUUID gocbcore.VbUUID, cb func(*gocbcore.ObserveVbResult, error)) {
		if blockObserve.Load() {
			cb(nil, gocbcore.ErrUnambiguousTimeout)
			return
		}
		seq := gocbcore.SeqNo(500)
		if vbID == 1 {
			seq = 600
		}
		if replica > 0 {
			seq -= 10
		}
		cb(&gocbcore.ObserveVbResult{VbUUID: vbUUID, PersistSeqNo: seq}, nil)
	}

	var curTopo *vbTopology
	curExact := true
	rm.extractTopoFn = func(_ *gocbcore.ConfigSnapshot, _ []uint16) (*vbTopology, bool, error) {
		return curTopo, curExact, nil
	}

	// Step 1: Initial 3-node topology with 1 replica.
	curTopo = &vbTopology{
		numReplicas: 1,
		chains: map[uint16][]string{
			0: {"nodeA:11210", "nodeB:11210"},
			1: {"nodeB:11210", "nodeC:11210"},
		},
	}
	if !rm.reconfigureWithSnapshot(&gocbcore.ConfigSnapshot{}) {
		t.Fatal("step 1 reconfigure failed")
	}
	waitForRMCount(t, time.Second, func() bool {
		return rm.getMinSeqNo(0) == 490 && rm.getMinSeqNo(1) == 590
	}, "step 1 watermarks did not converge")

	// Block further observe completions so we directly inspect post-applyTopology state.
	blockObserve.Store(true)

	// Step 2: Decrease replicas 1 -> 0; active watermarks must stay intact with 0 failover refreshes.
	curTopo = &vbTopology{
		numReplicas: 0,
		chains: map[uint16][]string{
			0: {"nodeA:11210"},
			1: {"nodeB:11210"},
		},
	}
	if !rm.reconfigureWithSnapshot(&gocbcore.ConfigSnapshot{}) {
		t.Fatal("step 2 reconfigure failed")
	}
	if rm.getMinSeqNo(0) != 500 || rm.getMinSeqNo(1) != 600 {
		t.Fatalf("replica 1->0 lost active watermarks: vb0=%d vb1=%d, want 500 and 600", rm.getMinSeqNo(0), rm.getMinSeqNo(1))
	}
	if rm.observeCount.Load() != 2 {
		t.Fatalf("observeCount = %d, want 2", rm.observeCount.Load())
	}
	if vb0Failovers.Load() != 1 || vb1Failovers.Load() != 1 {
		t.Fatalf("unexpected failover log refreshes on replica 1->0: vb0=%d vb1=%d", vb0Failovers.Load(), vb1Failovers.Load())
	}

	// Step 3: Increase replicas 0 -> 1 where vb0 gets new replica nodeC and vb1 replica is absent ("").
	// vb0 must pause (0) until nodeC is observed; vb1 must keep active 600 with slot 1 absent.
	curTopo = &vbTopology{
		numReplicas: 1,
		chains: map[uint16][]string{
			0: {"nodeA:11210", "nodeC:11210"},
			1: {"nodeB:11210", ""},
		},
	}
	if !rm.reconfigureWithSnapshot(&gocbcore.ConfigSnapshot{}) {
		t.Fatal("step 3 reconfigure failed")
	}
	if rm.getMinSeqNo(0) != 0 {
		t.Fatalf("vb0 with unobserved new replica should hold at 0, got %d", rm.getMinSeqNo(0))
	}
	if rm.getMinSeqNo(1) != 600 {
		t.Fatalf("vb1 with absent replica should preserve active watermark 600, got %d", rm.getMinSeqNo(1))
	}
	if vb0Failovers.Load() != 1 || vb1Failovers.Load() != 1 {
		t.Fatalf("unexpected failover log refreshes on replica 0->1: vb0=%d vb1=%d", vb0Failovers.Load(), vb1Failovers.Load())
	}

	// Allow observes to converge on step 3 so vb0 reaches 490.
	blockObserve.Store(false)
	if !rm.reconfigureWithSnapshot(&gocbcore.ConfigSnapshot{}) {
		t.Fatal("no-op check failed")
	}
	rm.runObserveSweep(context.Background(), int(rm.activeGroupID.Load()), nil)
	if rm.getMinSeqNo(0) != 490 {
		t.Fatalf("vb0 after observing new replica = %d, want 490", rm.getMinSeqNo(0))
	}

	// Step 4: NodeB fails over -> vb1 active moves nodeB -> nodeC (new VbUUID 201), while vb0 stays [nodeA, nodeC].
	// Only vb1 should refresh its failover log and reset active slot; vb0 stays at 490 with 0 failover log calls.
	blockObserve.Store(true)
	vb1UUID.Store(201)
	curTopo = &vbTopology{
		numReplicas: 1,
		chains: map[uint16][]string{
			0: {"nodeA:11210", "nodeC:11210"},
			1: {"nodeC:11210", ""},
		},
	}
	if !rm.reconfigureWithSnapshot(&gocbcore.ConfigSnapshot{}) {
		t.Fatal("step 4 reconfigure failed")
	}
	waitForRMCount(t, time.Second, func() bool {
		u, ok := rm.vbUUIDMap.Load().Load(1)
		return ok && u == 201
	}, "vb1 failover log did not refresh after active node change")

	if vb0Failovers.Load() != 1 {
		t.Fatalf("unchanged vb0 should not refresh failover log: got %d calls, want 1", vb0Failovers.Load())
	}
	if vb1Failovers.Load() != 2 {
		t.Fatalf("migrated vb1 failover log calls = %d, want 2", vb1Failovers.Load())
	}
	if rm.getMinSeqNo(0) != 490 {
		t.Fatalf("unchanged vb0 watermark = %d, want 490", rm.getMinSeqNo(0))
	}
	if rm.getMinSeqNo(1) != 0 {
		t.Fatalf("migrated vb1 should reset active watermark to 0 until observed, got %d", rm.getMinSeqNo(1))
	}

	// Step 5: Non-exact topology fallback safely resets all vBuckets and refreshes all failover logs.
	curExact = false
	if !rm.reconfigureWithSnapshot(&gocbcore.ConfigSnapshot{}) {
		t.Fatal("step 5 non-exact reconfigure failed")
	}
	waitForRMCount(t, time.Second, func() bool {
		return vb0Failovers.Load() == 2 && vb1Failovers.Load() == 3
	}, "non-exact fallback did not refresh all vBuckets")
	if rm.getMinSeqNo(0) != 0 || rm.getMinSeqNo(1) != 0 {
		t.Fatalf("non-exact fallback should reset all watermarks to 0, got vb0=%d vb1=%d", rm.getMinSeqNo(0), rm.getMinSeqNo(1))
	}
}

func TestRollbackMitigation_TopologyObserveErrTriggersImmediateConfigWatch(t *testing.T) {
	rm := newTestObserveRM(func(*models.PersistSeqNo) {})

	for _, topoErr := range []error{gocbcore.ErrInvalidReplica, gocbcore.ErrInvalidServer} {
		// Drain any prior signal.
		select {
		case <-rm.configWatchNotifyCh:
		default:
		}

		rm.observeVbFn = func(_ uint16, _ int, _ gocbcore.VbUUID, cb func(*gocbcore.ObserveVbResult, error)) {
			cb(nil, topoErr)
		}

		var wg sync.WaitGroup
		wg.Add(1)
		rm.observe(0, 1, 1, 10, &wg)
		wg.Wait()

		select {
		case <-rm.configWatchNotifyCh:
		default:
			t.Fatalf("expected %v to immediately notify configWatchNotifyCh", topoErr)
		}
	}
}

func TestRollbackMitigation_DeadNodeDoesNotStarveHealthyNodes(t *testing.T) {
	// 150 vBuckets across 3 nodes: first 100 on dead node N3 (which hangs until ctx cancel),
	// last 50 on healthy nodes N1 and N2. Previously, N3 filled the shared semaphore and
	// deterministically starved N1/N2 on every sweep.
	const totalVBs = 150
	vbIDs := make([]uint16, totalVBs)
	chains := make(map[uint16][]string, totalVBs)
	for i := range totalVBs {
		vb := uint16(i)
		vbIDs[i] = vb
		switch {
		case i < 100:
			chains[vb] = []string{"n3:11210"}
		case i < 125:
			chains[vb] = []string{"n1:11210"}
		default:
			chains[vb] = []string{"n2:11210"}
		}
	}

	var healthyObserved atomic.Int32
	rm := newTestObserveRM(func(p *models.PersistSeqNo) {
		if p.VbID >= 100 {
			healthyObserved.Add(1)
		}
	})
	rm.vbIds = vbIDs
	rm.observeSem = make(chan struct{}, 16)
	rm.extractTopoFn = func(_ *gocbcore.ConfigSnapshot, _ []uint16) (*vbTopology, bool, error) {
		return &vbTopology{numReplicas: 0, chains: chains}, true, nil
	}

	persisted := wrapper.CreateConcurrentSwissMap[uint16, []*vbUUIDAndSeqNo](totalVBs)
	vbUUIDs := wrapper.CreateConcurrentSwissMap[uint16, gocbcore.VbUUID](totalVBs)
	for _, vb := range vbIDs {
		persisted.Store(vb, []*vbUUIDAndSeqNo{{}})
		vbUUIDs.Store(vb, gocbcore.VbUUID(1000+vb))
	}
	rm.persistedSeqNos.Store(persisted)
	rm.vbUUIDMap.Store(vbUUIDs)
	rm.topologyChainsAtomic.Store(&chains)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	rm.observeVbFn = func(vbID uint16, _ int, vbUUID gocbcore.VbUUID, cb func(*gocbcore.ObserveVbResult, error)) {
		if vbID < 100 {
			// Simulate blackholed node N3 hanging until sweep context cancels.
			go func() {
				<-ctx.Done()
				cb(nil, ctx.Err())
			}()
			return
		}
		// Healthy nodes N1 and N2 respond immediately.
		cb(&gocbcore.ObserveVbResult{VbUUID: vbUUID, PersistSeqNo: 42}, nil)
	}

	rm.runObserveSweep(ctx, 1, make(chan struct{}))

	if got := healthyObserved.Load(); got != 50 {
		t.Fatalf("expected all 50 healthy-node vBuckets observed despite dead N3, got %d", got)
	}
}

func TestRollbackMitigation_FailoverAndObserveTimeoutTriggerConfigWatch(t *testing.T) {
	rm := newTestObserveRM(func(*models.PersistSeqNo) {})
	rm.activeGroupID.Store(1)
	persisted := wrapper.CreateConcurrentSwissMap[uint16, []*vbUUIDAndSeqNo](4)
	persisted.Store(0, []*vbUUIDAndSeqNo{{vbUUID: 100, seqNo: 10}, {vbUUID: 100, seqNo: 10}})
	rm.persistedSeqNos.Store(persisted)
	vbUUIDs := wrapper.CreateConcurrentSwissMap[uint16, gocbcore.VbUUID](4)
	vbUUIDs.Store(0, 100)
	rm.vbUUIDMap.Store(vbUUIDs)

	drainNotify := func() bool {
		select {
		case <-rm.configWatchNotifyCh:
			return true
		default:
			return false
		}
	}

	// 1. ErrUnambiguousTimeout (e.g. absent replica routed to deadPipe) triggers configWatch.
	rm.observeVbFn = func(_ uint16, _ int, _ gocbcore.VbUUID, cb func(*gocbcore.ObserveVbResult, error)) {
		cb(nil, gocbcore.ErrUnambiguousTimeout)
	}
	var wg sync.WaitGroup
	wg.Add(1)
	rm.observe(0, 1, 1, 100, &wg)
	wg.Wait()
	if !drainNotify() {
		t.Fatal("expected ErrUnambiguousTimeout to notify configWatchNotifyCh")
	}

	// 2. Active replica VbUUID change / DidFailover immediately triggers configWatch.
	rm.handleObserveResult(0, 0, 100, &gocbcore.ObserveVbResult{
		VbID: 0, VbUUID: 200, PersistSeqNo: 15, DidFailover: true,
	})
	if !drainNotify() {
		t.Fatal("expected active failover VbUUID change to notify configWatchNotifyCh")
	}

	// 3. Sweep context DeadlineExceeded triggers configWatch even when ObserveVb cancels with ErrRequestCanceled.
	expiredCtx, expiredCancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer expiredCancel()
	rm.observeVbFn = func(_ uint16, _ int, _ gocbcore.VbUUID, cb func(*gocbcore.ObserveVbResult, error)) {
		cb(nil, gocbcore.ErrRequestCanceled)
	}
	rm.runObserveSweep(expiredCtx, 1, make(chan struct{}))
	if !drainNotify() {
		t.Fatal("expected expired sweepCtx in runObserveSweep to trigger configWatchNotifyCh")
	}
}

type rmTestPendingOp struct {
	canceled atomic.Bool
}

func (f *rmTestPendingOp) Cancel() { f.canceled.Store(true) }

type configSnapClient struct {
	mockClient
	agentSnap *gocbcore.ConfigSnapshot
	agentErr  error
	dcpSnap   *gocbcore.ConfigSnapshot
	dcpErr    error
}

func (c *configSnapClient) GetNumVBuckets() int { return 2 }

func (c *configSnapClient) GetAgentConfigSnapshot() (*gocbcore.ConfigSnapshot, error) {
	return c.agentSnap, c.agentErr
}

func (c *configSnapClient) GetDcpAgentConfigSnapshot() (*gocbcore.ConfigSnapshot, error) {
	return c.dcpSnap, c.dcpErr
}

func TestRollbackMitigation_EdgeAndConfigWatchBranches(t *testing.T) {
	// 1. observeOp.cancelOp and onAgentResult (including stop() returning false path).
	var gotValVb uint16
	var gotValSeq gocbcore.SeqNo
	rm := newTestObserveRM(nil)
	rm.SetPersistSeqNoValueDispatcher(func(vbID uint16, _ gocbcore.VbUUID, seqNo gocbcore.SeqNo) {
		gotValVb = vbID
		gotValSeq = seqNo
	})
	rm.activeGroupID.Store(1)
	persisted := wrapper.CreateConcurrentSwissMap[uint16, []*vbUUIDAndSeqNo](4)
	persisted.Store(0, []*vbUUIDAndSeqNo{{vbUUID: 100, seqNo: 5}, {absent: true}})
	rm.persistedSeqNos.Store(persisted)

	op := &rmTestPendingOp{}
	st := acquireObserveOp()
	st.r = rm
	st.vbID = 0
	st.replica = 0
	st.groupID = 1
	st.vbUUID = 100
	st.op = op
	st.poolable = true
	st.stopCxl = func() bool { return false }
	st.cancelOp()
	if !op.canceled.Load() {
		t.Fatal("expected cancelOp to cancel underlying PendingOp")
	}
	st.onAgentResult(&gocbcore.ObserveVbResult{VbID: 0, VbUUID: 100, PersistSeqNo: 25}, nil)
	if gotValVb != 0 || gotValSeq != 25 {
		t.Fatalf("expected value dispatcher (0, 25), got (%d, %d)", gotValVb, gotValSeq)
	}

	// onObserveResult edge branches: ErrRequestCanceled, nil result, closed/groupID mismatch, and nil agent in startObserveOp.
	rm.observeVbFn = nil
	var wg sync.WaitGroup
	wg.Add(1)
	rm.observe(0, 0, 1, 100, &wg) // nil agent -> onObserveResult(nil, errNilAgent)
	wg.Wait()

	rm.observeVbFn = func(_ uint16, _ int, _ gocbcore.VbUUID, cb func(*gocbcore.ObserveVbResult, error)) {
		cb(nil, gocbcore.ErrRequestCanceled)
	}
	wg.Add(1)
	rm.observe(0, 0, 1, 100, &wg)
	wg.Wait()

	rm.observeVbFn = func(_ uint16, _ int, _ gocbcore.VbUUID, cb func(*gocbcore.ObserveVbResult, error)) {
		cb(nil, nil)
	}
	wg.Add(1)
	rm.observe(0, 0, 1, 100, &wg)
	wg.Wait()

	// handleObserveResult edge branches: out-of-range replica, absent replica, DidFailover on non-0 replica, nil persisted.
	rm.handleObserveResult(0, 5, 100, &gocbcore.ObserveVbResult{VbUUID: 100, PersistSeqNo: 30})
	rm.handleObserveResult(0, 1, 100, &gocbcore.ObserveVbResult{VbUUID: 100, PersistSeqNo: 30, DidFailover: true})
	rm.persistedSeqNos.Store(nil)
	rm.handleObserveResult(0, 0, 100, &gocbcore.ObserveVbResult{VbUUID: 100, PersistSeqNo: 30})

	// 2. extractSnapshotServerAddresses, extractTopologyFromSnapshot, getRevEpochAndID, isConfigSnapshotNewerThan, configWatch.
	if addrs, ok := extractSnapshotServerAddresses(nil); ok || addrs != nil {
		t.Fatal("expected nil snapshot extractSnapshotServerAddresses to fail")
	}
	if _, _, err := extractTopologyFromSnapshot(nil, []uint16{0}); err == nil {
		t.Fatal("expected error from extractTopologyFromSnapshot(nil)")
	}
	emptySnap := &gocbcore.ConfigSnapshot{}
	if addrs, ok := extractSnapshotServerAddresses(emptySnap); ok || addrs != nil {
		t.Fatal("expected empty snapshot extractSnapshotServerAddresses to fail")
	}
	if _, _, err := rm.extractTopology(nil); err == nil {
		t.Fatal("expected extractTopology error for nil ConfigSnapshot")
	}
	if rm.isConfigSnapshotNewerThan(nil) {
		t.Fatal("expected equal rev (0,0) snapshot not newer")
	}
	rm.configWatchNotifyCh = nil
	rm.triggerConfigWatch() // nil channel is no-op

	// configWatch falls back to GetDcpAgentConfigSnapshot and calls reconfigureWithSnapshot.
	snapCli := &configSnapClient{
		agentErr: errors.New("agent unavailable"),
		dcpSnap:  emptySnap,
	}
	rm2 := NewRollbackMitigation(snapCli, &config.Dcp{
		ConnectionTimeout:  50 * time.Millisecond,
		RollbackMitigation: config.RollbackMitigation{Interval: 10 * time.Millisecond},
	}, []uint16{0}, func(*models.PersistSeqNo) {}).(*rollbackMitigation)
	rm2.extractTopoFn = func(_ *gocbcore.ConfigSnapshot, vbIDs []uint16) (*vbTopology, bool, error) {
		return &vbTopology{numReplicas: 0, chains: map[uint16][]string{0: {"n1"}}}, true, nil
	}
	rm2.observeVbFn = func(_ uint16, _ int, _ gocbcore.VbUUID, cb func(*gocbcore.ObserveVbResult, error)) {
		cb(&gocbcore.ObserveVbResult{VbID: 0, VbUUID: 1, PersistSeqNo: 1}, nil)
	}
	rm2.configWatch()
	if rm2.configSnapshot != emptySnap {
		t.Fatal("expected configWatch to store snapshot from DCP fallback")
	}
	rm2.Stop()

	// 3. waitFirstConfig returns errNilAgent and Start panics when agent is nil.
	rmNil := NewRollbackMitigation(&mockClient{}, &config.Dcp{
		RollbackMitigation: config.RollbackMitigation{Interval: 10 * time.Millisecond},
	}, []uint16{0}, func(*models.PersistSeqNo) {}).(*rollbackMitigation)
	if err := rmNil.waitFirstConfig(); !errors.Is(err, errNilAgent) {
		t.Fatalf("waitFirstConfig = %v, want errNilAgent", err)
	}
	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected Start to panic when waitFirstConfig fails")
			}
		}()
		rmNil.Start()
	}()

	// 4. Stop before Start exits cleanly without panicking; replica=0 failover dispatches (newUUID, 0) while replica=1 lags.
	rmStopped := NewRollbackMitigation(&mockClient{}, &config.Dcp{
		RollbackMitigation: config.RollbackMitigation{Interval: 10 * time.Millisecond},
	}, []uint16{0}, func(*models.PersistSeqNo) {}).(*rollbackMitigation)
	rmStopped.Stop()
	rmStopped.Start()

	var dispatchedUUID gocbcore.VbUUID
	var dispatchedSeq gocbcore.SeqNo
	rmFail := NewRollbackMitigation(&mockClient{}, &config.Dcp{
		RollbackMitigation: config.RollbackMitigation{Interval: 10 * time.Millisecond},
	}, []uint16{0}, func(p *models.PersistSeqNo) {
		dispatchedUUID = p.VbUUID
		dispatchedSeq = p.SeqNo
	}).(*rollbackMitigation)
	pm := wrapper.CreateConcurrentSwissMap[uint16, []*vbUUIDAndSeqNo](1)
	pm.Store(0, []*vbUUIDAndSeqNo{
		{vbUUID: 100, seqNo: 50},
		{vbUUID: 100, seqNo: 50},
	})
	rmFail.persistedSeqNos.Store(pm)
	vm := wrapper.CreateConcurrentSwissMap[uint16, gocbcore.VbUUID](1)
	vm.Store(0, 100)
	rmFail.vbUUIDMap.Store(vm)
	rmFail.handleObserveResult(0, 0, 100, &gocbcore.ObserveVbResult{
		VbUUID:       200,
		PersistSeqNo: 90,
		DidFailover:  true,
	})
	if dispatchedUUID != 200 || dispatchedSeq != 0 {
		t.Fatalf("expected immediate branch invalidation (uuid=200, seq=0), got (uuid=%d, seq=%d)", dispatchedUUID, dispatchedSeq)
	}

	// 5. launchObserveSweepAsync does not block healthy server behind a blackholed server.
	var healthyHits atomic.Int32
	blockB := make(chan struct{})
	rmAsync := NewRollbackMitigation(&mockClient{}, &config.Dcp{
		RollbackMitigation: config.RollbackMitigation{Interval: 10 * time.Millisecond},
	}, []uint16{0, 1}, func(*models.PersistSeqNo) {}).(*rollbackMitigation)
	pmA := wrapper.CreateConcurrentSwissMap[uint16, []*vbUUIDAndSeqNo](2)
	pmA.Store(0, []*vbUUIDAndSeqNo{{vbUUID: 1, seqNo: 1}})
	pmA.Store(1, []*vbUUIDAndSeqNo{{vbUUID: 2, seqNo: 1}})
	rmAsync.persistedSeqNos.Store(pmA)
	vmA := wrapper.CreateConcurrentSwissMap[uint16, gocbcore.VbUUID](2)
	vmA.Store(0, 1)
	vmA.Store(1, 2)
	rmAsync.vbUUIDMap.Store(vmA)
	chains := map[uint16][]string{0: {"nodeA"}, 1: {"nodeB"}}
	rmAsync.topologyChainsAtomic.Store(&chains)
	rmAsync.observeVbFn = func(vbID uint16, _ int, vbUUID gocbcore.VbUUID, cb func(*gocbcore.ObserveVbResult, error)) {
		if vbID == 0 {
			healthyHits.Add(1)
			cb(&gocbcore.ObserveVbResult{VbUUID: vbUUID, PersistSeqNo: 2}, nil)
			return
		}
		go func() {
			<-blockB
			cb(nil, context.Canceled)
		}()
	}
	stopCh := make(chan struct{})
	ctx, cancel := newStopContext(stopCh)
	var asyncWG sync.WaitGroup
	rmAsync.launchObserveSweepAsync(ctx, 0, stopCh, &asyncWG)
	time.Sleep(25 * time.Millisecond)
	rmAsync.launchObserveSweepAsync(ctx, 0, stopCh, &asyncWG)
	time.Sleep(25 * time.Millisecond)
	cancel()
	close(stopCh)
	if healthyHits.Load() < 2 {
		close(blockB)
		asyncWG.Wait()
		t.Fatalf("expected healthy nodeA swept at least twice while nodeB hung, got %d", healthyHits.Load())
	}
	close(blockB)
	asyncWG.Wait()
}
