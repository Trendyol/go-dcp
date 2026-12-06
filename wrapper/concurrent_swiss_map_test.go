package wrapper

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestSyncMapWrapper(t *testing.T) {
	p := CreateConcurrentSwissMap[string, string](0)
	p.Store("key", "value")

	if value, ok := p.Load("key"); ok {
		if value != "value" {
			t.Errorf("value must be 'value'")
		}
	} else {
		t.Errorf("key not exist")
	}
}

func TestConcurrentSwissMap_Operations(t *testing.T) {
	m := CreateConcurrentSwissMap[string, int](4)
	m.Store("a", 1)
	m.Store("b", 2)
	m.Store("c", 3)

	if got := m.Count(); got != 3 {
		t.Fatalf("Count() = %d, want 3", got)
	}

	m.Delete("b")
	if _, ok := m.Load("b"); ok {
		t.Fatal("expected key 'b' to be deleted")
	}
	if got := m.Count(); got != 2 {
		t.Fatalf("Count() after delete = %d, want 2", got)
	}

	m.StoreIf("a", func(prev int, found bool) (int, bool) {
		if !found || prev != 1 {
			t.Errorf("unexpected prev=%d found=%v", prev, found)
		}
		return 99, false
	})
	if val, _ := m.Load("a"); val != 1 {
		t.Fatalf("StoreIf with set=false modified value: %d", val)
	}

	m.StoreIf("a", func(prev int, found bool) (int, bool) {
		return prev + 10, true
	})
	if val, _ := m.Load("a"); val != 11 {
		t.Fatalf("StoreIf with set=true = %d, want 11", val)
	}

	visited := 0
	m.Range(func(_ string, _ int) bool {
		visited++
		return false
	})
	if visited != 1 {
		t.Fatalf("Range early stop visited %d entries, want 1", visited)
	}

	gotMap := m.ToMap()
	if len(gotMap) != 2 || gotMap["a"] != 11 || gotMap["c"] != 3 {
		t.Fatalf("unexpected ToMap() result: %v", gotMap)
	}
}

func TestConcurrentSwissMap_JSON(t *testing.T) {
	src := CreateConcurrentSwissMap[string, int](2)
	src.Store("x", 42)
	src.Store("y", 7)

	data, err := src.MarshalJSON()
	if err != nil {
		t.Fatalf("MarshalJSON failed: %v", err)
	}

	dst := CreateConcurrentSwissMap[string, int](2)
	if err := dst.UnmarshalJSON(data); err != nil {
		t.Fatalf("UnmarshalJSON failed: %v", err)
	}

	if x, ok := dst.Load("x"); !ok || x != 42 {
		t.Fatalf("dst[x] = %d (%v), want 42", x, ok)
	}
	if y, ok := dst.Load("y"); !ok || y != 7 {
		t.Fatalf("dst[y] = %d (%v), want 7", y, ok)
	}

	if err := dst.UnmarshalJSON([]byte("{invalid-json")); err == nil {
		t.Fatal("expected error for invalid JSON")
	}
}

func TestConcurrentSwissMap_ConcurrentAccess(t *testing.T) {
	m := CreateConcurrentSwissMap[string, int](16)
	var wg sync.WaitGroup

	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 50 {
				k := fmt.Sprintf("k-%d-%d", id, i)
				m.Store(k, i)
				m.Load(k)
				m.StoreIf(k, func(prev int, found bool) (int, bool) {
					return prev + 1, found
				})
				_ = m.Count()
				if i%10 == 0 {
					m.Delete(k)
				}
			}
		}(g)
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 20 {
			_ = m.ToMap()
		}
	}()

	wg.Wait()
}

func TestConcurrentSwissMap_EarlyRangeStopNoDeadlockAndZeroValueUnmarshal(t *testing.T) {
	m := CreateConcurrentSwissMap[int, int](4)
	for i := range 50 {
		m.Store(i, i)
	}

	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 50; i < 500; i++ {
			m.Store(i, i)
		}
	}()
	go func() {
		defer wg.Done()
		for range 100 {
			m.Range(func(k, _ int) bool {
				// Nested Store inside Range and early stop must never deadlock.
				m.Store(k+10000, k)
				return false
			})
		}
	}()
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("ConcurrentSwissMap.Range deadlocked under concurrent writes + early stop")
	}

	// Zero-value struct UnmarshalJSON does not panic and replaces existing entries.
	var zero ConcurrentSwissMap[string, int]
	if err := zero.UnmarshalJSON([]byte(`{"a":1,"b":2}`)); err != nil {
		t.Fatalf("zero-value UnmarshalJSON failed: %v", err)
	}
	if err := zero.UnmarshalJSON([]byte(`{"c":3}`)); err != nil {
		t.Fatalf("second UnmarshalJSON failed: %v", err)
	}
	if zero.Count() != 1 {
		t.Fatalf("expected replacement count=1, got %d", zero.Count())
	}
}

func TestConcurrentSwissMap_DeleteIfAndPreallocation(t *testing.T) {
	// Size >= 32 exercises the perShard > 0 pre-allocation path.
	m := CreateConcurrentSwissMap[string, int](128)
	m.Store("k1", 10)
	m.Store("k2", 20)

	if v, ok := m.DeleteIf("missing", func(int) bool { return true }); ok || v != 0 {
		t.Fatalf("DeleteIf(missing) = (%d, %v), want (0, false)", v, ok)
	}
	if v, ok := m.DeleteIf("k1", func(cur int) bool { return cur == 99 }); ok || v != 0 {
		t.Fatalf("DeleteIf(predicate false) = (%d, %v), want (0, false)", v, ok)
	}
	if cur, ok := m.Load("k1"); !ok || cur != 10 {
		t.Fatalf("k1 should remain after false DeleteIf, got (%d, %v)", cur, ok)
	}
	if v, ok := m.DeleteIf("k1", func(cur int) bool { return cur == 10 }); !ok || v != 10 {
		t.Fatalf("DeleteIf(predicate true) = (%d, %v), want (10, true)", v, ok)
	}
	if _, ok := m.Load("k1"); ok {
		t.Fatal("expected k1 to be removed after DeleteIf")
	}

	// Panicking conditionFn in DeleteIf / StoreIf must unlock shard via defer instead of deadlocking.
	func() {
		defer func() { _ = recover() }()
		m.DeleteIf("k2", func(int) bool { panic("boom-del") })
	}()
	func() {
		defer func() { _ = recover() }()
		m.StoreIf("k2", func(int, bool) (int, bool) { panic("boom-store") })
	}()
	if cur, ok := m.Load("k2"); !ok || cur != 20 {
		t.Fatalf("expected shard unlocked and k2=20 preserved after panic, got (%d, %v)", cur, ok)
	}
}

func TestConcurrentSwissMap_HugeSizeClampAndAtomicUnmarshal(t *testing.T) {
	// Huge uint64 size must not wrap to negative int and panic.
	m := CreateConcurrentSwissMap[string, int](^uint64(0))
	m.Store("a", 1)
	if v, ok := m.Load("a"); !ok || v != 1 {
		t.Fatalf("expected a=1, got (%d, %v)", v, ok)
	}

	// Concurrent readers during UnmarshalJSON must never observe a torn empty map.
	m2 := CreateConcurrentSwissMap[string, int](4)
	m2.Store("k", 1)
	stop := make(chan struct{})
	sawEmpty := make(chan struct{}, 1)
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
				if m2.Count() == 0 {
					select {
					case sawEmpty <- struct{}{}:
					default:
					}
				}
			}
		}
	}()
	for range 200 {
		if err := m2.UnmarshalJSON([]byte(`{"k":2,"k2":3}`)); err != nil {
			close(stop)
			t.Fatal(err)
		}
	}
	close(stop)
	select {
	case <-sawEmpty:
		t.Fatal("reader observed torn empty map during UnmarshalJSON")
	default:
	}
}
