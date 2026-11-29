package wrapper

import (
	"fmt"
	"sync"
	"testing"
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
