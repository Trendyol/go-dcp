package wrapper

import (
	"hash/maphash"
	"sync"

	"github.com/bytedance/sonic"
)

const defaultShardCount = 32

type mapShard[K comparable, V any] struct {
	items map[K]V
	mu    sync.RWMutex
}

type ConcurrentSwissMap[K comparable, V any] struct {
	shards   []mapShard[K, V]
	seed     maphash.Seed
	initOnce sync.Once
}

func CreateConcurrentSwissMap[K comparable, V any](size uint64) *ConcurrentSwissMap[K, V] {
	m := &ConcurrentSwissMap[K, V]{}
	m.init(size)
	return m
}

func (m *ConcurrentSwissMap[K, V]) init(size uint64) {
	m.initOnce.Do(func() {
		m.seed = maphash.MakeSeed()
		m.shards = make([]mapShard[K, V], defaultShardCount)
		perShard := int(size / defaultShardCount)
		for i := range m.shards {
			if perShard > 0 {
				m.shards[i].items = make(map[K]V, perShard)
			} else {
				m.shards[i].items = make(map[K]V)
			}
		}
	})
}

func (m *ConcurrentSwissMap[K, V]) shardFor(key K) *mapShard[K, V] {
	m.init(0)
	idx := maphash.Comparable(m.seed, key) & (defaultShardCount - 1)
	return &m.shards[idx]
}

func (m *ConcurrentSwissMap[K, V]) Delete(key K) {
	s := m.shardFor(key)
	s.mu.Lock()
	delete(s.items, key)
	s.mu.Unlock()
}

func (m *ConcurrentSwissMap[K, V]) DeleteIf(key K, conditionFn func(value V) bool) (V, bool) {
	s := m.shardFor(key)
	s.mu.Lock()
	val, ok := s.items[key]
	if ok && conditionFn(val) {
		delete(s.items, key)
		s.mu.Unlock()
		return val, true
	}
	s.mu.Unlock()
	var zero V
	return zero, false
}

func (m *ConcurrentSwissMap[K, V]) Load(key K) (value V, ok bool) {
	s := m.shardFor(key)
	s.mu.RLock()
	value, ok = s.items[key]
	s.mu.RUnlock()
	return value, ok
}

func (m *ConcurrentSwissMap[K, V]) Range(f func(key K, value V) bool) {
	m.init(0)
	type entry struct {
		key   K
		value V
	}

	for i := range m.shards {
		s := &m.shards[i]
		s.mu.RLock()
		if len(s.items) == 0 {
			s.mu.RUnlock()
			continue
		}
		snapshot := make([]entry, 0, len(s.items))
		for k, v := range s.items {
			snapshot = append(snapshot, entry{key: k, value: v})
		}
		s.mu.RUnlock()

		for _, e := range snapshot {
			if !f(e.key, e.value) {
				return
			}
		}
	}
}

func (m *ConcurrentSwissMap[K, V]) Store(key K, value V) {
	s := m.shardFor(key)
	s.mu.Lock()
	s.items[key] = value
	s.mu.Unlock()
}

func (m *ConcurrentSwissMap[K, V]) StoreIf(key K, conditionFn func(previousVale V, previousFound bool) (value V, set bool)) {
	s := m.shardFor(key)
	s.mu.Lock()
	prev, found := s.items[key]
	if next, set := conditionFn(prev, found); set {
		s.items[key] = next
	}
	s.mu.Unlock()
}

func (m *ConcurrentSwissMap[K, V]) Count() int {
	m.init(0)
	total := 0
	for i := range m.shards {
		s := &m.shards[i]
		s.mu.RLock()
		total += len(s.items)
		s.mu.RUnlock()
	}
	return total
}

func (m *ConcurrentSwissMap[K, V]) ToMap() map[K]V {
	result := make(map[K]V)
	m.Range(func(key K, value V) bool {
		result[key] = value
		return true
	})
	return result
}

func (m *ConcurrentSwissMap[K, V]) MarshalJSON() ([]byte, error) {
	return sonic.Marshal(m.ToMap())
}

func (m *ConcurrentSwissMap[K, V]) UnmarshalJSON(data []byte) error {
	m.init(0)
	var result map[K]V
	if err := sonic.Unmarshal(data, &result); err != nil {
		return err
	}

	for i := range m.shards {
		s := &m.shards[i]
		s.mu.Lock()
		clear(s.items)
		s.mu.Unlock()
	}

	for k, v := range result {
		m.Store(k, v)
	}

	return nil
}
