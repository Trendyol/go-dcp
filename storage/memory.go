package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

type memoryRecord struct {
	expiresAt time.Time
	value     []byte
	cas       uint64
}

type memoryWatcher struct {
	mu       sync.Mutex
	parent   *MemoryStorage
	fullKey  string
	key      string
	events   chan WatchEvent
	done     chan struct{}
	loopDone chan struct{}
	lastSeq  uint64
	closed   bool
}

func (w *memoryWatcher) Events() <-chan WatchEvent { return w.events }

func (w *memoryWatcher) Close() {
	w.stop(true)
	<-w.loopDone
}

func (w *memoryWatcher) stop(unregister bool) {
	w.closeOnce()
	if unregister {
		w.parent.removeWatcher(w.fullKey, w)
	}
}

func (w *memoryWatcher) closeOnce() {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return
	}
	w.closed = true
	close(w.done)
	close(w.events)
	w.parent.activeWatchers.Add(-1)
	w.mu.Unlock()
}

func (w *memoryWatcher) deliver(seq uint64, ev WatchEvent) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed || seq <= w.lastSeq {
		return
	}
	w.lastSeq = seq
	// Coalesce stale unread events so slow consumers never block writes.
	select {
	case w.events <- ev:
	default:
		select {
		case <-w.events:
		default:
		}
		select {
		case w.events <- ev:
		default:
		}
	}
}

// MemoryStorage is an in-memory CAS/TTL/Watch implementation of Storage for unit testing
// connectors without a Couchbase cluster.
type MemoryStorage struct {
	mu             sync.Mutex
	wg             sync.WaitGroup
	records        map[string]memoryRecord
	watchers       map[string][]*memoryWatcher
	nowFn          func() time.Time
	groupName      string
	namespace      string
	maxValueBytes  int
	maxWatchers    int
	nextCas        uint64
	nextSeq        uint64
	activeWatchers atomic.Int64
	readOnly       bool
	closed         bool
}

// MemoryStorageOption customizes NewMemoryStorage for testing.
type MemoryStorageOption func(*MemoryStorage)

// WithMemoryGroupName configures the DCP group name segment used in BuildFullKey.
func WithMemoryGroupName(group string) MemoryStorageOption {
	return func(m *MemoryStorage) { m.groupName = group }
}

// WithMemoryMaxValueBytes configures the value byte limit on MemoryStorage.
func WithMemoryMaxValueBytes(limit int) MemoryStorageOption {
	return func(m *MemoryStorage) { m.maxValueBytes = limit }
}

// WithMemoryMaxWatchers configures the active watcher limit on MemoryStorage.
func WithMemoryMaxWatchers(limit int) MemoryStorageOption {
	return func(m *MemoryStorage) { m.maxWatchers = limit }
}

// WithMemoryReadOnly puts MemoryStorage into read-only mode.
func WithMemoryReadOnly(ro bool) MemoryStorageOption {
	return func(m *MemoryStorage) { m.readOnly = ro }
}

// WithMemoryNowFunc injects a deterministic clock into MemoryStorage.
func WithMemoryNowFunc(fn func() time.Time) MemoryStorageOption {
	return func(m *MemoryStorage) { m.nowFn = fn }
}

// NewMemoryStorage creates a thread-safe in-memory Storage implementation.
func NewMemoryStorage(opts ...MemoryStorageOption) *MemoryStorage {
	m := &MemoryStorage{
		records:       make(map[string]memoryRecord),
		watchers:      make(map[string][]*memoryWatcher),
		groupName:     "default-group",
		maxValueBytes: defaultKeyMaxValueBytes,
		maxWatchers:   defaultMaxWatchersCount,
		nowFn:         time.Now,
	}
	for _, fn := range opts {
		if fn != nil {
			fn(m)
		}
	}
	return m
}

func (m *MemoryStorage) now() time.Time {
	if m.nowFn != nil {
		return m.nowFn().UTC()
	}
	return time.Now().UTC()
}

type namespacedMemoryStorage struct {
	root      *MemoryStorage
	namespace string
}

func (m *MemoryStorage) childNamespace(parentNS, ns string) (Storage, error) {
	if m == nil {
		return nil, ErrDisabled
	}
	if err := ValidateNamespace(ns); err != nil {
		return nil, err
	}
	combined := ns
	if parentNS != "" {
		combined = parentNS + "/" + ns
	}
	if _, err := BuildFullKey(m.groupName, combined, "k"); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidNamespace, err)
	}
	return &namespacedMemoryStorage{root: m, namespace: combined}, nil
}

func (m *MemoryStorage) Namespace(ns string) (Storage, error) {
	if m == nil {
		return nil, ErrDisabled
	}
	return m.childNamespace(m.namespace, ns)
}

func (n *namespacedMemoryStorage) Namespace(ns string) (Storage, error) {
	return n.root.childNamespace(n.namespace, ns)
}

func (n *namespacedMemoryStorage) Get(ctx context.Context, key string) (*Entry, error) {
	return n.root.get(ctx, n.namespace, key)
}

func (n *namespacedMemoryStorage) Create(ctx context.Context, key string, value []byte, opts ...WriteOption) (uint64, error) {
	return n.root.create(ctx, n.namespace, key, value, opts...)
}

func (n *namespacedMemoryStorage) Set(ctx context.Context, key string, value []byte, opts ...WriteOption) (uint64, error) {
	return n.root.set(ctx, n.namespace, key, value, opts...)
}

func (n *namespacedMemoryStorage) Update(ctx context.Context, key string, fn UpdateFunc, opts ...WriteOption) (*Entry, error) {
	return n.root.update(ctx, n.namespace, key, fn, opts...)
}

func (n *namespacedMemoryStorage) Delete(ctx context.Context, key string, opts ...WriteOption) error {
	return n.root.deleteKey(ctx, n.namespace, key, opts...)
}

func (n *namespacedMemoryStorage) Watch(ctx context.Context, key string, opts ...WatchOption) (Watcher, error) {
	return n.root.watch(ctx, n.namespace, key, opts...)
}

func (m *MemoryStorage) Get(ctx context.Context, key string) (*Entry, error) {
	if m == nil {
		return nil, ErrDisabled
	}
	return m.get(ctx, m.namespace, key)
}

func (m *MemoryStorage) Create(ctx context.Context, key string, value []byte, opts ...WriteOption) (uint64, error) {
	if m == nil {
		return 0, ErrDisabled
	}
	return m.create(ctx, m.namespace, key, value, opts...)
}

func (m *MemoryStorage) Set(ctx context.Context, key string, value []byte, opts ...WriteOption) (uint64, error) {
	if m == nil {
		return 0, ErrDisabled
	}
	return m.set(ctx, m.namespace, key, value, opts...)
}

func (m *MemoryStorage) Update(ctx context.Context, key string, fn UpdateFunc, opts ...WriteOption) (*Entry, error) {
	if m == nil {
		return nil, ErrDisabled
	}
	return m.update(ctx, m.namespace, key, fn, opts...)
}

func (m *MemoryStorage) Delete(ctx context.Context, key string, opts ...WriteOption) error {
	if m == nil {
		return ErrDisabled
	}
	return m.deleteKey(ctx, m.namespace, key, opts...)
}

func (m *MemoryStorage) Watch(ctx context.Context, key string, opts ...WatchOption) (Watcher, error) {
	if m == nil {
		return nil, ErrDisabled
	}
	return m.watch(ctx, m.namespace, key, opts...)
}

func (m *MemoryStorage) Close() {
	if m == nil {
		return
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	var toClose []*memoryWatcher
	for _, list := range m.watchers {
		toClose = append(toClose, list...)
	}
	m.watchers = make(map[string][]*memoryWatcher)
	m.mu.Unlock()

	for _, w := range toClose {
		w.closeOnce()
	}
	m.wg.Wait()
}

func (m *MemoryStorage) SnapshotMetrics() MetricsSnapshot {
	if m == nil {
		return MetricsSnapshot{Ops: map[string]OperationStats{}}
	}
	return MetricsSnapshot{
		Ops:            map[string]OperationStats{},
		ActiveWatchers: m.activeWatchers.Load(),
	}
}

func (m *MemoryStorage) checkCtxAndClosedLocked(ctx context.Context) error {
	if m.closed {
		return ErrClosed
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return nil
}

func (m *MemoryStorage) checkValueSize(value []byte) error {
	if m.maxValueBytes > 0 && len(value) > m.maxValueBytes {
		return fmt.Errorf("%w: %d bytes > limit %d", ErrValueTooLarge, len(value), m.maxValueBytes)
	}
	return nil
}

type expiredDelivery struct {
	watchers []*memoryWatcher
	now      time.Time
	seq      uint64
}

func deliverExpired(exp *expiredDelivery) {
	if exp == nil {
		return
	}
	for _, w := range exp.watchers {
		w.deliver(exp.seq, WatchEvent{
			Entry:   Entry{Key: w.key, Exists: false, ObservedAt: exp.now},
			Deleted: true,
		})
	}
}

func (m *MemoryStorage) liveRecordLocked(fullKey string, now time.Time) (memoryRecord, bool, *expiredDelivery) {
	rec, ok := m.records[fullKey]
	if !ok {
		return memoryRecord{}, false, nil
	}
	if !rec.expiresAt.IsZero() && !now.Before(rec.expiresAt) {
		delete(m.records, fullKey)
		var exp *expiredDelivery
		if list := m.watchers[fullKey]; len(list) > 0 {
			m.nextSeq++
			exp = &expiredDelivery{
				watchers: append([]*memoryWatcher(nil), list...),
				now:      now,
				seq:      m.nextSeq,
			}
		}
		return memoryRecord{}, false, exp
	}
	return rec, true, nil
}

func (m *MemoryStorage) sweepExpiredKey(fullKey string) {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	_, _, exp := m.liveRecordLocked(fullKey, m.now())
	m.mu.Unlock()
	deliverExpired(exp)
}

func (m *MemoryStorage) get(ctx context.Context, ns, key string) (*Entry, error) {
	fullBytes, err := BuildFullKey(m.groupName, ns, key)
	if err != nil {
		return nil, err
	}
	fullKey := string(fullBytes)

	m.mu.Lock()
	if err := m.checkCtxAndClosedLocked(ctx); err != nil {
		m.mu.Unlock()
		return nil, err
	}
	now := m.now()
	rec, ok, exp := m.liveRecordLocked(fullKey, now)
	m.mu.Unlock()
	deliverExpired(exp)
	if !ok {
		return nil, ErrNotFound
	}
	return &Entry{
		Key:        key,
		Value:      bytes.Clone(rec.value),
		Cas:        rec.cas,
		Exists:     true,
		ObservedAt: now,
	}, nil
}

func (m *MemoryStorage) create(ctx context.Context, ns, key string, value []byte, opts ...WriteOption) (uint64, error) {
	fullBytes, err := BuildFullKey(m.groupName, ns, key)
	if err != nil {
		return 0, err
	}
	if err := m.checkValueSize(value); err != nil {
		return 0, err
	}
	wOpts, err := ResolveWriteOptions(opts)
	if err != nil {
		return 0, err
	}
	if wOpts.Cas != 0 {
		return 0, fmt.Errorf("%w: WithCAS is not valid for Create", ErrInvalidOption)
	}
	fullKey := string(fullBytes)

	m.mu.Lock()
	if err := m.checkCtxAndClosedLocked(ctx); err != nil {
		m.mu.Unlock()
		return 0, err
	}
	if m.readOnly {
		m.mu.Unlock()
		return 0, ErrReadOnly
	}
	now := m.now()
	_, exists, expiredEv := m.liveRecordLocked(fullKey, now)
	if exists {
		m.mu.Unlock()
		return 0, ErrAlreadyExists
	}
	m.nextCas++
	cas := m.nextCas
	m.nextSeq++
	seq := m.nextSeq
	var expTime time.Time
	if wOpts.TTL > 0 {
		expTime = now.Add(wOpts.TTL)
	}
	valCopy := bytes.Clone(value)
	m.records[fullKey] = memoryRecord{value: valCopy, cas: cas, expiresAt: expTime}
	watchers := append([]*memoryWatcher(nil), m.watchers[fullKey]...)
	m.mu.Unlock()

	deliverExpired(expiredEv)
	for _, w := range watchers {
		w.deliver(seq, WatchEvent{
			Entry: Entry{Key: key, Value: bytes.Clone(valCopy), Cas: cas, Exists: true, ObservedAt: now},
		})
	}
	return cas, nil
}

func (m *MemoryStorage) set(ctx context.Context, ns, key string, value []byte, opts ...WriteOption) (uint64, error) {
	fullBytes, err := BuildFullKey(m.groupName, ns, key)
	if err != nil {
		return 0, err
	}
	if err := m.checkValueSize(value); err != nil {
		return 0, err
	}
	wOpts, err := ResolveWriteOptions(opts)
	if err != nil {
		return 0, err
	}
	fullKey := string(fullBytes)

	m.mu.Lock()
	if err := m.checkCtxAndClosedLocked(ctx); err != nil {
		m.mu.Unlock()
		return 0, err
	}
	if m.readOnly {
		m.mu.Unlock()
		return 0, ErrReadOnly
	}
	now := m.now()
	if wOpts.Cas != 0 {
		cur, exists, exp := m.liveRecordLocked(fullKey, now)
		if !exists {
			m.mu.Unlock()
			deliverExpired(exp)
			return 0, ErrNotFound
		}
		if cur.cas != wOpts.Cas {
			m.mu.Unlock()
			return 0, ErrCASMismatch
		}
	}
	m.nextCas++
	cas := m.nextCas
	m.nextSeq++
	seq := m.nextSeq
	var expTime time.Time
	if wOpts.TTL > 0 {
		expTime = now.Add(wOpts.TTL)
	}
	valCopy := bytes.Clone(value)
	m.records[fullKey] = memoryRecord{value: valCopy, cas: cas, expiresAt: expTime}
	watchers := append([]*memoryWatcher(nil), m.watchers[fullKey]...)
	m.mu.Unlock()

	for _, w := range watchers {
		w.deliver(seq, WatchEvent{
			Entry: Entry{Key: key, Value: bytes.Clone(valCopy), Cas: cas, Exists: true, ObservedAt: now},
		})
	}
	return cas, nil
}

func (m *MemoryStorage) update(ctx context.Context, ns, key string, fn UpdateFunc, opts ...WriteOption) (*Entry, error) {
	if fn == nil {
		return nil, fmt.Errorf("%w: update callback cannot be nil", ErrInvalidOption)
	}
	if _, err := BuildFullKey(m.groupName, ns, key); err != nil {
		return nil, err
	}
	wOpts, err := ResolveWriteOptions(opts)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	if err := m.checkCtxAndClosedLocked(ctx); err != nil {
		m.mu.Unlock()
		return nil, err
	}
	if m.readOnly {
		m.mu.Unlock()
		return nil, ErrReadOnly
	}
	m.mu.Unlock()

	for attempt := range wOpts.MaxCASRetries {
		cur, err := m.get(ctx, ns, key)
		if err != nil {
			if !errors.Is(err, ErrNotFound) {
				return nil, err
			}
			cur = &Entry{Key: key, Exists: false, ObservedAt: m.now()}
		}
		existed := cur.Exists
		origCas := cur.Cas
		origVal := bytes.Clone(cur.Value)
		origObservedAt := cur.ObservedAt
		if wOpts.Cas != 0 && (!existed || origCas != wOpts.Cas) {
			return nil, ErrCASMismatch
		}

		nextVal, write, fnErr := fn(cur)
		if fnErr != nil {
			return nil, fnErr
		}
		if !write {
			return &Entry{
				Key:        key,
				Value:      origVal,
				Cas:        origCas,
				Exists:     existed,
				ObservedAt: origObservedAt,
			}, nil
		}

		newCas, retry, writeErr := m.writeUpdateAttempt(ctx, ns, key, existed, origCas, wOpts, nextVal)
		if retry {
			if attempt+1 < wOpts.MaxCASRetries {
				runtime.Gosched()
			}
			continue
		}
		if writeErr != nil {
			return nil, writeErr
		}
		return &Entry{
			Key:        key,
			Value:      bytes.Clone(nextVal),
			Cas:        newCas,
			Exists:     true,
			ObservedAt: m.now(),
		}, nil
	}
	return nil, ErrMaxCASRetries
}

func (m *MemoryStorage) writeUpdateAttempt(
	ctx context.Context,
	ns, key string,
	existed bool,
	origCas uint64,
	wOpts WriteOptions,
	nextVal []byte,
) (uint64, bool, error) {
	if !existed {
		newCas, err := m.create(ctx, ns, key, nextVal, WithTTL(wOpts.TTL))
		if errors.Is(err, ErrAlreadyExists) {
			if wOpts.Cas != 0 {
				return 0, false, ErrCASMismatch
			}
			return 0, true, nil
		}
		return newCas, false, err
	}
	newCas, err := m.set(ctx, ns, key, nextVal, WithCAS(origCas), WithTTL(wOpts.TTL))
	if errors.Is(err, ErrCASMismatch) || errors.Is(err, ErrNotFound) {
		if wOpts.Cas != 0 {
			return 0, false, ErrCASMismatch
		}
		return 0, true, nil
	}
	return newCas, false, err
}

func (m *MemoryStorage) deleteKey(ctx context.Context, ns, key string, opts ...WriteOption) error {
	fullBytes, err := BuildFullKey(m.groupName, ns, key)
	if err != nil {
		return err
	}
	wOpts, err := ResolveWriteOptions(opts)
	if err != nil {
		return err
	}
	if wOpts.TTL != 0 {
		return fmt.Errorf("%w: WithTTL is not valid for Delete", ErrInvalidOption)
	}
	fullKey := string(fullBytes)

	m.mu.Lock()
	if err := m.checkCtxAndClosedLocked(ctx); err != nil {
		m.mu.Unlock()
		return err
	}
	if m.readOnly {
		m.mu.Unlock()
		return ErrReadOnly
	}
	now := m.now()
	cur, exists, exp := m.liveRecordLocked(fullKey, now)
	if !exists {
		m.mu.Unlock()
		deliverExpired(exp)
		return ErrNotFound
	}
	if wOpts.Cas != 0 && cur.cas != wOpts.Cas {
		m.mu.Unlock()
		return ErrCASMismatch
	}
	delete(m.records, fullKey)
	m.nextSeq++
	seq := m.nextSeq
	watchers := append([]*memoryWatcher(nil), m.watchers[fullKey]...)
	m.mu.Unlock()

	ev := WatchEvent{
		Entry:   Entry{Key: key, Exists: false, ObservedAt: now},
		Deleted: true,
	}
	for _, w := range watchers {
		w.deliver(seq, ev)
	}
	return nil
}

func (m *MemoryStorage) removeWatcher(fullKey string, target *memoryWatcher) {
	m.mu.Lock()
	list := m.watchers[fullKey]
	for i, w := range list {
		if w == target {
			list = append(list[:i], list[i+1:]...)
			if len(list) == 0 {
				delete(m.watchers, fullKey)
			} else {
				m.watchers[fullKey] = list
			}
			break
		}
	}
	m.mu.Unlock()
}

func (m *MemoryStorage) watch(ctx context.Context, ns, key string, opts ...WatchOption) (Watcher, error) {
	fullBytes, err := BuildFullKey(m.groupName, ns, key)
	if err != nil {
		return nil, err
	}
	wOpts, err := ResolveWatchOptions(time.Second, opts)
	if err != nil {
		return nil, err
	}
	fullKey := string(fullBytes)

	m.mu.Lock()
	if err := m.checkCtxAndClosedLocked(ctx); err != nil {
		m.mu.Unlock()
		return nil, err
	}
	if m.maxWatchers > 0 && int(m.activeWatchers.Load()) >= m.maxWatchers {
		m.mu.Unlock()
		return nil, ErrTooManyWatchers
	}
	now := m.now()
	rec, exists, exp := m.liveRecordLocked(fullKey, now)
	m.nextSeq++
	initSeq := m.nextSeq
	w := &memoryWatcher{
		parent:   m,
		fullKey:  fullKey,
		key:      key,
		events:   make(chan WatchEvent, 1),
		done:     make(chan struct{}),
		loopDone: make(chan struct{}),
		lastSeq:  initSeq,
	}
	if wOpts.EmitInitial {
		if exists {
			w.events <- WatchEvent{
				Entry: Entry{Key: key, Value: bytes.Clone(rec.value), Cas: rec.cas, Exists: true, ObservedAt: now},
			}
		} else {
			w.events <- WatchEvent{
				Entry:   Entry{Key: key, Exists: false, ObservedAt: now},
				Deleted: true,
			}
		}
	}
	m.watchers[fullKey] = append(m.watchers[fullKey], w)
	m.activeWatchers.Add(1)
	m.wg.Add(1)
	m.mu.Unlock()
	deliverExpired(exp)

	var ctxDone <-chan struct{}
	if ctx != nil {
		ctxDone = ctx.Done()
	}
	go func() {
		defer close(w.loopDone)
		defer m.wg.Done()
		ticker := time.NewTicker(wOpts.PollInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctxDone:
				w.stop(true)
				return
			case <-w.done:
				return
			case <-ticker.C:
				m.sweepExpiredKey(fullKey)
			}
		}
	}()
	return w, nil
}
