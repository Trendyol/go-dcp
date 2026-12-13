package couchbase

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/storage"
	"github.com/couchbase/gocbcore/v10"
)

const (
	couchbaseMaxRelativeExpirySeconds = 30 * 24 * 60 * 60 // 30 days
	storageCasRetryBaseDelay          = 5 * time.Millisecond
	storageCasRetryMaxDelay           = 200 * time.Millisecond
	storageWatchPollTimeout           = 5 * time.Second
	storageWatchMaxErrorBackoff       = 30 * time.Second
	couchbaseBinaryCommonFlags        = uint32(0x03000000)
)

type storageKVOps interface {
	Get(ctx context.Context, agent *gocbcore.Agent, scope, collection string, id []byte) (*gocbcore.GetResult, error)
	Add(ctx context.Context, agent *gocbcore.Agent, scope, collection string, id, value []byte, flags, expiry uint32) (gocbcore.Cas, error)
	Set(ctx context.Context, agent *gocbcore.Agent, scope, collection string, id, value []byte, flags, expiry uint32) (gocbcore.Cas, error)
	Replace(
		ctx context.Context,
		agent *gocbcore.Agent,
		scope, collection string,
		id, value []byte,
		flags, expiry uint32,
		cas gocbcore.Cas,
	) (gocbcore.Cas, error)
	Delete(ctx context.Context, agent *gocbcore.Agent, scope, collection string, id []byte, cas gocbcore.Cas) error
}

type defaultStorageKVOps struct{}

func (defaultStorageKVOps) Get(
	ctx context.Context, agent *gocbcore.Agent, scope, collection string, id []byte,
) (*gocbcore.GetResult, error) {
	return getDocumentFn(ctx, agent, scope, collection, id)
}

func (defaultStorageKVOps) Add(
	ctx context.Context, agent *gocbcore.Agent, scope, collection string, id, value []byte, flags, expiry uint32,
) (gocbcore.Cas, error) {
	return addDocumentWithCasFn(ctx, agent, scope, collection, id, value, flags, expiry)
}

func (defaultStorageKVOps) Set(
	ctx context.Context, agent *gocbcore.Agent, scope, collection string, id, value []byte, flags, expiry uint32,
) (gocbcore.Cas, error) {
	return setDocumentWithCasFn(ctx, agent, scope, collection, id, value, flags, expiry)
}

func (defaultStorageKVOps) Replace(
	ctx context.Context, agent *gocbcore.Agent, scope, collection string, id, value []byte, flags, expiry uint32, cas gocbcore.Cas,
) (gocbcore.Cas, error) {
	return replaceDocumentWithCasFn(ctx, agent, scope, collection, id, value, flags, expiry, cas)
}

func (defaultStorageKVOps) Delete(
	ctx context.Context, agent *gocbcore.Agent, scope, collection string, id []byte, cas gocbcore.Cas,
) error {
	return deleteDocumentWithCasFn(ctx, agent, scope, collection, id, cas)
}

type opMetricCounters struct {
	success  atomic.Uint64
	errCount atomic.Uint64
	durNanos atomic.Uint64
}

func (c *opMetricCounters) record(dur time.Duration, err error) {
	if dur > 0 {
		c.durNanos.Add(uint64(dur.Nanoseconds()))
	}
	if err != nil {
		c.errCount.Add(1)
	} else {
		c.success.Add(1)
	}
}

func (c *opMetricCounters) snapshot() storage.OperationStats {
	return storage.OperationStats{
		SuccessTotal:    c.success.Load(),
		ErrorTotal:      c.errCount.Load(),
		DurationSeconds: float64(c.durNanos.Load()) / float64(time.Second),
	}
}

type cbStorageMetrics struct {
	get       opMetricCounters
	create    opMetricCounters
	set       opMetricCounters
	update    opMetricCounters
	del       opMetricCounters
	watchPoll opMetricCounters
}

func (m *cbStorageMetrics) snapshot(activeWatchers int64) storage.MetricsSnapshot {
	return storage.MetricsSnapshot{
		ActiveWatchers: activeWatchers,
		Ops: map[string]storage.OperationStats{
			"get":        m.get.snapshot(),
			"create":     m.create.snapshot(),
			"set":        m.set.snapshot(),
			"update":     m.update.snapshot(),
			"delete":     m.del.snapshot(),
			"watch_poll": m.watchPoll.snapshot(),
		},
	}
}

type cbStorageTarget struct {
	agent      *gocbcore.Agent
	scope      string
	collection string
	readOnly   bool
}

// CBStorage implements storage.Storage over an existing Couchbase KV connection
// (reusing client.GetMetaAgent() or client.GetAgent() with zero extra connections).
type CBStorage struct {
	client         Client
	config         *config.Dcp
	kv             storageKVOps
	nowFn          func() time.Time
	metrics        cbStorageMetrics
	rootCtx        context.Context
	rootCancel     context.CancelFunc
	metaScope      string
	metaCollection string
	wg             sync.WaitGroup
	mu             sync.Mutex
	watchers       map[*cbStorageWatcher]struct{}
	activeWatchers atomic.Int64
	closed         bool
}

// NewCBStorage constructs a Couchbase-backed connector state Storage reusing client's
// existing KV connection(s).
func NewCBStorage(client Client, cfg *config.Dcp) *CBStorage {
	ctx, cancel := context.WithCancel(context.Background())
	metaScope := config.DefaultScopeName
	metaCollection := config.DefaultCollectionName
	if cfg != nil {
		if metaCfg, err := cfg.ParseCouchbaseMetadata(); err == nil && metaCfg != nil {
			if metaCfg.Scope != "" {
				metaScope = metaCfg.Scope
			}
			if metaCfg.Collection != "" {
				metaCollection = metaCfg.Collection
			}
		} else if cfg.Metadata.Config != nil {
			if s := strings.TrimSpace(cfg.Metadata.Config[config.CouchbaseMetadataScopeConfig]); s != "" {
				metaScope = s
			}
			if c := strings.TrimSpace(cfg.Metadata.Config[config.CouchbaseMetadataCollectionConfig]); c != "" {
				metaCollection = c
			}
		}
	}
	return &CBStorage{
		client:         client,
		config:         cfg,
		kv:             defaultStorageKVOps{},
		nowFn:          time.Now,
		rootCtx:        ctx,
		rootCancel:     cancel,
		metaScope:      metaScope,
		metaCollection: metaCollection,
		watchers:       make(map[*cbStorageWatcher]struct{}),
	}
}

func (s *CBStorage) now() time.Time {
	if s != nil && s.nowFn != nil {
		return s.nowFn().UTC()
	}
	return time.Now().UTC()
}

func (s *CBStorage) groupName() string {
	if s == nil || s.config == nil {
		return ""
	}
	return s.config.Dcp.Group.Name
}

func (s *CBStorage) defaultWatchInterval() time.Duration {
	if s != nil && s.config != nil && s.config.Storage.DefaultWatchInterval > 0 {
		return s.config.Storage.DefaultWatchInterval
	}
	return config.DefaultStorageWatchInterval
}

func (s *CBStorage) maxValueSizeBytes() int {
	if s != nil && s.config != nil && s.config.Storage.MaxValueSizeBytes > 0 {
		return s.config.Storage.MaxValueSizeBytes
	}
	return config.DefaultStorageMaxValueSizeBytes
}

func (s *CBStorage) maxWatchers() int {
	if s != nil && s.config != nil && s.config.Storage.MaxWatchers > 0 {
		return s.config.Storage.MaxWatchers
	}
	return config.DefaultStorageMaxWatchers
}

func (s *CBStorage) isClosed() bool {
	if s == nil {
		return true
	}
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	return closed
}

// Close cancels and waits for all active KV watchers without closing the shared Couchbase client.
func (s *CBStorage) Close() {
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	watchers := make([]*cbStorageWatcher, 0, len(s.watchers))
	for w := range s.watchers {
		watchers = append(watchers, w)
	}
	clear(s.watchers)
	s.mu.Unlock()

	s.rootCancel()
	for _, w := range watchers {
		w.stop(false)
	}
	s.wg.Wait()
}

// SnapshotMetrics returns an immutable snapshot of storage operation metrics for Prometheus.
func (s *CBStorage) SnapshotMetrics() storage.MetricsSnapshot {
	if s == nil {
		return storage.MetricsSnapshot{Ops: map[string]storage.OperationStats{}}
	}
	return s.metrics.snapshot(s.activeWatchers.Load())
}

func (s *CBStorage) resolveTarget() (cbStorageTarget, error) {
	if s == nil || s.config == nil || s.config.Storage.Disabled {
		return cbStorageTarget{}, storage.ErrDisabled
	}
	if s.isClosed() {
		return cbStorageTarget{}, storage.ErrClosed
	}
	if s.client == nil {
		return cbStorageTarget{}, storage.ErrNotConnected
	}

	targetMode := strings.ToLower(strings.TrimSpace(s.config.Storage.Target))
	useMeta := false
	switch targetMode {
	case "", config.StorageTargetAuto:
		useMeta = s.client.GetMetaAgent() != nil
	case config.StorageTargetMetadata:
		useMeta = true
	case config.StorageTargetSource:
		useMeta = false
	default:
		return cbStorageTarget{}, fmt.Errorf("%w: invalid storage.target %q", storage.ErrInvalidOption, s.config.Storage.Target)
	}

	var (
		agent      *gocbcore.Agent
		scope      string
		collection string
		readOnly   bool
	)
	if useMeta {
		agent = s.client.GetMetaAgent()
		scope = s.metaScope
		collection = s.metaCollection
		readOnly = s.config.Storage.ReadOnly || (s.config.IsCouchbaseMetadata() && s.config.Metadata.ReadOnly)
	} else {
		agent = s.client.GetAgent()
		scope = config.DefaultScopeName
		collection = config.DefaultCollectionName
		readOnly = s.config.Storage.ReadOnly
	}

	if s.config.Storage.Scope != "" {
		scope = s.config.Storage.Scope
	}
	if s.config.Storage.Collection != "" {
		collection = s.config.Storage.Collection
	}
	if scope == "" {
		scope = config.DefaultScopeName
	}
	if collection == "" {
		collection = config.DefaultCollectionName
	}
	if scope != config.DefaultScopeName && collection == config.DefaultCollectionName {
		return cbStorageTarget{}, fmt.Errorf(
			"%w: storage.collection must be non-default when storage.scope is %q",
			storage.ErrInvalidOption,
			scope,
		)
	}
	if agent == nil {
		return cbStorageTarget{}, storage.ErrNotConnected
	}
	return cbStorageTarget{
		agent:      agent,
		scope:      scope,
		collection: collection,
		readOnly:   readOnly,
	}, nil
}

func ttlToCouchbaseExpiry(ttl time.Duration, now time.Time) (uint32, error) {
	if ttl < 0 {
		return 0, fmt.Errorf("%w: ttl must be non-negative, got %s", storage.ErrInvalidOption, ttl)
	}
	if ttl == 0 {
		return 0, nil
	}
	secs := int64(ttl / time.Second)
	if ttl%time.Second != 0 {
		secs++
	}
	if secs <= 0 {
		secs = 1
	}
	if secs <= couchbaseMaxRelativeExpirySeconds {
		return uint32(secs), nil
	}
	nowUnix := now.Unix()
	if secs > math.MaxUint32 || nowUnix > math.MaxUint32-secs {
		return 0, fmt.Errorf("%w: ttl %s exceeds Couchbase uint32 expiry range", storage.ErrInvalidOption, ttl)
	}
	abs := nowUnix + secs
	if abs <= couchbaseMaxRelativeExpirySeconds {
		return 0, fmt.Errorf("%w: absolute expiry %d falls in Couchbase relative expiry range", storage.ErrInvalidOption, abs)
	}
	return uint32(abs), nil
}

func flagsForValue(value []byte) uint32 {
	if json.Valid(value) {
		return helpers.JSONFlags
	}
	return couchbaseBinaryCommonFlags
}

func mapKVError(err error, op string, casGuarded bool) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, gocbcore.ErrDocumentNotFound) {
		return fmt.Errorf("%w: %w", storage.ErrNotFound, err)
	}
	if errors.Is(err, gocbcore.ErrCasMismatch) {
		return fmt.Errorf("%w: %w", storage.ErrCASMismatch, err)
	}
	if errors.Is(err, gocbcore.ErrDocumentExists) {
		if op == "create" {
			return fmt.Errorf("%w: %w", storage.ErrAlreadyExists, err)
		}
		if casGuarded {
			return fmt.Errorf("%w: %w", storage.ErrCASMismatch, err)
		}
		return fmt.Errorf("%w: %w", storage.ErrAlreadyExists, err)
	}
	if errors.Is(err, gocbcore.ErrShutdown) {
		return fmt.Errorf("%w: %w", storage.ErrClosed, err)
	}
	if errors.Is(err, errNilAgent) {
		return fmt.Errorf("%w: %w", storage.ErrNotConnected, err)
	}
	if errors.Is(err, gocbcore.ErrValueTooLarge) {
		return fmt.Errorf("%w: %w", storage.ErrValueTooLarge, err)
	}
	return err
}

func (s *CBStorage) checkValueSize(value []byte) error {
	limit := s.maxValueSizeBytes()
	if limit > 0 && len(value) > limit {
		return fmt.Errorf("%w: %d bytes > limit %d", storage.ErrValueTooLarge, len(value), limit)
	}
	return nil
}

func (s *CBStorage) ensureContext(ctx context.Context) (context.Context, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return ctx, nil
}

func (s *CBStorage) childNamespace(parentNS, ns string) (storage.Storage, error) {
	if s == nil {
		return nil, storage.ErrDisabled
	}
	if err := storage.ValidateNamespace(ns); err != nil {
		return nil, err
	}
	combined := ns
	if parentNS != "" {
		combined = parentNS + "/" + ns
	}
	if _, err := storage.BuildFullKey(s.groupName(), combined, "k"); err != nil {
		return nil, fmt.Errorf("%w: %w", storage.ErrInvalidNamespace, err)
	}
	return &namespacedCBStorage{root: s, namespace: combined}, nil
}

func (s *CBStorage) Namespace(ns string) (storage.Storage, error) {
	if s == nil {
		return nil, storage.ErrDisabled
	}
	return s.childNamespace("", ns)
}

func (s *CBStorage) Get(ctx context.Context, key string) (*storage.Entry, error) {
	return s.get(ctx, "", key, true)
}

func (s *CBStorage) Create(ctx context.Context, key string, value []byte, opts ...storage.WriteOption) (uint64, error) {
	return s.create(ctx, "", key, value, true, opts...)
}

func (s *CBStorage) Set(ctx context.Context, key string, value []byte, opts ...storage.WriteOption) (uint64, error) {
	return s.set(ctx, "", key, value, true, opts...)
}

func (s *CBStorage) Update(ctx context.Context, key string, fn storage.UpdateFunc, opts ...storage.WriteOption) (*storage.Entry, error) {
	return s.update(ctx, "", key, fn, opts...)
}

func (s *CBStorage) Delete(ctx context.Context, key string, opts ...storage.WriteOption) error {
	return s.deleteKey(ctx, "", key, opts...)
}

func (s *CBStorage) Watch(ctx context.Context, key string, opts ...storage.WatchOption) (storage.Watcher, error) {
	return s.watch(ctx, "", key, opts...)
}

type namespacedCBStorage struct {
	root      *CBStorage
	namespace string
}

func (n *namespacedCBStorage) Namespace(ns string) (storage.Storage, error) {
	return n.root.childNamespace(n.namespace, ns)
}

func (n *namespacedCBStorage) Get(ctx context.Context, key string) (*storage.Entry, error) {
	return n.root.get(ctx, n.namespace, key, true)
}

func (n *namespacedCBStorage) Create(ctx context.Context, key string, value []byte, opts ...storage.WriteOption) (uint64, error) {
	return n.root.create(ctx, n.namespace, key, value, true, opts...)
}

func (n *namespacedCBStorage) Set(ctx context.Context, key string, value []byte, opts ...storage.WriteOption) (uint64, error) {
	return n.root.set(ctx, n.namespace, key, value, true, opts...)
}

func (n *namespacedCBStorage) Update(
	ctx context.Context, key string, fn storage.UpdateFunc, opts ...storage.WriteOption,
) (*storage.Entry, error) {
	return n.root.update(ctx, n.namespace, key, fn, opts...)
}

func (n *namespacedCBStorage) Delete(ctx context.Context, key string, opts ...storage.WriteOption) error {
	return n.root.deleteKey(ctx, n.namespace, key, opts...)
}

func (n *namespacedCBStorage) Watch(ctx context.Context, key string, opts ...storage.WatchOption) (storage.Watcher, error) {
	return n.root.watch(ctx, n.namespace, key, opts...)
}

func (s *CBStorage) get(ctx context.Context, ns, key string, recordMetric bool) (*storage.Entry, error) {
	if s == nil {
		return nil, storage.ErrDisabled
	}
	start := time.Now()
	ctx, err := s.ensureContext(ctx)
	if err != nil {
		return nil, err
	}
	fullKey, err := storage.BuildFullKey(s.groupName(), ns, key)
	if err != nil {
		return nil, err
	}
	target, err := s.resolveTarget()
	if err != nil {
		return nil, err
	}

	res, kvErr := s.kv.Get(ctx, target.agent, target.scope, target.collection, fullKey)
	mappedErr := mapKVError(kvErr, "get", false)
	if recordMetric {
		// ErrNotFound is an expected lookup outcome, not a backend error.
		metricErr := mappedErr
		if errors.Is(metricErr, storage.ErrNotFound) {
			metricErr = nil
		}
		s.metrics.get.record(time.Since(start), metricErr)
	}
	if mappedErr != nil {
		return nil, mappedErr
	}
	if res == nil {
		return nil, storage.ErrNotFound
	}
	return &storage.Entry{
		Key:        key,
		Value:      bytes.Clone(res.Value),
		Cas:        uint64(res.Cas),
		Exists:     true,
		ObservedAt: s.now(),
	}, nil
}

func (s *CBStorage) create(
	ctx context.Context, ns, key string, value []byte, recordMetric bool, opts ...storage.WriteOption,
) (uint64, error) {
	if s == nil {
		return 0, storage.ErrDisabled
	}
	start := time.Now()
	ctx, err := s.ensureContext(ctx)
	if err != nil {
		return 0, err
	}
	fullKey, err := storage.BuildFullKey(s.groupName(), ns, key)
	if err != nil {
		return 0, err
	}
	if err := s.checkValueSize(value); err != nil {
		return 0, err
	}
	wOpts, err := storage.ResolveWriteOptions(opts)
	if err != nil {
		return 0, err
	}
	if wOpts.Cas != 0 {
		return 0, fmt.Errorf("%w: WithCAS is not valid for Create", storage.ErrInvalidOption)
	}
	expiry, err := ttlToCouchbaseExpiry(wOpts.TTL, s.now())
	if err != nil {
		return 0, err
	}
	target, err := s.resolveTarget()
	if err != nil {
		return 0, err
	}
	if target.readOnly {
		return 0, storage.ErrReadOnly
	}

	cas, kvErr := s.kv.Add(ctx, target.agent, target.scope, target.collection, fullKey, value, flagsForValue(value), expiry)
	mappedErr := mapKVError(kvErr, "create", false)
	if recordMetric {
		s.metrics.create.record(time.Since(start), mappedErr)
	}
	if mappedErr != nil {
		return 0, mappedErr
	}
	return uint64(cas), nil
}

func (s *CBStorage) set(
	ctx context.Context, ns, key string, value []byte, recordMetric bool, opts ...storage.WriteOption,
) (uint64, error) {
	if s == nil {
		return 0, storage.ErrDisabled
	}
	start := time.Now()
	ctx, err := s.ensureContext(ctx)
	if err != nil {
		return 0, err
	}
	fullKey, err := storage.BuildFullKey(s.groupName(), ns, key)
	if err != nil {
		return 0, err
	}
	if err := s.checkValueSize(value); err != nil {
		return 0, err
	}
	wOpts, err := storage.ResolveWriteOptions(opts)
	if err != nil {
		return 0, err
	}
	expiry, err := ttlToCouchbaseExpiry(wOpts.TTL, s.now())
	if err != nil {
		return 0, err
	}
	target, err := s.resolveTarget()
	if err != nil {
		return 0, err
	}
	if target.readOnly {
		return 0, storage.ErrReadOnly
	}

	var (
		cas   gocbcore.Cas
		kvErr error
	)
	casGuarded := wOpts.Cas != 0
	flags := flagsForValue(value)
	if casGuarded {
		cas, kvErr = s.kv.Replace(
			ctx, target.agent, target.scope, target.collection,
			fullKey, value, flags, expiry, gocbcore.Cas(wOpts.Cas),
		)
	} else {
		cas, kvErr = s.kv.Set(
			ctx, target.agent, target.scope, target.collection,
			fullKey, value, flags, expiry,
		)
	}
	mappedErr := mapKVError(kvErr, "set", casGuarded)
	if recordMetric {
		s.metrics.set.record(time.Since(start), mappedErr)
	}
	if mappedErr != nil {
		return 0, mappedErr
	}
	return uint64(cas), nil
}

func (s *CBStorage) sleepBackoff(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(storage.JitterDuration(d))
	defer timer.Stop()
	select {
	case <-s.rootCtx.Done():
		return storage.ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (s *CBStorage) prepareUpdate(
	ctx context.Context, ns, key string, fn storage.UpdateFunc, opts []storage.WriteOption,
) (context.Context, storage.WriteOptions, error) {
	if s == nil {
		return nil, storage.WriteOptions{}, storage.ErrDisabled
	}
	if fn == nil {
		return nil, storage.WriteOptions{}, fmt.Errorf("%w: update callback cannot be nil", storage.ErrInvalidOption)
	}
	ctx, err := s.ensureContext(ctx)
	if err != nil {
		return nil, storage.WriteOptions{}, err
	}
	if _, err := storage.BuildFullKey(s.groupName(), ns, key); err != nil {
		return nil, storage.WriteOptions{}, err
	}
	wOpts, err := storage.ResolveWriteOptions(opts)
	if err != nil {
		return nil, storage.WriteOptions{}, err
	}
	if _, err := ttlToCouchbaseExpiry(wOpts.TTL, s.now()); err != nil {
		return nil, storage.WriteOptions{}, err
	}
	target, err := s.resolveTarget()
	if err != nil {
		return nil, storage.WriteOptions{}, err
	}
	if target.readOnly {
		return nil, storage.WriteOptions{}, storage.ErrReadOnly
	}
	return ctx, wOpts, nil
}

func (s *CBStorage) update(
	ctx context.Context, ns, key string, fn storage.UpdateFunc, opts ...storage.WriteOption,
) (*storage.Entry, error) {
	ctx, wOpts, err := s.prepareUpdate(ctx, ns, key, fn, opts)
	if err != nil {
		return nil, err
	}
	start := time.Now()

	delay := storageCasRetryBaseDelay
	for attempt := range wOpts.MaxCASRetries {
		cur, getErr := s.get(ctx, ns, key, false)
		if getErr != nil {
			if !errors.Is(getErr, storage.ErrNotFound) {
				s.metrics.update.record(time.Since(start), getErr)
				return nil, getErr
			}
			cur = &storage.Entry{Key: key, Exists: false, ObservedAt: s.now()}
		}

		// Snapshot CAS/existence/value before invoking fn so mutating cur inside fn cannot bypass CAS or corrupt no-op returns.
		existed := cur.Exists
		origCas := cur.Cas
		origVal := bytes.Clone(cur.Value)
		origObservedAt := cur.ObservedAt
		if wOpts.Cas != 0 && (!existed || origCas != wOpts.Cas) {
			s.metrics.update.record(time.Since(start), storage.ErrCASMismatch)
			return nil, storage.ErrCASMismatch
		}
		if existed && origCas == 0 {
			s.metrics.update.record(time.Since(start), storage.ErrCASMismatch)
			return nil, storage.ErrCASMismatch
		}

		nextVal, write, fnErr := fn(cur)
		if fnErr != nil {
			s.metrics.update.record(time.Since(start), fnErr)
			return nil, fnErr
		}
		if !write {
			s.metrics.update.record(time.Since(start), nil)
			return &storage.Entry{
				Key:        key,
				Value:      origVal,
				Cas:        origCas,
				Exists:     existed,
				ObservedAt: origObservedAt,
			}, nil
		}

		newCas, retry, writeErr := s.writeUpdateAttempt(ctx, ns, key, existed, origCas, wOpts, nextVal)
		if retry {
			if attempt+1 < wOpts.MaxCASRetries {
				if sErr := s.sleepBackoff(ctx, delay); sErr != nil {
					s.metrics.update.record(time.Since(start), sErr)
					return nil, sErr
				}
				delay = min(delay*2, storageCasRetryMaxDelay)
			}
			continue
		}

		s.metrics.update.record(time.Since(start), writeErr)
		if writeErr != nil {
			return nil, writeErr
		}
		return &storage.Entry{
			Key:        key,
			Value:      bytes.Clone(nextVal),
			Cas:        newCas,
			Exists:     true,
			ObservedAt: s.now(),
		}, nil
	}

	s.metrics.update.record(time.Since(start), storage.ErrMaxCASRetries)
	return nil, storage.ErrMaxCASRetries
}

func (s *CBStorage) writeUpdateAttempt(
	ctx context.Context,
	ns, key string,
	existed bool,
	origCas uint64,
	wOpts storage.WriteOptions,
	nextVal []byte,
) (uint64, bool, error) {
	if !existed {
		newCas, err := s.create(ctx, ns, key, nextVal, false, storage.WithTTL(wOpts.TTL))
		if errors.Is(err, storage.ErrAlreadyExists) {
			if wOpts.Cas != 0 {
				return 0, false, storage.ErrCASMismatch
			}
			return 0, true, nil
		}
		return newCas, false, err
	}

	newCas, err := s.set(ctx, ns, key, nextVal, false, storage.WithCAS(origCas), storage.WithTTL(wOpts.TTL))
	if errors.Is(err, storage.ErrCASMismatch) || errors.Is(err, storage.ErrNotFound) {
		if wOpts.Cas != 0 {
			return 0, false, storage.ErrCASMismatch
		}
		return 0, true, nil
	}
	return newCas, false, err
}

func (s *CBStorage) deleteKey(ctx context.Context, ns, key string, opts ...storage.WriteOption) error {
	if s == nil {
		return storage.ErrDisabled
	}
	start := time.Now()
	ctx, err := s.ensureContext(ctx)
	if err != nil {
		return err
	}
	fullKey, err := storage.BuildFullKey(s.groupName(), ns, key)
	if err != nil {
		return err
	}
	wOpts, err := storage.ResolveWriteOptions(opts)
	if err != nil {
		return err
	}
	if wOpts.TTL != 0 {
		return fmt.Errorf("%w: WithTTL is not valid for Delete", storage.ErrInvalidOption)
	}
	target, err := s.resolveTarget()
	if err != nil {
		return err
	}
	if target.readOnly {
		return storage.ErrReadOnly
	}

	casGuarded := wOpts.Cas != 0
	kvErr := s.kv.Delete(ctx, target.agent, target.scope, target.collection, fullKey, gocbcore.Cas(wOpts.Cas))
	mappedErr := mapKVError(kvErr, "delete", casGuarded)
	s.metrics.del.record(time.Since(start), mappedErr)
	return mappedErr
}

type cbStorageWatcher struct {
	mu           sync.Mutex
	parent       *CBStorage
	ns           string
	key          string
	pollInterval time.Duration
	events       chan storage.WatchEvent
	done         chan struct{}
	cancel       context.CancelFunc
	closed       bool
}

func (w *cbStorageWatcher) Events() <-chan storage.WatchEvent {
	return w.events
}

func (w *cbStorageWatcher) Close() {
	w.stop(true)
	<-w.done
}

func (w *cbStorageWatcher) stop(unregister bool) {
	w.mu.Lock()
	if !w.closed {
		w.closed = true
		w.cancel()
		close(w.events)
		w.parent.activeWatchers.Add(-1)
	}
	w.mu.Unlock()

	if unregister {
		w.parent.unregisterWatcher(w)
	}
}

func (w *cbStorageWatcher) deliver(ev storage.WatchEvent) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return
	}
	// Never let a transient error evict an unread state/delete event from the buffer.
	if ev.Err != nil {
		select {
		case w.events <- ev:
		default:
		}
		return
	}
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

func (s *CBStorage) unregisterWatcher(w *cbStorageWatcher) {
	s.mu.Lock()
	delete(s.watchers, w)
	s.mu.Unlock()
}

type watchBaseline struct {
	exists bool
	cas    uint64
}

func (s *CBStorage) watch(ctx context.Context, ns, key string, opts ...storage.WatchOption) (storage.Watcher, error) {
	if s == nil {
		return nil, storage.ErrDisabled
	}
	ctx, err := s.ensureContext(ctx)
	if err != nil {
		return nil, err
	}
	if _, err := storage.BuildFullKey(s.groupName(), ns, key); err != nil {
		return nil, err
	}
	wOpts, err := storage.ResolveWatchOptions(s.defaultWatchInterval(), opts)
	if err != nil {
		return nil, err
	}
	if _, err := s.resolveTarget(); err != nil {
		return nil, err
	}

	// Fast-path guard before issuing a baseline KV RPC when already closed or at watcher capacity.
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, storage.ErrClosed
	}
	maxW := s.maxWatchers()
	if maxW > 0 && len(s.watchers) >= maxW {
		s.mu.Unlock()
		return nil, storage.ErrTooManyWatchers
	}
	s.mu.Unlock()

	// Capture initial baseline synchronously before returning so mutations
	// strictly after Watch() returns are never missed when EmitInitial is false.
	initEntry, initExists, pollErr := s.pollKeyOnce(ctx, ns, key)
	if pollErr != nil {
		return nil, pollErr
	}
	baseline := watchBaseline{exists: initExists}
	if initExists && initEntry != nil {
		baseline.cas = initEntry.Cas
	}

	watchCtx, watchCancel := context.WithCancel(ctx)
	w := &cbStorageWatcher{
		parent:       s,
		ns:           ns,
		key:          key,
		pollInterval: wOpts.PollInterval,
		events:       make(chan storage.WatchEvent, 1),
		done:         make(chan struct{}),
		cancel:       watchCancel,
	}
	if wOpts.EmitInitial {
		if initExists && initEntry != nil {
			w.events <- storage.WatchEvent{Entry: *initEntry}
		} else {
			w.events <- storage.WatchEvent{
				Entry:   storage.Entry{Key: key, ObservedAt: s.now()},
				Deleted: true,
			}
		}
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		watchCancel()
		close(w.done)
		return nil, storage.ErrClosed
	}
	if maxW > 0 && len(s.watchers) >= maxW {
		s.mu.Unlock()
		watchCancel()
		close(w.done)
		return nil, storage.ErrTooManyWatchers
	}
	s.watchers[w] = struct{}{}
	s.activeWatchers.Add(1)
	s.wg.Add(1)
	s.mu.Unlock()

	go s.runWatchLoop(watchCtx, w, baseline)
	return w, nil
}

func (s *CBStorage) pollKeyOnce(ctx context.Context, ns, key string) (*storage.Entry, bool, error) {
	pollCtx, cancel := context.WithTimeout(ctx, storageWatchPollTimeout)
	stopRoot := context.AfterFunc(s.rootCtx, cancel)
	defer func() {
		stopRoot()
		cancel()
	}()

	start := time.Now()
	entry, err := s.get(pollCtx, ns, key, false)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			s.metrics.watchPoll.record(time.Since(start), nil)
			return nil, false, nil
		}
		if s.rootCtx.Err() != nil {
			return nil, false, storage.ErrClosed
		}
		if ctx.Err() == nil && !errors.Is(err, storage.ErrClosed) {
			s.metrics.watchPoll.record(time.Since(start), err)
		}
		return nil, false, err
	}
	s.metrics.watchPoll.record(time.Since(start), nil)
	return entry, true, nil
}

func (s *CBStorage) emitWatchState(w *cbStorageWatcher, entry *storage.Entry, exists bool) {
	if exists && entry != nil {
		w.deliver(storage.WatchEvent{Entry: *entry})
		return
	}
	w.deliver(storage.WatchEvent{
		Entry:   storage.Entry{Key: w.key, ObservedAt: s.now()},
		Deleted: true,
	})
}

func (s *CBStorage) pollWatchStep(watchCtx context.Context, w *cbStorageWatcher, state *watchBaseline) (terminal bool, hadErr bool) {
	entry, exists, err := s.pollKeyOnce(watchCtx, w.ns, w.key)
	if err != nil {
		if watchCtx.Err() != nil || s.rootCtx.Err() != nil ||
			errors.Is(err, storage.ErrClosed) || errors.Is(err, storage.ErrDisabled) {
			return true, false
		}
		w.deliver(storage.WatchEvent{Err: err, Entry: storage.Entry{Key: w.key, ObservedAt: s.now()}})
		return false, true
	}

	var cas uint64
	if exists && entry != nil {
		cas = entry.Cas
	}
	if exists != state.exists || (exists && cas != state.cas) {
		state.exists = exists
		state.cas = cas
		s.emitWatchState(w, entry, exists)
	}
	return false, false
}

func (s *CBStorage) runWatchLoop(watchCtx context.Context, w *cbStorageWatcher, baseline watchBaseline) {
	defer close(w.done)
	defer s.wg.Done()
	defer w.stop(true)

	state := baseline
	delay := w.pollInterval
	maxDelay := max(storageWatchMaxErrorBackoff, w.pollInterval)

	timer := time.NewTimer(storage.JitterDuration(delay))
	defer timer.Stop()

	for {
		select {
		case <-s.rootCtx.Done():
			return
		case <-watchCtx.Done():
			return
		case <-timer.C:
			if watchCtx.Err() != nil || s.rootCtx.Err() != nil {
				return
			}
			terminal, hadErr := s.pollWatchStep(watchCtx, w, &state)
			if terminal {
				return
			}
			if hadErr {
				delay = min(delay*2, maxDelay)
			} else {
				delay = w.pollInterval
			}
			timer.Reset(storage.JitterDuration(delay))
		}
	}
}
