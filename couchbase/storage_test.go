package couchbase

import (
	"bytes"
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/storage"
	"github.com/couchbase/gocbcore/v10"
)

type fakeStorageClient struct {
	Client
	agent     *gocbcore.Agent
	metaAgent *gocbcore.Agent
}

func (f *fakeStorageClient) GetAgent() *gocbcore.Agent     { return f.agent }
func (f *fakeStorageClient) GetMetaAgent() *gocbcore.Agent { return f.metaAgent }

type fakeKVRecord struct {
	agent      *gocbcore.Agent
	scope      string
	collection string
	value      []byte
	cas        gocbcore.Cas
	flags      uint32
	expiry     uint32
}

type fakeStorageKVOps struct {
	mu           sync.Mutex
	docs         map[string]fakeKVRecord
	nextCas      uint64
	lastScope    string
	lastColl     string
	lastAgent    *gocbcore.Agent
	lastKey      string
	failGetOnce  atomic.Bool
	getErrCh     chan struct{}
	blockGetCh   chan struct{}
	getStartedCh chan struct{}
	casFailCount atomic.Int32
}

func newFakeStorageKVOps() *fakeStorageKVOps {
	return &fakeStorageKVOps{
		docs:     make(map[string]fakeKVRecord),
		getErrCh: make(chan struct{}, 4),
	}
}

func (f *fakeStorageKVOps) Get(
	ctx context.Context, agent *gocbcore.Agent, scope, collection string, id []byte,
) (*gocbcore.GetResult, error) {
	if f.blockGetCh != nil {
		if f.getStartedCh != nil {
			select {
			case f.getStartedCh <- struct{}{}:
			default:
			}
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-f.blockGetCh:
		}
	}
	if f.failGetOnce.Swap(false) {
		select {
		case f.getErrCh <- struct{}{}:
		default:
		}
		return nil, errors.New("transient kv timeout")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastAgent, f.lastScope, f.lastColl, f.lastKey = agent, scope, collection, string(id)
	rec, ok := f.docs[string(id)]
	if !ok {
		return nil, gocbcore.ErrDocumentNotFound
	}
	return &gocbcore.GetResult{Value: bytes.Clone(rec.value), Cas: rec.cas}, nil
}

func (f *fakeStorageKVOps) Add(
	_ context.Context, agent *gocbcore.Agent, scope, collection string, id, value []byte, flags, expiry uint32,
) (gocbcore.Cas, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastAgent, f.lastScope, f.lastColl, f.lastKey = agent, scope, collection, string(id)
	if _, ok := f.docs[string(id)]; ok {
		return 0, gocbcore.ErrDocumentExists
	}
	f.nextCas++
	cas := gocbcore.Cas(f.nextCas)
	f.docs[string(id)] = fakeKVRecord{
		agent: agent, scope: scope, collection: collection,
		value: bytes.Clone(value), cas: cas, flags: flags, expiry: expiry,
	}
	return cas, nil
}

func (f *fakeStorageKVOps) Set(
	_ context.Context, agent *gocbcore.Agent, scope, collection string, id, value []byte, flags, expiry uint32,
) (gocbcore.Cas, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastAgent, f.lastScope, f.lastColl, f.lastKey = agent, scope, collection, string(id)
	f.nextCas++
	cas := gocbcore.Cas(f.nextCas)
	f.docs[string(id)] = fakeKVRecord{
		agent: agent, scope: scope, collection: collection,
		value: bytes.Clone(value), cas: cas, flags: flags, expiry: expiry,
	}
	return cas, nil
}

func (f *fakeStorageKVOps) Replace(
	_ context.Context, agent *gocbcore.Agent, scope, collection string, id, value []byte, flags, expiry uint32, cas gocbcore.Cas,
) (gocbcore.Cas, error) {
	if f.casFailCount.Add(-1) >= 0 {
		return 0, gocbcore.ErrCasMismatch
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastAgent, f.lastScope, f.lastColl, f.lastKey = agent, scope, collection, string(id)
	cur, ok := f.docs[string(id)]
	if !ok {
		return 0, gocbcore.ErrDocumentNotFound
	}
	if cur.cas != cas {
		return 0, gocbcore.ErrCasMismatch
	}
	f.nextCas++
	next := gocbcore.Cas(f.nextCas)
	f.docs[string(id)] = fakeKVRecord{
		agent: agent, scope: scope, collection: collection,
		value: bytes.Clone(value), cas: next, flags: flags, expiry: expiry,
	}
	return next, nil
}

func (f *fakeStorageKVOps) Delete(
	_ context.Context, agent *gocbcore.Agent, scope, collection string, id []byte, cas gocbcore.Cas,
) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastAgent, f.lastScope, f.lastColl, f.lastKey = agent, scope, collection, string(id)
	cur, ok := f.docs[string(id)]
	if !ok {
		return gocbcore.ErrDocumentNotFound
	}
	if cas != 0 && cur.cas != cas {
		return gocbcore.ErrCasMismatch
	}
	delete(f.docs, string(id))
	return nil
}

func TestCBStorageTargetResolutionAndExpiry(t *testing.T) {
	srcAgent := &gocbcore.Agent{}
	metaAgent := &gocbcore.Agent{}
	now := time.Date(2026, 12, 13, 19, 0, 0, 0, time.UTC)

	if exp, err := ttlToCouchbaseExpiry(0, now); err != nil || exp != 0 {
		t.Fatalf("expected 0 expiry, got %d err=%v", exp, err)
	}
	if exp, err := ttlToCouchbaseExpiry(250*time.Millisecond, now); err != nil || exp != 1 {
		t.Fatalf("expected 1s rounded expiry, got %d err=%v", exp, err)
	}
	if exp, err := ttlToCouchbaseExpiry(45*time.Second, now); err != nil || exp != 45 {
		t.Fatalf("expected 45s expiry, got %d err=%v", exp, err)
	}
	if exp, err := ttlToCouchbaseExpiry(40*24*time.Hour, now); err != nil || exp != uint32(now.Unix()+40*24*3600) {
		t.Fatalf("expected absolute expiry, got %d err=%v", exp, err)
	}
	if _, err := ttlToCouchbaseExpiry(-time.Second, now); !errors.Is(err, storage.ErrInvalidOption) {
		t.Fatalf("expected ErrInvalidOption, got %v", err)
	}
	// Huge TTL (MaxInt64) must NOT overflow into 1s expiry!
	if _, err := ttlToCouchbaseExpiry(time.Duration(math.MaxInt64), now); !errors.Is(err, storage.ErrInvalidOption) {
		t.Fatalf("expected ErrInvalidOption for MaxInt64 TTL, got %v", err)
	}

	// Auto prefers metaAgent when available and inherits Metadata.ReadOnly only when Metadata.Type == couchbase.
	cfg := &config.Dcp{
		Metadata: config.Metadata{
			Type:     config.MetadataTypeCouchbase,
			ReadOnly: true,
			Config:   map[string]string{"bucket": "meta-bkt", "scope": "meta_s", "collection": "meta_c"},
		},
		Storage: config.Storage{Target: config.StorageTargetAuto},
	}
	st := NewCBStorage(&fakeStorageClient{agent: srcAgent, metaAgent: metaAgent}, cfg)
	defer st.Close()
	tgt, err := st.resolveTarget()
	if err != nil || tgt.agent != metaAgent || tgt.scope != "meta_s" || tgt.collection != "meta_c" || !tgt.readOnly {
		t.Fatalf("unexpected auto/meta target: %+v err=%v", tgt, err)
	}

	// File metadata + ReadOnly=true + Couchbase membership (metaAgent != nil) must NOT block storage writes.
	cfgFileMeta := cfg.Clone()
	cfgFileMeta.Metadata.Type = config.MetadataTypeFile
	stFile := NewCBStorage(&fakeStorageClient{agent: srcAgent, metaAgent: metaAgent}, cfgFileMeta)
	defer stFile.Close()
	tgt, err = stFile.resolveTarget()
	if err != nil || tgt.readOnly {
		t.Fatalf("expected writable storage when metadata.type=file, got %+v err=%v", tgt, err)
	}

	// Auto falls back to source agent when metaAgent is nil.
	stSrc := NewCBStorage(&fakeStorageClient{agent: srcAgent, metaAgent: nil}, cfg)
	defer stSrc.Close()
	tgt, err = stSrc.resolveTarget()
	if err != nil || tgt.agent != srcAgent || tgt.scope != config.DefaultScopeName || tgt.collection != config.DefaultCollectionName || tgt.readOnly {
		t.Fatalf("unexpected auto/source fallback target: %+v err=%v", tgt, err)
	}

	// Explicit storage.readOnly enforces read-only even on source target.
	cfgSrc := cfg.Clone()
	cfgSrc.Storage.Target = config.StorageTargetSource
	cfgSrc.Storage.Scope = "custom_s"
	cfgSrc.Storage.Collection = "custom_c"
	cfgSrc.Storage.ReadOnly = true
	stExplicit := NewCBStorage(&fakeStorageClient{agent: srcAgent, metaAgent: metaAgent}, cfgSrc)
	defer stExplicit.Close()
	tgt, err = stExplicit.resolveTarget()
	if err != nil || tgt.agent != srcAgent || tgt.scope != "custom_s" || tgt.collection != "custom_c" || !tgt.readOnly {
		t.Fatalf("unexpected explicit source target: %+v err=%v", tgt, err)
	}

	// Invalid target returns ErrInvalidOption (does not silently fall back).
	cfgBad := cfg.Clone()
	cfgBad.Storage.Target = "bogus"
	stBad := NewCBStorage(&fakeStorageClient{agent: srcAgent}, cfgBad)
	defer stBad.Close()
	if _, err = stBad.resolveTarget(); !errors.Is(err, storage.ErrInvalidOption) {
		t.Fatalf("expected ErrInvalidOption for invalid target, got %v", err)
	}

	// Error mapping checks (including Couchbase KEY_EEXISTS -> ErrCASMismatch on CAS-guarded set/delete).
	if !errors.Is(mapKVError(gocbcore.ErrShutdown, "get", false), storage.ErrClosed) {
		t.Fatal("expected ErrShutdown to map to storage.ErrClosed")
	}
	if !errors.Is(mapKVError(gocbcore.ErrValueTooLarge, "set", false), storage.ErrValueTooLarge) {
		t.Fatal("expected ErrValueTooLarge to map to storage.ErrValueTooLarge")
	}
	if !errors.Is(mapKVError(gocbcore.ErrDocumentExists, "set", true), storage.ErrCASMismatch) {
		t.Fatal("expected CAS-guarded ErrDocumentExists on set to map to storage.ErrCASMismatch")
	}
	if !errors.Is(mapKVError(gocbcore.ErrDocumentExists, "delete", true), storage.ErrCASMismatch) {
		t.Fatal("expected CAS-guarded ErrDocumentExists on delete to map to storage.ErrCASMismatch")
	}
	if !errors.Is(mapKVError(gocbcore.ErrDocumentExists, "create", false), storage.ErrAlreadyExists) {
		t.Fatal("expected ErrDocumentExists on create to map to storage.ErrAlreadyExists")
	}

	// Non-default scope with _default collection is rejected defensively in resolveTarget.
	cfgBadScope := cfg.Clone()
	cfgBadScope.Storage.Target = config.StorageTargetSource
	cfgBadScope.Storage.Scope = "custom_s"
	cfgBadScope.Storage.Collection = ""
	stBadScope := NewCBStorage(&fakeStorageClient{agent: srcAgent}, cfgBadScope)
	defer stBadScope.Close()
	if _, err = stBadScope.resolveTarget(); !errors.Is(err, storage.ErrInvalidOption) {
		t.Fatalf("expected ErrInvalidOption for non-default scope + _default collection, got %v", err)
	}

	// Typed-nil *CBStorage returns ErrDisabled on all Storage methods without panicking.
	var typedNil *CBStorage
	typedNil.Close()
	if typedNil.SnapshotMetrics().ActiveWatchers != 0 {
		t.Fatal("expected 0 watchers on nil CBStorage")
	}
	if _, err = typedNil.Namespace("ns"); !errors.Is(err, storage.ErrDisabled) {
		t.Fatalf("expected ErrDisabled on nil Namespace, got %v", err)
	}
	if _, err = typedNil.Get(context.Background(), "k"); !errors.Is(err, storage.ErrDisabled) {
		t.Fatalf("expected ErrDisabled on nil Get, got %v", err)
	}
	if _, err = typedNil.Create(context.Background(), "k", []byte("v")); !errors.Is(err, storage.ErrDisabled) {
		t.Fatalf("expected ErrDisabled on nil Create, got %v", err)
	}
	if _, err = typedNil.Set(context.Background(), "k", []byte("v")); !errors.Is(err, storage.ErrDisabled) {
		t.Fatalf("expected ErrDisabled on nil Set, got %v", err)
	}
	if _, err = typedNil.Update(context.Background(), "k", func(c *storage.Entry) ([]byte, bool, error) { return c.Value, false, nil }); !errors.Is(err, storage.ErrDisabled) {
		t.Fatalf("expected ErrDisabled on nil Update, got %v", err)
	}
	if err = typedNil.Delete(context.Background(), "k"); !errors.Is(err, storage.ErrDisabled) {
		t.Fatalf("expected ErrDisabled on nil Delete, got %v", err)
	}
	if _, err = typedNil.Watch(context.Background(), "k"); !errors.Is(err, storage.ErrDisabled) {
		t.Fatalf("expected ErrDisabled on nil Watch, got %v", err)
	}

	cfgDis := cfg.Clone()
	cfgDis.Storage.Disabled = true
	stDis := NewCBStorage(&fakeStorageClient{agent: srcAgent}, cfgDis)
	if _, err = stDis.Get(context.Background(), "k"); !errors.Is(err, storage.ErrDisabled) {
		t.Fatalf("expected ErrDisabled, got %v", err)
	}

	stNil := NewCBStorage(&fakeStorageClient{}, &config.Dcp{})
	if _, err = stNil.Get(context.Background(), "k"); !errors.Is(err, storage.ErrNotConnected) {
		t.Fatalf("expected ErrNotConnected, got %v", err)
	}
}

func TestCBStorageCRUDCASUpdateWatchAndMetrics(t *testing.T) {
	agent := &gocbcore.Agent{}
	kv := newFakeStorageKVOps()
	cfg := &config.Dcp{
		Dcp: config.ExternalDcp{
			Group: config.DCPGroup{Name: "bq-prod"},
		},
		Storage: config.Storage{
			Target:               config.StorageTargetSource,
			DefaultWatchInterval: 50 * time.Millisecond,
			MaxValueSizeBytes:    256,
			MaxWatchers:          2,
		},
	}
	st := NewCBStorage(&fakeStorageClient{agent: agent}, cfg)
	st.kv = kv
	defer st.Close()

	ns, err := st.Namespace("bigquery")
	if err != nil {
		t.Fatalf("Namespace failed: %v", err)
	}
	ctx := context.Background()

	// Create JSON doc -> JSON flags; binary doc -> binary flags.
	cas1, err := ns.Create(ctx, "merge_state", []byte(`{"last":1}`), storage.WithTTL(30*time.Second))
	if err != nil || cas1 == 0 {
		t.Fatalf("Create failed: cas=%d err=%v", cas1, err)
	}
	if kv.lastKey != "_connector:cbgo:_state:g.bq-prod:n.bigquery:merge_state" {
		t.Fatalf("unexpected full KV key: %q", kv.lastKey)
	}
	if !helpers.HasMetadataPrefix([]byte(kv.lastKey)) {
		t.Fatalf("expected key %q to match HasMetadataPrefix", kv.lastKey)
	}
	if kv.docs[kv.lastKey].expiry != 30 || kv.docs[kv.lastKey].flags != helpers.JSONFlags {
		t.Fatalf("unexpected doc metadata: %+v", kv.docs[kv.lastKey])
	}

	if _, err = ns.Create(ctx, "raw_bin", []byte("not-json")); err != nil {
		t.Fatalf("Create raw_bin failed: %v", err)
	}
	if kv.docs[kv.lastKey].flags != couchbaseBinaryCommonFlags {
		t.Fatalf("expected binary flags for non-JSON value, got %#x", kv.docs[kv.lastKey].flags)
	}

	// Update retries past one transient ErrCasMismatch without polluting set/create metrics,
	// and mutating cur.Cas inside callback cannot bypass CAS.
	kv.casFailCount.Store(1)
	entry, err := ns.Update(ctx, "merge_state", func(cur *storage.Entry) ([]byte, bool, error) {
		if !cur.Exists {
			t.Fatal("expected existing entry in Update")
		}
		cur.Cas = 0 // must not downgrade Replace to unconditional Set!
		return []byte(`{"last":2}`), true, nil
	})
	if err != nil || string(entry.Value) != `{"last":2}` || entry.Cas <= cas1 {
		t.Fatalf("Update failed: entry=%+v err=%v", entry, err)
	}
	midSnap := st.SnapshotMetrics()
	if midSnap.Ops["set"].SuccessTotal != 0 || midSnap.Ops["set"].ErrorTotal != 0 {
		t.Fatalf("Update should not double-count into set metrics: %+v", midSnap.Ops["set"])
	}
	if midSnap.Ops["update"].SuccessTotal != 1 || midSnap.Ops["update"].ErrorTotal != 0 {
		t.Fatalf("unexpected update metrics: %+v", midSnap.Ops["update"])
	}

	// Synchronous initial baseline: EmitInitial=false must still deliver immediate post-Watch mutation!
	watcherNoInit, err := ns.Watch(ctx, "merge_state", storage.WithPollInterval(50*time.Millisecond), storage.WithEmitInitial(false))
	if err != nil {
		t.Fatalf("Watch(EmitInitial=false) failed: %v", err)
	}
	if _, err = ns.Set(ctx, "merge_state", []byte(`{"last":3}`)); err != nil {
		t.Fatalf("Set immediately after Watch failed: %v", err)
	}
	select {
	case ev := <-watcherNoInit.Events():
		if ev.Err != nil || ev.Deleted || string(ev.Entry.Value) != `{"last":3}` {
			t.Fatalf("expected immediate mutation event, got %+v", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for immediate post-Watch mutation")
	}
	watcherNoInit.Close()

	// Value size limit, WithCAS(0), Update immutability on write=false, and ErrMaxCASRetries.
	if _, err = ns.Set(ctx, "too_big", make([]byte, 257)); !errors.Is(err, storage.ErrValueTooLarge) {
		t.Fatalf("expected ErrValueTooLarge, got %v", err)
	}
	if _, err = ns.Set(ctx, "merge_state", []byte(`{"last":2}`), storage.WithCAS(0)); !errors.Is(err, storage.ErrInvalidOption) {
		t.Fatalf("expected ErrInvalidOption for WithCAS(0), got %v", err)
	}
	unmod, err := ns.Update(ctx, "merge_state", func(cur *storage.Entry) ([]byte, bool, error) {
		cur.Value[0] = 'X'
		return nil, false, nil
	})
	if err != nil || string(unmod.Value) != `{"last":3}` {
		t.Fatalf("expected unmodified value on write=false, got %+v err=%v", unmod, err)
	}
	kv.casFailCount.Store(3)
	if _, err = ns.Update(ctx, "merge_state", func(_ *storage.Entry) ([]byte, bool, error) {
		return []byte(`{"last":99}`), true, nil
	}, storage.WithMaxCASRetries(2)); !errors.Is(err, storage.ErrMaxCASRetries) {
		t.Fatalf("expected ErrMaxCASRetries, got %v", err)
	}
	kv.casFailCount.Store(0)

	// Read-only Update rejects immediately without calling fn or polluting update error metrics.
	roCfg := cfg.Clone()
	roCfg.Storage.ReadOnly = true
	stRO := NewCBStorage(&fakeStorageClient{agent: agent}, roCfg)
	stRO.kv = kv
	defer stRO.Close()
	roFnCalled := false
	if _, err = stRO.Update(ctx, "merge_state", func(_ *storage.Entry) ([]byte, bool, error) {
		roFnCalled = true
		return nil, false, nil
	}); !errors.Is(err, storage.ErrReadOnly) || roFnCalled {
		t.Fatalf("expected immediate ErrReadOnly on read-only Update: err=%v fnCalled=%v", err, roFnCalled)
	}
	if stRO.SnapshotMetrics().Ops["update"].ErrorTotal != 0 {
		t.Fatalf("precondition ErrReadOnly should not increment update error metric: %+v", stRO.SnapshotMetrics().Ops["update"])
	}

	// Start KV CAS watch with EmitInitial=true and deterministically verify transient errors
	// do not evict unread state events.
	watcher, err := ns.Watch(ctx, "merge_state", storage.WithPollInterval(50*time.Millisecond), storage.WithEmitInitial(true))
	if err != nil {
		t.Fatalf("Watch failed: %v", err)
	}
	// Do NOT drain initial event yet; force a transient poll error and wait for it to actually execute.
	kv.failGetOnce.Store(true)
	select {
	case <-kv.getErrCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for watch loop to execute transient poll error")
	}

	select {
	case ev := <-watcher.Events():
		if ev.Err != nil || ev.Deleted || string(ev.Entry.Value) != `{"last":3}` {
			t.Fatalf("transient error evicted unread state event: got %+v", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for preserved initial watch event")
	}

	// Verify MaxWatchers limit (MaxWatchers=2; watcher is #1) and watch context cancellation.
	wCtx, wCancel := context.WithCancel(ctx)
	w2, err := ns.Watch(wCtx, "other_key")
	if err != nil {
		t.Fatalf("second Watch failed: %v", err)
	}
	pollsBefore := st.SnapshotMetrics().Ops["watch_poll"].SuccessTotal + st.SnapshotMetrics().Ops["watch_poll"].ErrorTotal
	if _, err = ns.Watch(ctx, "third_key"); !errors.Is(err, storage.ErrTooManyWatchers) {
		t.Fatalf("expected ErrTooManyWatchers, got %v", err)
	}
	pollsAfter := st.SnapshotMetrics().Ops["watch_poll"].SuccessTotal + st.SnapshotMetrics().Ops["watch_poll"].ErrorTotal
	if pollsAfter != pollsBefore {
		t.Fatalf("fast-path ErrTooManyWatchers should not issue a baseline KV poll: before=%d after=%d", pollsBefore, pollsAfter)
	}
	wCancel()
	select {
	case _, open := <-w2.Events():
		if open {
			t.Fatal("expected w2 events channel to close on ctx cancellation")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for w2 close on ctx cancel")
	}

	// Delete key -> watcher observes ErrNotFound and emits Deleted=true.
	if err = ns.Delete(ctx, "merge_state"); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	select {
	case ev := <-watcher.Events():
		if ev.Err != nil || !ev.Deleted {
			t.Fatalf("expected watch delete event, got %+v", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for watch delete event")
	}

	st.Close()
	if st.SnapshotMetrics().ActiveWatchers != 0 {
		t.Fatalf("expected 0 active watchers after Close, got %d", st.SnapshotMetrics().ActiveWatchers)
	}
	if _, err = ns.Get(ctx, "merge_state"); !errors.Is(err, storage.ErrClosed) {
		t.Fatalf("expected ErrClosed after Close, got %v", err)
	}

	// CBStorage.Close() immediately cancels an in-flight baseline Watch poll.
	blockingKV := newFakeStorageKVOps()
	blockingKV.blockGetCh = make(chan struct{})
	blockingKV.getStartedCh = make(chan struct{}, 1)
	stBlock := NewCBStorage(&fakeStorageClient{agent: agent}, cfg)
	stBlock.kv = blockingKV
	watchErrCh := make(chan error, 1)
	go func() {
		_, wErr := stBlock.Watch(context.Background(), "blocked_key")
		watchErrCh <- wErr
	}()
	select {
	case <-blockingKV.getStartedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for baseline Watch poll to start")
	}
	stBlock.Close()
	select {
	case wErr := <-watchErrCh:
		if !errors.Is(wErr, storage.ErrClosed) {
			t.Fatalf("expected ErrClosed when Close aborts baseline Watch poll, got %v", wErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("CBStorage.Close() did not abort in-flight baseline Watch poll")
	}
}

func TestObserverSkipsMetadataPrefixBeforeEndTimeAndMetrics(t *testing.T) {
	pastEnd := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	cfg := &config.Dcp{
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
		Dcp: config.ExternalDcp{
			Mode:    config.DcpModeFinite,
			EndTime: &pastEnd,
		},
	}

	var (
		endReached atomic.Bool
		seqAdv     atomic.Int32
		nonDirty   atomic.Bool
	)
	obs := NewObserver(cfg, 0, 0, func(args models.ListenerArgs) {
		if adv, ok := args.Event.(models.DcpSeqNoAdvanced); ok {
			seqAdv.Add(1)
			if adv.NonDirty {
				nonDirty.Store(true)
			}
		}
	}, func(_ models.DcpStreamEndContext) {}, nil, nil).(*observer)
	obs.SetEndTimeReachedHandler(func(_ uint16) { endReached.Store(true) })
	obs.SnapshotMarker(models.DcpSnapshotMarker{StartSeqNo: 1, EndSeqNo: 10})

	// Storage mutation, deletion, and expiration with CAS=now (> pastEnd) must NOT trigger EndTime
	// and must NOT increment observer event counters.
	nowCas := uint64(time.Now().UnixNano())
	obs.Mutation(gocbcore.DcpMutation{
		Key:   []byte("_connector:cbgo:_state:g.grp:n.bigquery:merge_state"),
		Value: []byte(`{"last":1}`),
		SeqNo: 2,
		Cas:   nowCas,
	})
	obs.Deletion(gocbcore.DcpDeletion{
		Key:   []byte("_connector:cbgo:_state:g.grp:n.bigquery:merge_state"),
		SeqNo: 3,
		Cas:   nowCas,
	})
	obs.Expiration(gocbcore.DcpExpiration{
		Key:   []byte("_connector:cbgo:_state:g.grp:n.bigquery:merge_state"),
		SeqNo: 4,
		Cas:   nowCas,
	})
	if endReached.Load() {
		t.Fatal("internal storage doc triggered EndTime stream termination")
	}
	m := obs.GetMetrics()
	if m.TotalMutations != 0 || m.TotalDeletions != 0 || m.TotalExpirations != 0 {
		t.Fatalf("internal storage doc inflated observer metrics: %+v", m)
	}
	if seqAdv.Load() != 3 || !nonDirty.Load() {
		t.Fatalf("expected 3 NonDirty DcpSeqNoAdvanced offset advances, got count=%d nonDirty=%v", seqAdv.Load(), nonDirty.Load())
	}
}
