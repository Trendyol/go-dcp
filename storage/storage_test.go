package storage

import (
	"context"
	"errors"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/helpers"
)

type fakeProvider struct {
	s Storage
}

func (f fakeProvider) GetStorage() Storage { return f.s }

func TestKeyValidationBuildFullKeyAndOptions(t *testing.T) {
	full, err := BuildFullKey("bq-group", "bigquery", "merge/state-1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if string(full) != "_connector:cbgo:_state:g.bq-group:n.bigquery:merge/state-1" {
		t.Fatalf("unexpected full key: %q", string(full))
	}
	if !helpers.HasMetadataPrefix(full) {
		t.Fatalf("storage key %q must match helpers.HasMetadataPrefix", string(full))
	}

	// Verify injectivity: root "" vs Namespace("_"), empty vs "_" group, colon/percent escapes,
	// and go-dcp internal keys never collide.
	rootKey, err := BuildFullKey("mygroup", "", "merge_state")
	if err != nil {
		t.Fatalf("root namespace key failed: %v", err)
	}
	underscoreNSKey, err := BuildFullKey("mygroup", "_", "merge_state")
	if err != nil {
		t.Fatalf("underscore namespace key failed: %v", err)
	}
	if string(rootKey) == string(underscoreNSKey) {
		t.Fatalf("root namespace collided with Namespace(\"_\"): %q", string(rootKey))
	}
	if string(rootKey) != "_connector:cbgo:_state:g.mygroup:_:merge_state" ||
		string(underscoreNSKey) != "_connector:cbgo:_state:g.mygroup:n._:merge_state" {
		t.Fatalf("unexpected namespace encoding: root=%q underscore=%q", string(rootKey), string(underscoreNSKey))
	}

	emptyGrp, err := BuildFullKey("", "checkpoint", "0")
	if err != nil {
		t.Fatalf("empty group key failed: %v", err)
	}
	underscoreGrp, err := BuildFullKey("_", "checkpoint", "0")
	if err != nil {
		t.Fatalf("underscore group key failed: %v", err)
	}
	if string(emptyGrp) == string(underscoreGrp) {
		t.Fatalf("empty group collided with underscore group: %q", string(emptyGrp))
	}
	if string(emptyGrp) == "_connector:cbgo:state:checkpoint:0" || string(emptyGrp) == "_connector:cbgo:_state:checkpoint:0" {
		t.Fatalf("empty group key collided with internal checkpoint doc: %q", string(emptyGrp))
	}

	colonGrp, err := BuildFullKey("foo:state", "", "reset")
	if err != nil {
		t.Fatalf("colon group key failed: %v", err)
	}
	if string(colonGrp) != "_connector:cbgo:_state:g.foo%3Astate:_:reset" {
		t.Fatalf("unexpected colon group encoding: %q", string(colonGrp))
	}
	pctColonGrp, err := BuildFullKey("foo%3Astate", "", "reset")
	if err != nil {
		t.Fatalf("percent-escaped group key failed: %v", err)
	}
	if string(pctColonGrp) == string(colonGrp) {
		t.Fatalf("percent-escaped group collided with colon group: %q", string(pctColonGrp))
	}
	pct25Grp, err := BuildFullKey("foo%25bar", "", "k")
	if err != nil {
		t.Fatalf("percent-25 group key failed: %v", err)
	}
	pctGrp, err := BuildFullKey("foo%bar", "", "k")
	if err != nil {
		t.Fatalf("percent group key failed: %v", err)
	}
	if string(pct25Grp) == string(pctGrp) {
		t.Fatalf("percent encoding collision: %q", string(pctGrp))
	}
	plainGrp, err := BuildFullKey("foo", "state", "reset")
	if err != nil {
		t.Fatalf("plain group key failed: %v", err)
	}
	if string(colonGrp) == string(plainGrp) {
		t.Fatalf("cross-group key collision: %q", string(colonGrp))
	}

	// ValidateNamespacePath direct checks.
	if err = ValidateNamespacePath(""); err != nil {
		t.Fatalf("ValidateNamespacePath(\"\") failed: %v", err)
	}
	if err = ValidateNamespacePath("a/b/c"); err != nil {
		t.Fatalf("ValidateNamespacePath(\"a/b/c\") failed: %v", err)
	}
	for _, badPath := range []string{"/a", "a/", "a//b", "a/../b", "a/bad:seg"} {
		if err = ValidateNamespacePath(badPath); !errors.Is(err, ErrInvalidNamespace) {
			t.Errorf("ValidateNamespacePath(%q) expected ErrInvalidNamespace, got %v", badPath, err)
		}
	}

	// Reject invalid namespaces, dot segments, traversal, empty segments, control/UTF-8 groups, and oversized keys.
	for _, badNS := range []string{"", ".", "..", "bad:ns", "a/b", "bad ns"} {
		if err = ValidateNamespace(badNS); !errors.Is(err, ErrInvalidNamespace) {
			t.Errorf("ValidateNamespace(%q) expected ErrInvalidNamespace, got %v", badNS, err)
		}
	}
	for _, badKey := range []string{"", ".", "..", "../x", "a/../b", "/a", "a/", "a//b", "bad:key", "bad key"} {
		if _, err = BuildFullKey("g", "ns", badKey); !errors.Is(err, ErrInvalidKey) {
			t.Errorf("BuildFullKey(key=%q) expected ErrInvalidKey, got %v", badKey, err)
		}
	}
	for _, badGroup := range []string{"bad group", "bad\tgroup", "bad\x00group", "\xffbad"} {
		if _, err = BuildFullKey(badGroup, "ns", "k"); !errors.Is(err, ErrInvalidKey) {
			t.Errorf("BuildFullKey(group=%q) expected ErrInvalidKey, got %v", badGroup, err)
		}
	}
	// Exact 250-byte boundary accepted; 251-byte rejected.
	prefixOnly, err := BuildFullKey("g", "ns", "a")
	if err != nil {
		t.Fatalf("BuildFullKey prefix probe failed: %v", err)
	}
	exactKey := strings.Repeat("a", MaxCouchbaseKeyBytes-(len(prefixOnly)-1))
	exactFull, err := BuildFullKey("g", "ns", exactKey)
	if err != nil || len(exactFull) != MaxCouchbaseKeyBytes {
		t.Fatalf("expected exact %d-byte key to succeed, got len=%d err=%v", MaxCouchbaseKeyBytes, len(exactFull), err)
	}
	if _, err = BuildFullKey("g", "ns", exactKey+"a"); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("expected ErrInvalidKey for 251-byte key, got %v", err)
	}

	wOpts, err := ResolveWriteOptions([]WriteOption{WithCAS(42), WithTTL(5 * time.Second), WithMaxCASRetries(8)})
	if err != nil || wOpts.Cas != 42 || wOpts.TTL != 5*time.Second || wOpts.MaxCASRetries != 8 {
		t.Fatalf("unexpected write options: %+v err=%v", wOpts, err)
	}
	if _, err = ResolveWriteOptions([]WriteOption{WithCAS(0)}); !errors.Is(err, ErrInvalidOption) {
		t.Fatalf("expected ErrInvalidOption for WithCAS(0), got %v", err)
	}
	if _, err = ResolveWriteOptions([]WriteOption{WithTTL(-time.Second)}); !errors.Is(err, ErrInvalidOption) {
		t.Fatalf("expected ErrInvalidOption, got %v", err)
	}
	if _, err = ResolveWriteOptions([]WriteOption{WithMaxCASRetries(0)}); !errors.Is(err, ErrInvalidOption) {
		t.Fatalf("expected ErrInvalidOption, got %v", err)
	}

	watchOpts, err := ResolveWatchOptions(time.Second, []WatchOption{WithPollInterval(10 * time.Millisecond), WithEmitInitial(true)})
	if err != nil || watchOpts.PollInterval != minWatchPollInterval || !watchOpts.EmitInitial {
		t.Fatalf("unexpected watch options: %+v err=%v", watchOpts, err)
	}
	if _, err = ResolveWatchOptions(time.Second, []WatchOption{WithPollInterval(-time.Second)}); !errors.Is(err, ErrInvalidOption) {
		t.Fatalf("expected ErrInvalidOption, got %v", err)
	}

	for range 20 {
		j := JitterDuration(100 * time.Millisecond)
		if j < 80*time.Millisecond || j > 120*time.Millisecond {
			t.Fatalf("jitter out of [80ms, 120ms]: %s", j)
		}
		huge := JitterDuration(time.Duration(math.MaxInt64))
		if huge <= 0 {
			t.Fatalf("JitterDuration(MaxInt64) overflowed to non-positive %s", huge)
		}
	}
	if JitterDuration(0) != 0 {
		t.Fatalf("expected 0 jitter for 0 duration")
	}

	mem := NewMemoryStorage()
	defer mem.Close()
	got, ok := From(fakeProvider{s: mem})
	if !ok || got != mem {
		t.Fatalf("expected From to return mem, got ok=%v st=%v", ok, got)
	}
	if _, ok = From(nil); ok {
		t.Fatalf("expected From(nil) to return false")
	}
	if _, ok = From("not-a-provider"); ok {
		t.Fatalf("expected From(non-provider) to return false")
	}
}

func TestMemoryStorageCRUDCASWatchAndLimits(t *testing.T) {
	now := time.Date(2026, 12, 13, 19, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	// Nil receiver guards (no panics across all Storage methods).
	var nilMem *MemoryStorage
	nilMem.Close()
	if nilMem.SnapshotMetrics().ActiveWatchers != 0 {
		t.Fatal("expected 0 watchers on nil MemoryStorage")
	}
	if _, err := nilMem.Namespace("a"); !errors.Is(err, ErrDisabled) {
		t.Fatalf("expected ErrDisabled on nil Namespace, got %v", err)
	}
	if _, err := nilMem.Get(context.Background(), "k"); !errors.Is(err, ErrDisabled) {
		t.Fatalf("expected ErrDisabled on nil Get, got %v", err)
	}
	if _, err := nilMem.Create(context.Background(), "k", []byte("v")); !errors.Is(err, ErrDisabled) {
		t.Fatalf("expected ErrDisabled on nil Create, got %v", err)
	}
	if _, err := nilMem.Set(context.Background(), "k", []byte("v")); !errors.Is(err, ErrDisabled) {
		t.Fatalf("expected ErrDisabled on nil Set, got %v", err)
	}
	if _, err := nilMem.Update(context.Background(), "k", func(cur *Entry) ([]byte, bool, error) { return cur.Value, false, nil }); !errors.Is(err, ErrDisabled) {
		t.Fatalf("expected ErrDisabled on nil Update, got %v", err)
	}
	if err := nilMem.Delete(context.Background(), "k"); !errors.Is(err, ErrDisabled) {
		t.Fatalf("expected ErrDisabled on nil Delete, got %v", err)
	}
	if _, err := nilMem.Watch(context.Background(), "k"); !errors.Is(err, ErrDisabled) {
		t.Fatalf("expected ErrDisabled on nil Watch, got %v", err)
	}

	root := NewMemoryStorage(
		WithMemoryGroupName("grp-1"),
		WithMemoryMaxValueBytes(64),
		WithMemoryMaxWatchers(2),
		WithMemoryNowFunc(clock),
	)
	defer root.Close()

	// Root "" namespace and Namespace("_") must not collide.
	nsUnderscore, err := root.Namespace("_")
	if err != nil {
		t.Fatalf("Namespace(_) failed: %v", err)
	}
	ctx := context.Background()
	if _, err = root.Create(ctx, "same", []byte("root-val")); err != nil {
		t.Fatalf("Create on root failed: %v", err)
	}
	if _, err = nsUnderscore.Get(ctx, "same"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Namespace(\"_\") collided with root namespace: %v", err)
	}

	// Nested namespace "a"/"b" must not collide with single namespace "a.b".
	nsDot, err := root.Namespace("a.b")
	if err != nil {
		t.Fatalf("Namespace(a.b) failed: %v", err)
	}
	nsA, err := root.Namespace("a")
	if err != nil {
		t.Fatalf("Namespace(a) failed: %v", err)
	}
	nsAB, err := nsA.Namespace("b")
	if err != nil {
		t.Fatalf("Namespace(a).Namespace(b) failed: %v", err)
	}
	if _, err = nsDot.Create(ctx, "k", []byte("dot")); err != nil {
		t.Fatalf("Create on a.b failed: %v", err)
	}
	if _, err = nsAB.Get(ctx, "k"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("nested namespace a/b collided with a.b: %v", err)
	}

	ns, err := root.Namespace("bigquery")
	if err != nil {
		t.Fatalf("Namespace failed: %v", err)
	}
	if _, err = ns.Create(ctx, "k", []byte("v"), WithCAS(1)); !errors.Is(err, ErrInvalidOption) {
		t.Fatalf("expected ErrInvalidOption for WithCAS on Create, got %v", err)
	}
	if err = ns.Delete(ctx, "k", WithTTL(time.Second)); !errors.Is(err, ErrInvalidOption) {
		t.Fatalf("expected ErrInvalidOption for WithTTL on Delete, got %v", err)
	}

	cas1, err := ns.Create(ctx, "state", []byte(`{"v":1}`), WithTTL(10*time.Second))
	if err != nil || cas1 == 0 {
		t.Fatalf("Create failed: cas=%d err=%v", cas1, err)
	}
	if _, err = ns.Create(ctx, "state", []byte(`{"v":2}`)); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("expected ErrAlreadyExists, got %v", err)
	}
	if _, err = ns.Set(ctx, "state", []byte(`{"v":2}`), WithCAS(cas1+99)); !errors.Is(err, ErrCASMismatch) {
		t.Fatalf("expected ErrCASMismatch on Set, got %v", err)
	}
	if _, err = ns.Update(ctx, "state", func(_ *Entry) ([]byte, bool, error) {
		return []byte(`{"v":2}`), true, nil
	}, WithCAS(cas1+99)); !errors.Is(err, ErrCASMismatch) {
		t.Fatalf("expected ErrCASMismatch on Update WithCAS, got %v", err)
	}

	cas2, err := ns.Set(ctx, "state", []byte(`{"v":2}`), WithCAS(cas1), WithTTL(10*time.Second))
	if err != nil || cas2 <= cas1 {
		t.Fatalf("CAS Set failed: cas1=%d cas2=%d err=%v", cas1, cas2, err)
	}
	if _, err = ns.Set(ctx, "big", make([]byte, 65)); !errors.Is(err, ErrValueTooLarge) {
		t.Fatalf("expected ErrValueTooLarge, got %v", err)
	}

	w1, err := ns.Watch(ctx, "state", WithEmitInitial(true))
	if err != nil {
		t.Fatalf("Watch failed: %v", err)
	}
	ev := <-w1.Events()
	if ev.Deleted || string(ev.Entry.Value) != `{"v":2}` || ev.Entry.Cas != cas2 {
		t.Fatalf("unexpected initial watch event: %+v", ev)
	}

	w2, err := ns.Watch(ctx, "other")
	if err != nil {
		t.Fatalf("second Watch failed: %v", err)
	}
	if _, err = ns.Watch(ctx, "third"); !errors.Is(err, ErrTooManyWatchers) {
		t.Fatalf("expected ErrTooManyWatchers, got %v", err)
	}
	w2.Close()

	if _, err = ns.Set(ctx, "state", []byte(`{"v":3}`), WithTTL(5*time.Second)); err != nil {
		t.Fatalf("Set failed: %v", err)
	}
	ev = <-w1.Events()
	if string(ev.Entry.Value) != `{"v":3}` {
		t.Fatalf("unexpected mutation watch event: %+v", ev)
	}

	if err = ns.Delete(ctx, "state"); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	ev = <-w1.Events()
	if !ev.Deleted {
		t.Fatalf("expected Deleted=true event, got %+v", ev)
	}
	w1.Close()

	// Concurrent watcher.Close vs MemoryStorage.Close must never leak activeWatchers.
	for range 50 {
		ms := NewMemoryStorage()
		w, wErr := ms.Watch(ctx, "k")
		if wErr != nil {
			t.Fatalf("Watch failed: %v", wErr)
		}
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); w.Close() }()
		go func() { defer wg.Done(); ms.Close() }()
		wg.Wait()
		if got := ms.SnapshotMetrics().ActiveWatchers; got != 0 {
			t.Fatalf("activeWatchers leaked on concurrent Close: got %d", got)
		}
	}

	if _, err = ns.Create(ctx, "ephemeral", []byte("x"), WithTTL(5*time.Second)); err != nil {
		t.Fatalf("Create ephemeral failed: %v", err)
	}
	// Watch emits Deleted=true automatically on TTL expiration without an explicit Get().
	wExp, err := ns.Watch(ctx, "ephemeral", WithPollInterval(50*time.Millisecond), WithEmitInitial(false))
	if err != nil {
		t.Fatalf("Watch ephemeral failed: %v", err)
	}
	advance(6 * time.Second)
	select {
	case expEv := <-wExp.Events():
		if !expEv.Deleted || expEv.Entry.Key != "ephemeral" {
			t.Fatalf("expected TTL expiry delete watch event, got %+v", expEv)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for TTL expiry watch event")
	}
	wExp.Close()
	if _, err = ns.Get(ctx, "ephemeral"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after TTL expiry, got %v", err)
	}

	// Multiple watchers on the same key must receive isolated Value slices (no aliasing).
	mw1, err := ns.Watch(ctx, "shared")
	if err != nil {
		t.Fatalf("Watch shared #1 failed: %v", err)
	}
	mw2, err := ns.Watch(ctx, "shared")
	if err != nil {
		t.Fatalf("Watch shared #2 failed: %v", err)
	}
	if _, err = ns.Set(ctx, "shared", []byte("hello")); err != nil {
		t.Fatalf("Set shared failed: %v", err)
	}
	ev1 := <-mw1.Events()
	ev1.Entry.Value[0] = 'X'
	ev2 := <-mw2.Events()
	if string(ev2.Entry.Value) != "hello" {
		t.Fatalf("watcher #2 saw aliased mutation from watcher #1: %q", string(ev2.Entry.Value))
	}
	mw1.Close()
	mw2.Close()

	// Context cancellation automatically closes MemoryStorage watcher.
	watchCtx, watchCancel := context.WithCancel(ctx)
	wCtx, err := ns.Watch(watchCtx, "ctx_key")
	if err != nil {
		t.Fatalf("Watch ctx_key failed: %v", err)
	}
	watchCancel()
	select {
	case _, open := <-wCtx.Events():
		if open {
			t.Fatal("expected watcher channel to close on ctx cancel")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for watcher close on ctx cancel")
	}

	// Update immutability when callback mutates cur.Value and returns write=false.
	if _, err = ns.Set(ctx, "immut", []byte("orig")); err != nil {
		t.Fatalf("Set immut failed: %v", err)
	}
	unmodified, err := ns.Update(ctx, "immut", func(cur *Entry) ([]byte, bool, error) {
		cur.Value[0] = 'Z'
		return nil, false, nil
	})
	if err != nil || string(unmodified.Value) != "orig" {
		t.Fatalf("expected unmodified value \"orig\", got %+v err=%v", unmodified, err)
	}

	ro := NewMemoryStorage(WithMemoryReadOnly(true))
	defer ro.Close()
	if _, err = ro.Create(ctx, "k", []byte("v")); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("expected ErrReadOnly on Create, got %v", err)
	}
	if _, err = ro.Set(ctx, "k", []byte("v")); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("expected ErrReadOnly on Set, got %v", err)
	}
	if err = ro.Delete(ctx, "k"); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("expected ErrReadOnly on Delete, got %v", err)
	}
	fnCalled := false
	if _, err = ro.Update(ctx, "k", func(_ *Entry) ([]byte, bool, error) {
		fnCalled = true
		return nil, false, nil
	}); !errors.Is(err, ErrReadOnly) || fnCalled {
		t.Fatalf("expected immediate ErrReadOnly on read-only Update without invoking fn: err=%v fnCalled=%v", err, fnCalled)
	}
}

func TestJSONHelpersAndConcurrentUpdateCAS(t *testing.T) {
	type counterState struct {
		Count int `json:"count"`
	}

	mem := NewMemoryStorage()
	defer mem.Close()
	ctx := context.Background()

	val, cas, exists, err := GetJSON[counterState](ctx, mem, "cnt")
	if err != nil || exists || cas != 0 || val.Count != 0 {
		t.Fatalf("unexpected GetJSON missing result: val=%+v cas=%d exists=%v err=%v", val, cas, exists, err)
	}

	if _, err = CreateJSON(ctx, mem, "cnt", counterState{Count: 1}); err != nil {
		t.Fatalf("CreateJSON failed: %v", err)
	}

	const workers = 16
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			_, _, uErr := UpdateJSON(ctx, mem, "cnt", func(cur counterState, _ bool) (counterState, bool, error) {
				cur.Count++
				return cur, true, nil
			}, WithMaxCASRetries(64))
			if uErr != nil {
				t.Errorf("UpdateJSON failed: %v", uErr)
			}
		}()
	}
	wg.Wait()

	finalVal, _, exists, err := GetJSON[counterState](ctx, mem, "cnt")
	if err != nil || !exists || finalVal.Count != 1+workers {
		t.Fatalf("expected Count=%d, got %+v exists=%v err=%v", 1+workers, finalVal, exists, err)
	}

	unchanged, _, err := UpdateJSON(ctx, mem, "cnt", func(cur counterState, _ bool) (counterState, bool, error) {
		return cur, false, nil
	})
	if err != nil || unchanged.Count != 1+workers {
		t.Fatalf("expected unchanged Count=%d, got %+v err=%v", 1+workers, unchanged, err)
	}

	if _, err = SetJSON(ctx, mem, "other", counterState{Count: 7}); err != nil {
		t.Fatalf("SetJSON failed: %v", err)
	}
	if _, err = mem.Set(ctx, "corrupt", []byte("{not-json")); err != nil {
		t.Fatalf("Set corrupt failed: %v", err)
	}
	if _, _, _, err = GetJSON[counterState](ctx, mem, "corrupt"); err == nil {
		t.Fatalf("expected unmarshal error on corrupt JSON")
	}
	if _, _, err = UpdateJSON(ctx, mem, "corrupt", func(cur counterState, _ bool) (counterState, bool, error) {
		return cur, true, nil
	}); err == nil {
		t.Fatalf("expected unmarshal error in UpdateJSON on corrupt JSON")
	}
	// Nil storage, nil fn, no-write on missing key, and marshal error checks.
	if _, _, _, err = GetJSON[counterState](ctx, nil, "k"); !errors.Is(err, ErrDisabled) {
		t.Fatalf("expected ErrDisabled for GetJSON(nil), got %v", err)
	}
	if _, err = CreateJSON(ctx, nil, "k", counterState{}); !errors.Is(err, ErrDisabled) {
		t.Fatalf("expected ErrDisabled for CreateJSON(nil), got %v", err)
	}
	if _, err = SetJSON(ctx, nil, "k", counterState{}); !errors.Is(err, ErrDisabled) {
		t.Fatalf("expected ErrDisabled for SetJSON(nil), got %v", err)
	}
	if _, _, err = UpdateJSON[counterState](ctx, nil, "k", func(c counterState, _ bool) (counterState, bool, error) { return c, false, nil }); !errors.Is(err, ErrDisabled) {
		t.Fatalf("expected ErrDisabled for UpdateJSON(nil), got %v", err)
	}
	if _, _, err = UpdateJSON[counterState](ctx, mem, "k", nil); !errors.Is(err, ErrInvalidOption) {
		t.Fatalf("expected ErrInvalidOption for UpdateJSON(nil fn), got %v", err)
	}
	missVal, missCas, err := UpdateJSON(ctx, mem, "missing_noop", func(cur counterState, exists bool) (counterState, bool, error) {
		if exists {
			t.Fatal("expected exists=false for missing key")
		}
		return cur, false, nil
	})
	if err != nil || missCas != 0 || missVal.Count != 0 {
		t.Fatalf("unexpected missing no-op UpdateJSON: val=%+v cas=%d err=%v", missVal, missCas, err)
	}
	if _, err = SetJSON(ctx, mem, "bad_marshal", make(chan int)); err == nil {
		t.Fatal("expected marshal error for unsupported chan type")
	}
}

func TestLeaseManagerMutualExclusionMonotonicFencingAndGuards(t *testing.T) {
	now := time.Date(2026, 12, 13, 19, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	mem := NewMemoryStorage(WithMemoryNowFunc(clock))
	defer mem.Close()
	lm := NewLeaseManager(mem)
	lm.nowFn = clock
	ctx := context.Background()

	// Reject WithCAS/WithTTL, excessive TTL (> maxLeaseTTL), and malformed handles on Renew/Release.
	if _, _, err := lm.TryAcquire(ctx, "k", "p", 10*time.Second, WithTTL(time.Second)); !errors.Is(err, ErrInvalidOption) {
		t.Fatalf("expected ErrInvalidOption for WithTTL on TryAcquire, got %v", err)
	}
	if _, _, err := lm.TryAcquire(ctx, "k", "p", 30*24*time.Hour); !errors.Is(err, ErrInvalidOption) {
		t.Fatalf("expected ErrInvalidOption for 30d lease TTL exceeding maxLeaseTTL, got %v", err)
	}
	if _, err := lm.Renew(ctx, &LeaseHandle{Key: "k", Record: LeaseRecord{Owner: "p", FencingToken: 1, ExpiresAt: now.Add(time.Minute)}, Cas: 1}, 30*24*time.Hour); !errors.Is(err, ErrInvalidOption) {
		t.Fatalf("expected ErrInvalidOption for 30d Renew TTL, got %v", err)
	}
	if _, err := lm.Renew(ctx, &LeaseHandle{Key: "k", Record: LeaseRecord{Owner: "p", FencingToken: 1}, Cas: 0}, time.Second); !errors.Is(err, ErrInvalidOption) {
		t.Fatalf("expected ErrInvalidOption for zero CAS on Renew, got %v", err)
	}
	if _, err := lm.Renew(ctx, &LeaseHandle{Key: "k", Record: LeaseRecord{Owner: "p", FencingToken: 0}, Cas: 1}, time.Second); !errors.Is(err, ErrInvalidOption) {
		t.Fatalf("expected ErrInvalidOption for zero FencingToken on Renew, got %v", err)
	}
	if err := lm.Release(ctx, &LeaseHandle{Key: "k", Record: LeaseRecord{Owner: "p", FencingToken: 1}, Cas: 0}); !errors.Is(err, ErrInvalidOption) {
		t.Fatalf("expected ErrInvalidOption for zero CAS on Release, got %v", err)
	}
	if err := lm.Release(ctx, &LeaseHandle{Key: "k", Record: LeaseRecord{Owner: "p", FencingToken: 0}, Cas: 1}); !errors.Is(err, ErrInvalidOption) {
		t.Fatalf("expected ErrInvalidOption for zero FencingToken on Release, got %v", err)
	}
	if err := lm.Release(ctx, &LeaseHandle{Key: "k", Record: LeaseRecord{Owner: "", FencingToken: 1}, Cas: 1}); !errors.Is(err, ErrInvalidOption) {
		t.Fatalf("expected ErrInvalidOption for empty Owner on Release, got %v", err)
	}
	if err := lm.Release(ctx, &LeaseHandle{Key: "k", Record: LeaseRecord{Owner: "p", FencingToken: 1, Released: true}, Cas: 1}); !errors.Is(err, ErrInvalidOption) {
		t.Fatalf("expected ErrInvalidOption for Released handle on Release, got %v", err)
	}

	// Pod-1 acquires lease with fencing token 1.
	h1, ok, err := lm.TryAcquire(ctx, "merge-lock", "pod-1", 10*time.Second)
	if err != nil || !ok || h1.Record.Owner != "pod-1" || h1.Record.FencingToken != 1 {
		t.Fatalf("unexpected initial TryAcquire: handle=%+v ok=%v err=%v", h1, ok, err)
	}

	// Pod-2 Acquire returns ErrLeaseHeld while live.
	if _, err = lm.Acquire(ctx, "merge-lock", "pod-2", 10*time.Second); !errors.Is(err, ErrLeaseHeld) {
		t.Fatalf("expected ErrLeaseHeld, got %v", err)
	}

	// Pod-1 renews cleanly preserving fencing token 1.
	advance(5 * time.Second)
	h1Renewed, err := lm.Renew(ctx, h1, 10*time.Second)
	if err != nil || h1Renewed.Record.FencingToken != 1 || h1Renewed.Cas <= h1.Cas {
		t.Fatalf("Renew failed: handle=%+v err=%v", h1Renewed, err)
	}

	// Advance past logical TTL (still within 24h retention) -> expired handle cannot renew,
	// and Pod-2 takes over with strictly incremented FencingToken == 2!
	advance(11 * time.Second)
	if _, err = lm.Renew(ctx, h1Renewed, 10*time.Second); !errors.Is(err, ErrLeaseNotOwned) {
		t.Fatalf("expected ErrLeaseNotOwned on locally expired Renew, got %v", err)
	}
	h2, ok, err := lm.TryAcquire(ctx, "merge-lock", "pod-2", 10*time.Second)
	if err != nil || !ok || h2.Record.Owner != "pod-2" || h2.Record.FencingToken != 2 {
		t.Fatalf("expected pod-2 takeover with FencingToken=2, got handle=%+v ok=%v err=%v", h2, ok, err)
	}

	// Stale pod-1 cannot renew or release pod-2's lease!
	if _, err = lm.Renew(ctx, h1Renewed, 10*time.Second); !errors.Is(err, ErrLeaseNotOwned) {
		t.Fatalf("expected ErrLeaseNotOwned on stale renew, got %v", err)
	}
	if err = lm.Release(ctx, h1Renewed); !errors.Is(err, ErrLeaseNotOwned) {
		t.Fatalf("expected ErrLeaseNotOwned on stale release, got %v", err)
	}

	// Pod-2 releases to tombstone preserving FencingToken=2 -> next acquirer gets FencingToken=3!
	if err = lm.Release(ctx, h2); err != nil {
		t.Fatalf("Release failed: %v", err)
	}
	rec, _, exists, err := lm.Inspect(ctx, "merge-lock")
	if err != nil || !exists || !rec.Released || rec.FencingToken != 2 {
		t.Fatalf("expected released tombstone with FencingToken=2, got rec=%+v exists=%v err=%v", rec, exists, err)
	}
	h3, err := lm.Acquire(ctx, "merge-lock", "pod-3", 10*time.Second)
	if err != nil || h3.Record.FencingToken != 3 {
		t.Fatalf("expected FencingToken=3 after Release, got handle=%+v err=%v", h3, err)
	}
	if err = lm.Release(ctx, h3); err != nil {
		t.Fatalf("Release h3 failed: %v", err)
	}

	// Concurrent TryAcquire race: exactly one winner among 12 pods.
	var winners atomic.Int32
	var wg sync.WaitGroup
	wg.Add(12)
	for i := range 12 {
		owner := "pod-" + string(rune('a'+i))
		go func() {
			defer wg.Done()
			_, won, aErr := lm.TryAcquire(ctx, "race-lock", owner, 30*time.Second, WithMaxCASRetries(32))
			if aErr != nil && !errors.Is(aErr, ErrMaxCASRetries) {
				t.Errorf("TryAcquire failed: %v", aErr)
			}
			if won {
				winners.Add(1)
			}
		}()
	}
	wg.Wait()
	if winners.Load() != 1 {
		t.Fatalf("expected exactly 1 winner, got %d", winners.Load())
	}
}
