package couchbase

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/metadata"
	"github.com/Trendyol/go-dcp/models"
	"github.com/couchbase/gocbcore/v10"
	"github.com/couchbase/gocbcore/v10/memd"
)

func restoreDocOps(t *testing.T) {
	t.Helper()
	origCreate := createDocumentFn
	origAdd := addDocumentWithCasFn
	origReplace := replaceDocumentWithCasFn
	origUpdate := updateDocumentFn
	origDelete := deleteDocumentFn
	origDeleteCas := deleteDocumentWithCasFn
	origAddX := addXattrsWithCasFn
	origUpsertX := upsertXattrsWithCasFn
	origGetX := getXattrsWithCasFn
	origGet := getDocumentFn
	origCreatePath := createPathFn
	origDeletePath := deletePathFn
	origDeletePathsWithCas := deletePathsWithCasFn
	t.Cleanup(func() {
		createDocumentFn = origCreate
		addDocumentWithCasFn = origAdd
		replaceDocumentWithCasFn = origReplace
		updateDocumentFn = origUpdate
		deleteDocumentFn = origDelete
		deleteDocumentWithCasFn = origDeleteCas
		addXattrsWithCasFn = origAddX
		upsertXattrsWithCasFn = origUpsertX
		getXattrsWithCasFn = origGetX
		getDocumentFn = origGet
		createPathFn = origCreatePath
		deletePathFn = origDeletePath
		deletePathsWithCasFn = origDeletePathsWithCas
	})
}

func TestGetCheckpointID(t *testing.T) {
	expected := []byte("_connector:cbgo:group1:checkpoint:1")
	actual := getCheckpointID(uint16(1), "group1")
	if !bytes.Equal(actual, expected) {
		t.Errorf("Unexpected result. Expected: %s, Got: %s", expected, actual)
	}
}

func TestNewCBMetadata_InvalidTypePanics(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic on non-couchbase metadata type")
		}
	}()
	NewCBMetadata(&mockClient{}, &config.Dcp{Metadata: config.Metadata{Type: config.MetadataTypeFile}})
}

func setupCBMetadataStore(t *testing.T) map[string][]byte {
	t.Helper()
	var mu sync.Mutex
	store := map[string][]byte{}
	bodyStore := map[string][]byte{}
	docCas := map[string]gocbcore.Cas{}
	var nextCas gocbcore.Cas

	bumpCas := func(key string) gocbcore.Cas {
		nextCas++
		docCas[key] = nextCas
		return nextCas
	}

	upsertXattrsWithCasFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, id []byte, _ string, value []byte, _ uint32, cas gocbcore.Cas) (gocbcore.Cas, error) {
		mu.Lock()
		defer mu.Unlock()
		key := string(id)
		curCas, exists := docCas[key]
		if !exists {
			return 0, &gocbcore.KeyValueError{StatusCode: memd.StatusKeyNotFound}
		}
		if cas != 0 && curCas != cas {
			return 0, gocbcore.ErrCasMismatch
		}
		store[key] = append([]byte(nil), value...)
		return bumpCas(key), nil
	}
	createDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, id []byte, value []byte, _ uint32, _ uint32) error {
		mu.Lock()
		defer mu.Unlock()
		key := string(id)
		bodyStore[key] = append([]byte(nil), value...)
		bumpCas(key)
		return nil
	}
	addDocumentWithCasFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, id []byte, value []byte, _ uint32, _ uint32) (gocbcore.Cas, error) {
		mu.Lock()
		defer mu.Unlock()
		key := string(id)
		if _, exists := docCas[key]; exists {
			return 0, &gocbcore.KeyValueError{StatusCode: memd.StatusKeyExists}
		}
		bodyStore[key] = append([]byte(nil), value...)
		return bumpCas(key), nil
	}
	replaceDocumentWithCasFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, id []byte, value []byte, _ uint32, _ uint32, cas gocbcore.Cas) (gocbcore.Cas, error) {
		mu.Lock()
		defer mu.Unlock()
		key := string(id)
		curCas, exists := docCas[key]
		if !exists {
			return 0, &gocbcore.KeyValueError{StatusCode: memd.StatusKeyNotFound}
		}
		if cas != 0 && curCas != cas {
			return 0, gocbcore.ErrCasMismatch
		}
		bodyStore[key] = append([]byte(nil), value...)
		return bumpCas(key), nil
	}
	getXattrsWithCasFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, id []byte, _ string) ([]byte, gocbcore.Cas, error) {
		mu.Lock()
		defer mu.Unlock()
		key := string(id)
		curCas, exists := docCas[key]
		val, ok := store[key]
		if !ok {
			if exists {
				return nil, curCas, gocbcore.ErrPathNotFound
			}
			return nil, 0, &gocbcore.KeyValueError{StatusCode: memd.StatusKeyNotFound}
		}
		if curCas == 0 {
			curCas = bumpCas(key)
		}
		return append([]byte(nil), val...), curCas, nil
	}
	getDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, id []byte) (*gocbcore.GetResult, error) {
		mu.Lock()
		defer mu.Unlock()
		curCas, exists := docCas[string(id)]
		if !exists {
			return nil, &gocbcore.KeyValueError{StatusCode: memd.StatusKeyNotFound}
		}
		return &gocbcore.GetResult{
			Value: append([]byte(nil), bodyStore[string(id)]...),
			Cas:   curCas,
		}, nil
	}
	addXattrsWithCasFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, id []byte, _ string, value []byte, _ uint32) (gocbcore.Cas, error) {
		mu.Lock()
		defer mu.Unlock()
		key := string(id)
		if _, exists := docCas[key]; exists {
			return 0, &gocbcore.KeyValueError{StatusCode: memd.StatusKeyExists}
		}
		store[key] = append([]byte(nil), value...)
		return bumpCas(key), nil
	}
	deleteDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, id []byte) error {
		mu.Lock()
		defer mu.Unlock()
		key := string(id)
		delete(store, key)
		delete(bodyStore, key)
		delete(docCas, key)
		return nil
	}
	deleteDocumentWithCasFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, id []byte, cas gocbcore.Cas) error {
		mu.Lock()
		defer mu.Unlock()
		key := string(id)
		curCas, exists := docCas[key]
		if !exists {
			return &gocbcore.KeyValueError{StatusCode: memd.StatusKeyNotFound}
		}
		if cas != 0 && curCas != cas {
			return gocbcore.ErrCasMismatch
		}
		delete(store, key)
		delete(bodyStore, key)
		delete(docCas, key)
		return nil
	}
	return store
}

func TestCBMetadata_SaveLoadAndClear(t *testing.T) {
	restoreDocOps(t)
	store := setupCBMetadataStore(t)

	cfg := &config.Dcp{
		Metadata:   config.Metadata{Type: config.MetadataTypeCouchbase},
		Checkpoint: config.Checkpoint{Timeout: time.Second},
		Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: "grp"}},
	}
	mc := &mockClient{GetNumVBucketsFunc: func() int { return 4 }}
	meta := NewCBMetadata(mc, cfg)

	state := map[uint16]*models.CheckpointDocument{
		0: {
			BucketUUID: "buuid",
			Checkpoint: &models.CheckpointDocumentCheckpoint{
				VbUUID:   12,
				SeqNo:    34,
				Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 30, EndSeqNo: 40},
			},
		},
		1: models.NewEmptyCheckpointDocument("buuid"),
	}
	if err := meta.Save(state, map[uint16]bool{0: true, 1: false}, "buuid"); err != nil {
		t.Fatalf("Save failed: %v", err)
	}

	store[string(getCheckpointID(2, "grp"))] = []byte("{corrupted")

	loaded, exist, err := meta.Load([]uint16{0, 1, 2}, "buuid")
	if err != nil || !exist {
		t.Fatalf("Load failed: exist=%v err=%v", exist, err)
	}
	if doc0, ok := loaded.Load(0); !ok || doc0.Checkpoint.SeqNo != 34 {
		t.Fatalf("unexpected doc0: %+v", doc0)
	}
	if doc1, ok := loaded.Load(1); !ok || doc1.Checkpoint.SeqNo != 0 {
		t.Fatalf("expected empty doc for missing vb 1, got %+v", doc1)
	}
	if doc2, ok := loaded.Load(2); !ok || doc2.Checkpoint.SeqNo != 0 {
		t.Fatalf("expected empty doc for corrupted vb 2, got %+v", doc2)
	}

	if err := meta.Clear([]uint16{0, 2}); err != nil {
		t.Fatalf("Clear failed: %v", err)
	}
}

func TestCBMetadata_Errors(t *testing.T) {
	restoreDocOps(t)
	cfg := &config.Dcp{
		Metadata:   config.Metadata{Type: config.MetadataTypeCouchbase},
		Checkpoint: config.Checkpoint{Timeout: time.Second},
		Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: "grp"}},
	}
	meta := NewCBMetadata(&mockClient{GetNumVBucketsFunc: func() int { return 2 }}, cfg)

	// Clear skips StatusKeyNotFound and joins real errors across remaining vBuckets.
	deleteDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, id []byte) error {
		if bytes.HasSuffix(id, []byte(":0")) {
			return &gocbcore.KeyValueError{StatusCode: memd.StatusKeyNotFound}
		}
		return errors.New("delete failed")
	}
	if err := meta.Clear([]uint16{0, 1}); err == nil {
		t.Fatal("expected Clear error for vb 1 after skipping missing vb 0")
	}

	// Non-KeyNotFound error in Load returns error cleanly instead of panicking.
	getXattrsWithCasFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, _ string) ([]byte, gocbcore.Cas, error) {
		return nil, 0, errors.New("unexpected kv error")
	}
	if _, _, err := meta.Load([]uint16{0}, "buuid"); err == nil {
		t.Fatal("expected error on fatal Load error")
	}

	// ErrPathNotFound and null/empty JSON checkpoint documents are treated cleanly.
	getXattrsWithCasFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, id []byte, _ string) ([]byte, gocbcore.Cas, error) {
		if bytes.HasSuffix(id, []byte(":0")) {
			return nil, 5, gocbcore.ErrPathNotFound
		}
		return []byte("null"), 6, nil
	}
	loaded, exist, err := meta.Load([]uint16{0, 1}, "buuid")
	if err != nil || exist || loaded.Count() != 2 {
		t.Fatalf("unexpected load result for path-not-found/null: exist=%v count=%d err=%v", exist, loaded.Count(), err)
	}
	if d0, _ := loaded.Load(0); d0.Corrupted {
		t.Fatalf("expected missing vb 0 not to be marked Corrupted, got %+v", d0)
	}
	if d1, _ := loaded.Load(1); !d1.Corrupted {
		t.Fatalf("expected null JSON vb 1 to be marked Corrupted=true, got %+v", d1)
	}
}

func TestCBMetadata_BoundedConcurrencyAndDirtyOnlyMarker(t *testing.T) {
	restoreDocOps(t)

	const (
		totalVBs = 64
		limit    = 6
	)
	cfg := &config.Dcp{
		Metadata: config.Metadata{
			Type: config.MetadataTypeCouchbase,
			Config: map[string]string{
				config.CouchbaseMetadataMaxConcurrencyConfig: "6",
			},
		},
		Checkpoint: config.Checkpoint{Timeout: 5 * time.Second},
		Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: "grp"}},
	}
	mc := &mockClient{GetNumVBucketsFunc: func() int { return totalVBs }}
	meta := NewCBMetadata(mc, cfg)

	dirtyCap, ok := meta.(metadata.DirtyOnlyMetadata)
	if !ok || !dirtyCap.SupportsDirtyOnlySave() {
		t.Fatal("expected cbMetadata to implement DirtyOnlyMetadata with SupportsDirtyOnlySave()=true")
	}

	var curSave, peakSave atomic.Int32
	upsertXattrsWithCasFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, _ string, _ []byte, _ uint32, _ gocbcore.Cas) (gocbcore.Cas, error) {
		c := curSave.Add(1)
		defer curSave.Add(-1)
		for {
			prev := peakSave.Load()
			if c <= prev || peakSave.CompareAndSwap(prev, c) {
				break
			}
		}
		time.Sleep(2 * time.Millisecond)
		return 1, nil
	}

	state := make(map[uint16]*models.CheckpointDocument, totalVBs)
	dirty := make(map[uint16]bool, totalVBs)
	vbIDs := make([]uint16, totalVBs)
	for vb := range uint16(totalVBs) {
		state[vb] = models.NewEmptyCheckpointDocument("b1")
		dirty[vb] = true
		vbIDs[vb] = vb
	}
	if err := meta.Save(state, dirty, "b1"); err != nil {
		t.Fatalf("bounded Save failed: %v", err)
	}
	if got := peakSave.Load(); got > limit {
		t.Fatalf("Save exceeded maxConcurrency=%d: peak=%d", limit, got)
	}

	var curLoad, peakLoad atomic.Int32
	getXattrsWithCasFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, _ string) ([]byte, gocbcore.Cas, error) {
		c := curLoad.Add(1)
		defer curLoad.Add(-1)
		for {
			prev := peakLoad.Load()
			if c <= prev || peakLoad.CompareAndSwap(prev, c) {
				break
			}
		}
		time.Sleep(2 * time.Millisecond)
		return nil, 0, &gocbcore.KeyValueError{StatusCode: memd.StatusKeyNotFound}
	}

	loaded, _, err := meta.Load(vbIDs, "b1")
	if err != nil {
		t.Fatalf("bounded Load failed: %v", err)
	}
	if loaded.Count() != totalVBs {
		t.Fatalf("expected %d loaded docs, got %d", totalVBs, loaded.Count())
	}
	if got := peakLoad.Load(); got > limit {
		t.Fatalf("Load exceeded maxConcurrency=%d: peak=%d", limit, got)
	}
}

func TestCBMetadata_SaveDoesNotAbortHealthyVBucketsAndUsesAtomicCreate(t *testing.T) {
	restoreDocOps(t)

	cfg := &config.Dcp{
		Metadata:   config.Metadata{Type: config.MetadataTypeCouchbase},
		Checkpoint: config.Checkpoint{Timeout: 2 * time.Second},
		Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: "grp"}},
	}
	meta := NewCBMetadata(&mockClient{GetNumVBucketsFunc: func() int { return 4 }}, cfg)

	// 1. One failing vBucket must NOT cancel healthy vBuckets' Save writes.
	var mu sync.Mutex
	saved := map[string]bool{}
	upsertXattrsWithCasFn = func(ctx context.Context, _ *gocbcore.Agent, _, _ string, id []byte, _ string, _ []byte, _ uint32, _ gocbcore.Cas) (gocbcore.Cas, error) {
		if bytes.HasSuffix(id, []byte(":0")) {
			return 0, errors.New("vb0 transient kv error")
		}
		// Sleep briefly so if errgroup.WithContext had been used, ctx would already be canceled!
		time.Sleep(15 * time.Millisecond)
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		mu.Lock()
		saved[string(id)] = true
		mu.Unlock()
		return 1, nil
	}

	state := map[uint16]*models.CheckpointDocument{
		0: models.NewEmptyCheckpointDocument("b1"),
		1: models.NewEmptyCheckpointDocument("b1"),
		2: models.NewEmptyCheckpointDocument("b1"),
	}
	dirty := map[uint16]bool{0: true, 1: true, 2: true}
	err := meta.Save(state, dirty, "b1")
	if err == nil {
		t.Fatal("expected Save error from vb 0")
	}
	mu.Lock()
	vb1Saved, vb2Saved := saved[string(getCheckpointID(1, "grp"))], saved[string(getCheckpointID(2, "grp"))]
	mu.Unlock()
	if !vb1Saved || !vb2Saved {
		t.Fatalf("expected healthy vb 1 & 2 to persist despite vb 0 failure: vb1=%v vb2=%v", vb1Saved, vb2Saved)
	}

	// 2. KeyNotFound falls back to atomic addDocumentWithCasFn (CmdAdd); StatusKeyExists races cleanly back to upsertXattrsWithCasFn when untracked.
	var upsertCalls, addCalls, legacyCreateCalls atomic.Int32
	createDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, _ []byte, _ uint32, _ uint32) error {
		legacyCreateCalls.Add(1)
		return nil
	}
	upsertXattrsWithCasFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, _ string, _ []byte, _ uint32, _ gocbcore.Cas) (gocbcore.Cas, error) {
		if upsertCalls.Add(1) == 1 {
			return 0, &gocbcore.KeyValueError{StatusCode: memd.StatusKeyNotFound}
		}
		return 0, nil
	}
	addDocumentWithCasFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, _ []byte, _ uint32, _ uint32) (gocbcore.Cas, error) {
		addCalls.Add(1)
		return 0, &gocbcore.KeyValueError{StatusCode: memd.StatusKeyExists}
	}

	if err := meta.Save(map[uint16]*models.CheckpointDocument{0: models.NewEmptyCheckpointDocument("b1")}, map[uint16]bool{0: true}, "b1"); err != nil {
		t.Fatalf("expected atomic add->exists->upsert retry to succeed, got %v", err)
	}
	if legacyCreateCalls.Load() != 0 || addCalls.Load() != 1 || upsertCalls.Load() != 2 {
		t.Fatalf("unexpected doc op counts: legacyCreate=%d add=%d upsert=%d",
			legacyCreateCalls.Load(), addCalls.Load(), upsertCalls.Load())
	}

	// 3. Real non-Exists error from addDocumentWithCasFn is returned without retrying upsert.
	upsertCalls.Store(0)
	addCalls.Store(0)
	addErr := errors.New("add timeout")
	addDocumentWithCasFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, _ []byte, _ uint32, _ uint32) (gocbcore.Cas, error) {
		addCalls.Add(1)
		return 0, addErr
	}
	if err := meta.Save(map[uint16]*models.CheckpointDocument{0: models.NewEmptyCheckpointDocument("b1")}, map[uint16]bool{0: true}, "b1"); !errors.Is(err, addErr) {
		t.Fatalf("expected add error to propagate, got %v", err)
	}
	if addCalls.Load() != 1 || upsertCalls.Load() != 1 {
		t.Fatalf("expected 1 add + 1 upsert on add failure, got add=%d upsert=%d", addCalls.Load(), upsertCalls.Load())
	}

	// 4. Already-canceled context short-circuits saveVBucketCheckpoint without dispatching KV ops.
	upsertCalls.Store(0)
	cxlCtx, cxlCancel := context.WithCancel(context.Background())
	cxlCancel()
	if err := meta.(*cbMetadata).saveVBucketCheckpoint(cxlCtx, 0, models.NewEmptyCheckpointDocument("b1"))(); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from saveVBucketCheckpoint, got %v", err)
	}
	if upsertCalls.Load() != 0 {
		t.Fatalf("expected 0 KV ops dispatched on canceled ctx, got %d", upsertCalls.Load())
	}
}

func TestCBMetadata_LoadReturnsErrorWhenContextExpiresMidLoop(t *testing.T) {
	restoreDocOps(t)

	cfg := &config.Dcp{
		Metadata: config.Metadata{
			Type:   config.MetadataTypeCouchbase,
			Config: map[string]string{config.CouchbaseMetadataMaxConcurrencyConfig: "1"},
		},
		Checkpoint: config.Checkpoint{Timeout: 25 * time.Millisecond},
		Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: "grp"}},
	}
	meta := NewCBMetadata(&mockClient{GetNumVBucketsFunc: func() int { return 4 }}, cfg)

	// First vBucket sleeps past checkpointTimeout and STILL returns nil (like asyncOp.Wait winning signal vs Done),
	// so the loop breaks at vb 1 with loadCtx.Err() == DeadlineExceeded while eg.Wait() returns nil.
	getXattrsWithCasFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, _ string) ([]byte, gocbcore.Cas, error) {
		time.Sleep(40 * time.Millisecond)
		return nil, 0, gocbcore.ErrPathNotFound
	}

	state, _, err := meta.Load([]uint16{0, 1, 2, 3}, "b1")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded instead of truncated map, got state=%v err=%v", state, err)
	}
}

func TestCBMetadata_CasFencingBackwardCompatAndSaveReset(t *testing.T) {
	restoreDocOps(t)
	store := setupCBMetadataStore(t)

	cfg := &config.Dcp{
		Metadata:   config.Metadata{Type: config.MetadataTypeCouchbase},
		Checkpoint: config.Checkpoint{Timeout: time.Second},
		Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: "grp"}},
	}
	mc := &mockClient{GetNumVBucketsFunc: func() int { return 4 }}
	podA := NewCBMetadata(mc, cfg).(metadata.ResetCoordinator)
	podB := NewCBMetadata(mc, cfg)

	// Legacy doc without resetEpoch loads cleanly and re-saves without emitting resetEpoch when 0.
	vb0Key := string(getCheckpointID(0, "grp"))
	if err := createDocumentFn(context.Background(), nil, "", "", []byte(vb0Key), nil, 0, 0); err != nil {
		t.Fatal(err)
	}
	store[vb0Key] = []byte(`{"checkpoint":{"snapshot":{"startSeqno":10,"endSeqno":20},"vbuuid":99,"seqno":15},"bucketUuid":"b1"}`)

	loadedB, exist, err := podB.Load([]uint16{0, 1}, "b1")
	if err != nil || !exist {
		t.Fatalf("podB Load failed: exist=%v err=%v", exist, err)
	}
	doc0, _ := loadedB.Load(0)
	if doc0.Checkpoint.SeqNo != 15 || doc0.ResetEpoch != 0 {
		t.Fatalf("unexpected legacy doc0: %+v", doc0)
	}

	// Normal CAS-guarded save succeeds and omits resetEpoch when 0.
	doc0.Checkpoint.SeqNo = 20
	if err := podB.Save(map[uint16]*models.CheckpointDocument{0: doc0}, map[uint16]bool{0: true}, "b1"); err != nil {
		t.Fatalf("expected normal CAS save to succeed, got %v", err)
	}
	if bytes.Contains(store[vb0Key], []byte("resetEpoch")) {
		t.Fatalf("expected resetEpoch omitted when 0, got %s", store[vb0Key])
	}

	// Pod A unconditionally resets vb 0 (existing) and vb 1 (previously absent on pod B).
	reset0 := models.NewEmptyCheckpointDocument("b1")
	reset0.ResetEpoch = 1
	reset1 := &models.CheckpointDocument{
		BucketUUID: "b1",
		ResetEpoch: 1,
		Checkpoint: &models.CheckpointDocumentCheckpoint{
			VbUUID:   55,
			SeqNo:    7,
			Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 7, EndSeqNo: 7},
		},
	}
	if err := podA.SaveReset(
		map[uint16]*models.CheckpointDocument{0: reset0, 1: reset1},
		map[uint16]bool{0: true, 1: true},
		"b1",
	); err != nil {
		t.Fatalf("SaveReset failed: %v", err)
	}

	// Pod B's delayed saves on both vb 0 (CAS mismatch) and vb 1 (CmdAdd StatusKeyExists) are fenced.
	stale0 := &models.CheckpointDocument{
		BucketUUID: "b1",
		Checkpoint: &models.CheckpointDocumentCheckpoint{VbUUID: 99, SeqNo: 500, Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 500, EndSeqNo: 500}},
	}
	if err := podB.Save(map[uint16]*models.CheckpointDocument{0: stale0}, map[uint16]bool{0: true}, "b1"); !errors.Is(err, metadata.ErrCheckpointFenced) {
		t.Fatalf("expected ErrCheckpointFenced on stale vb 0 CAS, got %v", err)
	}
	if err := podB.Save(map[uint16]*models.CheckpointDocument{1: stale0}, map[uint16]bool{1: true}, "b1"); !errors.Is(err, metadata.ErrCheckpointFenced) {
		t.Fatalf("expected ErrCheckpointFenced on concurrently created vb 1, got %v", err)
	}

	// Verify Pod A's reset docs remain intact.
	verify, _, err := podB.Load([]uint16{0, 1}, "b1")
	if err != nil {
		t.Fatal(err)
	}
	if d, _ := verify.Load(0); d.Checkpoint.SeqNo != 0 || d.ResetEpoch != 1 {
		t.Fatalf("vb 0 was clobbered: %+v", d)
	}
	if d, _ := verify.Load(1); d.Checkpoint.SeqNo != 7 || d.ResetEpoch != 1 {
		t.Fatalf("vb 1 was clobbered: %+v", d)
	}

	// Deleting vb 0 also fences Pod B's stale CAS save instead of resurrecting the document.
	if err := podA.(*cbMetadata).Clear([]uint16{0}); err != nil {
		t.Fatal(err)
	}
	if err := podB.Save(map[uint16]*models.CheckpointDocument{0: stale0}, map[uint16]bool{0: true}, "b1"); !errors.Is(err, metadata.ErrCheckpointFenced) {
		t.Fatalf("expected ErrCheckpointFenced after remote clear, got %v", err)
	}
	if _, exists := store[vb0Key]; exists {
		t.Fatal("stale pod resurrected cleared checkpoint document")
	}

	// Empty shell doc (exists without XATTR -> ErrPathNotFound + non-zero CAS) saves cleanly.
	vb2Key := getCheckpointID(2, "grp")
	if err := createDocumentFn(context.Background(), nil, "", "", vb2Key, nil, 0, 0); err != nil {
		t.Fatal(err)
	}
	if _, _, err := podB.Load([]uint16{2}, "b1"); err != nil {
		t.Fatal(err)
	}
	if err := podB.Save(map[uint16]*models.CheckpointDocument{2: models.NewEmptyCheckpointDocument("b1")}, map[uint16]bool{2: true}, "b1"); err != nil {
		t.Fatalf("expected shell doc save with loaded CAS to succeed, got %v", err)
	}

	// Transient XATTR failure on legacy CmdAdd fallback records addCas so the next Save retries cleanly.
	if _, _, err := podB.Load([]uint16{3}, "b1"); err != nil {
		t.Fatal(err)
	}
	origAddX := addXattrsWithCasFn
	addXattrsWithCasFn = func(ctx context.Context, agent *gocbcore.Agent, scope, col string, id []byte, path string, val []byte, exp uint32) (gocbcore.Cas, error) {
		if bytes.HasSuffix(id, []byte(":3")) {
			return 0, &gocbcore.KeyValueError{StatusCode: memd.StatusSubDocBadCombo}
		}
		return origAddX(ctx, agent, scope, col, id, path, val, exp)
	}
	origUpsert := upsertXattrsWithCasFn
	var injected atomic.Bool
	upsertXattrsWithCasFn = func(ctx context.Context, agent *gocbcore.Agent, scope, col string, id []byte, path string, val []byte, exp uint32, cas gocbcore.Cas) (gocbcore.Cas, error) {
		if bytes.HasSuffix(id, []byte(":3")) && injected.CompareAndSwap(false, true) {
			return 0, errors.New("transient upsert timeout")
		}
		return origUpsert(ctx, agent, scope, col, id, path, val, exp, cas)
	}
	if err := podB.Save(map[uint16]*models.CheckpointDocument{3: models.NewEmptyCheckpointDocument("b1")}, map[uint16]bool{3: true}, "b1"); err == nil {
		t.Fatal("expected injected transient upsert error")
	}
	if err := podB.Save(map[uint16]*models.CheckpointDocument{3: models.NewEmptyCheckpointDocument("b1")}, map[uint16]bool{3: true}, "b1"); err != nil {
		t.Fatalf("expected retry after CmdAdd transient upsert failure to succeed, got %v", err)
	}
	addXattrsWithCasFn = origAddX
	upsertXattrsWithCasFn = origUpsert
}

func TestCBMetadata_ResetControlDocEpochsAndKeyPrefix(t *testing.T) {
	restoreDocOps(t)
	_ = setupCBMetadataStore(t)

	resetKey := getCheckpointResetID("group1")
	if !bytes.Equal(resetKey, []byte("_connector:cbgo:group1:reset")) {
		t.Fatalf("unexpected reset key: %s", resetKey)
	}
	if !helpers.HasMetadataPrefix(resetKey) {
		t.Fatalf("reset key %s must match metadata prefix filter", resetKey)
	}
	if bytes.Contains(resetKey, []byte(":checkpoint:")) {
		t.Fatalf("reset key %s must not collide with :checkpoint: prefix", resetKey)
	}

	cfg := &config.Dcp{
		Metadata:   config.Metadata{Type: config.MetadataTypeCouchbase},
		Checkpoint: config.Checkpoint{Timeout: time.Second},
		Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: "group1"}},
	}
	coord := NewCBMetadata(&mockClient{GetNumVBucketsFunc: func() int { return 4 }}, cfg).(metadata.ResetCoordinator)
	ctx := context.Background()

	// Missing control doc returns (nil, nil).
	st, err := coord.LoadResetState(ctx)
	if err != nil || st != nil {
		t.Fatalf("expected (nil, nil) before first reset, got st=%+v err=%v", st, err)
	}

	// Concurrent/out-of-order publish: reserve 1 and 2, publish 2 first then 1 -> epoch bumps to 3.
	ep1, err := coord.ReserveResetEpoch(ctx)
	if err != nil || ep1 != 1 {
		t.Fatalf("reserve 1 = %d, %v", ep1, err)
	}
	ep2, err := coord.ReserveResetEpoch(ctx)
	if err != nil || ep2 != 2 {
		t.Fatalf("reserve 2 = %d, %v", ep2, err)
	}

	pub2, err := coord.PublishResetEpoch(ctx, ep2, models.CheckpointResetModeEarliest, []uint16{1}, false)
	if err != nil || pub2 != 2 {
		t.Fatalf("publish ep2 = %d, %v", pub2, err)
	}
	pub1, err := coord.PublishResetEpoch(ctx, ep1, models.CheckpointResetModeClear, []uint16{0}, false)
	if err != nil || pub1 != 3 {
		t.Fatalf("expected out-of-order publish to bump epoch to 3, got %d (%v)", pub1, err)
	}

	st, err = coord.LoadResetState(ctx)
	if err != nil || st == nil {
		t.Fatalf("LoadResetState failed: st=%+v err=%v", st, err)
	}
	if st.Epoch != 3 || !st.AffectsAny([]uint16{0}, 2) || st.AffectsAny([]uint16{2, 3}, 2) {
		t.Fatalf("unexpected AffectsAny after out-of-order publish: %+v", st)
	}
	if st.ClearEpochForVB(0) != 1 || st.ClearEpochForVB(1) != 0 {
		t.Fatalf("unexpected ClearEpochForVB: vb0=%d vb1=%d", st.ClearEpochForVB(0), st.ClearEpochForVB(1))
	}

	// Full reset prunes per-vBucket maps cleanly.
	ep4, err := coord.ReserveResetEpoch(ctx)
	if err != nil || ep4 != 4 {
		t.Fatalf("reserve 4 = %d, %v", ep4, err)
	}
	pub4, err := coord.PublishResetEpoch(ctx, ep4, models.CheckpointResetModeClear, []uint16{0, 1, 2, 3}, true)
	if err != nil || pub4 != 4 {
		t.Fatalf("publish ep4 = %d, %v", pub4, err)
	}
	st, err = coord.LoadResetState(ctx)
	if err != nil || st.AllEpoch != 4 || st.ClearAllEpoch != 4 || len(st.VBuckets) != 0 || len(st.ClearVBuckets) != 0 {
		t.Fatalf("expected per-vb maps pruned on full reset, got %+v (err=%v)", st, err)
	}

	// CAS retry path succeeds when ReplaceDocumentWithCas returns one ErrCasMismatch.
	origReplace := replaceDocumentWithCasFn
	var casInjected atomic.Bool
	replaceDocumentWithCasFn = func(ctx context.Context, agent *gocbcore.Agent, scope, col string, id, val []byte, flags, exp uint32, cas gocbcore.Cas) (gocbcore.Cas, error) {
		if casInjected.CompareAndSwap(false, true) {
			return 0, gocbcore.ErrCasMismatch
		}
		return origReplace(ctx, agent, scope, col, id, val, flags, exp, cas)
	}
	if ep5, err := coord.ReserveResetEpoch(ctx); err != nil || ep5 != 5 {
		t.Fatalf("expected CAS retry to reserve epoch 5, got %d (%v)", ep5, err)
	}

	// Out-of-order non-clear publish after a newer clear reports ErrCheckpointFenced.
	ep6, err := coord.ReserveResetEpoch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ep7, err := coord.ReserveResetEpoch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coord.PublishResetEpoch(ctx, ep7, models.CheckpointResetModeClear, []uint16{1}, false); err != nil {
		t.Fatalf("clear ep7 failed: %v", err)
	}
	if _, err := coord.PublishResetEpoch(ctx, ep6, models.CheckpointResetModeOffsets, []uint16{1}, false); !errors.Is(err, metadata.ErrCheckpointFenced) {
		t.Fatalf("expected ErrCheckpointFenced for superseded non-clear publish, got %v", err)
	}

	// Clear marks tracked CAS absent so subsequent Save stays fenced instead of unconditional.
	meta := coord.(*cbMetadata)
	meta.setTrackedCas(2, 99)
	if err := meta.Clear([]uint16{2}); err != nil {
		t.Fatalf("Clear failed: %v", err)
	}
	tracked, ok := meta.getTrackedCas(2)
	if !ok || !tracked.absent {
		t.Fatalf("expected vb 2 tracked as absent after Clear, got (%+v, %v)", tracked, ok)
	}
}

func TestCBMetadata_EpochFencedResetOutcomesAndCorruptedControlDoc(t *testing.T) {
	restoreDocOps(t)
	_ = setupCBMetadataStore(t)

	cfg := &config.Dcp{
		Metadata:   config.Metadata{Type: config.MetadataTypeCouchbase},
		Checkpoint: config.Checkpoint{Timeout: time.Second},
		Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: "grp"}},
	}
	mc := &mockClient{GetNumVBucketsFunc: func() int { return 4 }}
	m := NewCBMetadata(mc, cfg).(*cbMetadata)
	ctx := context.Background()

	// 1. Concurrent non-clear resets on overlapping vBucket: epoch 2 wins, delayed epoch 1 is fenced.
	ep1, err := m.ReserveResetEpoch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ep2, err := m.ReserveResetEpoch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	doc2 := models.NewEmptyCheckpointDocument("b1")
	doc2.Checkpoint.VbUUID = 10
	doc2.Checkpoint.SeqNo = 50
	doc2.Checkpoint.Snapshot.StartSeqNo = 50
	doc2.Checkpoint.Snapshot.EndSeqNo = 50
	doc2.ResetEpoch = ep2
	if out, sErr := m.SaveResetWithOutcome(ctx, map[uint16]*models.CheckpointDocument{0: doc2}, map[uint16]bool{0: true}, "b1", ep2); sErr != nil || len(out.Succeeded) != 1 {
		t.Fatalf("epoch 2 save failed: out=%+v err=%v", out, sErr)
	}
	if _, pErr := m.PublishResetOutcome(ctx, ep2, models.CheckpointResetModeOffsets, []uint16{0}, []uint16{0}, false); pErr != nil {
		t.Fatalf("epoch 2 publish failed: %v", pErr)
	}

	doc1 := models.NewEmptyCheckpointDocument("b1")
	doc1.Checkpoint.VbUUID = 10
	doc1.Checkpoint.SeqNo = 10
	doc1.ResetEpoch = ep1
	out1, sErr1 := m.SaveResetWithOutcome(ctx, map[uint16]*models.CheckpointDocument{0: doc1}, map[uint16]bool{0: true}, "b1", ep1)
	if !errors.Is(sErr1, metadata.ErrCheckpointFenced) || len(out1.Attempted) != 0 || len(out1.Succeeded) != 0 {
		t.Fatalf("expected epoch 1 fenced without attempting write, got out=%+v err=%v", out1, sErr1)
	}
	if _, cErr := m.ClearWithOutcome(ctx, []uint16{0}, ep1); !errors.Is(cErr, metadata.ErrCheckpointFenced) {
		t.Fatalf("expected stale epoch 1 ClearWithOutcome fenced, got %v", cErr)
	}
	if _, pErr := m.PublishResetOutcome(ctx, ep1, models.CheckpointResetModeClear, []uint16{0}, []uint16{0}, false); !errors.Is(pErr, metadata.ErrCheckpointFenced) {
		t.Fatalf("expected stale epoch 1 PublishResetOutcome fenced, got %v", pErr)
	}
	loaded, _, err := m.LoadContext(ctx, []uint16{0}, "b1")
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := loaded.Load(0); got.Checkpoint.SeqNo != 50 || got.ResetEpoch != ep2 {
		t.Fatalf("expected vb 0 preserved at seqNo=50 epoch=%d, got %+v", ep2, got)
	}

	// 2. Partial non-clear PublishResetOutcome preserves ClearVBuckets on failed vb.
	ep3, _ := m.ReserveResetEpoch(ctx)
	if _, err := m.PublishResetOutcome(ctx, ep3, models.CheckpointResetModeClear, []uint16{1, 2}, []uint16{1, 2}, false); err != nil {
		t.Fatal(err)
	}
	ep4, _ := m.ReserveResetEpoch(ctx)
	if _, err := m.PublishResetOutcome(ctx, ep4, models.CheckpointResetModeOffsets, []uint16{1, 2}, []uint16{1}, false); err != nil {
		t.Fatal(err)
	}
	st, err := m.LoadResetState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.Generation == "" {
		t.Fatal("expected non-empty Generation UUID on created reset control doc")
	}
	if st.ClearEpochForVB(1) != 0 || st.ClearEpochForVB(2) != ep3 {
		t.Fatalf("expected vb 1 clear pruned and vb 2 clear kept at %d, got vb1=%d vb2=%d", ep3, st.ClearEpochForVB(1), st.ClearEpochForVB(2))
	}

	// 3. Corrupted reset control doc wraps ErrCorruptedCheckpoint on LoadResetState and rotates Generation on replace.
	oldGen := st.Generation
	resetKey := getCheckpointResetID("grp")
	if err := createDocumentFn(ctx, nil, "", "", resetKey, []byte("{corrupt"), helpers.JSONFlags, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := m.LoadResetState(ctx); !errors.Is(err, metadata.ErrCorruptedCheckpoint) {
		t.Fatalf("expected ErrCorruptedCheckpoint for corrupt reset doc, got %v", err)
	}
	if _, err := m.ReserveResetEpoch(ctx); err != nil {
		t.Fatalf("ReserveResetEpoch failed replacing corrupt doc: %v", err)
	}
	stNew, err := m.LoadResetState(ctx)
	if err != nil || stNew.Generation == "" || stNew.Generation == oldGen {
		t.Fatalf("expected new Generation after replacing corrupt doc, old=%q new=%+v err=%v", oldGen, stNew, err)
	}

	// 4. Atomic AddXattrsWithCas timeout after commit leaves real checkpoint (no empty shell doc).
	if _, _, err := m.Load([]uint16{3}, "b1"); err != nil {
		t.Fatal(err)
	}
	origAddX := addXattrsWithCasFn
	var timedOut atomic.Bool
	addXattrsWithCasFn = func(c context.Context, a *gocbcore.Agent, sc, col string, id []byte, p string, val []byte, exp uint32) (gocbcore.Cas, error) {
		cas, aErr := origAddX(c, a, sc, col, id, p, val, exp)
		if bytes.HasSuffix(id, []byte(":3")) && timedOut.CompareAndSwap(false, true) {
			return 0, context.DeadlineExceeded
		}
		return cas, aErr
	}
	d3 := models.NewEmptyCheckpointDocument("b1")
	d3.Checkpoint.VbUUID = 77
	d3.Checkpoint.SeqNo = 500
	d3.Checkpoint.Snapshot.StartSeqNo = 500
	d3.Checkpoint.Snapshot.EndSeqNo = 500
	if err := m.Save(map[uint16]*models.CheckpointDocument{3: d3}, map[uint16]bool{3: true}, "b1"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
	if err := m.Save(map[uint16]*models.CheckpointDocument{3: d3}, map[uint16]bool{3: true}, "b1"); !errors.Is(err, metadata.ErrCheckpointFenced) {
		t.Fatalf("expected ErrCheckpointFenced on retry after ambiguous atomic create, got %v", err)
	}
	reloaded, _, err := m.Load([]uint16{3}, "b1")
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := reloaded.Load(3); got.Checkpoint.SeqNo != 500 || got.Checkpoint.VbUUID != 77 {
		t.Fatalf("expected real checkpoint seqNo=500 persisted on atomic add timeout, got %+v", got)
	}
}
