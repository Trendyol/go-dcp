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
	"github.com/Trendyol/go-dcp/metadata"
	"github.com/Trendyol/go-dcp/models"
	"github.com/couchbase/gocbcore/v10"
	"github.com/couchbase/gocbcore/v10/memd"
)

func restoreDocOps(t *testing.T) {
	t.Helper()
	origCreate := createDocumentFn
	origAdd := addDocumentFn
	origUpdate := updateDocumentFn
	origDelete := deleteDocumentFn
	origUpsertX := upsertXattrsFn
	origGetX := getXattrsFn
	origGet := getDocumentFn
	origCreatePath := createPathFn
	origDeletePath := deletePathFn
	origDeletePathsWithCas := deletePathsWithCasFn
	t.Cleanup(func() {
		createDocumentFn = origCreate
		addDocumentFn = origAdd
		updateDocumentFn = origUpdate
		deleteDocumentFn = origDelete
		upsertXattrsFn = origUpsertX
		getXattrsFn = origGetX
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
	createdDocs := map[string]bool{}

	upsertXattrsFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, id []byte, _ string, value []byte, _ uint32) error {
		mu.Lock()
		defer mu.Unlock()
		if !createdDocs[string(id)] {
			return &gocbcore.KeyValueError{StatusCode: memd.StatusKeyNotFound}
		}
		store[string(id)] = append([]byte(nil), value...)
		return nil
	}
	createDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, id []byte, _ []byte, _ uint32, _ uint32) error {
		mu.Lock()
		defer mu.Unlock()
		createdDocs[string(id)] = true
		return nil
	}
	addDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, id []byte, _ []byte, _ uint32, _ uint32) error {
		mu.Lock()
		defer mu.Unlock()
		if createdDocs[string(id)] {
			return &gocbcore.KeyValueError{StatusCode: memd.StatusKeyExists}
		}
		createdDocs[string(id)] = true
		return nil
	}
	getXattrsFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, id []byte, _ string) ([]byte, error) {
		mu.Lock()
		defer mu.Unlock()
		val, ok := store[string(id)]
		if !ok {
			return nil, &gocbcore.KeyValueError{StatusCode: memd.StatusKeyNotFound}
		}
		return val, nil
	}
	deleteDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, id []byte) error {
		mu.Lock()
		defer mu.Unlock()
		delete(store, string(id))
		delete(createdDocs, string(id))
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
	getXattrsFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, _ string) ([]byte, error) {
		return nil, errors.New("unexpected kv error")
	}
	if _, _, err := meta.Load([]uint16{0}, "buuid"); err == nil {
		t.Fatal("expected error on fatal Load error")
	}

	// ErrPathNotFound and null/empty JSON checkpoint documents are treated cleanly.
	getXattrsFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, id []byte, _ string) ([]byte, error) {
		if bytes.HasSuffix(id, []byte(":0")) {
			return nil, gocbcore.ErrPathNotFound
		}
		return []byte("null"), nil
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
	upsertXattrsFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, _ string, _ []byte, _ uint32) error {
		c := curSave.Add(1)
		defer curSave.Add(-1)
		for {
			prev := peakSave.Load()
			if c <= prev || peakSave.CompareAndSwap(prev, c) {
				break
			}
		}
		time.Sleep(2 * time.Millisecond)
		return nil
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
	getXattrsFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, _ string) ([]byte, error) {
		c := curLoad.Add(1)
		defer curLoad.Add(-1)
		for {
			prev := peakLoad.Load()
			if c <= prev || peakLoad.CompareAndSwap(prev, c) {
				break
			}
		}
		time.Sleep(2 * time.Millisecond)
		return nil, &gocbcore.KeyValueError{StatusCode: memd.StatusKeyNotFound}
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
	upsertXattrsFn = func(ctx context.Context, _ *gocbcore.Agent, _, _ string, id []byte, _ string, _ []byte, _ uint32) error {
		if bytes.HasSuffix(id, []byte(":0")) {
			return errors.New("vb0 transient kv error")
		}
		// Sleep briefly so if errgroup.WithContext had been used, ctx would already be canceled!
		time.Sleep(15 * time.Millisecond)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		mu.Lock()
		saved[string(id)] = true
		mu.Unlock()
		return nil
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

	// 2. KeyNotFound falls back to atomic addDocumentFn (CmdAdd); StatusKeyExists races cleanly back to upsertXattrsFn.
	var upsertCalls, addCalls, legacyCreateCalls atomic.Int32
	createDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, _ []byte, _ uint32, _ uint32) error {
		legacyCreateCalls.Add(1)
		return nil
	}
	upsertXattrsFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, _ string, _ []byte, _ uint32) error {
		if upsertCalls.Add(1) == 1 {
			return &gocbcore.KeyValueError{StatusCode: memd.StatusKeyNotFound}
		}
		return nil
	}
	addDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, _ []byte, _ uint32, _ uint32) error {
		addCalls.Add(1)
		return &gocbcore.KeyValueError{StatusCode: memd.StatusKeyExists}
	}

	if err := meta.Save(map[uint16]*models.CheckpointDocument{0: models.NewEmptyCheckpointDocument("b1")}, map[uint16]bool{0: true}, "b1"); err != nil {
		t.Fatalf("expected atomic add->exists->upsert retry to succeed, got %v", err)
	}
	if legacyCreateCalls.Load() != 0 || addCalls.Load() != 1 || upsertCalls.Load() != 2 {
		t.Fatalf("unexpected doc op counts: legacyCreate=%d add=%d upsert=%d",
			legacyCreateCalls.Load(), addCalls.Load(), upsertCalls.Load())
	}

	// 3. Real non-Exists error from addDocumentFn is returned without retrying upsert.
	upsertCalls.Store(0)
	addCalls.Store(0)
	addErr := errors.New("add timeout")
	addDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, _ []byte, _ uint32, _ uint32) error {
		addCalls.Add(1)
		return addErr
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
	getXattrsFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, _ string) ([]byte, error) {
		time.Sleep(40 * time.Millisecond)
		return nil, gocbcore.ErrPathNotFound
	}

	state, _, err := meta.Load([]uint16{0, 1, 2, 3}, "b1")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded instead of truncated map, got state=%v err=%v", state, err)
	}
}
