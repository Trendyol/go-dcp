package dcp

import (
	"context"
	"testing"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/storage"
)

type uncomparableStorage struct {
	storage.Storage
	tags []string
}

func (uncomparableStorage) Close() {}

func TestDcpStorageExposureAndCloseLifecycle(t *testing.T) {
	var nilInst *dcp
	if nilInst.GetStorage() != nil {
		t.Fatal("expected nil storage on nil dcp")
	}
	if nilInst.SetStorage(storage.NewMemoryStorage()) {
		t.Fatal("expected SetStorage on nil dcp to return false")
	}

	mem := storage.NewMemoryStorage()
	inst := &dcp{
		config:  &config.Dcp{},
		storage: couchbase.NewCBStorage(nil, &config.Dcp{}),
	}

	got := GetStorage(inst)
	if got == nil {
		t.Fatal("expected non-nil default storage")
	}
	got2, ok := storage.From(inst)
	if !ok || got2 != got {
		t.Fatalf("expected storage.From to match GetStorage: ok=%v got2=%v", ok, got2)
	}

	// Non-comparable concrete Storage implementations must not panic on replacement.
	u1 := uncomparableStorage{Storage: mem, tags: []string{"a"}}
	u2 := uncomparableStorage{Storage: mem, tags: []string{"b"}}
	if !SetStorage(inst, u1) {
		t.Fatal("expected SetStorage(u1) to succeed")
	}
	if !SetStorage(inst, u2) {
		t.Fatal("expected SetStorage(u2) to succeed without panicking on uncomparable interface comparison")
	}

	if !SetStorage(inst, mem) {
		t.Fatal("expected SetStorage(mem) to succeed")
	}
	if GetStorage(inst) != mem {
		t.Fatal("expected GetStorage to return injected MemoryStorage")
	}

	// Re-setting the exact same storage instance must NOT close it.
	w, err := mem.Watch(context.Background(), "merge_state")
	if err != nil {
		t.Fatalf("Watch failed: %v", err)
	}
	if !SetStorage(inst, mem) {
		t.Fatal("expected idempotent SetStorage(same) to succeed")
	}
	if mem.SnapshotMetrics().ActiveWatchers != 1 {
		t.Fatalf("idempotent SetStorage(same) closed active watcher: got %d", mem.SnapshotMetrics().ActiveWatchers)
	}

	// SetStorage after Start() is rejected.
	inst.started = true
	if SetStorage(inst, storage.NewMemoryStorage()) {
		t.Fatal("expected SetStorage after Start to return false")
	}
	inst.started = false

	inst.Close()
	if mem.SnapshotMetrics().ActiveWatchers != 0 {
		t.Fatalf("expected 0 active watchers after dcp.Close, got %d", mem.SnapshotMetrics().ActiveWatchers)
	}
	if _, open := <-w.Events(); open {
		t.Fatal("expected watcher channel to close when dcp closes")
	}

	other := storage.NewMemoryStorage()
	defer other.Close()
	if SetStorage(inst, other) {
		t.Fatal("expected SetStorage after Close to return false")
	}
	if GetStorage(inst) != mem {
		t.Fatal("expected SetStorage after Close to be ignored")
	}
}
