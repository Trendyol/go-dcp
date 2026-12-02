package metadata

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/models"
)

func TestFileMetadata(t *testing.T) {
	dir := t.TempDir()
	filePath := filepath.Join(dir, "checkpoint.json")

	cfg := &config.Dcp{
		Metadata: config.Metadata{
			Type: config.MetadataTypeFile,
			Config: map[string]string{
				config.FileMetadataFileNameConfig: filePath,
			},
		},
	}

	m := NewFSMetadata(cfg, 4)

	state, exist, err := m.Load([]uint16{0, 1}, "bucket-uuid")
	if err != nil {
		t.Fatalf("Load non-existent failed: %v", err)
	}
	if exist {
		t.Fatal("expected exist=false when file does not exist")
	}
	if state.Count() != 2 {
		t.Fatalf("expected 2 entries, got %d", state.Count())
	}

	saveState := map[uint16]*models.CheckpointDocument{
		0: {
			BucketUUID: "bucket-uuid",
			Checkpoint: &models.CheckpointDocumentCheckpoint{
				VbUUID:   100,
				SeqNo:    42,
				Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 40, EndSeqNo: 50},
			},
		},
	}
	if err := m.Save(saveState, map[uint16]bool{0: true}, "bucket-uuid"); err != nil {
		t.Fatalf("Save failed: %v", err)
	}

	loaded, exist, err := m.Load([]uint16{0}, "bucket-uuid")
	if err != nil {
		t.Fatalf("Load existing failed: %v", err)
	}
	if !exist {
		t.Fatal("expected exist=true when file exists")
	}
	doc, ok := loaded.Load(0)
	if !ok || doc.Checkpoint.SeqNo != 42 || doc.Checkpoint.VbUUID != 100 {
		t.Fatalf("unexpected loaded doc: %+v", doc)
	}

	if err := m.Clear([]uint16{0}); err != nil {
		t.Fatalf("Clear failed: %v", err)
	}
	if _, statErr := os.Stat(filePath); !os.IsNotExist(statErr) {
		t.Fatalf("expected file to be removed, statErr=%v", statErr)
	}
	// Clear on non-existent file returns nil.
	if err := m.Clear([]uint16{0}); err != nil {
		t.Fatalf("Clear on missing file failed: %v", err)
	}
}

func TestFileMetadata_RebalanceCorruptAndWriteError(t *testing.T) {
	dir := t.TempDir()
	filePath := filepath.Join(dir, "cp.json")
	cfg := &config.Dcp{
		Metadata: config.Metadata{
			Type:   config.MetadataTypeFile,
			Config: map[string]string{config.FileMetadataFileNameConfig: filePath},
		},
	}
	m := NewFSMetadata(cfg, 4)

	// Save only vb 0, then Load with vb 0 and newly assigned vb 1 (rebalance).
	if err := m.Save(map[uint16]*models.CheckpointDocument{
		0: {
			BucketUUID: "u",
			Checkpoint: &models.CheckpointDocumentCheckpoint{
				VbUUID:   1,
				SeqNo:    7,
				Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 1, EndSeqNo: 7},
			},
		},
	}, map[uint16]bool{0: true}, "u"); err != nil {
		t.Fatal(err)
	}

	loaded, exist, err := m.Load([]uint16{0, 1}, "u")
	if err != nil || !exist || loaded.Count() != 2 {
		t.Fatalf("rebalance load failed: exist=%v count=%d err=%v", exist, loaded.Count(), err)
	}
	if doc1, ok := loaded.Load(1); !ok || doc1.Checkpoint.SeqNo != 0 {
		t.Fatalf("expected initialized empty doc for new vb 1, got %+v", doc1)
	}

	// Corrupt JSON returns an explicit error instead of silently returning empty map.
	if err := os.WriteFile(filePath, []byte("{corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := m.Load([]uint16{0}, "u"); err == nil {
		t.Fatal("expected error loading corrupted JSON checkpoint file")
	}

	// Write error in non-existent directory is returned (not swallowed).
	badMeta := NewFSMetadata(&config.Dcp{
		Metadata: config.Metadata{
			Type:   config.MetadataTypeFile,
			Config: map[string]string{config.FileMetadataFileNameConfig: filepath.Join(dir, "no-such-dir", "cp.json")},
		},
	}, 2)
	if err := badMeta.Save(map[uint16]*models.CheckpointDocument{}, map[uint16]bool{}, "u"); err == nil {
		t.Fatal("expected error saving to non-existent directory")
	}
}

func TestFileMetadata_LoadReadErrorAndPanic(t *testing.T) {
	dir := t.TempDir()
	cfg := &config.Dcp{
		Metadata: config.Metadata{
			Type: config.MetadataTypeFile,
			Config: map[string]string{
				config.FileMetadataFileNameConfig: dir,
			},
		},
	}
	m := NewFSMetadata(cfg, 2)
	if _, _, err := m.Load([]uint16{0}, "uuid"); err == nil {
		t.Fatal("expected error reading directory as file")
	}

	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic for non-file metadata type")
		}
	}()
	NewFSMetadata(&config.Dcp{Metadata: config.Metadata{Type: config.MetadataTypeNoop}}, 2)
}

func TestNoopMetadata(t *testing.T) {
	cfg := &config.Dcp{
		Metadata: config.Metadata{Type: config.MetadataTypeNoop},
	}
	m := NewNoopMetadata(cfg, 4)

	if err := m.Save(nil, nil, "uuid"); err != nil {
		t.Fatalf("Save failed: %v", err)
	}
	state, exist, err := m.Load([]uint16{1, 2, 3}, "uuid-1")
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if exist {
		t.Fatal("expected exist=false for noop metadata")
	}
	if state.Count() != 3 {
		t.Fatalf("expected 3 entries, got %d", state.Count())
	}
	if doc, ok := state.Load(2); !ok || doc.BucketUUID != "uuid-1" {
		t.Fatalf("unexpected doc for vb 2: %+v", doc)
	}
	if err := m.Clear([]uint16{1}); err != nil {
		t.Fatalf("Clear failed: %v", err)
	}
	if !m.(*noopMetadata).SupportsDirtyOnlySave() {
		t.Fatal("expected noopMetadata.SupportsDirtyOnlySave() == true")
	}

	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic for non-noop metadata type")
		}
	}()
	NewNoopMetadata(&config.Dcp{Metadata: config.Metadata{Type: config.MetadataTypeFile}}, 2)
}

func TestReadMetadata(t *testing.T) {
	dir := t.TempDir()
	filePath := filepath.Join(dir, "ro.json")

	cfg := &config.Dcp{
		Metadata: config.Metadata{
			Type: config.MetadataTypeFile,
			Config: map[string]string{
				config.FileMetadataFileNameConfig: filePath,
			},
		},
	}
	inner := NewFSMetadata(cfg, 2)
	if err := inner.Save(map[uint16]*models.CheckpointDocument{
		0: {
			BucketUUID: "u",
			Checkpoint: &models.CheckpointDocumentCheckpoint{
				VbUUID:   1,
				SeqNo:    9,
				Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 1, EndSeqNo: 10},
			},
		},
	}, map[uint16]bool{0: true}, "u"); err != nil {
		t.Fatal(err)
	}

	ro := NewReadMetadata(inner)

	if err := ro.Save(map[uint16]*models.CheckpointDocument{}, map[uint16]bool{}, "u"); err != nil {
		t.Fatalf("readMetadata Save failed: %v", err)
	}
	if err := ro.Clear([]uint16{0}); err != nil {
		t.Fatalf("readMetadata Clear failed: %v", err)
	}

	loaded, exist, err := ro.Load([]uint16{0}, "u")
	if err != nil || !exist {
		t.Fatalf("expected underlying file intact: exist=%v err=%v", exist, err)
	}
	if doc, ok := loaded.Load(0); !ok || doc.Checkpoint.SeqNo != 9 {
		t.Fatalf("unexpected doc: %+v", doc)
	}
}

func TestFileMetadata_CorruptedDetection(t *testing.T) {
	dir := t.TempDir()
	filePath := filepath.Join(dir, "bad.json")
	cfg := &config.Dcp{
		Metadata: config.Metadata{
			Type:   config.MetadataTypeFile,
			Config: map[string]string{config.FileMetadataFileNameConfig: filePath},
		},
	}
	m := NewFSMetadata(cfg, 2)

	if err := os.WriteFile(filePath, []byte("{not-json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := m.Load([]uint16{0, 1}, "u"); !errors.Is(err, ErrCorruptedCheckpoint) {
		t.Fatalf("expected ErrCorruptedCheckpoint for invalid JSON file, got %v", err)
	}

	// Present entry with missing checkpoint fields is marked Corrupted; absent entry is not.
	if err := os.WriteFile(filePath, []byte(`{"0":{"bucketUuid":"u"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, exist, err := m.Load([]uint16{0, 1}, "u")
	if err != nil || !exist {
		t.Fatalf("expected load success, exist=%v err=%v", exist, err)
	}
	if d0, _ := loaded.Load(0); !d0.Corrupted {
		t.Fatalf("expected vb 0 to be marked Corrupted=true, got %+v", d0)
	}
	if d1, _ := loaded.Load(1); d1.Corrupted {
		t.Fatalf("expected missing vb 1 not to be marked Corrupted, got %+v", d1)
	}
}

func TestFileMetadata_ConcurrentSaveLoadClear(t *testing.T) {
	dir := t.TempDir()
	filePath := filepath.Join(dir, "concurrent.json")
	cfg := &config.Dcp{
		Metadata: config.Metadata{
			Type:   config.MetadataTypeFile,
			Config: map[string]string{config.FileMetadataFileNameConfig: filePath},
		},
	}
	m := NewFSMetadata(cfg, 4)

	var wg sync.WaitGroup
	for i := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for step := range 20 {
				state := map[uint16]*models.CheckpointDocument{
					uint16(id): {
						BucketUUID: "u",
						Checkpoint: &models.CheckpointDocumentCheckpoint{
							VbUUID:   100,
							SeqNo:    uint64(step + 1),
							Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 0, EndSeqNo: uint64(step + 1)},
						},
					},
				}
				if err := m.Save(state, map[uint16]bool{uint16(id): true}, "u"); err != nil {
					t.Errorf("Save failed: %v", err)
				}
				if _, _, err := m.Load([]uint16{0, 1, 2, 3}, "u"); err != nil {
					t.Errorf("Load failed: %v", err)
				}
				if step%7 == 0 {
					if err := m.Clear([]uint16{0, 1, 2, 3}); err != nil {
						t.Errorf("Clear failed: %v", err)
					}
				}
			}
		}(i)
	}
	wg.Wait()
}

func TestFileMetadata_SyncDirAndSaveClearErrorBranches(t *testing.T) {
	dir := t.TempDir()
	if err := syncDir(filepath.Join(dir, "does-not-exist")); err == nil {
		t.Fatal("expected syncDir error for non-existent directory")
	}

	// Non-empty directory at checkpoint target triggers os.Rename error (+ temp cleanup) on Save
	// and os.Remove non-ErrNotExist error on Clear.
	targetDir := filepath.Join(dir, "target-dir")
	if err := os.Mkdir(targetDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(targetDir, "keep"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	m := NewFSMetadata(&config.Dcp{
		Metadata: config.Metadata{
			Type:   config.MetadataTypeFile,
			Config: map[string]string{config.FileMetadataFileNameConfig: targetDir},
		},
	}, 2)
	if err := m.Save(map[uint16]*models.CheckpointDocument{}, nil, "u"); err == nil {
		t.Fatal("expected Save error when renaming over non-empty directory")
	}
	if err := m.Clear([]uint16{0}); err == nil {
		t.Fatal("expected Clear error when removing non-empty directory")
	}

	// JSON null checkpoint file must return ErrCorruptedCheckpoint, and Save(nil) must write {}.
	nullPath := filepath.Join(dir, "null-checkpoint.json")
	if err := os.WriteFile(nullPath, []byte("null"), 0o600); err != nil {
		t.Fatal(err)
	}
	mNull := NewFSMetadata(&config.Dcp{
		Metadata: config.Metadata{
			Type:   config.MetadataTypeFile,
			Config: map[string]string{config.FileMetadataFileNameConfig: nullPath},
		},
	}, 2)
	if _, _, err := mNull.Load([]uint16{0, 1}, "u"); !errors.Is(err, ErrCorruptedCheckpoint) {
		t.Fatalf("expected ErrCorruptedCheckpoint for null file, got %v", err)
	}
	if err := mNull.Save(nil, nil, "u"); err != nil {
		t.Fatalf("Save(nil) failed: %v", err)
	}
	if _, exist, err := mNull.Load([]uint16{0, 1}, "u"); err != nil || !exist {
		t.Fatalf("expected Save(nil) to write reloadable empty object, exist=%v err=%v", exist, err)
	}
}
