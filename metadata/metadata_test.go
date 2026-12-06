package metadata

import (
	"context"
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

	// Missing parent directories are created automatically on Save.
	nestedPath := filepath.Join(dir, "no-such-dir", "cp.json")
	nestedMeta := NewFSMetadata(&config.Dcp{
		Metadata: config.Metadata{
			Type:   config.MetadataTypeFile,
			Config: map[string]string{config.FileMetadataFileNameConfig: nestedPath},
		},
	}, 2)
	if err := nestedMeta.Save(map[uint16]*models.CheckpointDocument{}, map[uint16]bool{}, "u"); err != nil {
		t.Fatalf("expected Save to create missing parent dir, got %v", err)
	}

	// Write error when parent path is a regular file is returned (not swallowed).
	badMeta := NewFSMetadata(&config.Dcp{
		Metadata: config.Metadata{
			Type:   config.MetadataTypeFile,
			Config: map[string]string{config.FileMetadataFileNameConfig: filepath.Join(nestedPath, "cp.json")},
		},
	}, 2)
	if err := badMeta.Save(map[uint16]*models.CheckpointDocument{}, map[uint16]bool{}, "u"); err == nil {
		t.Fatal("expected error saving under a non-directory parent path")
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

type fakeResetStateMeta struct {
	Metadata
}

func (f *fakeResetStateMeta) LoadResetState(_ context.Context) (*models.CheckpointResetState, error) {
	return &models.CheckpointResetState{Epoch: 7}, nil
}

func TestFileMetadata_SymlinkAtomicUpdateAndReadWrapper(t *testing.T) {
	dir := t.TempDir()
	realDir := filepath.Join(dir, "pvc")
	targetPath := filepath.Join(realDir, "cp.json")
	linkPath := filepath.Join(dir, "cp-link.json")
	if err := os.Symlink(targetPath, linkPath); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}

	m := NewFSMetadata(&config.Dcp{
		Metadata: config.Metadata{
			Type:   config.MetadataTypeFile,
			Config: map[string]string{config.FileMetadataFileNameConfig: linkPath},
		},
	}, 4)
	if err := m.Save(map[uint16]*models.CheckpointDocument{
		0: models.NewEmptyCheckpointDocument("b1"),
	}, map[uint16]bool{0: true}, "b1"); err != nil {
		t.Fatalf("Save via dangling symlink failed: %v", err)
	}
	info, err := os.Lstat(linkPath)
	if err != nil || info.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("expected symlink preserved after Save, info=%v err=%v", info, err)
	}
	if _, err := os.Stat(targetPath); err != nil {
		t.Fatalf("expected target file created through symlink, err=%v", err)
	}

	// Concurrent atomic Update calls preserve both updates without clobbering.
	updater := m.(*fileMetadata)
	errCh := make(chan error, 2)
	for _, vb := range []uint16{1, 2} {
		vbID := vb
		go func() {
			errCh <- updater.Update(func(
				existing map[uint16]*models.CheckpointDocument,
				_ bool,
			) (map[uint16]*models.CheckpointDocument, bool, error) {
				if existing == nil {
					existing = map[uint16]*models.CheckpointDocument{}
				}
				doc := models.NewEmptyCheckpointDocument("b1")
				doc.Checkpoint.SeqNo = uint64(vbID) * 10
				existing[vbID] = doc
				return existing, false, nil
			})
		}()
	}
	for range 2 {
		if uErr := <-errCh; uErr != nil {
			t.Fatalf("Update failed: %v", uErr)
		}
	}
	all, exists, err := updater.LoadAll()
	if err != nil || !exists || len(all) != 3 {
		t.Fatalf("expected all 3 vBuckets persisted, exists=%v len=%d err=%v", exists, len(all), err)
	}

	// LoadAll filters nil entries.
	if err := os.WriteFile(targetPath, []byte(`{"0":null,"1":{"bucketUUID":"b1","checkpoint":{"seqNo":5,"vbUUID":1,"snapshot":{"startSeqNo":5,"endSeqNo":5}}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	filtered, exists, err := updater.LoadAll()
	if err != nil || !exists || len(filtered) != 1 || filtered[1] == nil {
		t.Fatalf("expected LoadAll to filter nil entries, got %+v (exists=%v err=%v)", filtered, exists, err)
	}

	// Clear removes target file while keeping symlink intact.
	if err := m.Clear([]uint16{1}); err != nil {
		t.Fatalf("Clear via symlink failed: %v", err)
	}
	if info, err := os.Lstat(linkPath); err != nil || info.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("expected symlink preserved after Clear, info=%v err=%v", info, err)
	}
	if _, err := os.Stat(targetPath); !os.IsNotExist(err) {
		t.Fatalf("expected symlink target removed by Clear, err=%v", err)
	}

	// Negative vBuckets does not panic on file or noop metadata.
	negFS := NewFSMetadata(&config.Dcp{
		Metadata: config.Metadata{
			Type:   config.MetadataTypeFile,
			Config: map[string]string{config.FileMetadataFileNameConfig: filepath.Join(dir, "neg.json")},
		},
	}, -5)
	if _, _, err := negFS.Load([]uint16{0}, "u"); err != nil {
		t.Fatalf("negative vBuckets file Load failed: %v", err)
	}
	negNoop := NewNoopMetadata(&config.Dcp{Metadata: config.Metadata{Type: config.MetadataTypeNoop}}, -5)
	if _, _, err := negNoop.Load([]uint16{0}, "u"); err != nil {
		t.Fatalf("negative vBuckets noop Load failed: %v", err)
	}

	// NewReadMetadata exposes ResetStateReader only when wrapped backend implements it.
	roFile := NewReadMetadata(m)
	if _, ok := roFile.(ResetStateReader); ok {
		t.Fatal("readMetadata wrapping fileMetadata must not implement ResetStateReader")
	}
	if dom, ok := roFile.(DirtyOnlyMetadata); !ok || !dom.SupportsDirtyOnlySave() {
		t.Fatal("readMetadata must report SupportsDirtyOnlySave()=true")
	}
	roReset := NewReadMetadata(&fakeResetStateMeta{Metadata: m})
	if r, ok := roReset.(ResetStateReader); !ok {
		t.Fatal("readMetadata wrapping ResetStateReader must implement ResetStateReader")
	} else if st, err := r.LoadResetState(context.Background()); err != nil || st == nil || st.Epoch != 7 {
		t.Fatalf("unexpected LoadResetState: st=%+v err=%v", st, err)
	}
}

func TestFileMetadata_UpdatePreservesUntouchedCorruptedEntry(t *testing.T) {
	cpPath := filepath.Join(t.TempDir(), "cp.json")
	if err := os.WriteFile(cpPath, []byte(`{"0":null,"1":{"checkpoint":{"vbUUID":11,"seqNo":5,"snapshot":{"startSeqNo":1,"endSeqNo":5}}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Dcp{
		Metadata: config.Metadata{
			Type:   config.MetadataTypeFile,
			Config: map[string]string{config.FileMetadataFileNameConfig: cpPath},
		},
	}
	fm := NewFSMetadata(cfg, 2).(*fileMetadata)
	err := fm.Update(func(existing map[uint16]*models.CheckpointDocument, exists bool) (map[uint16]*models.CheckpointDocument, bool, error) {
		if !exists {
			t.Fatal("expected file to exist")
		}
		if _, hasZero := existing[0]; !hasZero {
			t.Fatal("expected untouched corrupted vb 0 key preserved in Update input")
		}
		existing[1] = models.NewEmptyCheckpointDocument("b-uuid")
		return existing, false, nil
	})
	if err != nil {
		t.Fatalf("Update failed: %v", err)
	}
	dump, _, err := fm.Load([]uint16{0, 1}, "b-uuid")
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	doc0, ok := dump.Load(0)
	if !ok || doc0 == nil || !doc0.Corrupted {
		t.Fatalf("expected untouched vb 0 to remain marked Corrupted=true, got %+v", doc0)
	}
}
