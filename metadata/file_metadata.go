package metadata

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/wrapper"
	"github.com/bytedance/sonic"
)

type fileMetadata struct {
	fileName string
	vBuckets int
	mu       sync.Mutex
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

func (s *fileMetadata) Save(state map[uint16]*models.CheckpointDocument, _ map[uint16]bool, _ string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if state == nil {
		state = map[uint16]*models.CheckpointDocument{}
	}
	data, err := sonic.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}

	dir := filepath.Dir(s.fileName)
	tmpFile, err := os.CreateTemp(dir, ".dcp-checkpoint-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmpFile.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()

	if err := tmpFile.Chmod(0o600); err != nil {
		_ = tmpFile.Close()
		return err
	}
	if _, err := tmpFile.Write(data); err != nil {
		_ = tmpFile.Close()
		return err
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		return err
	}
	if err := tmpFile.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, s.fileName); err != nil {
		return err
	}
	cleanup = false
	return syncDir(dir)
}

func (s *fileMetadata) Load(
	vbIds []uint16,
	bucketUUID string,
) (*wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument], bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	file, err := os.ReadFile(s.fileName)

	state := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](uint64(s.vBuckets))
	exist := true

	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			exist = false

			for _, vbID := range vbIds {
				state.Store(vbID, models.NewEmptyCheckpointDocument(bucketUUID))
			}
			return state, exist, nil
		}

		return nil, false, err
	}

	var raw map[uint16]*models.CheckpointDocument
	if err := sonic.Unmarshal(file, &raw); err != nil {
		return nil, true, fmt.Errorf("%w: %w", ErrCorruptedCheckpoint, err)
	}
	if raw == nil {
		return nil, true, fmt.Errorf("%w: checkpoint file decoded to null", ErrCorruptedCheckpoint)
	}

	for _, vbID := range vbIds {
		doc, ok := raw[vbID]
		if ok && doc != nil && doc.Checkpoint != nil && doc.Checkpoint.Snapshot != nil {
			state.Store(vbID, doc)
		} else {
			empty := models.NewEmptyCheckpointDocument(bucketUUID)
			if ok {
				empty.Corrupted = true
			}
			state.Store(vbID, empty)
		}
	}

	return state, exist, nil
}

// LoadAll returns a copy of all valid checkpoint entries currently persisted in
// the metadata file without requiring callers to know the total vBucket count.
func (s *fileMetadata) LoadAll() (map[uint16]*models.CheckpointDocument, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	file, err := os.ReadFile(s.fileName)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, err
	}
	var raw map[uint16]*models.CheckpointDocument
	if err := sonic.Unmarshal(file, &raw); err != nil {
		return nil, true, fmt.Errorf("%w: %w", ErrCorruptedCheckpoint, err)
	}
	if raw == nil {
		return nil, true, fmt.Errorf("%w: checkpoint file decoded to null", ErrCorruptedCheckpoint)
	}
	return raw, true, nil
}

func (s *fileMetadata) Clear(_ []uint16) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	err := os.Remove(s.fileName)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	return syncDir(filepath.Dir(s.fileName))
}

func NewFSMetadata(config *config.Dcp, vBuckets int) Metadata {
	if !config.IsFileMetadata() {
		err := errors.New("unsupported metadata type")
		logger.Log.Error("error while initialize file metadata", "error", err)
		panic(err)
	}

	return &fileMetadata{
		fileName: config.GetFileMetadata(),
		vBuckets: vBuckets,
	}
}
