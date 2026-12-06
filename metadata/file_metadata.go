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

const maxSymlinkHops = 40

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

// resolveTargetFile follows symlinks (including dangling symlinks) so atomic
// rename writes to the symlink target instead of replacing the symlink itself.
func resolveTargetFile(path string) (string, error) {
	cur := path
	for range maxSymlinkHops {
		info, err := os.Lstat(cur)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return cur, nil
			}
			return "", err
		}
		if info.Mode()&os.ModeSymlink == 0 {
			return cur, nil
		}
		linkTarget, err := os.Readlink(cur)
		if err != nil {
			return "", err
		}
		if !filepath.IsAbs(linkTarget) {
			linkTarget = filepath.Join(filepath.Dir(cur), linkTarget)
		}
		cur = filepath.Clean(linkTarget)
	}
	return "", fmt.Errorf("too many symlink levels resolving checkpoint path %q", path)
}

func writeFileAtomic(target string, state map[uint16]*models.CheckpointDocument) error {
	if state == nil {
		state = map[uint16]*models.CheckpointDocument{}
	}
	data, err := sonic.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}

	dir := filepath.Dir(target)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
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
	if err := os.Rename(tmpName, target); err != nil {
		return err
	}
	cleanup = false
	return syncDir(dir)
}

func readAllEntries(target string) (map[uint16]*models.CheckpointDocument, bool, error) {
	file, err := os.ReadFile(target)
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

func readValidEntries(target string) (map[uint16]*models.CheckpointDocument, bool, error) {
	raw, exists, err := readAllEntries(target)
	if err != nil || !exists {
		return raw, exists, err
	}
	valid := make(map[uint16]*models.CheckpointDocument, len(raw))
	for vbID, doc := range raw {
		if doc != nil && doc.Checkpoint != nil && doc.Checkpoint.Snapshot != nil {
			valid[vbID] = doc
		}
	}
	return valid, true, nil
}

func removeTargetFile(target string) error {
	if err := os.Remove(target); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	return syncDir(filepath.Dir(target))
}

func (s *fileMetadata) Save(state map[uint16]*models.CheckpointDocument, _ map[uint16]bool, _ string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	target, err := resolveTargetFile(s.fileName)
	if err != nil {
		return err
	}
	unlock, err := acquireFileLock(target)
	if err != nil {
		return err
	}
	defer unlock()

	return writeFileAtomic(target, state)
}

func (s *fileMetadata) Load(
	vbIds []uint16,
	bucketUUID string,
) (*wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument], bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	file, err := os.ReadFile(s.fileName)

	state := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](uint64(max(s.vBuckets, 0)))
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

	target, err := resolveTargetFile(s.fileName)
	if err != nil {
		return nil, false, err
	}
	return readValidEntries(target)
}

// Update executes an atomic read-modify-write cycle guarded by both the
// in-process mutex and an advisory cross-process file lock.
func (s *fileMetadata) Update(
	fn func(existing map[uint16]*models.CheckpointDocument, exists bool) (
		next map[uint16]*models.CheckpointDocument,
		remove bool,
		err error,
	),
) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	target, err := resolveTargetFile(s.fileName)
	if err != nil {
		return err
	}
	unlock, err := acquireFileLock(target)
	if err != nil {
		return err
	}
	defer unlock()

	existing, exists, err := readAllEntries(target)
	if err != nil {
		return err
	}
	next, remove, err := fn(existing, exists)
	if err != nil {
		return err
	}
	if remove {
		return removeTargetFile(target)
	}
	return writeFileAtomic(target, next)
}

func (s *fileMetadata) Clear(_ []uint16) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	target, err := resolveTargetFile(s.fileName)
	if err != nil {
		return err
	}
	unlock, err := acquireFileLock(target)
	if err != nil {
		return err
	}
	defer unlock()

	return removeTargetFile(target)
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
