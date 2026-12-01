package metadata

import (
	"errors"

	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/wrapper"
)

// ErrCorruptedCheckpoint indicates that persisted checkpoint metadata could not
// be decoded or failed structural validation (as opposed to transient I/O or
// network errors).
var ErrCorruptedCheckpoint = errors.New("corrupted checkpoint")

type Metadata interface {
	Save(state map[uint16]*models.CheckpointDocument, dirtyOffsets map[uint16]bool, bucketUUID string) error
	Load(vbIds []uint16, bucketUUID string) (*wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument], bool, error)
	Clear(vbIds []uint16) error
}

// DirtyOnlyMetadata may be implemented by Metadata backends that persist each
// vBucket independently and therefore only require dirty vBuckets to be
// materialized in the state map passed to Save.
type DirtyOnlyMetadata interface {
	SupportsDirtyOnlySave() bool
}
