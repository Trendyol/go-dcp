package metadata

import (
	"context"
	"errors"

	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/wrapper"
)

// ErrCorruptedCheckpoint indicates that persisted checkpoint metadata could not
// be decoded or failed structural validation (as opposed to transient I/O or
// network errors).
var ErrCorruptedCheckpoint = errors.New("corrupted checkpoint")

// ErrCheckpointFenced indicates that a checkpoint write was rejected because the
// underlying checkpoint document changed concurrently (CAS mismatch, unexpected
// creation, or deletion), such as during a cluster-wide reset or split-brain handoff.
var ErrCheckpointFenced = errors.New("checkpoint save fenced by concurrent update")

// ContextResetMetadata may be implemented by shared Metadata backends to honor
// caller context cancellation during reset SaveReset and Clear operations.
type ContextResetMetadata interface {
	SaveResetContext(
		ctx context.Context,
		state map[uint16]*models.CheckpointDocument,
		dirtyOffsets map[uint16]bool,
		bucketUUID string,
	) error
	ClearContext(ctx context.Context, vbIds []uint16) error
}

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

// ResetStateReader may be implemented by shared Metadata backends so live pods
// (including read-only instances) can observe cluster-wide checkpoint resets.
type ResetStateReader interface {
	LoadResetState(ctx context.Context) (*models.CheckpointResetState, error)
}

// ResetCoordinator may be implemented by writable shared Metadata backends (such
// as Couchbase metadata) to coordinate cluster-wide checkpoint resets across pods
// using CAS-fenced checkpoint documents and a monotonic per-group epoch.
type ResetCoordinator interface {
	ResetStateReader
	ReserveResetEpoch(ctx context.Context) (uint64, error)
	PublishResetEpoch(ctx context.Context, reservedEpoch uint64, mode string, vbIDs []uint16, allVBuckets bool) (uint64, error)
	SaveReset(state map[uint16]*models.CheckpointDocument, dirtyOffsets map[uint16]bool, bucketUUID string) error
}
