package stream

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/metadata"
	"github.com/Trendyol/go-dcp/models"
	"github.com/couchbase/gocbcore/v10"
)

const (
	defaultResetWatchInterval     = 2 * time.Second
	fastResetWatchRetryInterval   = 100 * time.Millisecond
	defaultResetWatchReadTimeout  = 5 * time.Second
	defaultResetPublishTimeout    = time.Minute
	canceledResetPublishTimeout   = 5 * time.Second
	maxConsecutiveFastResetPolls  = 10
	maxFencedReloadBackoffShift   = 4
	baseFencedReloadBackoffWindow = 500 * time.Millisecond
)

var (
	// ErrInvalidCheckpointReset indicates invalid input in a CheckpointResetRequest.
	ErrInvalidCheckpointReset = errors.New("invalid checkpoint reset request")
	// ErrReadOnlyMetadata indicates checkpoint reset was requested with metadata.readOnly enabled.
	ErrReadOnlyMetadata = errors.New("cannot reset checkpoints when metadata.readOnly is enabled")
)

func normalizeResetMode(mode string) string {
	return strings.ToLower(strings.TrimSpace(mode))
}

func validateResetOffset(vbID uint16, off models.CheckpointResetOffset) error {
	if off.EndSeqNo > 0 && off.EndSeqNo < off.StartSeqNo {
		return fmt.Errorf("%w: vbID %d endSeqNo (%d) < startSeqNo (%d)", ErrInvalidCheckpointReset, vbID, off.EndSeqNo, off.StartSeqNo)
	}
	if off.StartSeqNo > 0 && off.SeqNo < off.StartSeqNo {
		return fmt.Errorf("%w: vbID %d seqNo (%d) < startSeqNo (%d)", ErrInvalidCheckpointReset, vbID, off.SeqNo, off.StartSeqNo)
	}
	if off.EndSeqNo > 0 && off.SeqNo > off.EndSeqNo {
		return fmt.Errorf("%w: vbID %d seqNo (%d) > endSeqNo (%d)", ErrInvalidCheckpointReset, vbID, off.SeqNo, off.EndSeqNo)
	}
	if off.StartSeqNo > 0 && off.EndSeqNo == 0 {
		return fmt.Errorf("%w: vbID %d startSeqNo (%d) requires non-zero endSeqNo", ErrInvalidCheckpointReset, vbID, off.StartSeqNo)
	}
	return nil
}

// ValidateCheckpointResetRequest validates mode, vBucket indices, and offset entries.
// When numVBuckets > 0, all referenced vBucket IDs must be strictly less than numVBuckets.
func ValidateCheckpointResetRequest(req models.CheckpointResetRequest, numVBuckets int) error {
	mode := normalizeResetMode(req.Mode)
	switch mode {
	case models.CheckpointResetModeClear,
		models.CheckpointResetModeEarliest,
		models.CheckpointResetModeLatest,
		models.CheckpointResetModeOffsets:
	default:
		return fmt.Errorf(
			"%w: unsupported mode %q (expected clear, earliest, latest, or offsets)",
			ErrInvalidCheckpointReset, req.Mode,
		)
	}

	if req.AllVBuckets && len(req.VBuckets) > 0 {
		return fmt.Errorf("%w: vBuckets and allVBuckets cannot both be specified", ErrInvalidCheckpointReset)
	}

	for _, vbID := range req.VBuckets {
		if numVBuckets > 0 && int(vbID) >= numVBuckets {
			return fmt.Errorf("%w: vbID %d out of range [0, %d)", ErrInvalidCheckpointReset, vbID, numVBuckets)
		}
	}

	if mode == models.CheckpointResetModeOffsets {
		if len(req.Offsets) == 0 {
			return fmt.Errorf("%w: offsets map is required when mode is %q", ErrInvalidCheckpointReset, mode)
		}
		for vbID, off := range req.Offsets {
			if numVBuckets > 0 && int(vbID) >= numVBuckets {
				return fmt.Errorf("%w: offset vbID %d out of range [0, %d)", ErrInvalidCheckpointReset, vbID, numVBuckets)
			}
			if err := validateResetOffset(vbID, off); err != nil {
				return err
			}
		}
		for _, vbID := range req.VBuckets {
			if _, ok := req.Offsets[vbID]; !ok {
				return fmt.Errorf("%w: requested vbID %d missing from offsets map", ErrInvalidCheckpointReset, vbID)
			}
		}
	}
	return nil
}

func resolveResetVBuckets(req models.CheckpointResetRequest, mode string, numVBuckets int) ([]uint16, error) {
	if len(req.VBuckets) > 0 {
		out := slices.Clone(req.VBuckets)
		slices.Sort(out)
		return slices.Compact(out), nil
	}
	if mode == models.CheckpointResetModeOffsets && !req.AllVBuckets {
		out := make([]uint16, 0, len(req.Offsets))
		for vbID := range req.Offsets {
			out = append(out, vbID)
		}
		slices.Sort(out)
		return out, nil
	}
	if numVBuckets <= 0 {
		return nil, fmt.Errorf("%w: vBuckets must be specified when total vBucket count is unavailable", ErrInvalidCheckpointReset)
	}
	out := make([]uint16, numVBuckets)
	for i := range numVBuckets {
		out[i] = uint16(i)
	}
	if mode == models.CheckpointResetModeOffsets {
		for _, vbID := range out {
			if _, ok := req.Offsets[vbID]; !ok {
				return nil, fmt.Errorf("%w: allVBuckets set but vbID %d missing from offsets map", ErrInvalidCheckpointReset, vbID)
			}
		}
	}
	return out, nil
}

func fetchActiveVbUUIDs(
	ctx context.Context,
	cp *checkpoint,
	vbIDs []uint16,
) (map[uint16]gocbcore.VbUUID, error) {
	result := make(map[uint16]gocbcore.VbUUID, len(vbIDs))
	if len(vbIDs) == 0 || cp.client == nil {
		return result, nil
	}
	fetchCtx, cancelFetch := context.WithCancel(ctx)
	defer cancelFetch()

	var (
		mu       sync.Mutex
		wg       sync.WaitGroup
		firstErr error
		sem      = make(chan struct{}, 32)
	)
	for _, vbID := range vbIDs {
		select {
		case sem <- struct{}{}:
		case <-fetchCtx.Done():
			wg.Wait()
			if firstErr != nil {
				return nil, firstErr
			}
			return nil, ctx.Err()
		}
		wg.Add(1)
		go func(vb uint16) {
			defer wg.Done()
			defer func() { <-sem }()
			if fetchCtx.Err() != nil {
				return
			}
			logs, err := cp.getFailOverLogsCtx(fetchCtx, vb)
			if err != nil || len(logs) == 0 {
				if err == nil {
					err = fmt.Errorf("empty failover logs for vbID %d", vb)
				}
				mu.Lock()
				if firstErr == nil {
					firstErr = err
					cancelFetch()
				}
				mu.Unlock()
				return
			}
			mu.Lock()
			result[vb] = logs[0].VbUUID
			mu.Unlock()
		}(vbID)
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return result, nil
}

func buildResetDocsEarliest(
	ctx context.Context,
	cp *checkpoint,
	vbIDs []uint16,
	bucketUUID string,
) (map[uint16]*models.CheckpointDocument, error) {
	var zeroUUIDs map[uint16]gocbcore.VbUUID
	if cp.config != nil && requiresNonZeroEmptyVbUUID(cp.config.Checkpoint.AutoReset) {
		if cp.client == nil {
			return nil, fmt.Errorf(
				"%w: couchbase client is required for mode %q when checkpoint.autoReset is %q",
				ErrInvalidCheckpointReset, models.CheckpointResetModeEarliest, cp.config.Checkpoint.AutoReset,
			)
		}
		var err error
		zeroUUIDs, err = fetchActiveVbUUIDs(ctx, cp, vbIDs)
		if err != nil {
			return nil, fmt.Errorf("fetch failover logs: %w", err)
		}
		for _, vbID := range vbIDs {
			if zeroUUIDs[vbID] == 0 {
				return nil, fmt.Errorf("empty vbUUID in failover logs for vbID %d", vbID)
			}
		}
	}
	docs := make(map[uint16]*models.CheckpointDocument, len(vbIDs))
	for _, vbID := range vbIDs {
		doc := models.NewEmptyCheckpointDocument(bucketUUID)
		if zeroUUIDs != nil {
			doc.Checkpoint.VbUUID = uint64(zeroUUIDs[vbID])
		}
		docs[vbID] = doc
	}
	return docs, nil
}

func buildResetDocsLatest(
	ctx context.Context,
	cp *checkpoint,
	vbIDs []uint16,
	bucketUUID string,
) (map[uint16]*models.CheckpointDocument, error) {
	if cp.client == nil {
		return nil, fmt.Errorf("%w: couchbase client is required for mode %q", ErrInvalidCheckpointReset, models.CheckpointResetModeLatest)
	}
	seqNos, err := cp.getVBucketSeqNosCtx(ctx)
	if err != nil {
		return nil, fmt.Errorf("fetch vbucket seqNos: %w", err)
	}
	uuids, err := fetchActiveVbUUIDs(ctx, cp, vbIDs)
	if err != nil {
		return nil, fmt.Errorf("fetch failover logs: %w", err)
	}
	needsNonZeroEmpty := cp.config != nil && requiresNonZeroEmptyVbUUID(cp.config.Checkpoint.AutoReset)
	docs := make(map[uint16]*models.CheckpointDocument, len(vbIDs))
	for _, vbID := range vbIDs {
		seqNo, _ := seqNos.Load(vbID)
		vbUUID := uuids[vbID]
		if vbUUID == 0 && (seqNo > 0 || needsNonZeroEmpty) {
			return nil, fmt.Errorf("empty vbUUID in failover logs for vbID %d", vbID)
		}
		off := &models.Offset{
			SnapshotMarker: &models.SnapshotMarker{StartSeqNo: seqNo, EndSeqNo: seqNo},
			VbUUID:         vbUUID,
			SeqNo:          seqNo,
		}
		docs[vbID] = buildCheckpointDocument(off, bucketUUID)
	}
	return docs, nil
}

func buildResetDocsOffsets(
	ctx context.Context,
	cp *checkpoint,
	vbIDs []uint16,
	offsets map[uint16]models.CheckpointResetOffset,
	bucketUUID string,
) (map[uint16]*models.CheckpointDocument, error) {
	needUUID := make([]uint16, 0)
	for _, vbID := range vbIDs {
		entry := offsets[vbID]
		if entry.VbUUID == 0 && (entry.SeqNo > 0 || (cp.config != nil && requiresNonZeroEmptyVbUUID(cp.config.Checkpoint.AutoReset))) {
			needUUID = append(needUUID, vbID)
		}
	}
	var resolved map[uint16]gocbcore.VbUUID
	if len(needUUID) > 0 {
		if cp.client == nil {
			return nil, fmt.Errorf("%w: vbUUID is required for non-zero offsets without a couchbase client", ErrInvalidCheckpointReset)
		}
		var err error
		resolved, err = fetchActiveVbUUIDs(ctx, cp, needUUID)
		if err != nil {
			return nil, fmt.Errorf("resolve vbUUID from failover logs: %w", err)
		}
	}
	needsNonZeroEmpty := cp.config != nil && requiresNonZeroEmptyVbUUID(cp.config.Checkpoint.AutoReset)
	docs := make(map[uint16]*models.CheckpointDocument, len(vbIDs))
	for _, vbID := range vbIDs {
		entry := offsets[vbID]
		vbUUID := gocbcore.VbUUID(entry.VbUUID)
		if vbUUID == 0 && resolved != nil {
			vbUUID = resolved[vbID]
		}
		if vbUUID == 0 && (entry.SeqNo > 0 || needsNonZeroEmpty) {
			return nil, fmt.Errorf("empty vbUUID in failover logs for vbID %d", vbID)
		}
		startSeq, endSeq := entry.StartSeqNo, entry.EndSeqNo
		if startSeq == 0 && endSeq == 0 {
			startSeq, endSeq = entry.SeqNo, entry.SeqNo
		}
		off := &models.Offset{
			SnapshotMarker: &models.SnapshotMarker{StartSeqNo: startSeq, EndSeqNo: endSeq},
			VbUUID:         vbUUID,
			SeqNo:          entry.SeqNo,
		}
		docs[vbID] = buildCheckpointDocument(off, bucketUUID)
	}
	return docs, nil
}

type allStateMetadata interface {
	LoadAll() (map[uint16]*models.CheckpointDocument, bool, error)
}

type atomicUpdateMetadata interface {
	Update(
		fn func(existing map[uint16]*models.CheckpointDocument, exists bool) (
			next map[uint16]*models.CheckpointDocument,
			remove bool,
			err error,
		),
	) error
}

type readOnlyMetadataMarker interface {
	IsReadOnly() bool
}

func saveMergedResetMetadata(
	ctx context.Context,
	meta metadata.Metadata,
	docs map[uint16]*models.CheckpointDocument,
	dirty map[uint16]bool,
	bucketUUID string,
) error {
	if ctxMeta, ok := meta.(metadata.ContextResetMetadata); ok {
		return ctxMeta.SaveResetContext(ctx, docs, dirty, bucketUUID)
	}
	if coord, ok := meta.(metadata.ResetCoordinator); ok {
		return coord.SaveReset(docs, dirty, bucketUUID)
	}
	return meta.Save(docs, dirty, bucketUUID)
}

func inheritExistingBucketUUID(docs, existing map[uint16]*models.CheckpointDocument, bucketUUID string) {
	if bucketUUID != "" {
		return
	}
	var inferred string
	for _, doc := range existing {
		if doc != nil && doc.BucketUUID != "" {
			inferred = doc.BucketUUID
			break
		}
	}
	if inferred == "" {
		return
	}
	for _, doc := range docs {
		if doc != nil && doc.BucketUUID == "" {
			doc.BucketUUID = inferred
		}
	}
}

func saveResetDocs(
	ctx context.Context,
	meta metadata.Metadata,
	docs map[uint16]*models.CheckpointDocument,
	vbIDs []uint16,
	numVBuckets int,
	bucketUUID string,
	reservedEpoch uint64,
) (metadata.ResetMutationResult, error) {
	dirtyOnly := false
	if dom, ok := meta.(metadata.DirtyOnlyMetadata); ok {
		dirtyOnly = dom.SupportsDirtyOnlySave()
	}

	dirty := make(map[uint16]bool, len(vbIDs))
	if dirtyOnly || (numVBuckets > 0 && len(vbIDs) >= numVBuckets) {
		for _, vbID := range vbIDs {
			dirty[vbID] = true
		}
		if om, ok := meta.(metadata.OutcomeResetMetadata); ok {
			return om.SaveResetWithOutcome(ctx, docs, dirty, bucketUUID, reservedEpoch)
		}
		err := saveMergedResetMetadata(ctx, meta, docs, dirty, bucketUUID)
		if err != nil {
			return metadata.ResetMutationResult{}, err
		}
		return metadata.ResetMutationResult{Attempted: vbIDs, Succeeded: vbIDs}, nil
	}

	if updater, ok := meta.(atomicUpdateMetadata); ok {
		return savePartialResetDocsAtomic(updater, docs, vbIDs, bucketUUID)
	}
	return savePartialResetDocsLegacy(ctx, meta, docs, dirty, vbIDs, numVBuckets, bucketUUID)
}

func savePartialResetDocsAtomic(
	updater atomicUpdateMetadata,
	docs map[uint16]*models.CheckpointDocument,
	vbIDs []uint16,
	bucketUUID string,
) (metadata.ResetMutationResult, error) {
	err := updater.Update(func(
		existing map[uint16]*models.CheckpointDocument,
		exists bool,
	) (map[uint16]*models.CheckpointDocument, bool, error) {
		merged := make(map[uint16]*models.CheckpointDocument, max(len(existing), len(vbIDs)))
		if exists {
			inheritExistingBucketUUID(docs, existing, bucketUUID)
			for vbID, doc := range existing {
				if doc != nil {
					merged[vbID] = doc
				}
			}
		}
		for _, vbID := range vbIDs {
			merged[vbID] = docs[vbID]
		}
		return merged, false, nil
	})
	if err != nil {
		return metadata.ResetMutationResult{}, fmt.Errorf("update checkpoints for partial reset: %w", err)
	}
	return metadata.ResetMutationResult{Attempted: vbIDs, Succeeded: vbIDs}, nil
}

func savePartialResetDocsLegacy(
	ctx context.Context,
	meta metadata.Metadata,
	docs map[uint16]*models.CheckpointDocument,
	dirty map[uint16]bool,
	vbIDs []uint16,
	numVBuckets int,
	bucketUUID string,
) (metadata.ResetMutationResult, error) {
	// Full-state metadata backend without atomic Update: preserve untouched vBuckets on partial reset.
	merged := make(map[uint16]*models.CheckpointDocument, max(numVBuckets, len(vbIDs)))
	if loader, ok := meta.(allStateMetadata); ok {
		existing, exists, err := loader.LoadAll()
		if err != nil {
			return metadata.ResetMutationResult{}, fmt.Errorf("load existing checkpoints for partial reset: %w", err)
		}
		if exists {
			inheritExistingBucketUUID(docs, existing, bucketUUID)
			for vbID, doc := range existing {
				if doc != nil {
					merged[vbID] = doc
					dirty[vbID] = false
				}
			}
		}
	} else if numVBuckets > 0 {
		allVBs := make([]uint16, numVBuckets)
		for i := range numVBuckets {
			allVBs[i] = uint16(i)
		}
		existing, _, err := meta.Load(allVBs, bucketUUID)
		if err != nil {
			return metadata.ResetMutationResult{}, fmt.Errorf("load existing checkpoints for partial reset: %w", err)
		}
		if existing != nil {
			existing.Range(func(vbID uint16, doc *models.CheckpointDocument) bool {
				if doc != nil {
					merged[vbID] = doc
					dirty[vbID] = false
				}
				return true
			})
		}
	}
	for _, vbID := range vbIDs {
		merged[vbID] = docs[vbID]
		dirty[vbID] = true
	}
	if err := saveMergedResetMetadata(ctx, meta, merged, dirty, bucketUUID); err != nil {
		return metadata.ResetMutationResult{}, err
	}
	return metadata.ResetMutationResult{Attempted: vbIDs, Succeeded: vbIDs}, nil
}

func clearMetadataContext(ctx context.Context, meta metadata.Metadata, vbIDs []uint16) error {
	if ctxMeta, ok := meta.(metadata.ContextResetMetadata); ok {
		return ctxMeta.ClearContext(ctx, vbIDs)
	}
	return meta.Clear(vbIDs)
}

func clearResetDocs(
	ctx context.Context,
	meta metadata.Metadata,
	vbIDs []uint16,
	partial bool,
	bucketUUID string,
	reservedEpoch uint64,
) (metadata.ResetMutationResult, error) {
	if partial {
		if updater, ok := meta.(atomicUpdateMetadata); ok {
			err := updater.Update(func(
				existing map[uint16]*models.CheckpointDocument,
				exists bool,
			) (map[uint16]*models.CheckpointDocument, bool, error) {
				if !exists {
					return nil, true, nil
				}
				cleaned := make(map[uint16]*models.CheckpointDocument, len(existing))
				for vbID, doc := range existing {
					if doc != nil {
						cleaned[vbID] = doc
					}
				}
				for _, vbID := range vbIDs {
					delete(cleaned, vbID)
				}
				return cleaned, len(cleaned) == 0, nil
			})
			if err != nil {
				return metadata.ResetMutationResult{}, fmt.Errorf("update checkpoints for partial clear: %w", err)
			}
			return metadata.ResetMutationResult{Attempted: vbIDs, Succeeded: vbIDs}, nil
		}
		if loader, ok := meta.(allStateMetadata); ok {
			existing, exists, err := loader.LoadAll()
			if err != nil {
				return metadata.ResetMutationResult{}, fmt.Errorf("load existing checkpoints for partial clear: %w", err)
			}
			if exists {
				for vbID, doc := range existing {
					if doc == nil {
						delete(existing, vbID)
					}
				}
				for _, vbID := range vbIDs {
					delete(existing, vbID)
				}
				if len(existing) == 0 {
					if err := clearMetadataContext(ctx, meta, vbIDs); err != nil {
						return metadata.ResetMutationResult{}, err
					}
					return metadata.ResetMutationResult{Attempted: vbIDs, Succeeded: vbIDs}, nil
				}
				dirty := make(map[uint16]bool, len(existing))
				for vbID := range existing {
					dirty[vbID] = true
				}
				if err := saveMergedResetMetadata(ctx, meta, existing, dirty, bucketUUID); err != nil {
					return metadata.ResetMutationResult{}, err
				}
				return metadata.ResetMutationResult{Attempted: vbIDs, Succeeded: vbIDs}, nil
			}
		}
	}
	if om, ok := meta.(metadata.OutcomeResetMetadata); ok {
		return om.ClearWithOutcome(ctx, vbIDs, reservedEpoch)
	}
	if err := clearMetadataContext(ctx, meta, vbIDs); err != nil {
		return metadata.ResetMutationResult{}, err
	}
	return metadata.ResetMutationResult{Attempted: vbIDs, Succeeded: vbIDs}, nil
}

func buildResetDocsByMode(
	ctx context.Context,
	cp *checkpoint,
	mode string,
	vbIDs []uint16,
	offsets map[uint16]models.CheckpointResetOffset,
	bucketUUID string,
) (map[uint16]*models.CheckpointDocument, error) {
	switch mode {
	case models.CheckpointResetModeEarliest:
		return buildResetDocsEarliest(ctx, cp, vbIDs, bucketUUID)
	case models.CheckpointResetModeLatest:
		return buildResetDocsLatest(ctx, cp, vbIDs, bucketUUID)
	case models.CheckpointResetModeOffsets:
		return buildResetDocsOffsets(ctx, cp, vbIDs, offsets, bucketUUID)
	default:
		return nil, fmt.Errorf("%w: unsupported mode %q", ErrInvalidCheckpointReset, mode)
	}
}

func isFullResetScope(req models.CheckpointResetRequest, mode string, vbCount, numVBuckets int) bool {
	return req.AllVBuckets ||
		(len(req.VBuckets) == 0 && mode != models.CheckpointResetModeOffsets) ||
		(numVBuckets > 0 && vbCount >= numVBuckets)
}

func stampResetEpoch(docs map[uint16]*models.CheckpointDocument, epoch uint64) {
	if epoch == 0 {
		return
	}
	for _, doc := range docs {
		if doc != nil {
			doc.ResetEpoch = epoch
		}
	}
}

func publishResetEpochIfCoordinated(
	ctx context.Context,
	coord metadata.ResetCoordinator,
	reservedEpoch uint64,
	mode string,
	outcome metadata.ResetMutationResult,
	allSucceeded bool,
) (uint64, error) {
	if coord == nil || (len(outcome.Attempted) == 0 && len(outcome.Succeeded) == 0) {
		return 0, nil
	}
	if publisher, ok := coord.(metadata.ResetOutcomePublisher); ok {
		publishedEpoch, err := publisher.PublishResetOutcome(
			ctx, reservedEpoch, mode, outcome.Attempted, outcome.Succeeded, allSucceeded,
		)
		if err != nil {
			return 0, fmt.Errorf("publish checkpoint reset epoch: %w", err)
		}
		return publishedEpoch, nil
	}
	if len(outcome.Succeeded) == 0 {
		return 0, nil
	}
	publishedEpoch, err := coord.PublishResetEpoch(ctx, reservedEpoch, mode, outcome.Succeeded, allSucceeded)
	if err != nil {
		return 0, fmt.Errorf("publish checkpoint reset epoch: %w", err)
	}
	return publishedEpoch, nil
}

func resetPublishContext(parent context.Context, cfg *config.Dcp) (context.Context, context.CancelFunc) {
	timeout := defaultResetPublishTimeout
	if cfg != nil && cfg.Checkpoint.Timeout > 0 {
		timeout = cfg.Checkpoint.Timeout
	}
	if parent.Err() != nil {
		// Cap post-cancellation epoch publish grace window so pod shutdown cannot
		// stall behind an unreachable KV cluster past terminationGracePeriodSeconds.
		timeout = min(timeout, canceledResetPublishTimeout)
	}
	return context.WithTimeout(context.WithoutCancel(parent), timeout)
}

func applyResetMutation(
	ctx context.Context,
	meta metadata.Metadata,
	req models.CheckpointResetRequest,
	mode string,
	docs map[uint16]*models.CheckpointDocument,
	vbIDs []uint16,
	numVBuckets int,
	bucketUUID string,
	reservedEpoch uint64,
) (metadata.ResetMutationResult, error) {
	if err := ctx.Err(); err != nil {
		return metadata.ResetMutationResult{}, err
	}
	if mode == models.CheckpointResetModeClear {
		partial := len(req.VBuckets) > 0 && !req.AllVBuckets && (numVBuckets <= 0 || len(vbIDs) < numVBuckets)
		outcome, err := clearResetDocs(ctx, meta, vbIDs, partial, bucketUUID, reservedEpoch)
		if err != nil {
			return outcome, fmt.Errorf("clear checkpoints: %w", err)
		}
		return outcome, nil
	}
	stampResetEpoch(docs, reservedEpoch)
	outcome, err := saveResetDocs(ctx, meta, docs, vbIDs, numVBuckets, bucketUUID, reservedEpoch)
	if err != nil {
		return outcome, fmt.Errorf("save reset checkpoints: %w", err)
	}
	return outcome, nil
}

// ResetCheckpoints clears or rewrites persisted checkpoints according to req.
// Safe for offline CLI/ops usage as well as live stream resets (via (*stream).ResetCheckpoints).
func ResetCheckpoints(
	ctx context.Context,
	client couchbase.Client,
	meta metadata.Metadata,
	cfg *config.Dcp,
	req models.CheckpointResetRequest,
) (*models.CheckpointResetResult, error) {
	if meta == nil {
		return nil, fmt.Errorf("%w: metadata backend is nil", ErrInvalidCheckpointReset)
	}
	if (cfg != nil && cfg.Metadata.ReadOnly) || isReadOnlyMetadata(meta) {
		return nil, ErrReadOnlyMetadata
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	numVBuckets := 0
	if client != nil {
		numVBuckets = client.GetNumVBuckets()
	}
	if err := ValidateCheckpointResetRequest(req, numVBuckets); err != nil {
		return nil, err
	}

	mode := normalizeResetMode(req.Mode)
	vbIDs, err := resolveResetVBuckets(req, mode, numVBuckets)
	if err != nil {
		return nil, err
	}

	cp := &checkpoint{client: client, metadata: meta, config: cfg}
	if cfg != nil && cfg.Checkpoint.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cfg.Checkpoint.Timeout)
		defer cancel()
	}

	bucketUUID := ""
	if client != nil {
		bucketUUID = cp.currentBucketUUID()
	}

	var docs map[uint16]*models.CheckpointDocument
	if mode != models.CheckpointResetModeClear {
		docs, err = buildResetDocsByMode(ctx, cp, mode, vbIDs, req.Offsets, bucketUUID)
		if err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	publishedEpoch, err := executeCoordinatedReset(ctx, meta, cfg, req, mode, docs, vbIDs, numVBuckets, bucketUUID)
	if err != nil {
		return nil, err
	}
	return &models.CheckpointResetResult{
		Mode:       mode,
		BucketUUID: bucketUUID,
		VBuckets:   vbIDs,
		ResetEpoch: publishedEpoch,
		ResetCount: len(vbIDs),
	}, nil
}

func executeCoordinatedReset(
	ctx context.Context,
	meta metadata.Metadata,
	cfg *config.Dcp,
	req models.CheckpointResetRequest,
	mode string,
	docs map[uint16]*models.CheckpointDocument,
	vbIDs []uint16,
	numVBuckets int,
	bucketUUID string,
) (uint64, error) {
	coord, _ := meta.(metadata.ResetCoordinator)
	var (
		reservedEpoch uint64
		err           error
	)
	if coord != nil {
		reservedEpoch, err = coord.ReserveResetEpoch(ctx)
		if err != nil {
			return 0, fmt.Errorf("reserve checkpoint reset epoch: %w", err)
		}
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	outcome, mutErr := applyResetMutation(ctx, meta, req, mode, docs, vbIDs, numVBuckets, bucketUUID, reservedEpoch)
	allSucceeded := mutErr == nil && isFullResetScope(req, mode, len(vbIDs), numVBuckets) && len(outcome.Succeeded) == len(vbIDs)
	var (
		publishedEpoch uint64
		pubErr         error
	)
	if len(outcome.Attempted) > 0 || len(outcome.Succeeded) > 0 {
		pubCtx, pubCancel := resetPublishContext(ctx, cfg)
		publishedEpoch, pubErr = publishResetEpochIfCoordinated(pubCtx, coord, reservedEpoch, mode, outcome, allSucceeded)
		pubCancel()
	}
	if mutErr != nil {
		return 0, errors.Join(mutErr, pubErr)
	}
	return publishedEpoch, pubErr
}

func isReadOnlyMetadata(meta metadata.Metadata) bool {
	ro, ok := meta.(readOnlyMetadataMarker)
	return ok && ro.IsReadOnly()
}

func vBucketsIntersect(a, b []uint16) bool {
	if len(a) == 0 || len(b) == 0 {
		return false
	}
	set := make(map[uint16]struct{}, len(a))
	for _, vb := range a {
		set[vb] = struct{}{}
	}
	for _, vb := range b {
		if _, ok := set[vb]; ok {
			return true
		}
	}
	return false
}

func (s *stream) effectiveNumVBuckets() int {
	n := int(s.numVBuckets.Load())
	if n <= 0 && s.client != nil {
		n = s.client.GetNumVBuckets()
	}
	return n
}

func (s *stream) prepareLiveResetLocked(
	req models.CheckpointResetRequest,
	numVBuckets int,
) (models.CheckpointResetRequest, bool, error) {
	effectiveReq := req
	mode := normalizeResetMode(req.Mode)
	s.stateMu.RLock()
	wasOpen := s.open
	assigned := s.currentAssignedVBIDsLocked()
	s.stateMu.RUnlock()

	if len(effectiveReq.VBuckets) == 0 && !effectiveReq.AllVBuckets && mode != models.CheckpointResetModeOffsets {
		if len(assigned) == 0 {
			return effectiveReq, false, fmt.Errorf(
				"%w: no locally assigned vBuckets (specify vBuckets or set allVBuckets=true)",
				ErrInvalidCheckpointReset,
			)
		}
		effectiveReq.VBuckets = assigned
	}
	targetVBIDs, err := resolveResetVBuckets(effectiveReq, mode, numVBuckets)
	if err != nil {
		return effectiveReq, false, err
	}
	dirtyOnly := false
	if dom, ok := s.metadata.(metadata.DirtyOnlyMetadata); ok {
		dirtyOnly = dom.SupportsDirtyOnlySave()
	}
	return effectiveReq, wasOpen && (!dirtyOnly || vBucketsIntersect(assigned, targetVBIDs)), nil
}

// ResetCheckpoints atomically pauses the live stream without flushing stale offsets
// (when any assigned vBucket or full-state metadata file is affected), applies the
// requested checkpoint reset under the shared checkpoint save lock, publishes the
// cluster-wide reset epoch when supported by the metadata backend, and reopens the
// stream if it was paused.
func (s *stream) ResetCheckpoints(
	ctx context.Context,
	req models.CheckpointResetRequest,
) (*models.CheckpointResetResult, error) {
	if (s.config != nil && s.config.Metadata.ReadOnly) || isReadOnlyMetadata(s.metadata) {
		return nil, ErrReadOnlyMetadata
	}
	if s.closed.Load() {
		return nil, errors.New("stream is permanently closed")
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	numVBuckets := s.effectiveNumVBuckets()
	if err := ValidateCheckpointResetRequest(req, numVBuckets); err != nil {
		return nil, err
	}

	s.opMu.Lock()
	defer s.opMu.Unlock()

	if s.closed.Load() {
		return nil, errors.New("stream is permanently closed")
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	effectiveReq, needLocalBounce, err := s.prepareLiveResetLocked(req, numVBuckets)
	if err != nil {
		return nil, err
	}
	if needLocalBounce {
		// Close without saving stale pre-reset offsets and without marking lifecycle terminal
		// so s.stopCh stays open while the stream reopens from the reset checkpoints.
		s.closeLockedForReset()
	}

	s.checkpointSaveLock.Lock()
	res, err := ResetCheckpoints(ctx, s.client, s.metadata, s.config, effectiveReq)
	if err == nil {
		s.checkpointSaveSeq.Add(1)
	}
	s.checkpointSaveLock.Unlock()

	reopenErr := s.finishLiveResetLocked(needLocalBounce, res, err)
	return res, errors.Join(err, reopenErr)
}

func (s *stream) finishLiveResetLocked(needLocalBounce bool, res *models.CheckpointResetResult, err error) error {
	var reopenErr error
	if needLocalBounce && !s.closed.Load() {
		reopenErr = s.safeReopenAfterResetLocked("live-reset")
		if res != nil {
			res.Reopened = s.IsOpen()
		}
		if s.resetReopenPending.Load() {
			s.scheduleResetReopenRetry()
		}
	} else if !needLocalBounce && err == nil && res != nil && res.ResetEpoch > 0 {
		s.notifyResetWatch()
	}
	if err == nil && reopenErr == nil && res != nil {
		logger.Log.Info(
			"checkpoints reset",
			"mode", res.Mode,
			"resetCount", res.ResetCount,
			"resetEpoch", res.ResetEpoch,
			"reopened", res.Reopened,
		)
	}
	return reopenErr
}

func (s *stream) scheduleResetReopenRetry() {
	if _, ok := s.metadata.(metadata.ResetStateReader); ok {
		s.startResetWatcher()
		s.notifyResetWatch()
		return
	}
	s.resetWatchMu.Lock()
	if s.resetWatchStarted || s.resetWatchStopped || s.closed.Load() {
		s.resetWatchMu.Unlock()
		return
	}
	s.resetWatchStarted = true
	s.resetWatchWg.Add(1)
	s.resetWatchMu.Unlock()

	go s.reopenRetryLoop()
}

func (s *stream) reopenRetryLoop() {
	defer func() {
		s.resetWatchMu.Lock()
		s.resetWatchStarted = false
		s.resetWatchMu.Unlock()
		s.resetWatchWg.Done()
	}()
	interval := s.effectiveResetWatchInterval()
	timer := time.NewTimer(interval)
	defer timer.Stop()
	for s.resetReopenPending.Load() && !s.closed.Load() {
		select {
		case <-s.closedCh:
			return
		case <-timer.C:
		}
		if s.closed.Load() {
			return
		}
		s.retryPendingResetReopen()
		if !s.resetReopenPending.Load() {
			return
		}
		timer.Reset(interval)
	}
}

func (s *stream) effectiveResetWatchInterval() time.Duration {
	if s.resetWatchInterval > 0 {
		return s.resetWatchInterval
	}
	return defaultResetWatchInterval
}

func (s *stream) resetWatchReadTimeout() time.Duration {
	timeout := defaultResetWatchReadTimeout
	if s.config != nil && s.config.Checkpoint.Timeout > 0 && s.config.Checkpoint.Timeout < timeout {
		timeout = s.config.Checkpoint.Timeout
	}
	return timeout
}

func (s *stream) onCheckpointSaveFenced() {
	s.saveFencedPending.Store(true)
	s.notifyResetWatch()
}

func (s *stream) notifyResetWatch() {
	if s.resetWakeCh == nil {
		return
	}
	select {
	case s.resetWakeCh <- struct{}{}:
	default:
	}
}

func (s *stream) notifyResetWatchIfNewer(cp *checkpoint) {
	if cp != nil && cp.loadedResetEpoch() > s.resetEpoch.Load() {
		s.notifyResetWatch()
	}
}

func (s *stream) startResetWatcher() {
	reader, ok := s.metadata.(metadata.ResetStateReader)
	if !ok || reader == nil {
		return
	}
	s.resetWatchMu.Lock()
	if s.resetWatchStarted || s.resetWatchStopped || s.closed.Load() {
		s.resetWatchMu.Unlock()
		return
	}
	if s.resetWakeCh == nil {
		s.resetWakeCh = make(chan struct{}, 1)
	}
	s.resetWatchStarted = true
	s.resetWatchWg.Add(1)
	s.resetWatchMu.Unlock()

	go s.resetWatchLoop(reader)
}

func (s *stream) stopResetWatcher() {
	s.resetWatchMu.Lock()
	s.resetWatchStopped = true
	s.resetWatchMu.Unlock()
	s.resetWatchWg.Wait()
}

type resetWatchState struct {
	lastEpoch        uint64
	lastNextEpoch    uint64
	fastPollCount    int
	fencedBackoffExp int
	nextFencedReload time.Time
}

func (s *stream) resetWatchLoop(reader metadata.ResetStateReader) {
	defer s.resetWatchWg.Done()

	interval := s.effectiveResetWatchInterval()
	retryInterval := min(interval, fastResetWatchRetryInterval)
	timer := time.NewTimer(interval)
	defer timer.Stop()

	var ws resetWatchState
	for {
		select {
		case <-s.closedCh:
			return
		case <-s.resetWakeCh:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		case <-timer.C:
		}

		if s.closed.Load() {
			return
		}
		if s.pollRemoteResetStateWithTracker(reader, &ws) {
			timer.Reset(retryInterval)
		} else {
			timer.Reset(interval)
		}
	}
}

func (s *stream) newResetWatchContext() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), s.resetWatchReadTimeout())
	if s.closedCh == nil {
		return ctx, cancel
	}
	done := make(chan struct{})
	closedCh := s.closedCh
	go func() {
		defer close(done)
		select {
		case <-ctx.Done():
		case <-closedCh:
			cancel()
		}
	}()
	return ctx, func() {
		cancel()
		<-done
	}
}

func (s *stream) getResetGeneration() string {
	s.stateMu.RLock()
	gen := s.resetGeneration
	s.stateMu.RUnlock()
	return gen
}

func (s *stream) setResetGeneration(gen string) {
	s.stateMu.Lock()
	s.resetGeneration = gen
	s.stateMu.Unlock()
}

func isResetGenerationChanged(state *models.CheckpointResetState, localGen string, localEpoch uint64) bool {
	return state != nil && state.Generation != "" && state.Generation != localGen && (localGen != "" || localEpoch > 0)
}

func (s *stream) maybeReloadAfterStaleCas(localEpoch uint64, state *models.CheckpointResetState, ws *resetWatchState) {
	if !s.saveFencedPending.Load() || !s.IsOpen() {
		return
	}
	now := time.Now()
	if now.Before(ws.nextFencedReload) {
		return
	}
	s.saveFencedPending.Store(false)
	s.reloadAfterStaleCas(localEpoch, state)
	backoff := baseFencedReloadBackoffWindow << min(ws.fencedBackoffExp, maxFencedReloadBackoffShift)
	ws.fencedBackoffExp = min(ws.fencedBackoffExp+1, maxFencedReloadBackoffShift)
	ws.nextFencedReload = now.Add(backoff)
}

func (s *stream) pollRemoteResetStateWithTracker(reader metadata.ResetStateReader, ws *resetWatchState) bool {
	if s.resetReopenPending.Load() {
		s.retryPendingResetReopen()
	}

	ctx, cancel := s.newResetWatchContext()
	state, err := reader.LoadResetState(ctx)
	cancel()
	localEpoch := s.resetEpoch.Load()
	if err != nil {
		if !s.closed.Load() {
			logger.Log.Warn("failed to poll checkpoint reset state", "error", err)
		}
		// Do not starve stale-CAS reload recovery when the reset control doc is temporarily unreadable/corrupted.
		s.maybeReloadAfterStaleCas(localEpoch, nil, ws)
		return false
	}

	localGen := s.getResetGeneration()
	genChanged := isResetGenerationChanged(state, localGen, localEpoch)
	if state != nil && (genChanged || state.Epoch > localEpoch) {
		if s.applyRemoteResetState(state) {
			s.saveFencedPending.Store(false)
			ws.fencedBackoffExp = 0
		}
		localEpoch = s.resetEpoch.Load()
		localGen = s.getResetGeneration()
	}

	pendingReserve := state != nil && (state.NextEpoch > localEpoch || isResetGenerationChanged(state, localGen, localEpoch)) && s.IsOpen()
	if pendingReserve {
		if state.Epoch == ws.lastEpoch && state.NextEpoch == ws.lastNextEpoch {
			ws.fastPollCount++
		} else {
			ws.lastEpoch = state.Epoch
			ws.lastNextEpoch = state.NextEpoch
			ws.fastPollCount = 1
		}
		if ws.fastPollCount <= maxConsecutiveFastResetPolls {
			return true
		}
	} else {
		ws.fastPollCount = 0
		if state != nil {
			ws.lastEpoch = state.Epoch
			ws.lastNextEpoch = state.NextEpoch
		}
	}

	// Recover from stale CAS (ambiguous KV timeout, rebalance overlap, partial reset,
	// or deleted/recreated reset control doc) when no newer reset epoch explains fencing.
	s.maybeReloadAfterStaleCas(localEpoch, state, ws)
	return false
}

func (s *stream) safeReopenAfterResetLocked(reason string) error {
	if s.closed.Load() {
		s.resetReopenPending.Store(false)
		return nil
	}
	var recovered any
	func() {
		defer func() {
			recovered = recover()
		}()
		s.reopenAfterResetLocked()
	}()
	if recovered != nil {
		// Tear down any partially opened lifecycle, dispatchers, observers, or rollback mitigation.
		s.closeLockedForReset()
		s.activeStreams.Store(0)
		if s.closed.Load() {
			s.resetReopenPending.Store(false)
			return nil
		}
		s.resetReopenPending.Store(true)
		logger.Log.Warn("failed to reopen stream after checkpoint reset, will retry", "reason", reason, "error", recovered)
		if rErr, ok := recovered.(error); ok {
			return fmt.Errorf("reopen stream after %s: %w", reason, rErr)
		}
		return fmt.Errorf("reopen stream after %s: %v", reason, recovered)
	}
	s.resetReopenPending.Store(false)
	return nil
}

func (s *stream) retryPendingResetReopen() {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	if s.closed.Load() || s.IsOpen() || !s.resetReopenPending.Load() {
		s.resetReopenPending.Store(false)
		return
	}
	_ = s.safeReopenAfterResetLocked("retry")
}

func (s *stream) reloadAfterStaleCas(localEpoch uint64, state *models.CheckpointResetState) {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	if s.closed.Load() || !s.IsOpen() {
		return
	}
	var remoteEpoch uint64
	if state != nil {
		remoteEpoch = state.Epoch
	}
	logger.Log.Warn(
		"checkpoint save fenced without newer reset epoch, reloading checkpoints to refresh CAS",
		"localEpoch", localEpoch,
		"remoteEpoch", remoteEpoch,
	)
	s.closeLockedForReset()
	_ = s.safeReopenAfterResetLocked("fenced-cas-refresh")
}

func (s *stream) applyRemoteResetState(state *models.CheckpointResetState) bool {
	s.opMu.Lock()
	defer s.opMu.Unlock()

	if s.closed.Load() || state == nil {
		return false
	}
	s.stateMu.RLock()
	wasOpen := s.open
	assigned := s.currentAssignedVBIDsLocked()
	localGen := s.resetGeneration
	s.stateMu.RUnlock()

	localEpoch := s.resetEpoch.Load()
	genChanged := isResetGenerationChanged(state, localGen, localEpoch)
	if !wasOpen || (!genChanged && state.Epoch <= localEpoch) {
		return false
	}
	if !genChanged && !state.AffectsAny(assigned, localEpoch) {
		s.resetEpoch.Store(state.Epoch)
		if state.Generation != "" {
			s.setResetGeneration(state.Generation)
		}
		return false
	}

	logger.Log.Info(
		"remote checkpoint reset detected, reloading stream",
		"previousEpoch", localEpoch,
		"resetEpoch", state.Epoch,
		"generationChanged", genChanged,
		"assignedCount", len(assigned),
	)
	s.closeLockedForReset()
	_ = s.safeReopenAfterResetLocked("remote-reset")
	return true
}
