package stream

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/metadata"
	"github.com/Trendyol/go-dcp/models"
	"github.com/couchbase/gocbcore/v10"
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
	requireAll bool,
) (map[uint16]gocbcore.VbUUID, error) {
	result := make(map[uint16]gocbcore.VbUUID, len(vbIDs))
	if len(vbIDs) == 0 || cp.client == nil {
		return result, nil
	}
	var (
		mu       sync.Mutex
		wg       sync.WaitGroup
		firstErr error
		sem      = make(chan struct{}, 32)
	)
	for _, vbID := range vbIDs {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			wg.Wait()
			return nil, ctx.Err()
		}
		wg.Add(1)
		go func(vb uint16) {
			defer wg.Done()
			defer func() { <-sem }()
			if ctx.Err() != nil {
				return
			}
			logs, err := cp.getFailOverLogsCtx(ctx, vb)
			if err != nil || len(logs) == 0 {
				if requireAll {
					if err == nil {
						err = fmt.Errorf("empty failover logs for vbID %d", vb)
					}
					mu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
				}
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
	if cp.client != nil && cp.config != nil && requiresNonZeroEmptyVbUUID(cp.config.Checkpoint.AutoReset) {
		var err error
		zeroUUIDs, err = fetchActiveVbUUIDs(ctx, cp, vbIDs, false)
		if err != nil {
			return nil, err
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
	uuids, err := fetchActiveVbUUIDs(ctx, cp, vbIDs, true)
	if err != nil {
		return nil, fmt.Errorf("fetch failover logs: %w", err)
	}
	docs := make(map[uint16]*models.CheckpointDocument, len(vbIDs))
	for _, vbID := range vbIDs {
		seqNo, _ := seqNos.Load(vbID)
		off := &models.Offset{
			SnapshotMarker: &models.SnapshotMarker{StartSeqNo: seqNo, EndSeqNo: seqNo},
			VbUUID:         uuids[vbID],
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
		resolved, err = fetchActiveVbUUIDs(ctx, cp, needUUID, true)
		if err != nil {
			return nil, fmt.Errorf("resolve vbUUID from failover logs: %w", err)
		}
	}
	docs := make(map[uint16]*models.CheckpointDocument, len(vbIDs))
	for _, vbID := range vbIDs {
		entry := offsets[vbID]
		vbUUID := gocbcore.VbUUID(entry.VbUUID)
		if vbUUID == 0 && resolved != nil {
			vbUUID = resolved[vbID]
		}
		startSeq, endSeq := entry.StartSeqNo, entry.EndSeqNo
		if startSeq == 0 && endSeq == 0 {
			startSeq, endSeq = entry.SeqNo, entry.SeqNo
		}
		if endSeq < entry.SeqNo {
			endSeq = entry.SeqNo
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

func saveResetDocs(
	meta metadata.Metadata,
	docs map[uint16]*models.CheckpointDocument,
	vbIDs []uint16,
	numVBuckets int,
	bucketUUID string,
) error {
	dirtyOnly := false
	if dom, ok := meta.(metadata.DirtyOnlyMetadata); ok {
		dirtyOnly = dom.SupportsDirtyOnlySave()
	}

	dirty := make(map[uint16]bool, len(vbIDs))
	if dirtyOnly || (numVBuckets > 0 && len(vbIDs) >= numVBuckets) {
		for _, vbID := range vbIDs {
			dirty[vbID] = true
		}
		return meta.Save(docs, dirty, bucketUUID)
	}

	// Full-state metadata backend (e.g. file metadata): preserve untouched vBuckets on partial reset.
	merged := make(map[uint16]*models.CheckpointDocument, max(numVBuckets, len(vbIDs)))
	if loader, ok := meta.(allStateMetadata); ok {
		if existing, exists, err := loader.LoadAll(); err == nil && exists {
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
		if existing, _, err := meta.Load(allVBs, bucketUUID); err == nil && existing != nil {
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
	return meta.Save(merged, dirty, bucketUUID)
}

func clearResetDocs(
	meta metadata.Metadata,
	vbIDs []uint16,
	partial bool,
	bucketUUID string,
) error {
	if partial {
		if loader, ok := meta.(allStateMetadata); ok {
			existing, exists, err := loader.LoadAll()
			if err == nil && exists {
				for _, vbID := range vbIDs {
					delete(existing, vbID)
				}
				if len(existing) == 0 {
					return meta.Clear(vbIDs)
				}
				dirty := make(map[uint16]bool, len(existing))
				for vbID := range existing {
					dirty[vbID] = true
				}
				return meta.Save(existing, dirty, bucketUUID)
			}
		}
	}
	return meta.Clear(vbIDs)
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
	if cfg != nil && cfg.Metadata.ReadOnly {
		return nil, ErrReadOnlyMetadata
	}
	if ctx == nil {
		ctx = context.Background()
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

	cp := &checkpoint{
		client:   client,
		metadata: meta,
		config:   cfg,
	}
	if cfg != nil && cfg.Checkpoint.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cfg.Checkpoint.Timeout)
		defer cancel()
	}

	bucketUUID := ""
	if client != nil {
		bucketUUID = cp.currentBucketUUID()
	}

	if mode == models.CheckpointResetModeClear {
		partial := len(req.VBuckets) > 0 && !req.AllVBuckets && (numVBuckets <= 0 || len(vbIDs) < numVBuckets)
		if err := clearResetDocs(meta, vbIDs, partial, bucketUUID); err != nil {
			return nil, fmt.Errorf("clear checkpoints: %w", err)
		}
		return &models.CheckpointResetResult{
			Mode:       mode,
			BucketUUID: bucketUUID,
			VBuckets:   vbIDs,
			ResetCount: len(vbIDs),
		}, nil
	}

	docs, err := buildResetDocsByMode(ctx, cp, mode, vbIDs, req.Offsets, bucketUUID)
	if err != nil {
		return nil, err
	}
	if err := saveResetDocs(meta, docs, vbIDs, numVBuckets, bucketUUID); err != nil {
		return nil, fmt.Errorf("save reset checkpoints: %w", err)
	}
	return &models.CheckpointResetResult{
		Mode:       mode,
		BucketUUID: bucketUUID,
		VBuckets:   vbIDs,
		ResetCount: len(vbIDs),
	}, nil
}

// ResetCheckpoints atomically pauses the live stream without flushing stale offsets,
// applies the requested checkpoint reset under the shared checkpoint save lock,
// and reopens the stream if it was previously running.
func (s *stream) ResetCheckpoints(
	ctx context.Context,
	req models.CheckpointResetRequest,
) (*models.CheckpointResetResult, error) {
	if s.config != nil && s.config.Metadata.ReadOnly {
		return nil, ErrReadOnlyMetadata
	}
	if s.closed.Load() {
		return nil, errors.New("stream is permanently closed")
	}

	numVBuckets := int(s.numVBuckets.Load())
	if numVBuckets <= 0 && s.client != nil {
		numVBuckets = s.client.GetNumVBuckets()
	}
	if err := ValidateCheckpointResetRequest(req, numVBuckets); err != nil {
		return nil, err
	}

	s.opMu.Lock()
	defer s.opMu.Unlock()

	if s.closed.Load() {
		return nil, errors.New("stream is permanently closed")
	}

	effectiveReq := req
	mode := normalizeResetMode(req.Mode)
	s.stateMu.RLock()
	wasOpen := s.open
	assigned := s.currentAssignedVBIDsLocked()
	s.stateMu.RUnlock()

	if len(effectiveReq.VBuckets) == 0 && !effectiveReq.AllVBuckets && mode != models.CheckpointResetModeOffsets && len(assigned) > 0 {
		effectiveReq.VBuckets = assigned
	}

	if wasOpen {
		// Close without saving stale pre-reset offsets so concurrent saves cannot overwrite the reset.
		s.closeLockedWithOptions(false, true)
	}

	s.checkpointSaveLock.Lock()
	res, err := ResetCheckpoints(ctx, s.client, s.metadata, s.config, effectiveReq)
	if err == nil {
		s.checkpointSaveSeq.Add(1)
	}
	s.checkpointSaveLock.Unlock()

	if wasOpen && !s.closed.Load() {
		s.openLocked(false)
		if res != nil {
			res.Reopened = true
		}
	}
	if err == nil && res != nil {
		logger.Log.Info("checkpoints reset", "mode", res.Mode, "resetCount", res.ResetCount, "reopened", res.Reopened)
	}
	return res, err
}
