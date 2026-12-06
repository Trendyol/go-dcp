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
	if cp.config != nil && requiresNonZeroEmptyVbUUID(cp.config.Checkpoint.AutoReset) {
		if cp.client == nil {
			return nil, fmt.Errorf(
				"%w: couchbase client is required for mode %q when checkpoint.autoReset is %q",
				ErrInvalidCheckpointReset, models.CheckpointResetModeEarliest, cp.config.Checkpoint.AutoReset,
			)
		}
		var err error
		zeroUUIDs, err = fetchActiveVbUUIDs(ctx, cp, vbIDs, true)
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
	ctx context.Context,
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
		if ctxMeta, ok := meta.(metadata.ContextResetMetadata); ok {
			return ctxMeta.SaveResetContext(ctx, docs, dirty, bucketUUID)
		}
		if coord, ok := meta.(metadata.ResetCoordinator); ok {
			return coord.SaveReset(docs, dirty, bucketUUID)
		}
		return meta.Save(docs, dirty, bucketUUID)
	}

	// Full-state metadata backend (e.g. file metadata): preserve untouched vBuckets on partial reset.
	merged := make(map[uint16]*models.CheckpointDocument, max(numVBuckets, len(vbIDs)))
	if loader, ok := meta.(allStateMetadata); ok {
		existing, exists, err := loader.LoadAll()
		if err != nil {
			return fmt.Errorf("load existing checkpoints for partial reset: %w", err)
		}
		if exists {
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
			return fmt.Errorf("load existing checkpoints for partial reset: %w", err)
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
	return meta.Save(merged, dirty, bucketUUID)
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
) error {
	if partial {
		if loader, ok := meta.(allStateMetadata); ok {
			existing, exists, err := loader.LoadAll()
			if err != nil {
				return fmt.Errorf("load existing checkpoints for partial clear: %w", err)
			}
			if exists {
				for _, vbID := range vbIDs {
					delete(existing, vbID)
				}
				if len(existing) == 0 {
					return clearMetadataContext(ctx, meta, vbIDs)
				}
				dirty := make(map[uint16]bool, len(existing))
				for vbID := range existing {
					dirty[vbID] = true
				}
				return meta.Save(existing, dirty, bucketUUID)
			}
		}
	}
	return clearMetadataContext(ctx, meta, vbIDs)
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
	vbIDs []uint16,
	isAll bool,
) (uint64, error) {
	if coord == nil {
		return 0, nil
	}
	publishedEpoch, err := coord.PublishResetEpoch(ctx, reservedEpoch, mode, vbIDs, isAll)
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
	// Once checkpoint documents have been mutated, publish the epoch even if the caller's
	// context expired mid-write so peer pods observe the reset and converge cleanly.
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
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mode == models.CheckpointResetModeClear {
		partial := len(req.VBuckets) > 0 && !req.AllVBuckets && (numVBuckets <= 0 || len(vbIDs) < numVBuckets)
		if err := clearResetDocs(ctx, meta, vbIDs, partial, bucketUUID); err != nil {
			return fmt.Errorf("clear checkpoints: %w", err)
		}
		return nil
	}
	stampResetEpoch(docs, reservedEpoch)
	if err := saveResetDocs(ctx, meta, docs, vbIDs, numVBuckets, bucketUUID); err != nil {
		return fmt.Errorf("save reset checkpoints: %w", err)
	}
	return nil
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

	coord, _ := meta.(metadata.ResetCoordinator)
	var reservedEpoch uint64
	if coord != nil {
		reservedEpoch, err = coord.ReserveResetEpoch(ctx)
		if err != nil {
			return nil, fmt.Errorf("reserve checkpoint reset epoch: %w", err)
		}
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	mutErr := applyResetMutation(ctx, meta, req, mode, docs, vbIDs, numVBuckets, bucketUUID, reservedEpoch)
	isAll := isFullResetScope(req, mode, len(vbIDs), numVBuckets)
	pubCtx, pubCancel := resetPublishContext(ctx, cfg)
	publishedEpoch, pubErr := publishResetEpochIfCoordinated(pubCtx, coord, reservedEpoch, mode, vbIDs, isAll)
	pubCancel()
	if mutErr != nil {
		return nil, errors.Join(mutErr, pubErr)
	}
	if pubErr != nil {
		return nil, pubErr
	}
	return &models.CheckpointResetResult{
		Mode:       mode,
		BucketUUID: bucketUUID,
		VBuckets:   vbIDs,
		ResetEpoch: publishedEpoch,
		ResetCount: len(vbIDs),
	}, nil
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
	if s.config != nil && s.config.Metadata.ReadOnly {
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

	s.finishLiveResetLocked(needLocalBounce, res, err)
	return res, err
}

func (s *stream) finishLiveResetLocked(needLocalBounce bool, res *models.CheckpointResetResult, err error) {
	if needLocalBounce && !s.closed.Load() {
		reopened := s.reopenAfterResetLocked()
		if res != nil {
			res.Reopened = reopened
		}
	} else if !needLocalBounce && err == nil && res != nil && res.ResetEpoch > 0 {
		s.notifyResetWatch()
	}
	if err == nil && res != nil {
		logger.Log.Info(
			"checkpoints reset",
			"mode", res.Mode,
			"resetCount", res.ResetCount,
			"resetEpoch", res.ResetEpoch,
			"reopened", res.Reopened,
		)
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

func (s *stream) pollRemoteResetState(reader metadata.ResetStateReader) bool {
	return s.pollRemoteResetStateWithTracker(reader, &resetWatchState{})
}

func (s *stream) pollRemoteResetStateWithTracker(reader metadata.ResetStateReader, ws *resetWatchState) bool {
	if s.resetReopenPending.Load() {
		s.retryPendingResetReopen()
	}

	ctx, cancel := s.newResetWatchContext()
	state, err := reader.LoadResetState(ctx)
	cancel()
	if err != nil {
		if !s.closed.Load() {
			logger.Log.Warn("failed to poll checkpoint reset state", "error", err)
		}
		return false
	}

	localEpoch := s.resetEpoch.Load()
	if state != nil && state.Epoch > localEpoch {
		s.saveFencedPending.Store(false)
		ws.fencedBackoffExp = 0
		s.applyRemoteResetState(state)
		localEpoch = s.resetEpoch.Load()
	}

	pendingReserve := state != nil && state.NextEpoch > localEpoch && s.IsOpen()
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
	if s.saveFencedPending.Load() && s.IsOpen() {
		now := time.Now()
		if now.Before(ws.nextFencedReload) {
			return false
		}
		s.saveFencedPending.Store(false)
		s.reloadAfterStaleCas(localEpoch, state)
		backoff := baseFencedReloadBackoffWindow << min(ws.fencedBackoffExp, maxFencedReloadBackoffShift)
		ws.fencedBackoffExp = min(ws.fencedBackoffExp+1, maxFencedReloadBackoffShift)
		ws.nextFencedReload = now.Add(backoff)
	}
	return false
}

func (s *stream) safeReopenAfterResetLocked(reason string) {
	if s.closed.Load() {
		s.resetReopenPending.Store(false)
		return
	}
	var recovered any
	func() {
		defer func() {
			recovered = recover()
		}()
		s.reopenAfterResetLocked()
	}()
	if recovered != nil {
		if s.closed.Load() {
			s.resetReopenPending.Store(false)
			return
		}
		s.resetReopenPending.Store(true)
		logger.Log.Warn("failed to reopen stream after checkpoint reset, will retry", "reason", reason, "error", recovered)
		return
	}
	s.resetReopenPending.Store(false)
}

func (s *stream) retryPendingResetReopen() {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	if s.closed.Load() || s.IsOpen() || !s.resetReopenPending.Load() {
		s.resetReopenPending.Store(false)
		return
	}
	s.safeReopenAfterResetLocked("retry")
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
	s.safeReopenAfterResetLocked("fenced-cas-refresh")
}

func (s *stream) applyRemoteResetState(state *models.CheckpointResetState) {
	s.opMu.Lock()
	defer s.opMu.Unlock()

	if s.closed.Load() {
		return
	}
	s.stateMu.RLock()
	wasOpen := s.open
	assigned := s.currentAssignedVBIDsLocked()
	s.stateMu.RUnlock()

	localEpoch := s.resetEpoch.Load()
	if !wasOpen || state.Epoch <= localEpoch {
		return
	}
	if !state.AffectsAny(assigned, localEpoch) {
		s.resetEpoch.Store(state.Epoch)
		return
	}

	logger.Log.Info(
		"remote checkpoint reset detected, reloading stream",
		"previousEpoch", localEpoch,
		"resetEpoch", state.Epoch,
		"assignedCount", len(assigned),
	)
	s.closeLockedForReset()
	s.safeReopenAfterResetLocked("remote-reset")
}
