package stream

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/metadata"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/stream/offset"
	"github.com/Trendyol/go-dcp/wrapper"
	"github.com/couchbase/gocbcore/v10"
)

const (
	CheckpointTypeAuto               = "auto"
	CheckpointAutoResetTypeLatest    = config.CheckpointAutoResetLatest
	CheckpointAutoResetTypeTimestamp = config.CheckpointAutoResetTimestamp
	CheckpointAutoResetTypeOffsets   = config.CheckpointAutoResetOffsets
)

type Checkpoint interface {
	Save()
	Load() (*wrapper.ConcurrentSwissMap[uint16, *models.Offset], *wrapper.ConcurrentSwissMap[uint16, bool], bool)
	Clear()
	StartSchedule()
	StopSchedule()
	GetMetric() *CheckpointMetric
}

type CheckpointMetric struct {
	OffsetWrite        int
	OffsetWriteLatency int64
	SaveSuccess        int64
	SaveError          int64
	CorruptedReset     int64
}

type checkpoint struct {
	stream                Stream
	client                couchbase.Client
	metadata              metadata.Metadata
	config                *config.Dcp
	saveLock              *sync.Mutex
	loadLock              *sync.Mutex
	offsetLatestSeqNoInit *offset.OffsetLatestSeqNoInit
	stopCh                chan struct{}
	doneCh                chan struct{}
	closedCh              <-chan struct{}
	bucketUUID            string
	vbIds                 []uint16
	vbIdsMu               sync.RWMutex
	onSaveFenced          func()
	vbResetEpochs         map[uint16]uint64
	vbResetEpochsMu       sync.RWMutex
	resetEpochLoaded      uint64
	resetGenerationLoaded string
	externalSaveLock      *sync.Mutex
	sharedSaveSeq         *atomic.Uint64
	saveSeq               atomic.Uint64
	rollbackSaveSeq       uint64
	didRollbackFullState  bool
	invalidated           atomic.Bool
	scheduleMu            sync.Mutex
	offsetWrite           atomic.Int64
	offsetWriteLatency    atomic.Int64
	saveSuccess           atomic.Int64
	saveError             atomic.Int64
	corruptedReset        atomic.Int64
}

func (s *checkpoint) effectiveSaveLock() *sync.Mutex {
	if s.externalSaveLock != nil {
		return s.externalSaveLock
	}
	return s.saveLock
}

func (s *checkpoint) effectiveSaveSeq() *atomic.Uint64 {
	if s.sharedSaveSeq != nil {
		return s.sharedSaveSeq
	}
	return &s.saveSeq
}

func (s *checkpoint) snapshotVBIds() []uint16 {
	s.vbIdsMu.RLock()
	copied := make([]uint16, len(s.vbIds))
	copy(copied, s.vbIds)
	s.vbIdsMu.RUnlock()
	return copied
}

func (s *checkpoint) bindSharedSaveLock(lock *sync.Mutex, seq *atomic.Uint64) {
	if lock != nil {
		s.externalSaveLock = lock
	}
	if seq != nil {
		s.sharedSaveSeq = seq
	}
}

func (s *checkpoint) bindCloseChannel(ch <-chan struct{}) {
	s.closedCh = ch
}

func (s *checkpoint) bindSaveFencedCallback(fn func()) {
	s.onSaveFenced = fn
}

func (s *checkpoint) loadedResetEpoch() uint64 {
	return s.resetEpochLoaded
}

func (s *checkpoint) loadedResetGeneration() string {
	return s.resetGenerationLoaded
}

func (s *checkpoint) isClosed() bool {
	if s.closedCh == nil {
		return false
	}
	select {
	case <-s.closedCh:
		return true
	default:
		return false
	}
}

func (s *checkpoint) populateResetEpochsFromState(vbIDs []uint16, resetState *models.CheckpointResetState) {
	if resetState == nil {
		return
	}
	var epochs map[uint16]uint64
	for _, vbID := range vbIDs {
		if reserved := resetState.ReservedEpochForVB(vbID); reserved > 0 {
			if epochs == nil {
				epochs = make(map[uint16]uint64, len(vbIDs))
			}
			epochs[vbID] = reserved
		}
	}
	s.vbResetEpochsMu.Lock()
	s.vbResetEpochs = epochs
	s.vbResetEpochsMu.Unlock()
}

func (s *checkpoint) resetEpochForVB(vbID uint16) uint64 {
	s.vbResetEpochsMu.RLock()
	ep := s.vbResetEpochs[vbID]
	s.vbResetEpochsMu.RUnlock()
	return ep
}

func (s *checkpoint) mergeResetEpochs(other *checkpoint) {
	if s == nil || other == nil {
		return
	}
	other.vbResetEpochsMu.RLock()
	if len(other.vbResetEpochs) == 0 {
		other.vbResetEpochsMu.RUnlock()
		return
	}
	copied := make(map[uint16]uint64, len(other.vbResetEpochs))
	for vbID, ep := range other.vbResetEpochs {
		copied[vbID] = ep
	}
	other.vbResetEpochsMu.RUnlock()

	s.vbResetEpochsMu.Lock()
	if s.vbResetEpochs == nil {
		s.vbResetEpochs = make(map[uint16]uint64, len(copied))
	}
	for vbID, ep := range copied {
		s.vbResetEpochs[vbID] = ep
	}
	s.vbResetEpochsMu.Unlock()
}

func (s *checkpoint) applyResetStateOnLoad(
	dump *wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument],
	vbIDs []uint16,
	bucketUUID string,
	resetState *models.CheckpointResetState,
	exist bool,
) bool {
	var epochs map[uint16]uint64
	replaced := false

	for _, vbID := range vbIDs {
		doc, ok := dump.Load(vbID)
		if !ok || doc == nil {
			continue
		}
		reservedEpoch := resetState.ReservedEpochForVB(vbID)
		clearEpoch := resetState.ClearEpochForVB(vbID)
		if clearEpoch > 0 && doc.ResetEpoch < clearEpoch && !doc.Corrupted &&
			(doc.Checkpoint == nil || doc.Checkpoint.SeqNo != 0 || doc.Checkpoint.VbUUID != 0) {
			logger.Log.Info(
				"discarding stale pre-clear checkpoint document",
				"vbID", vbID,
				"docResetEpoch", doc.ResetEpoch,
				"clearEpoch", clearEpoch,
			)
			empty := models.NewEmptyCheckpointDocument(bucketUUID)
			empty.ResetEpoch = reservedEpoch
			dump.Store(vbID, empty)
			doc = empty
			replaced = true
		}
		if effective := max(doc.ResetEpoch, reservedEpoch); effective > 0 {
			if epochs == nil {
				epochs = make(map[uint16]uint64)
			}
			epochs[vbID] = effective
		}
	}

	s.vbResetEpochsMu.Lock()
	s.vbResetEpochs = epochs
	s.vbResetEpochsMu.Unlock()

	if !replaced {
		return exist
	}
	recomputed := false
	for _, vbID := range vbIDs {
		doc, ok := dump.Load(vbID)
		if ok && doc != nil && !doc.Corrupted && doc.Checkpoint != nil &&
			(doc.Checkpoint.SeqNo != 0 || doc.Checkpoint.VbUUID != 0) {
			recomputed = true
			break
		}
	}
	return recomputed
}

func (s *checkpoint) loadTimeout() time.Duration {
	if s.config != nil && s.config.Checkpoint.Timeout > 0 {
		return s.config.Checkpoint.Timeout
	}
	return time.Minute
}

func (s *checkpoint) newLoadContext() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), s.loadTimeout())
	if s.closedCh == nil {
		return ctx, cancel
	}
	if s.isClosed() {
		cancel()
		return ctx, cancel
	}
	closedCh := s.closedCh
	done := make(chan struct{})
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

func (s *checkpoint) getVBucketSeqNosCtx(ctx context.Context) (*wrapper.ConcurrentSwissMap[uint16, uint64], error) {
	if ctxClient, ok := s.client.(couchbase.VBucketSeqNosContextClient); ok {
		return ctxClient.GetVBucketSeqNosWithContext(ctx, false)
	}
	return s.client.GetVBucketSeqNos(false)
}

func (s *checkpoint) getFailOverLogsCtx(ctx context.Context, vbID uint16) ([]gocbcore.FailoverEntry, error) {
	if ctxClient, ok := s.client.(couchbase.FailoverLogContextClient); ok {
		return ctxClient.GetFailOverLogsWithContext(ctx, vbID)
	}
	return s.client.GetFailOverLogs(vbID)
}

func requiresNonZeroEmptyVbUUID(autoReset string) bool {
	return autoReset == CheckpointAutoResetTypeLatest || autoReset == CheckpointAutoResetTypeOffsets
}

func (s *checkpoint) invalidate() {
	s.invalidated.Store(true)
}

func (s *checkpoint) shareSaveLockWith(parent *checkpoint) {
	if parent == nil {
		return
	}
	s.externalSaveLock = parent.effectiveSaveLock()
	s.sharedSaveSeq = parent.effectiveSaveSeq()
}

func (s *checkpoint) currentBucketUUID() string {
	if s.client != nil {
		snapshot, err := s.client.GetDcpAgentConfigSnapshot()
		if err == nil && snapshot != nil {
			if uuid := snapshot.BucketUUID(); uuid != "" {
				return uuid
			}
		}
		if err != nil || snapshot != nil {
			if kvSnap, kvErr := s.client.GetAgentConfigSnapshot(); kvErr == nil && kvSnap != nil {
				if uuid := kvSnap.BucketUUID(); uuid != "" {
					return uuid
				}
			}
		}
	}
	return s.bucketUUID
}

func (s *checkpoint) supportsDirtyOnlySave() bool {
	if dirtyMeta, ok := s.metadata.(metadata.DirtyOnlyMetadata); ok {
		return dirtyMeta.SupportsDirtyOnlySave()
	}
	return false
}

func buildCheckpointDocument(off *models.Offset, bucketUUID string) *models.CheckpointDocument {
	var startSeqNo, endSeqNo uint64
	if off.SnapshotMarker != nil {
		startSeqNo = off.StartSeqNo
		endSeqNo = off.EndSeqNo
	}

	return &models.CheckpointDocument{
		Checkpoint: &models.CheckpointDocumentCheckpoint{
			VbUUID: uint64(off.VbUUID),
			SeqNo:  off.SeqNo,
			Snapshot: &models.CheckpointDocumentSnapshot{
				StartSeqNo: startSeqNo,
				EndSeqNo:   endSeqNo,
			},
		},
		BucketUUID: bucketUUID,
	}
}

func (s *checkpoint) readDirtyGen(vbID uint16, useTable bool) uint64 {
	if p, ok := s.stream.(dirtyGenProvider); ok {
		return p.snapshotDirtyGen(vbID, useTable)
	}
	return 0
}

func (s *checkpoint) hasDirtyGenTracking() (bool, bool) {
	if p, ok := s.stream.(dirtyGenProvider); ok {
		return true, p.usesOffsetTable()
	}
	return false, false
}

func (s *checkpoint) buildCheckpointDump(
	offsets *wrapper.ConcurrentSwissMap[uint16, *models.Offset],
	dirtyOffsetsDump map[uint16]bool,
	bucketUUID string,
	dirtyOnly bool,
) (map[uint16]*models.CheckpointDocument, map[uint16]savedOffset) {
	hasGen, useTable := s.hasDirtyGenTracking()
	if dirtyOnly {
		checkpointDump := make(map[uint16]*models.CheckpointDocument, len(dirtyOffsetsDump))
		savedOffsets := make(map[uint16]savedOffset, len(dirtyOffsetsDump))
		for vbID, dirt := range dirtyOffsetsDump {
			if !dirt {
				continue
			}
			// Read dirtyGen BEFORE offsets.Load so any concurrent dirty write that
			// bumped dirtyGen after this load stays dirty in unmarkSavedOffsets,
			// while a dirty write already reflected in gen is guaranteed visible in off.
			var gen uint64
			if hasGen {
				gen = s.readDirtyGen(vbID, useTable)
			}
			off, ok := offsets.Load(vbID)
			if !ok || off == nil {
				continue
			}
			doc := buildCheckpointDocument(off, bucketUUID)
			doc.ResetEpoch = s.resetEpochForVB(vbID)
			checkpointDump[vbID] = doc
			savedOffsets[vbID] = savedOffset{vbUUID: off.VbUUID, seqNo: off.SeqNo, dirtyGen: gen, hasDirtyGen: hasGen}
		}
		return checkpointDump, savedOffsets
	}

	checkpointDump := make(map[uint16]*models.CheckpointDocument, offsets.Count())
	savedOffsets := make(map[uint16]savedOffset, len(dirtyOffsetsDump))

	offsets.Range(func(vbID uint16, off *models.Offset) bool {
		if off == nil {
			return true
		}
		if dirtyOffsetsDump[vbID] {
			var gen uint64
			if hasGen {
				gen = s.readDirtyGen(vbID, useTable)
				if fresh, ok := offsets.Load(vbID); ok && fresh != nil {
					off = fresh
				}
			}
			savedOffsets[vbID] = savedOffset{vbUUID: off.VbUUID, seqNo: off.SeqNo, dirtyGen: gen, hasDirtyGen: hasGen}
		}
		doc := buildCheckpointDocument(off, bucketUUID)
		doc.ResetEpoch = s.resetEpochForVB(vbID)
		checkpointDump[vbID] = doc
		return true
	})

	return checkpointDump, savedOffsets
}

func (s *checkpoint) Save() {
	saveLock := s.effectiveSaveLock()
	saveLock.Lock()
	defer saveLock.Unlock()

	if s.invalidated.Load() {
		logger.Log.Trace("skipping checkpoint save for invalidated checkpoint")
		return
	}

	offsets, dirtyOffsets, anyDirtyOffset := s.stream.GetOffsets()
	if !anyDirtyOffset || offsets == nil || dirtyOffsets == nil {
		logger.Log.Trace("no need to save checkpoint")
		return
	}

	dirtyOnly := s.supportsDirtyOnlySave()
	dirtyOffsetsDump := map[uint16]bool{}
	var dirtyOffsetCount int
	dirtyOffsets.Range(func(vbID uint16, dirt bool) bool {
		if dirt {
			dirtyOffsetCount++
			dirtyOffsetsDump[vbID] = true
		} else if !dirtyOnly {
			dirtyOffsetsDump[vbID] = false
		}
		return true
	})
	if dirtyOffsetCount == 0 {
		logger.Log.Trace("no dirty offsets to save")
		return
	}

	bucketUUID := s.currentBucketUUID()
	checkpointDump, savedOffsets := s.buildCheckpointDump(offsets, dirtyOffsetsDump, bucketUUID, dirtyOnly)
	if len(checkpointDump) == 0 {
		logger.Log.Trace("no offsets available to save")
		return
	}

	start := time.Now()
	err := s.metadata.Save(checkpointDump, dirtyOffsetsDump, bucketUUID)
	s.offsetWriteLatency.Store(time.Since(start).Milliseconds())

	if err == nil {
		s.effectiveSaveSeq().Add(1)
		s.offsetWrite.Store(int64(dirtyOffsetCount))
		s.saveSuccess.Add(1)
		logger.Log.Trace("saved checkpoint")
		if unmarker, ok := s.stream.(savedOffsetUnmarker); ok {
			unmarker.unmarkSavedOffsets(savedOffsets)
		} else {
			s.stream.UnmarkDirtyOffsets()
		}
	} else {
		s.saveError.Add(1)
		if errors.Is(err, metadata.ErrCheckpointFenced) {
			logger.Log.Warn("checkpoint save fenced by concurrent update", "error", err)
			if s.onSaveFenced != nil {
				s.onSaveFenced()
			}
		} else {
			logger.Log.Error("error while saving checkpoint document", "error", err)
		}
	}
}

func detectCorruptedCheckpoint(doc *models.CheckpointDocument, currentSeqNo uint64, bucketUUID string) (bool, string) {
	if doc == nil || doc.Checkpoint == nil || doc.Checkpoint.Snapshot == nil {
		return true, "missing checkpoint fields"
	}
	if doc.Corrupted {
		return true, "corrupted checkpoint document"
	}
	if doc.BucketUUID != "" && bucketUUID != "" && doc.BucketUUID != bucketUUID {
		return true, "checkpoint bucketUUID mismatch"
	}
	if doc.Checkpoint.SeqNo > currentSeqNo {
		return true, "checkpoint seqNo greater than vBucket latest seqNo"
	}
	if doc.Checkpoint.Snapshot.StartSeqNo > doc.Checkpoint.Snapshot.EndSeqNo {
		return true, "checkpoint snapshot startSeqNo greater than endSeqNo"
	}
	if doc.Checkpoint.SeqNo > 0 && doc.Checkpoint.VbUUID == 0 {
		return true, "non-zero checkpoint seqNo with zero vbUUID"
	}
	if doc.Checkpoint.SeqNo < doc.Checkpoint.Snapshot.StartSeqNo {
		return true, "checkpoint seqNo less than snapshot startSeqNo"
	}
	if doc.Checkpoint.SeqNo > doc.Checkpoint.Snapshot.EndSeqNo {
		return true, "checkpoint seqNo greater than snapshot endSeqNo"
	}
	return false, ""
}

func (s *checkpoint) findCorruptedCheckpoint(
	dump *wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument],
	seqNoMap *wrapper.ConcurrentSwissMap[uint16, uint64],
	bucketUUID string,
) (bool, uint16, string) {
	var (
		found       bool
		corruptedVB uint16
		reason      string
	)
	dump.Range(func(vbID uint16, doc *models.CheckpointDocument) bool {
		currentSeqNo, _ := seqNoMap.Load(vbID)
		if corrupted, why := detectCorruptedCheckpoint(doc, currentSeqNo, bucketUUID); corrupted {
			found = true
			corruptedVB = vbID
			reason = why
			return false
		}
		return true
	})
	return found, corruptedVB, reason
}

func (s *checkpoint) resolveZeroVbUUIDs(ctx context.Context, vbIDs []uint16) map[uint16]gocbcore.VbUUID {
	result := make(map[uint16]gocbcore.VbUUID)
	if !requiresNonZeroEmptyVbUUID(s.config.Checkpoint.AutoReset) || len(vbIDs) == 0 {
		return result
	}

	var (
		mu  sync.Mutex
		wg  sync.WaitGroup
		sem = make(chan struct{}, 32)
	)
	for _, vbID := range vbIDs {
		if ctx.Err() != nil {
			break
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			wg.Wait()
			return result
		}
		wg.Add(1)
		go func(vb uint16) {
			defer wg.Done()
			defer func() { <-sem }()

			if ctx.Err() != nil {
				return
			}
			logs, err := s.getFailOverLogsCtx(ctx, vb)
			if err != nil || len(logs) == 0 {
				return
			}
			mu.Lock()
			result[vb] = logs[0].VbUUID
			mu.Unlock()
		}(vbID)
	}
	wg.Wait()
	return result
}

func (s *checkpoint) rollbackAllToZero(
	ctx context.Context,
	vbIDs []uint16,
	seqNoMap *wrapper.ConcurrentSwissMap[uint16, uint64],
	vBuckets int,
) (*wrapper.ConcurrentSwissMap[uint16, *models.Offset], *wrapper.ConcurrentSwissMap[uint16, bool], bool) {
	offsets := wrapper.CreateConcurrentSwissMap[uint16, *models.Offset](uint64(vBuckets))
	dirtyOffsets := wrapper.CreateConcurrentSwissMap[uint16, bool](uint64(vBuckets))
	resetDump := make(map[uint16]*models.CheckpointDocument, len(vbIDs))
	resetDirty := make(map[uint16]bool, len(vbIDs))

	// When autoReset is "latest" or "offsets", persist the current active VbUUID with SeqNo 0
	// so previously empty vBuckets are not mistaken for uninitialized checkpoints on subsequent
	// restarts (which would re-apply latest/initialOffsets and skip writes).
	zeroVbUUIDs := s.resolveZeroVbUUIDs(ctx, vbIDs)
	if ctx.Err() != nil {
		if s.isClosed() {
			return nil, nil, false
		}
		panic(ctx.Err())
	}

	anyDirtyOffset := false
	needsNonZeroVbUUID := requiresNonZeroEmptyVbUUID(s.config.Checkpoint.AutoReset)
	bucketUUID := s.currentBucketUUID()
	for _, vbID := range vbIDs {
		currentSeqNo, _ := seqNoMap.Load(vbID)
		vbUUID := zeroVbUUIDs[vbID]
		zeroDoc := models.NewEmptyCheckpointDocument(bucketUUID)
		zeroDoc.Checkpoint.VbUUID = uint64(vbUUID)
		zeroDoc.ResetEpoch = s.resetEpochForVB(vbID)

		offsets.Store(vbID, &models.Offset{
			SnapshotMarker: &models.SnapshotMarker{
				StartSeqNo: zeroDoc.Checkpoint.Snapshot.StartSeqNo,
				EndSeqNo:   zeroDoc.Checkpoint.Snapshot.EndSeqNo,
			},
			VbUUID:      vbUUID,
			SeqNo:       0,
			LatestSeqNo: s.offsetLatestSeqNoInit.InitializeLatestSeqNo(currentSeqNo),
		})
		if needsNonZeroVbUUID && vbUUID == 0 {
			// Failover log lookup failed or returned zero; avoid persisting {VbUUID: 0, SeqNo: 0}
			// which would masquerade as an empty checkpoint and trigger AutoReset on restart.
			// Keep vBucket dirty so once OpenStream supplies the active VbUUID it gets persisted.
			dirtyOffsets.Store(vbID, true)
			anyDirtyOffset = true
			continue
		}
		resetDump[vbID] = zeroDoc
		resetDirty[vbID] = true
	}

	if len(resetDump) > 0 && s.metadata != nil {
		saveLock := s.effectiveSaveLock()
		saveLock.Lock()
		// On full-state metadata backends (such as fileMetadata), capture currently
		// assigned vBuckets and write under the shared saveLock so concurrent Save()
		// calls cannot regress kept checkpoints or drop zeroed subset checkpoints.
		if !s.supportsDirtyOnlySave() && s.stream != nil {
			if existingOffsets, _, _ := s.stream.GetOffsets(); existingOffsets != nil {
				existingOffsets.Range(func(vbID uint16, off *models.Offset) bool {
					if off == nil {
						return true
					}
					if _, resetting := resetDump[vbID]; resetting {
						return true
					}
					keptDoc := buildCheckpointDocument(off, bucketUUID)
					keptDoc.ResetEpoch = s.resetEpochForVB(vbID)
					resetDump[vbID] = keptDoc
					return true
				})
			}
		}
		err := s.metadata.Save(resetDump, resetDirty, bucketUUID)
		seqAfter := s.effectiveSaveSeq().Add(1)
		saveLock.Unlock()
		if err != nil {
			if errors.Is(err, metadata.ErrCheckpointFenced) {
				logger.Log.Warn("rolled-back zero checkpoint save fenced by concurrent update", "error", err)
				if s.onSaveFenced != nil {
					s.onSaveFenced()
				}
			} else {
				logger.Log.Error("error while persisting rolled-back zero checkpoints", "error", err)
			}
			for _, vbID := range vbIDs {
				dirtyOffsets.Store(vbID, true)
			}
			anyDirtyOffset = true
		} else if !s.supportsDirtyOnlySave() {
			s.rollbackSaveSeq = seqAfter
			s.didRollbackFullState = true
		}
	}

	return offsets, dirtyOffsets, anyDirtyOffset
}

func (s *checkpoint) buildLoadedOffsetCtx(
	ctx context.Context,
	vbID uint16,
	doc *models.CheckpointDocument,
	currentSeqNo uint64,
	exist bool,
	bucketUUID string,
	prefetchedUUIDs map[uint16]gocbcore.VbUUID,
) (*models.Offset, bool, error) {
	if doc == nil || doc.Checkpoint == nil || doc.Checkpoint.Snapshot == nil {
		doc = models.NewEmptyCheckpointDocument(bucketUUID)
	}

	if doc.BucketUUID != "" && bucketUUID != "" && doc.BucketUUID != bucketUUID {
		logger.Log.Warn(
			"checkpoint bucketUUID mismatch, resetting checkpoint",
			"vbID", vbID,
			"checkpointBucketUUID", doc.BucketUUID,
			"currentBucketUUID", bucketUUID,
		)
		doc = models.NewEmptyCheckpointDocument(bucketUUID)
	} else if !s.config.Checkpoint.RollbackToZeroWhenCorrupted {
		if bad, why := detectStructuralCheckpointCorruption(doc); bad {
			return nil, false, fmt.Errorf("%w: vbID %d: %s", metadata.ErrCorruptedCheckpoint, vbID, why)
		}
	}

	isEmptyCheckpoint := doc.Checkpoint.VbUUID == 0 && doc.Checkpoint.SeqNo == 0
	if isEmptyCheckpoint {
		switch s.config.Checkpoint.AutoReset {
		case CheckpointAutoResetTypeLatest:
			return s.initLatestOffset(ctx, vbID, currentSeqNo, exist, prefetchedUUIDs)
		case CheckpointAutoResetTypeOffsets:
			return s.initExplicitOffset(ctx, vbID, currentSeqNo, prefetchedUUIDs)
		}
	}

	latestOffsetSeqNo := s.offsetLatestSeqNoInit.InitializeLatestSeqNo(currentSeqNo)
	if doc.Checkpoint.SeqNo > currentSeqNo {
		logger.Log.Warn(
			"checkpoint seqNo is greater than vBucket latest seqNo, deferring to DCP rollback",
			"vbID", vbID,
			"checkpointSeqNo", doc.Checkpoint.SeqNo,
			"latestSeqNo", currentSeqNo,
		)
		// Ensure startSeqNo <= endSeqNo in finite mode so Couchbase performs DCP rollback
		// instead of rejecting OpenStream with ENGINE_ERANGE.
		if latestOffsetSeqNo < doc.Checkpoint.SeqNo {
			latestOffsetSeqNo = doc.Checkpoint.SeqNo
		}
	}

	return &models.Offset{
		SnapshotMarker: &models.SnapshotMarker{
			StartSeqNo: doc.Checkpoint.Snapshot.StartSeqNo,
			EndSeqNo:   doc.Checkpoint.Snapshot.EndSeqNo,
		},
		VbUUID:      gocbcore.VbUUID(doc.Checkpoint.VbUUID),
		SeqNo:       doc.Checkpoint.SeqNo,
		LatestSeqNo: latestOffsetSeqNo,
	}, false, nil
}

func detectStructuralCheckpointCorruption(doc *models.CheckpointDocument) (bool, string) {
	if doc.Corrupted {
		return true, "corrupted checkpoint document"
	}
	if doc.Checkpoint.Snapshot.StartSeqNo > doc.Checkpoint.Snapshot.EndSeqNo {
		return true, "checkpoint snapshot startSeqNo greater than endSeqNo"
	}
	if doc.Checkpoint.SeqNo > 0 && doc.Checkpoint.VbUUID == 0 {
		return true, "non-zero checkpoint seqNo with zero vbUUID"
	}
	if doc.Checkpoint.SeqNo < doc.Checkpoint.Snapshot.StartSeqNo {
		return true, "checkpoint seqNo less than snapshot startSeqNo"
	}
	if doc.Checkpoint.SeqNo > doc.Checkpoint.Snapshot.EndSeqNo {
		return true, "checkpoint seqNo greater than snapshot endSeqNo"
	}
	return false, ""
}

func (s *checkpoint) initLatestOffset(
	ctx context.Context,
	vbID uint16,
	currentSeqNo uint64,
	exist bool,
	prefetchedUUIDs map[uint16]gocbcore.VbUUID,
) (*models.Offset, bool, error) {
	if exist {
		logger.Log.Warn(
			"partial checkpoint detected, resetting to latest",
			"vbID", vbID,
			"seqNo", currentSeqNo,
		)
	}

	vbUUID, hasPrefetched := prefetchedUUIDs[vbID]
	if !hasPrefetched {
		failOverLogs, err := s.getFailOverLogsCtx(ctx, vbID)
		if err != nil {
			logger.Log.Error("error while get failOver logs when initialize latest", "error", err)
			return nil, false, err
		}
		if len(failOverLogs) == 0 {
			err = fmt.Errorf("empty failover logs for vbID %d when initializing latest checkpoint", vbID)
			logger.Log.Error("error while get failOver logs when initialize latest", "error", err)
			return nil, false, err
		}
		vbUUID = failOverLogs[0].VbUUID
	}
	if vbUUID == 0 && currentSeqNo > 0 {
		err := fmt.Errorf("zero vbUUID in failover logs for vbID %d when initializing latest checkpoint", vbID)
		logger.Log.Error("error while get failOver logs when initialize latest", "error", err)
		return nil, false, err
	}

	dirty := currentSeqNo != 0 || vbUUID != 0
	latestOffsetSeqNo := s.offsetLatestSeqNoInit.InitializeLatestSeqNo(currentSeqNo)

	return &models.Offset{
		SnapshotMarker: &models.SnapshotMarker{
			StartSeqNo: currentSeqNo,
			EndSeqNo:   currentSeqNo,
		},
		VbUUID:      vbUUID,
		SeqNo:       currentSeqNo,
		LatestSeqNo: latestOffsetSeqNo,
	}, dirty, nil
}

func (s *checkpoint) initExplicitOffset(
	ctx context.Context,
	vbID uint16,
	currentSeqNo uint64,
	prefetchedUUIDs map[uint16]gocbcore.VbUUID,
) (*models.Offset, bool, error) {
	latestOffsetSeqNo := s.offsetLatestSeqNoInit.InitializeLatestSeqNo(currentSeqNo)
	spec, ok := s.config.Checkpoint.InitialOffsets[vbID]
	if !ok {
		return &models.Offset{
			SnapshotMarker: &models.SnapshotMarker{},
			LatestSeqNo:    latestOffsetSeqNo,
		}, false, nil
	}

	vbUUID := gocbcore.VbUUID(spec.VbUUID)
	if vbUUID == 0 && spec.SeqNo > 0 {
		var hasPrefetched bool
		vbUUID, hasPrefetched = prefetchedUUIDs[vbID]
		if !hasPrefetched {
			failOverLogs, err := s.getFailOverLogsCtx(ctx, vbID)
			if err != nil {
				logger.Log.Error("error while get failOver logs when initialize explicit offset", "vbID", vbID, "error", err)
				return nil, false, err
			}
			if len(failOverLogs) == 0 {
				err = fmt.Errorf("empty failover logs for vbID %d when initializing explicit offset", vbID)
				logger.Log.Error("error while get failOver logs when initialize explicit offset", "vbID", vbID, "error", err)
				return nil, false, err
			}
			vbUUID = failOverLogs[0].VbUUID
		}
		if vbUUID == 0 {
			err := fmt.Errorf("zero vbUUID in failover logs for vbID %d when initializing explicit offset", vbID)
			logger.Log.Error("error while get failOver logs when initialize explicit offset", "vbID", vbID, "error", err)
			return nil, false, err
		}
	}

	startSeqNo, endSeqNo := spec.StartSeqNo, spec.EndSeqNo
	if endSeqNo == 0 && spec.SeqNo > 0 {
		startSeqNo = spec.SeqNo
		endSeqNo = spec.SeqNo
	}
	if latestOffsetSeqNo < spec.SeqNo {
		latestOffsetSeqNo = spec.SeqNo
	}

	dirty := spec.SeqNo != 0 || vbUUID != 0
	return &models.Offset{
		SnapshotMarker: &models.SnapshotMarker{
			StartSeqNo: startSeqNo,
			EndSeqNo:   endSeqNo,
		},
		VbUUID:      vbUUID,
		SeqNo:       spec.SeqNo,
		LatestSeqNo: latestOffsetSeqNo,
	}, dirty, nil
}

func (s *checkpoint) collectEmptyUUIDVBs(
	dump *wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument],
	bucketUUID string,
) []uint16 {
	autoReset := s.config.Checkpoint.AutoReset
	if !requiresNonZeroEmptyVbUUID(autoReset) {
		return nil
	}
	var need []uint16
	dump.Range(func(vbID uint16, doc *models.CheckpointDocument) bool {
		isEmpty := doc == nil || doc.Checkpoint == nil || doc.Checkpoint.Snapshot == nil ||
			(doc.BucketUUID != "" && bucketUUID != "" && doc.BucketUUID != bucketUUID) ||
			(doc.Checkpoint.VbUUID == 0 && doc.Checkpoint.SeqNo == 0)
		if !isEmpty {
			return true
		}
		if !s.config.Checkpoint.RollbackToZeroWhenCorrupted && doc != nil && doc.Corrupted &&
			(doc.BucketUUID == "" || bucketUUID == "" || doc.BucketUUID == bucketUUID) {
			return true
		}
		if autoReset == CheckpointAutoResetTypeLatest {
			need = append(need, vbID)
		} else if spec, ok := s.config.Checkpoint.InitialOffsets[vbID]; ok && spec.VbUUID == 0 && spec.SeqNo > 0 {
			need = append(need, vbID)
		}
		return true
	})
	return need
}

func (s *checkpoint) loadResetStateBeforeLoad(loadCtx context.Context) (*models.CheckpointResetState, bool) {
	var resetState *models.CheckpointResetState
	if reader, ok := s.metadata.(metadata.ResetStateReader); ok {
		const maxAttempts = 3
		var rErr error
		for attempt := range maxAttempts {
			resetState, rErr = reader.LoadResetState(loadCtx)
			if rErr == nil {
				break
			}
			if errors.Is(rErr, metadata.ErrCorruptedCheckpoint) {
				if s.config.Checkpoint.RollbackToZeroWhenCorrupted {
					logger.Log.Warn("corrupted checkpoint reset state detected, continuing with empty reset state", "error", rErr)
					resetState = nil
					break
				}
				logger.Log.Error("error while loading checkpoint reset state", "error", rErr)
				panic(rErr)
			}
			if loadCtx.Err() != nil && s.isClosed() {
				return nil, true
			}
			if loadCtx.Err() != nil || attempt == maxAttempts-1 {
				logger.Log.Error("error while loading checkpoint reset state", "error", rErr)
				panic(rErr)
			}
			timer := time.NewTimer(time.Duration(attempt+1) * 100 * time.Millisecond)
			select {
			case <-loadCtx.Done():
				timer.Stop()
				if s.isClosed() {
					return nil, true
				}
				logger.Log.Error("error while loading checkpoint reset state", "error", loadCtx.Err())
				panic(loadCtx.Err())
			case <-timer.C:
			}
		}
	}
	if resetState != nil {
		s.resetEpochLoaded = resetState.Epoch
		s.resetGenerationLoaded = resetState.Generation
	} else {
		s.resetEpochLoaded = 0
		s.resetGenerationLoaded = ""
	}
	return resetState, false
}

func (s *checkpoint) loadMetadataCtx(
	ctx context.Context,
	vbIDs []uint16,
	bucketUUID string,
) (*wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument], bool, error) {
	if ctxMeta, ok := s.metadata.(metadata.ContextMetadata); ok {
		return ctxMeta.LoadContext(ctx, vbIDs, bucketUUID)
	}
	return s.metadata.Load(vbIDs, bucketUUID)
}

func (s *checkpoint) loadAndValidateDump(
	loadCtx context.Context,
	vbIDs []uint16,
	bucketUUID string,
	resetState *models.CheckpointResetState,
) (*wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument], bool, bool, bool) {
	dump, exist, err := s.loadMetadataCtx(loadCtx, vbIDs, bucketUUID)
	if err != nil && loadCtx.Err() != nil && s.isClosed() {
		return nil, false, false, true
	}
	switch {
	case err == nil:
		if dump == nil {
			err = errors.New("checkpoint metadata returned nil checkpoint map")
			logger.Log.Error("error while loading checkpoint document", "error", err)
			panic(err)
		}
		for _, vbID := range vbIDs {
			if _, ok := dump.Load(vbID); !ok {
				err = fmt.Errorf("incomplete checkpoint load: missing vbID %d", vbID)
				logger.Log.Error("error while loading checkpoint document", "error", err)
				panic(err)
			}
		}
		exist = s.applyResetStateOnLoad(dump, vbIDs, bucketUUID, resetState, exist)
		logger.Log.Debug("loaded checkpoint")
		return dump, exist, false, false
	case s.config.Checkpoint.RollbackToZeroWhenCorrupted && errors.Is(err, metadata.ErrCorruptedCheckpoint):
		s.populateResetEpochsFromState(vbIDs, resetState)
		logger.Log.Warn("corrupted checkpoint storage detected, rolling back all assigned vBuckets to zero", "error", err)
		return nil, false, true, false
	default:
		logger.Log.Error("error while loading checkpoint document", "error", err)
		panic(err)
	}
}

func (s *checkpoint) buildLoadedOffsetsMap(
	loadCtx context.Context,
	dump *wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument],
	seqNoMap *wrapper.ConcurrentSwissMap[uint16, uint64],
	vBuckets int,
	exist bool,
	bucketUUID string,
	prefetchedUUIDs map[uint16]gocbcore.VbUUID,
) (*wrapper.ConcurrentSwissMap[uint16, *models.Offset], *wrapper.ConcurrentSwissMap[uint16, bool], bool) {
	offsets := wrapper.CreateConcurrentSwissMap[uint16, *models.Offset](uint64(max(vBuckets, 0)))
	dirtyOffsets := wrapper.CreateConcurrentSwissMap[uint16, bool](uint64(max(vBuckets, 0)))
	anyDirtyOffset := false

	if !exist {
		logger.Log.Debug("no checkpoint found, auto reset checkpoint", "autoReset", s.config.Checkpoint.AutoReset)
	}

	var loadErr error
	dump.Range(func(vbID uint16, doc *models.CheckpointDocument) bool {
		if cErr := loadCtx.Err(); cErr != nil {
			loadErr = cErr
			return false
		}
		currentSeqNo, _ := seqNoMap.Load(vbID)
		off, dirty, bErr := s.buildLoadedOffsetCtx(loadCtx, vbID, doc, currentSeqNo, exist, bucketUUID, prefetchedUUIDs)
		if bErr != nil {
			loadErr = bErr
			return false
		}
		if dirty {
			dirtyOffsets.Store(vbID, true)
			anyDirtyOffset = true
		}
		offsets.Store(vbID, off)
		return true
	})

	if loadErr != nil {
		if loadCtx.Err() != nil && s.isClosed() {
			return nil, nil, false
		}
		panic(loadErr)
	}
	return offsets, dirtyOffsets, anyDirtyOffset
}

func (s *checkpoint) Load() (*wrapper.ConcurrentSwissMap[uint16, *models.Offset], *wrapper.ConcurrentSwissMap[uint16, bool], bool) {
	s.loadLock.Lock()
	defer s.loadLock.Unlock()

	s.didRollbackFullState = false
	s.rollbackSaveSeq = 0

	if s.isClosed() {
		return nil, nil, false
	}

	loadCtx, loadCancel := s.newLoadContext()
	defer loadCancel()

	bucketUUID := s.currentBucketUUID()
	vbIDs := s.snapshotVBIds()
	// Read reset control state BEFORE metadata.Load so any reset published concurrently
	// with Load leaves resetEpochLoaded behind the remote epoch and triggers a clean reload.
	resetState, canceled := s.loadResetStateBeforeLoad(loadCtx)
	if canceled {
		return nil, nil, false
	}

	dump, exist, storageCorrupted, canceled := s.loadAndValidateDump(loadCtx, vbIDs, bucketUUID, resetState)
	if canceled {
		return nil, nil, false
	}

	seqNoMap, err := s.getVBucketSeqNosCtx(loadCtx)
	if err != nil {
		if loadCtx.Err() != nil && s.isClosed() {
			return nil, nil, false
		}
		logger.Log.Error("error while getting vBucket seqNos", "error", err)
		panic(err)
	}

	vBuckets := s.client.GetNumVBuckets()
	if storageCorrupted {
		s.corruptedReset.Add(1)
		return s.rollbackAllToZero(loadCtx, vbIDs, seqNoMap, vBuckets)
	}

	if s.config.Checkpoint.RollbackToZeroWhenCorrupted {
		if corrupted, vbID, reason := s.findCorruptedCheckpoint(dump, seqNoMap, bucketUUID); corrupted {
			s.corruptedReset.Add(1)
			logger.Log.Warn(
				"rolling back all assigned vBuckets to zero due to corrupted checkpoint",
				"vbID", vbID,
				"reason", reason,
			)
			return s.rollbackAllToZero(loadCtx, vbIDs, seqNoMap, vBuckets)
		}
	}

	var prefetchedUUIDs map[uint16]gocbcore.VbUUID
	if needUUIDs := s.collectEmptyUUIDVBs(dump, bucketUUID); len(needUUIDs) > 1 {
		prefetchedUUIDs, err = fetchActiveVbUUIDs(loadCtx, s, needUUIDs)
		if err != nil {
			if loadCtx.Err() != nil && s.isClosed() {
				return nil, nil, false
			}
			logger.Log.Error("error while prefetching failOver logs during checkpoint load", "error", err)
			panic(err)
		}
	}

	return s.buildLoadedOffsetsMap(loadCtx, dump, seqNoMap, vBuckets, exist, bucketUUID, prefetchedUUIDs)
}

func (s *checkpoint) setVBuckets(vbIDs []uint16) {
	s.vbIdsMu.Lock()
	copied := make([]uint16, len(vbIDs))
	copy(copied, vbIDs)
	s.vbIds = copied
	s.vbIdsMu.Unlock()

	s.vbResetEpochsMu.Lock()
	if len(s.vbResetEpochs) > 0 {
		keep := make(map[uint16]struct{}, len(vbIDs))
		for _, vbID := range vbIDs {
			keep[vbID] = struct{}{}
		}
		for vbID := range s.vbResetEpochs {
			if _, ok := keep[vbID]; !ok {
				delete(s.vbResetEpochs, vbID)
			}
		}
	}
	s.vbResetEpochsMu.Unlock()
}

func (s *checkpoint) runUnderSaveLock(fn func()) {
	saveLock := s.effectiveSaveLock()
	saveLock.Lock()
	defer saveLock.Unlock()
	fn()
}

func (s *checkpoint) Clear() {
	saveLock := s.effectiveSaveLock()
	saveLock.Lock()
	defer saveLock.Unlock()

	vbIDs := s.snapshotVBIds()
	if err := s.metadata.Clear(vbIDs); err != nil {
		logger.Log.Error("error while clearing checkpoint", "error", err)
		return
	}
	s.effectiveSaveSeq().Add(1)
	logger.Log.Debug("cleared checkpoint")
}

func (s *checkpoint) StartSchedule() {
	if s.config.Checkpoint.Type != CheckpointTypeAuto {
		return
	}

	interval := s.config.Checkpoint.Interval
	if interval <= 0 {
		interval = time.Minute
	}

	s.scheduleMu.Lock()
	if s.stopCh != nil {
		s.scheduleMu.Unlock()
		return
	}
	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	s.stopCh = stopCh
	s.doneCh = doneCh
	s.scheduleMu.Unlock()

	go func() {
		defer close(doneCh)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-stopCh:
				return
			case <-ticker.C:
				s.Save()
			}
		}
	}()

	logger.Log.Debug("started checkpoint schedule")
}

func (s *checkpoint) StopSchedule() {
	if s.config.Checkpoint.Type != CheckpointTypeAuto {
		return
	}

	s.scheduleMu.Lock()
	stopCh := s.stopCh
	doneCh := s.doneCh
	s.stopCh = nil
	s.doneCh = nil
	s.scheduleMu.Unlock()

	if stopCh != nil {
		close(stopCh)
		<-doneCh
	}

	logger.Log.Debug("stopped checkpoint schedule")
}

func (s *checkpoint) GetMetric() *CheckpointMetric {
	return &CheckpointMetric{
		OffsetWrite:        int(s.offsetWrite.Load()),
		OffsetWriteLatency: s.offsetWriteLatency.Load(),
		SaveSuccess:        s.saveSuccess.Load(),
		SaveError:          s.saveError.Load(),
		CorruptedReset:     s.corruptedReset.Load(),
	}
}

func getBucketUUID(client couchbase.Client) string {
	snapshot, err := client.GetDcpAgentConfigSnapshot()
	if err != nil {
		logger.Log.Error("error while get config snapshot", "error", err)
		panic(err)
	}
	if snapshot == nil {
		return ""
	}

	return snapshot.BucketUUID()
}

func NewCheckpoint(
	stream Stream,
	vbIds []uint16,
	client couchbase.Client,
	metadata metadata.Metadata,
	config *config.Dcp,
	offsetLatestSeqNoInit *offset.OffsetLatestSeqNoInit,
) Checkpoint {
	return &checkpoint{
		client:                client,
		stream:                stream,
		vbIds:                 vbIds,
		bucketUUID:            getBucketUUID(client),
		metadata:              metadata,
		config:                config,
		saveLock:              &sync.Mutex{},
		loadLock:              &sync.Mutex{},
		offsetLatestSeqNoInit: offsetLatestSeqNoInit,
	}
}
