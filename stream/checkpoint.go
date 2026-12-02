package stream

import (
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
	bucketUUID            string
	vbIds                 []uint16
	vbIdsMu               sync.RWMutex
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
		if snapshot, err := s.client.GetDcpAgentConfigSnapshot(); err == nil && snapshot != nil {
			if uuid := snapshot.BucketUUID(); uuid != "" {
				return uuid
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

func (s *checkpoint) buildCheckpointDump(
	offsets *wrapper.ConcurrentSwissMap[uint16, *models.Offset],
	dirtyOffsetsDump map[uint16]bool,
	bucketUUID string,
	dirtyOnly bool,
) (map[uint16]*models.CheckpointDocument, map[uint16]savedOffset) {
	if dirtyOnly {
		checkpointDump := make(map[uint16]*models.CheckpointDocument, len(dirtyOffsetsDump))
		savedOffsets := make(map[uint16]savedOffset, len(dirtyOffsetsDump))
		for vbID, dirt := range dirtyOffsetsDump {
			if !dirt {
				continue
			}
			off, ok := offsets.Load(vbID)
			if !ok || off == nil {
				continue
			}
			checkpointDump[vbID] = buildCheckpointDocument(off, bucketUUID)
			savedOffsets[vbID] = savedOffset{vbUUID: off.VbUUID, seqNo: off.SeqNo}
		}
		return checkpointDump, savedOffsets
	}

	checkpointDump := make(map[uint16]*models.CheckpointDocument, offsets.Count())
	savedOffsets := make(map[uint16]savedOffset, len(dirtyOffsetsDump))

	offsets.Range(func(vbID uint16, off *models.Offset) bool {
		if off == nil {
			return true
		}
		checkpointDump[vbID] = buildCheckpointDocument(off, bucketUUID)
		if dirtyOffsetsDump[vbID] {
			savedOffsets[vbID] = savedOffset{vbUUID: off.VbUUID, seqNo: off.SeqNo}
		}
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
		logger.Log.Error("error while saving checkpoint document", "error", err)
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
) (bool, uint16, string) {
	var (
		found       bool
		corruptedVB uint16
		reason      string
	)
	dump.Range(func(vbID uint16, doc *models.CheckpointDocument) bool {
		currentSeqNo, _ := seqNoMap.Load(vbID)
		if corrupted, why := detectCorruptedCheckpoint(doc, currentSeqNo, s.bucketUUID); corrupted {
			found = true
			corruptedVB = vbID
			reason = why
			return false
		}
		return true
	})
	return found, corruptedVB, reason
}

func (s *checkpoint) resolveZeroVbUUIDs(vbIDs []uint16) map[uint16]gocbcore.VbUUID {
	result := make(map[uint16]gocbcore.VbUUID)
	if s.config.Checkpoint.AutoReset != CheckpointAutoResetTypeLatest || len(vbIDs) == 0 {
		return result
	}

	var (
		mu  sync.Mutex
		wg  sync.WaitGroup
		sem = make(chan struct{}, 32)
	)
	for _, vbID := range vbIDs {
		wg.Add(1)
		sem <- struct{}{}
		go func(vb uint16) {
			defer wg.Done()
			defer func() { <-sem }()

			logs, err := s.client.GetFailOverLogs(vb)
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
	vbIDs []uint16,
	seqNoMap *wrapper.ConcurrentSwissMap[uint16, uint64],
	vBuckets int,
) (*wrapper.ConcurrentSwissMap[uint16, *models.Offset], *wrapper.ConcurrentSwissMap[uint16, bool], bool) {
	offsets := wrapper.CreateConcurrentSwissMap[uint16, *models.Offset](uint64(vBuckets))
	dirtyOffsets := wrapper.CreateConcurrentSwissMap[uint16, bool](uint64(vBuckets))
	resetDump := make(map[uint16]*models.CheckpointDocument, len(vbIDs))
	resetDirty := make(map[uint16]bool, len(vbIDs))

	// When autoReset is "latest", persist the current active VbUUID with SeqNo 0 so
	// previously empty vBuckets are not mistaken for uninitialized checkpoints on
	// subsequent restarts (which would cause autoReset=latest to skip offline writes).
	zeroVbUUIDs := s.resolveZeroVbUUIDs(vbIDs)

	anyDirtyOffset := false
	autoResetLatest := s.config.Checkpoint.AutoReset == CheckpointAutoResetTypeLatest
	bucketUUID := s.currentBucketUUID()
	for _, vbID := range vbIDs {
		currentSeqNo, _ := seqNoMap.Load(vbID)
		vbUUID := zeroVbUUIDs[vbID]
		zeroDoc := models.NewEmptyCheckpointDocument(bucketUUID)
		zeroDoc.Checkpoint.VbUUID = uint64(vbUUID)

		offsets.Store(vbID, &models.Offset{
			SnapshotMarker: &models.SnapshotMarker{
				StartSeqNo: zeroDoc.Checkpoint.Snapshot.StartSeqNo,
				EndSeqNo:   zeroDoc.Checkpoint.Snapshot.EndSeqNo,
			},
			VbUUID:      vbUUID,
			SeqNo:       0,
			LatestSeqNo: s.offsetLatestSeqNoInit.InitializeLatestSeqNo(currentSeqNo),
		})
		resetDump[vbID] = zeroDoc
		resetDirty[vbID] = true
		if autoResetLatest && vbUUID == 0 {
			// Failover log lookup failed or returned empty; keep vBucket dirty so
			// once OpenStream supplies the active VbUUID it gets persisted.
			dirtyOffsets.Store(vbID, true)
			anyDirtyOffset = true
		}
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
					resetDump[vbID] = buildCheckpointDocument(off, bucketUUID)
					return true
				})
			}
		}
		err := s.metadata.Save(resetDump, resetDirty, bucketUUID)
		seqAfter := s.effectiveSaveSeq().Add(1)
		saveLock.Unlock()
		if err != nil {
			logger.Log.Error("error while persisting rolled-back zero checkpoints", "error", err)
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

func (s *checkpoint) buildLoadedOffset(
	vbID uint16,
	doc *models.CheckpointDocument,
	currentSeqNo uint64,
	exist bool,
) (*models.Offset, bool, error) {
	if doc == nil || doc.Checkpoint == nil || doc.Checkpoint.Snapshot == nil {
		doc = models.NewEmptyCheckpointDocument(s.bucketUUID)
	}

	if doc.BucketUUID != "" && s.bucketUUID != "" && doc.BucketUUID != s.bucketUUID {
		logger.Log.Warn(
			"checkpoint bucketUUID mismatch, resetting checkpoint",
			"vbID", vbID,
			"checkpointBucketUUID", doc.BucketUUID,
			"currentBucketUUID", s.bucketUUID,
		)
		doc = models.NewEmptyCheckpointDocument(s.bucketUUID)
	}

	isEmptyCheckpoint := doc.Checkpoint.VbUUID == 0 && doc.Checkpoint.SeqNo == 0
	if isEmptyCheckpoint {
		switch s.config.Checkpoint.AutoReset {
		case CheckpointAutoResetTypeLatest:
			return s.initLatestOffset(vbID, currentSeqNo, exist)
		case CheckpointAutoResetTypeOffsets:
			return s.initExplicitOffset(vbID, currentSeqNo)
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

func (s *checkpoint) initLatestOffset(vbID uint16, currentSeqNo uint64, exist bool) (*models.Offset, bool, error) {
	if exist {
		logger.Log.Warn(
			"partial checkpoint detected, resetting to latest",
			"vbID", vbID,
			"seqNo", currentSeqNo,
		)
	}

	failOverLogs, err := s.client.GetFailOverLogs(vbID)
	if err != nil {
		logger.Log.Error("error while get failOver logs when initialize latest", "error", err)
		return nil, false, err
	}
	if len(failOverLogs) == 0 {
		err = fmt.Errorf("empty failover logs for vbID %d when initializing latest checkpoint", vbID)
		logger.Log.Error("error while get failOver logs when initialize latest", "error", err)
		return nil, false, err
	}

	vbUUID := failOverLogs[0].VbUUID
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

func (s *checkpoint) initExplicitOffset(vbID uint16, currentSeqNo uint64) (*models.Offset, bool, error) {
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
		failOverLogs, err := s.client.GetFailOverLogs(vbID)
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

func (s *checkpoint) Load() (*wrapper.ConcurrentSwissMap[uint16, *models.Offset], *wrapper.ConcurrentSwissMap[uint16, bool], bool) {
	s.loadLock.Lock()
	defer s.loadLock.Unlock()

	s.didRollbackFullState = false
	s.rollbackSaveSeq = 0

	vbIDs := s.snapshotVBIds()
	dump, exist, err := s.metadata.Load(vbIDs, s.bucketUUID)
	storageCorrupted := false
	switch {
	case err == nil:
		logger.Log.Debug("loaded checkpoint")
	case s.config.Checkpoint.RollbackToZeroWhenCorrupted && errors.Is(err, metadata.ErrCorruptedCheckpoint):
		storageCorrupted = true
		logger.Log.Warn("corrupted checkpoint storage detected, rolling back all assigned vBuckets to zero", "error", err)
	default:
		logger.Log.Error("error while loading checkpoint document", "error", err)
		panic(err)
	}

	seqNoMap, err := s.client.GetVBucketSeqNos(false)
	if err != nil {
		logger.Log.Error("error while getting vBucket seqNos", "error", err)
		panic(err)
	}

	vBuckets := s.client.GetNumVBuckets()

	if storageCorrupted {
		s.corruptedReset.Add(1)
		return s.rollbackAllToZero(vbIDs, seqNoMap, vBuckets)
	}

	if s.config.Checkpoint.RollbackToZeroWhenCorrupted {
		if corrupted, vbID, reason := s.findCorruptedCheckpoint(dump, seqNoMap); corrupted {
			s.corruptedReset.Add(1)
			logger.Log.Warn(
				"rolling back all assigned vBuckets to zero due to corrupted checkpoint",
				"vbID", vbID,
				"reason", reason,
			)
			return s.rollbackAllToZero(vbIDs, seqNoMap, vBuckets)
		}
	}

	offsets := wrapper.CreateConcurrentSwissMap[uint16, *models.Offset](uint64(vBuckets))
	dirtyOffsets := wrapper.CreateConcurrentSwissMap[uint16, bool](uint64(vBuckets))
	anyDirtyOffset := false

	if !exist {
		logger.Log.Debug("no checkpoint found, auto reset checkpoint", "autoReset", s.config.Checkpoint.AutoReset)
	}

	var loadErr error

	dump.Range(func(vbID uint16, doc *models.CheckpointDocument) bool {
		currentSeqNo, _ := seqNoMap.Load(vbID)
		off, dirty, err := s.buildLoadedOffset(vbID, doc, currentSeqNo, exist)
		if err != nil {
			loadErr = err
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
		panic(loadErr)
	}

	return offsets, dirtyOffsets, anyDirtyOffset
}

func (s *checkpoint) setVBuckets(vbIDs []uint16) {
	s.vbIdsMu.Lock()
	copied := make([]uint16, len(vbIDs))
	copy(copied, vbIDs)
	s.vbIds = copied
	s.vbIdsMu.Unlock()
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
