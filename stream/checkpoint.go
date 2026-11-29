package stream

import (
	"errors"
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
	CheckpointTypeAuto            = "auto"
	CheckpointAutoResetTypeLatest = "latest"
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
	bucketUUID            string
	vbIds                 []uint16
	scheduleMu            sync.Mutex
	wg                    sync.WaitGroup
	offsetWrite           atomic.Int64
	offsetWriteLatency    atomic.Int64
}

func (s *checkpoint) Save() {
	s.saveLock.Lock()
	defer s.saveLock.Unlock()

	offsets, dirtyOffsets, anyDirtyOffset := s.stream.GetOffsets()

	if !anyDirtyOffset {
		logger.Log.Trace("no need to save checkpoint")
		return
	}

	checkpointDump := map[uint16]*models.CheckpointDocument{}

	offsets.Range(func(vbID uint16, offset *models.Offset) bool {
		checkpointDump[vbID] = &models.CheckpointDocument{
			Checkpoint: &models.CheckpointDocumentCheckpoint{
				VbUUID: uint64(offset.VbUUID),
				SeqNo:  offset.SeqNo,
				Snapshot: &models.CheckpointDocumentSnapshot{
					StartSeqNo: offset.StartSeqNo,
					EndSeqNo:   offset.EndSeqNo,
				},
			},
			BucketUUID: s.bucketUUID,
		}

		return true
	})

	dirtyOffsetsDump := map[uint16]bool{}
	var dirtyOffsetCount int

	dirtyOffsets.Range(func(vbID uint16, dirt bool) bool {
		if dirt {
			dirtyOffsetCount++
		}

		dirtyOffsetsDump[vbID] = dirt

		return true
	})

	s.offsetWrite.Store(int64(dirtyOffsetCount))

	start := time.Now()

	err := s.metadata.Save(checkpointDump, dirtyOffsetsDump, s.bucketUUID)

	s.offsetWriteLatency.Store(time.Since(start).Milliseconds())

	if err == nil {
		logger.Log.Trace("saved checkpoint")
		s.stream.UnmarkDirtyOffsets()
	} else {
		logger.Log.Error("error while saving checkpoint document", "error", err)
	}
}

//nolint:funlen
func (s *checkpoint) Load() (*wrapper.ConcurrentSwissMap[uint16, *models.Offset], *wrapper.ConcurrentSwissMap[uint16, bool], bool) {
	s.loadLock.Lock()
	defer s.loadLock.Unlock()

	dump, exist, err := s.metadata.Load(s.vbIds, s.bucketUUID)
	if err == nil {
		logger.Log.Debug("loaded checkpoint")
	} else {
		logger.Log.Error("error while loading checkpoint document", "error", err)
		panic(err)
	}

	seqNoMap, err := s.client.GetVBucketSeqNos(false)
	if err != nil {
		logger.Log.Error("error while getting vBucket seqNos", "error", err)
		panic(err)
	}

	vBuckets := s.client.GetNumVBuckets()

	offsets := wrapper.CreateConcurrentSwissMap[uint16, *models.Offset](uint64(vBuckets))
	dirtyOffsets := wrapper.CreateConcurrentSwissMap[uint16, bool](uint64(vBuckets))
	anyDirtyOffset := false

	if !exist {
		logger.Log.Debug("no checkpoint found, auto reset checkpoint", "autoReset", s.config.Checkpoint.AutoReset)
	}

	var loadErr error

	dump.Range(func(vbID uint16, doc *models.CheckpointDocument) bool {
		currentSeqNo, _ := seqNoMap.Load(vbID)
		isEmptyCheckpoint := doc.Checkpoint.VbUUID == 0 && doc.Checkpoint.SeqNo == 0

		if isEmptyCheckpoint && s.config.Checkpoint.AutoReset == CheckpointAutoResetTypeLatest {
			if exist {
				logger.Log.Warn(
					"partial checkpoint detected, resetting to latest",
					"vbID", vbID,
					"seqNo", currentSeqNo,
				)
			}

			if currentSeqNo != 0 {
				dirtyOffsets.Store(vbID, true)
				anyDirtyOffset = true
			}

			failOverLogs, err := s.client.GetFailOverLogs(vbID)
			if err != nil {
				logger.Log.Error("error while get failOver logs when initialize latest", "error", err)
				loadErr = err
				return false
			}

			latestOffsetSeqNo := s.offsetLatestSeqNoInit.InitializeLatestSeqNo(currentSeqNo)

			offsets.Store(vbID, &models.Offset{
				SnapshotMarker: &models.SnapshotMarker{
					StartSeqNo: currentSeqNo,
					EndSeqNo:   currentSeqNo,
				},
				VbUUID:      failOverLogs[0].VbUUID,
				SeqNo:       currentSeqNo,
				LatestSeqNo: latestOffsetSeqNo,
			})

			return true
		}

		if doc.Checkpoint.SeqNo > currentSeqNo {
			err := errors.New("checkpoint seqNo bigger then vBucket latest seqNo")
			logger.Log.Error(
				"error while loading checkpoint",
				"vbID", vbID,
				"checkpointSeqNo", doc.Checkpoint.SeqNo,
				"latestSeqNo", currentSeqNo,
				"error", err,
			)
			loadErr = err
			return false
		}

		latestOffsetSeqNo := s.offsetLatestSeqNoInit.InitializeLatestSeqNo(currentSeqNo)

		offsets.Store(vbID, &models.Offset{
			SnapshotMarker: &models.SnapshotMarker{
				StartSeqNo: doc.Checkpoint.Snapshot.StartSeqNo,
				EndSeqNo:   doc.Checkpoint.Snapshot.EndSeqNo,
			},
			VbUUID:      gocbcore.VbUUID(doc.Checkpoint.VbUUID),
			SeqNo:       doc.Checkpoint.SeqNo,
			LatestSeqNo: latestOffsetSeqNo,
		})

		return true
	})

	if loadErr != nil {
		panic(loadErr)
	}

	return offsets, dirtyOffsets, anyDirtyOffset
}

func (s *checkpoint) Clear() {
	_ = s.metadata.Clear(s.vbIds)
	logger.Log.Debug("cleared checkpoint")
}

func (s *checkpoint) StartSchedule() {
	if s.config.Checkpoint.Type != CheckpointTypeAuto {
		return
	}

	s.scheduleMu.Lock()
	if s.stopCh != nil {
		s.scheduleMu.Unlock()
		return
	}
	stopCh := make(chan struct{})
	s.stopCh = stopCh
	s.wg.Add(1)
	s.scheduleMu.Unlock()

	go func() {
		defer s.wg.Done()
		ticker := time.NewTicker(s.config.Checkpoint.Interval)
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
	s.stopCh = nil
	s.scheduleMu.Unlock()

	if stopCh != nil {
		close(stopCh)
		s.wg.Wait()
	}

	logger.Log.Debug("stopped checkpoint schedule")
}

func (s *checkpoint) GetMetric() *CheckpointMetric {
	return &CheckpointMetric{
		OffsetWrite:        int(s.offsetWrite.Load()),
		OffsetWriteLatency: s.offsetWriteLatency.Load(),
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
