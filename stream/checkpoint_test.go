package stream

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/metadata"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/stream/offset"
	"github.com/Trendyol/go-dcp/wrapper"
	"github.com/couchbase/gocbcore/v10"
)

type fakeCheckpointMetadata struct {
	mu         sync.Mutex
	loadState  *wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument]
	loadExist  bool
	loadErr    error
	saveErr    error
	saveCalls  atomic.Int32
	clearCalls atomic.Int32
	savedDump  map[uint16]*models.CheckpointDocument
	savedDirty map[uint16]bool
}

func (m *fakeCheckpointMetadata) Save(
	state map[uint16]*models.CheckpointDocument, dirty map[uint16]bool, _ string,
) error {
	m.saveCalls.Add(1)
	m.mu.Lock()
	m.savedDump = state
	m.savedDirty = dirty
	err := m.saveErr
	m.mu.Unlock()
	return err
}

func (m *fakeCheckpointMetadata) Load(
	_ []uint16, _ string,
) (*wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument], bool, error) {
	return m.loadState, m.loadExist, m.loadErr
}

func (m *fakeCheckpointMetadata) Clear(_ []uint16) error {
	m.clearCalls.Add(1)
	return nil
}

type fakeCheckpointStream struct {
	Stream
	mu           sync.Mutex
	offsets      *wrapper.ConcurrentSwissMap[uint16, *models.Offset]
	dirtyOffsets *wrapper.ConcurrentSwissMap[uint16, bool]
	anyDirty     bool
	unmarkCalls  atomic.Int32
}

func (f *fakeCheckpointStream) GetOffsets() (
	*wrapper.ConcurrentSwissMap[uint16, *models.Offset],
	*wrapper.ConcurrentSwissMap[uint16, bool],
	bool,
) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.offsets, f.dirtyOffsets, f.anyDirty
}

func (f *fakeCheckpointStream) UnmarkDirtyOffsets() {
	f.unmarkCalls.Add(1)
	f.mu.Lock()
	f.anyDirty = false
	f.mu.Unlock()
}

type fakeCheckpointClient struct {
	couchbase.Client
	numVBuckets   int
	seqNos        *wrapper.ConcurrentSwissMap[uint16, uint64]
	seqNosErr     error
	failoverLogs  map[uint16][]gocbcore.FailoverEntry
	failoverErr   error
	configSnapErr error
}

func (c *fakeCheckpointClient) GetNumVBuckets() int { return c.numVBuckets }

func (c *fakeCheckpointClient) GetVBucketSeqNos(bool) (*wrapper.ConcurrentSwissMap[uint16, uint64], error) {
	return c.seqNos, c.seqNosErr
}

func (c *fakeCheckpointClient) GetFailOverLogs(vbID uint16) ([]gocbcore.FailoverEntry, error) {
	if c.failoverErr != nil {
		return nil, c.failoverErr
	}
	return c.failoverLogs[vbID], nil
}

func (c *fakeCheckpointClient) GetDcpAgentConfigSnapshot() (*gocbcore.ConfigSnapshot, error) {
	return nil, c.configSnapErr
}

func newCheckpointFixture() (*fakeCheckpointStream, *fakeCheckpointMetadata, *fakeCheckpointClient, *config.Dcp) {
	offsets := wrapper.CreateConcurrentSwissMap[uint16, *models.Offset](2)
	offsets.Store(0, &models.Offset{
		SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 1, EndSeqNo: 10},
		VbUUID:         7,
		SeqNo:          5,
	})
	dirty := wrapper.CreateConcurrentSwissMap[uint16, bool](2)
	dirty.Store(0, true)

	fs := &fakeCheckpointStream{offsets: offsets, dirtyOffsets: dirty, anyDirty: false}
	fm := &fakeCheckpointMetadata{}
	fc := &fakeCheckpointClient{numVBuckets: 2}
	cfg := &config.Dcp{
		Checkpoint: config.Checkpoint{Type: CheckpointTypeAuto, Interval: 15 * time.Millisecond},
	}
	return fs, fm, fc, cfg
}

func TestCheckpoint_SaveAndClear(t *testing.T) {
	fs, fm, fc, cfg := newCheckpointFixture()
	cp := NewCheckpoint(fs, []uint16{0}, fc, fm, cfg, offset.NewOffsetLatestSeqNoInit(cfg))

	cp.Save()
	if fm.saveCalls.Load() != 0 {
		t.Fatal("expected Save to skip when no dirty offsets")
	}

	fs.anyDirty = true
	fm.saveErr = errors.New("save err")
	cp.Save()
	if fm.saveCalls.Load() != 1 || fs.unmarkCalls.Load() != 0 {
		t.Fatalf("unexpected save/unmark counts on error: %d/%d", fm.saveCalls.Load(), fs.unmarkCalls.Load())
	}
	if cm := cp.GetMetric(); cm.OffsetWrite != 0 || cm.SaveError != 1 || cm.SaveSuccess != 0 {
		t.Fatalf("expected OffsetWrite=0 SaveError=1 SaveSuccess=0 after failed Save, got %+v", cm)
	}

	fm.saveErr = nil
	cp.Save()
	if fs.unmarkCalls.Load() != 1 || cp.GetMetric().OffsetWrite != 1 {
		t.Fatalf("unexpected unmark=%d offsetWrite=%d", fs.unmarkCalls.Load(), cp.GetMetric().OffsetWrite)
	}
	if cm := cp.GetMetric(); cm.SaveSuccess != 1 || cm.SaveError != 1 {
		t.Fatalf("expected SaveSuccess=1 SaveError=1 after retry Save, got %+v", cm)
	}

	cp.Clear()
	if fm.clearCalls.Load() != 1 {
		t.Fatalf("expected 1 Clear call, got %d", fm.clearCalls.Load())
	}
}

func TestCheckpoint_Schedule(t *testing.T) {
	fs, fm, fc, cfg := newCheckpointFixture()
	fs.anyDirty = true
	cp := NewCheckpoint(fs, []uint16{0}, fc, fm, cfg, offset.NewOffsetLatestSeqNoInit(cfg))

	cp.StartSchedule()
	cp.StartSchedule()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 20 {
			_ = cp.GetMetric()
			time.Sleep(time.Millisecond)
		}
	}()
	time.Sleep(40 * time.Millisecond)
	cp.StopSchedule()
	cp.StopSchedule()
	wg.Wait()

	if fm.saveCalls.Load() < 1 {
		t.Fatalf("expected scheduled Save to run, saveCalls=%d", fm.saveCalls.Load())
	}

	manualCfg := &config.Dcp{Checkpoint: config.Checkpoint{Type: "manual"}}
	manualCP := NewCheckpoint(fs, []uint16{0}, fc, fm, manualCfg, offset.NewOffsetLatestSeqNoInit(manualCfg))
	manualCP.StartSchedule()
	manualCP.StopSchedule()
}

func TestCheckpoint_LoadLatest(t *testing.T) {
	dump := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](3)
	dump.Store(0, &models.CheckpointDocument{
		Checkpoint: &models.CheckpointDocumentCheckpoint{
			VbUUID:   11,
			SeqNo:    5,
			Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 1, EndSeqNo: 10},
		},
	})
	dump.Store(1, models.NewEmptyCheckpointDocument(""))
	dump.Store(2, models.NewEmptyCheckpointDocument(""))

	seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](3)
	seqNos.Store(0, 20)
	seqNos.Store(1, 50)
	seqNos.Store(2, 0)

	fc := &fakeCheckpointClient{
		numVBuckets:  3,
		seqNos:       seqNos,
		failoverLogs: map[uint16][]gocbcore.FailoverEntry{1: {{VbUUID: 99}}, 2: {{VbUUID: 88}}},
	}
	cfg := &config.Dcp{
		Checkpoint: config.Checkpoint{AutoReset: CheckpointAutoResetTypeLatest},
		Dcp:        config.ExternalDcp{Mode: config.DcpModeFinite},
	}

	cp := NewCheckpoint(
		nil,
		[]uint16{0, 1, 2},
		fc,
		&fakeCheckpointMetadata{loadState: dump, loadExist: true},
		cfg,
		offset.NewOffsetLatestSeqNoInit(cfg),
	)
	offsets, dirty, anyDirty := cp.Load()

	if !anyDirty {
		t.Fatal("expected anyDirty=true for vb 1 reset to non-zero latest seqNo")
	}
	if d, _ := dirty.Load(1); !d {
		t.Fatal("expected vb 1 to be marked dirty")
	}
	if d, _ := dirty.Load(2); !d {
		t.Fatal("expected vb 2 (seqNo=0 with VbUUID=88) to be marked dirty so VbUUID is persisted")
	}
	if o0, _ := offsets.Load(0); o0.SeqNo != 5 || o0.LatestSeqNo != 20 {
		t.Fatalf("unexpected vb 0 offset: %+v", o0)
	}
	if o1, _ := offsets.Load(1); o1.SeqNo != 50 || o1.VbUUID != 99 || o1.LatestSeqNo != 50 {
		t.Fatalf("unexpected vb 1 offset: %+v", o1)
	}
	if o2, _ := offsets.Load(2); o2.SeqNo != 0 || o2.VbUUID != 88 {
		t.Fatalf("unexpected vb 2 offset: %+v", o2)
	}
}

func TestCheckpoint_LoadEarliest(t *testing.T) {
	dump := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](1)
	dump.Store(0, models.NewEmptyCheckpointDocument(""))
	seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](1)
	seqNos.Store(0, 10)

	cfg := &config.Dcp{Checkpoint: config.Checkpoint{AutoReset: "earliest"}}
	cp := NewCheckpoint(
		nil, []uint16{0},
		&fakeCheckpointClient{numVBuckets: 1, seqNos: seqNos},
		&fakeCheckpointMetadata{loadState: dump, loadExist: false},
		cfg, offset.NewOffsetLatestSeqNoInit(cfg),
	)
	offsets, _, anyDirty := cp.Load()
	if anyDirty {
		t.Fatal("expected anyDirty=false")
	}
	if o, _ := offsets.Load(0); o.SeqNo != 0 {
		t.Fatalf("expected SeqNo 0, got %d", o.SeqNo)
	}
}

func TestCheckpoint_PanicPaths(t *testing.T) {
	assertPanic := func(t *testing.T, fn func()) {
		t.Helper()
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected panic")
			}
		}()
		fn()
	}

	cfg := &config.Dcp{Checkpoint: config.Checkpoint{AutoReset: CheckpointAutoResetTypeLatest}}

	t.Run("getBucketUUID error panics", func(t *testing.T) {
		assertPanic(t, func() {
			NewCheckpoint(nil, nil, &fakeCheckpointClient{configSnapErr: errors.New("snap")}, nil, cfg, nil)
		})
	})

	t.Run("metadata load error panics", func(t *testing.T) {
		cp := NewCheckpoint(nil, []uint16{0}, &fakeCheckpointClient{numVBuckets: 1},
			&fakeCheckpointMetadata{loadErr: errors.New("load")}, cfg, offset.NewOffsetLatestSeqNoInit(cfg))
		assertPanic(t, func() { cp.Load() })
	})

	t.Run("seqNos error panics", func(t *testing.T) {
		cp := NewCheckpoint(nil, []uint16{0},
			&fakeCheckpointClient{numVBuckets: 1, seqNosErr: errors.New("seq")},
			&fakeCheckpointMetadata{loadState: wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](1)},
			cfg, offset.NewOffsetLatestSeqNoInit(cfg))
		assertPanic(t, func() { cp.Load() })
	})

	t.Run("failover log error panics", func(t *testing.T) {
		dump := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](1)
		dump.Store(0, models.NewEmptyCheckpointDocument(""))
		seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](1)
		seqNos.Store(0, 10)
		cp := NewCheckpoint(nil, []uint16{0},
			&fakeCheckpointClient{numVBuckets: 1, seqNos: seqNos, failoverErr: errors.New("fo")},
			&fakeCheckpointMetadata{loadState: dump}, cfg, offset.NewOffsetLatestSeqNoInit(cfg))
		assertPanic(t, func() { cp.Load() })
	})

	t.Run("empty failover logs panics with explicit error", func(t *testing.T) {
		dump := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](1)
		dump.Store(0, models.NewEmptyCheckpointDocument(""))
		seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](1)
		seqNos.Store(0, 10)
		cp := NewCheckpoint(nil, []uint16{0},
			&fakeCheckpointClient{numVBuckets: 1, seqNos: seqNos, failoverLogs: map[uint16][]gocbcore.FailoverEntry{}},
			&fakeCheckpointMetadata{loadState: dump}, cfg, offset.NewOffsetLatestSeqNoInit(cfg))
		assertPanic(t, func() { cp.Load() })
	})
}

func TestCheckpoint_HardFailoverAndBucketUUIDMismatch(t *testing.T) {
	// Hard failover: checkpoint SeqNo (99) > currentSeqNo (10) must load cleanly without crash-looping.
	dump := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](2)
	dump.Store(0, &models.CheckpointDocument{
		BucketUUID: "bucket-A",
		Checkpoint: &models.CheckpointDocumentCheckpoint{
			VbUUID:   1,
			SeqNo:    99,
			Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 90, EndSeqNo: 100},
		},
	})
	// Stale BucketUUID must reset checkpoint.
	dump.Store(1, &models.CheckpointDocument{
		BucketUUID: "old-flushed-bucket",
		Checkpoint: &models.CheckpointDocumentCheckpoint{
			VbUUID:   2,
			SeqNo:    50,
			Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 40, EndSeqNo: 50},
		},
	})
	seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](2)
	seqNos.Store(0, 10)
	seqNos.Store(1, 20)

	cfg := &config.Dcp{
		Checkpoint: config.Checkpoint{AutoReset: "earliest"},
		Dcp:        config.ExternalDcp{Mode: config.DcpModeFinite},
	}
	cp := NewCheckpoint(nil, []uint16{0, 1},
		&fakeCheckpointClient{numVBuckets: 2, seqNos: seqNos},
		&fakeCheckpointMetadata{loadState: dump, loadExist: true}, cfg, offset.NewOffsetLatestSeqNoInit(cfg)).(*checkpoint)
	cp.bucketUUID = "bucket-A"

	offsets, _, _ := cp.Load()
	if o0, _ := offsets.Load(0); o0.SeqNo != 99 || o0.LatestSeqNo < 99 {
		t.Fatalf("expected failover checkpoint SeqNo=99 with LatestSeqNo>=99 (no ERANGE), got %+v", o0)
	}
	if o1, _ := offsets.Load(1); o1.SeqNo != 0 {
		t.Fatalf("expected mismatched bucketUUID checkpoint reset to 0, got %d", o1.SeqNo)
	}
}

func TestDetectCorruptedCheckpoint(t *testing.T) {
	valid := &models.CheckpointDocument{
		BucketUUID: "b1",
		Checkpoint: &models.CheckpointDocumentCheckpoint{
			VbUUID: 10, SeqNo: 5,
			Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 1, EndSeqNo: 10},
		},
	}
	if bad, why := detectCorruptedCheckpoint(valid, 10, "b1"); bad {
		t.Fatalf("valid doc flagged corrupted: %s", why)
	}
	if bad, why := detectCorruptedCheckpoint(models.NewEmptyCheckpointDocument("b1"), 0, "b1"); bad {
		t.Fatalf("empty doc flagged corrupted: %s", why)
	}

	corruptDocs := []*models.CheckpointDocument{
		nil,
		{BucketUUID: "b1", Corrupted: true, Checkpoint: valid.Checkpoint},
		{BucketUUID: "b-old", Checkpoint: valid.Checkpoint},
		{BucketUUID: "b1", Checkpoint: &models.CheckpointDocumentCheckpoint{
			VbUUID: 10, SeqNo: 20, Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 1, EndSeqNo: 20},
		}},
		{BucketUUID: "b1", Checkpoint: &models.CheckpointDocumentCheckpoint{
			VbUUID: 10, SeqNo: 5, Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 10, EndSeqNo: 5},
		}},
		{BucketUUID: "b1", Checkpoint: &models.CheckpointDocumentCheckpoint{
			VbUUID: 0, SeqNo: 5, Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 1, EndSeqNo: 10},
		}},
		{BucketUUID: "b1", Checkpoint: &models.CheckpointDocumentCheckpoint{
			VbUUID: 10, SeqNo: 9, Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 1, EndSeqNo: 5},
		}},
	}
	for i, doc := range corruptDocs {
		if bad, _ := detectCorruptedCheckpoint(doc, 10, "b1"); !bad {
			t.Errorf("case %d: expected corrupted=true for %+v", i, doc)
		}
	}
}

func TestCheckpoint_RollbackToZeroWhenCorrupted_RepairsStorageAndIgnoresAutoResetLatest(t *testing.T) {
	dump := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](3)
	dump.Store(0, &models.CheckpointDocument{
		BucketUUID: "b1",
		Checkpoint: &models.CheckpointDocumentCheckpoint{
			VbUUID: 10, SeqNo: 5, Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 1, EndSeqNo: 10},
		},
	})
	dump.Store(1, &models.CheckpointDocument{
		BucketUUID: "b1",
		Checkpoint: &models.CheckpointDocumentCheckpoint{
			VbUUID: 11, SeqNo: 99, Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 90, EndSeqNo: 100},
		},
	})
	dump.Store(2, models.NewEmptyCheckpointDocument("b1"))

	seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](3)
	seqNos.Store(0, 20)
	seqNos.Store(1, 10)
	seqNos.Store(2, 30)

	meta := &fakeCheckpointMetadata{loadState: dump, loadExist: true}
	cfg := &config.Dcp{
		Checkpoint: config.Checkpoint{AutoReset: CheckpointAutoResetTypeLatest, RollbackToZeroWhenCorrupted: true},
		Dcp:        config.ExternalDcp{Mode: config.DcpModeFinite},
	}
	fc := &fakeCheckpointClient{
		numVBuckets:  3,
		seqNos:       seqNos,
		failoverLogs: map[uint16][]gocbcore.FailoverEntry{0: {{VbUUID: 100}}, 1: {{VbUUID: 101}}, 2: {{VbUUID: 102}}},
	}
	cp := NewCheckpoint(nil, []uint16{0, 1, 2}, fc, meta, cfg, offset.NewOffsetLatestSeqNoInit(cfg)).(*checkpoint)
	cp.bucketUUID = "b1"

	offsets, _, anyDirty := cp.Load()
	if anyDirty || meta.saveCalls.Load() != 1 || len(meta.savedDump) != 3 {
		t.Fatalf("unexpected repair state: anyDirty=%v calls=%d saved=%d", anyDirty, meta.saveCalls.Load(), len(meta.savedDump))
	}
	for _, vb := range []uint16{0, 1, 2} {
		off, ok := offsets.Load(vb)
		wantLatest, _ := seqNos.Load(vb)
		wantUUID := gocbcore.VbUUID(100 + vb)
		if !ok || off.SeqNo != 0 || off.VbUUID != wantUUID || off.StartSeqNo != 0 || off.EndSeqNo != 0 || off.LatestSeqNo != wantLatest {
			t.Fatalf("vb %d not cleanly rolled back to zero with active VbUUID: %+v", vb, off)
		}
		if saved := meta.savedDump[vb]; saved == nil || saved.Checkpoint.SeqNo != 0 ||
			saved.Checkpoint.VbUUID != uint64(wantUUID) || saved.BucketUUID != "b1" {
			t.Fatalf("vb %d not persisted as clean zero doc: %+v", vb, saved)
		}
	}

	reloaded := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](3)
	for vb, doc := range meta.savedDump {
		reloaded.Store(vb, doc)
	}
	seqNos.Store(2, 50)
	cp2 := NewCheckpoint(nil, []uint16{0, 1, 2}, fc, &fakeCheckpointMetadata{loadState: reloaded, loadExist: true},
		cfg, offset.NewOffsetLatestSeqNoInit(cfg)).(*checkpoint)
	cp2.bucketUUID = "b1"
	if o2, _ := func() (*models.Offset, bool) { o, _, _ := cp2.Load(); return o.Load(2) }(); o2.SeqNo != 0 || o2.VbUUID != 102 {
		t.Fatalf("expected vb 2 to resume at seqNo 0 without skipping offline writes, got %+v", o2)
	}
}

func TestCheckpoint_RollbackToZeroWhenCorrupted_StorageErrorAndSaveRetry(t *testing.T) {
	seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](2)
	seqNos.Store(0, 15)
	seqNos.Store(1, 25)

	cfg := &config.Dcp{
		Checkpoint: config.Checkpoint{RollbackToZeroWhenCorrupted: true},
	}

	t.Run("ErrCorruptedCheckpoint rolls all vbIds to zero and marks dirty on save failure", func(t *testing.T) {
		meta := &fakeCheckpointMetadata{
			loadErr: errors.Join(metadata.ErrCorruptedCheckpoint, errors.New("bad json")),
			saveErr: errors.New("transient save fail"),
		}
		cp := NewCheckpoint(nil, []uint16{0, 1}, &fakeCheckpointClient{numVBuckets: 2, seqNos: seqNos},
			meta, cfg, offset.NewOffsetLatestSeqNoInit(cfg)).(*checkpoint)
		cp.bucketUUID = "b1"

		offsets, dirty, anyDirty := cp.Load()
		if !anyDirty {
			t.Fatal("expected anyDirty=true when immediate repair save failed")
		}
		if got := cp.GetMetric().CorruptedReset; got != 1 {
			t.Fatalf("CorruptedReset = %d, want 1", got)
		}
		for _, vb := range []uint16{0, 1} {
			if off, ok := offsets.Load(vb); !ok || off.SeqNo != 0 {
				t.Fatalf("vb %d expected seqNo 0, got %+v", vb, off)
			}
			if d, _ := dirty.Load(vb); !d {
				t.Fatalf("vb %d expected dirty=true after save failure", vb)
			}
		}
	})

	t.Run("transient non-corruption load error still panics", func(t *testing.T) {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected panic on transient storage error")
			}
		}()
		meta := &fakeCheckpointMetadata{loadErr: errors.New("network timeout")}
		cp := NewCheckpoint(nil, []uint16{0}, &fakeCheckpointClient{numVBuckets: 1, seqNos: seqNos},
			meta, cfg, offset.NewOffsetLatestSeqNoInit(cfg))
		cp.Load()
	})
}

func TestCheckpoint_AutoResetLatestPersistsZeroSeqNoVbUUIDAcrossRestart(t *testing.T) {
	cfg := &config.Dcp{
		Checkpoint: config.Checkpoint{AutoReset: CheckpointAutoResetTypeLatest},
	}

	// First startup: vb 0 is empty (seqNo=0), failover log has VbUUID=88.
	seqNos1 := wrapper.CreateConcurrentSwissMap[uint16, uint64](1)
	seqNos1.Store(0, 0)
	dump1 := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](1)
	dump1.Store(0, models.NewEmptyCheckpointDocument("b1"))

	fc1 := &fakeCheckpointClient{
		numVBuckets:  1,
		seqNos:       seqNos1,
		failoverLogs: map[uint16][]gocbcore.FailoverEntry{0: {{VbUUID: 88, SeqNo: 0}}},
	}
	meta1 := &fakeCheckpointMetadata{loadState: dump1, loadExist: false}
	fs := &fakeCheckpointStream{}
	cp1 := NewCheckpoint(fs, []uint16{0}, fc1, meta1, cfg, offset.NewOffsetLatestSeqNoInit(cfg)).(*checkpoint)
	cp1.bucketUUID = "b1"

	offsets1, dirty1, anyDirty1 := cp1.Load()
	if !anyDirty1 {
		t.Fatal("expected anyDirty=true so empty vBucket's VbUUID is persisted")
	}
	fs.offsets, fs.dirtyOffsets, fs.anyDirty = offsets1, dirty1, anyDirty1
	cp1.Save()

	saved := meta1.savedDump[0]
	if saved == nil || saved.Checkpoint.VbUUID != 88 || saved.Checkpoint.SeqNo != 0 || saved.BucketUUID != "b1" {
		t.Fatalf("expected persisted (VbUUID=88, SeqNo=0, BucketUUID=b1), got %+v", saved)
	}

	// Offline writes advance server seqNo to 50. Restart must resume from seqNo=0, NOT skip to 50.
	seqNos2 := wrapper.CreateConcurrentSwissMap[uint16, uint64](1)
	seqNos2.Store(0, 50)
	dump2 := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](1)
	dump2.Store(0, saved)

	fc2 := &fakeCheckpointClient{
		numVBuckets:  1,
		seqNos:       seqNos2,
		failoverLogs: map[uint16][]gocbcore.FailoverEntry{0: {{VbUUID: 88, SeqNo: 0}}},
	}
	cp2 := NewCheckpoint(nil, []uint16{0}, fc2, &fakeCheckpointMetadata{loadState: dump2, loadExist: true},
		cfg, offset.NewOffsetLatestSeqNoInit(cfg)).(*checkpoint)
	cp2.bucketUUID = "b1"

	offsets2, _, _ := cp2.Load()
	if o0, _ := offsets2.Load(0); o0.SeqNo != 0 || o0.VbUUID != 88 {
		t.Fatalf("restart skipped offline writes on previously empty vBucket: got %+v, want SeqNo=0 VbUUID=88", o0)
	}
}

func TestCheckpoint_MultiEntryFailoverLogUsesHeadIndexZero(t *testing.T) {
	// Couchbase server returns failover logs newest-first (index 0 = current active VbUUID).
	// Both AutoReset=latest initialization and rollbackAllToZero must pick index 0 (200),
	// not an older ancestor entry (100), even when seqNo < entries[0].SeqNo.
	multiLogs := map[uint16][]gocbcore.FailoverEntry{
		0: {{VbUUID: 200, SeqNo: 50}, {VbUUID: 100, SeqNo: 0}},
	}

	t.Run("autoReset latest picks failOverLogs[0]", func(t *testing.T) {
		cfg := &config.Dcp{
			Checkpoint: config.Checkpoint{AutoReset: CheckpointAutoResetTypeLatest},
		}
		seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](1)
		seqNos.Store(0, 40) // e.g. failover happened between GetVBucketSeqNos and GetFailOverLogs
		dump := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](1)
		dump.Store(0, models.NewEmptyCheckpointDocument("b1"))

		cp := NewCheckpoint(
			nil,
			[]uint16{0},
			&fakeCheckpointClient{numVBuckets: 1, seqNos: seqNos, failoverLogs: multiLogs},
			&fakeCheckpointMetadata{loadState: dump, loadExist: false},
			cfg,
			offset.NewOffsetLatestSeqNoInit(cfg),
		).(*checkpoint)
		cp.bucketUUID = "b1"

		offsets, _, _ := cp.Load()
		if o0, _ := offsets.Load(0); o0.VbUUID != 200 || o0.SeqNo != 40 {
			t.Fatalf("expected head failover UUID 200 with SeqNo=40, got %+v", o0)
		}
	})

	t.Run("rollbackAllToZero picks failOverLogs[0]", func(t *testing.T) {
		cfg := &config.Dcp{
			Checkpoint: config.Checkpoint{
				AutoReset:                   CheckpointAutoResetTypeLatest,
				RollbackToZeroWhenCorrupted: true,
			},
		}
		seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](1)
		seqNos.Store(0, 80)
		dump := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](1)
		dump.Store(0, &models.CheckpointDocument{
			Checkpoint: &models.CheckpointDocumentCheckpoint{
				VbUUID:   0, // corrupted: non-zero seqNo with zero vbUUID
				SeqNo:    10,
				Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 1, EndSeqNo: 10},
			},
			BucketUUID: "b1",
		})
		meta := &fakeCheckpointMetadata{loadState: dump, loadExist: true}

		cp := NewCheckpoint(
			nil,
			[]uint16{0},
			&fakeCheckpointClient{numVBuckets: 1, seqNos: seqNos, failoverLogs: multiLogs},
			meta,
			cfg,
			offset.NewOffsetLatestSeqNoInit(cfg),
		).(*checkpoint)
		cp.bucketUUID = "b1"

		offsets, _, _ := cp.Load()
		if o0, _ := offsets.Load(0); o0.VbUUID != 200 || o0.SeqNo != 0 {
			t.Fatalf("expected head failover UUID 200 with SeqNo=0 after rollbackAllToZero, got %+v", o0)
		}
		if saved := meta.savedDump[0]; saved == nil || saved.Checkpoint.VbUUID != 200 || saved.Checkpoint.SeqNo != 0 {
			t.Fatalf("expected persisted head failover UUID 200 with SeqNo=0, got %+v", saved)
		}
	})
}

type dirtyOnlyCheckpointMetadata struct {
	fakeCheckpointMetadata
}

func (m *dirtyOnlyCheckpointMetadata) SupportsDirtyOnlySave() bool { return true }

func TestCheckpoint_DirtyOnlyMetadataSkipsCleanOffsets(t *testing.T) {
	const totalVBs = 64
	offsets := wrapper.CreateConcurrentSwissMap[uint16, *models.Offset](totalVBs)
	dirtyOffsets := wrapper.CreateConcurrentSwissMap[uint16, bool](totalVBs)
	vbIDs := make([]uint16, totalVBs)
	for vb := range uint16(totalVBs) {
		vbIDs[vb] = vb
		offsets.Store(vb, &models.Offset{
			SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 1, EndSeqNo: uint64(vb + 10)},
			VbUUID:         100,
			SeqNo:          uint64(vb + 10),
		})
		dirtyOffsets.Store(vb, vb == 3 || vb == 41)
	}

	cfg := &config.Dcp{Checkpoint: config.Checkpoint{Type: CheckpointTypeAuto}}

	// DirtyOnlyMetadata receives ONLY the 2 dirty vBuckets.
	dirtyMeta := &dirtyOnlyCheckpointMetadata{}
	dirtyStream := &fakeCheckpointStream{offsets: offsets, dirtyOffsets: dirtyOffsets, anyDirty: true}
	dirtyCP := NewCheckpoint(dirtyStream, vbIDs, &fakeCheckpointClient{numVBuckets: totalVBs}, dirtyMeta, cfg, offset.NewOffsetLatestSeqNoInit(cfg))
	dirtyCP.Save()

	if len(dirtyMeta.savedDump) != 2 {
		t.Fatalf("expected dirty-only dump len=2, got %d", len(dirtyMeta.savedDump))
	}
	if dirtyMeta.savedDump[3] == nil || dirtyMeta.savedDump[41] == nil {
		t.Fatalf("expected vBuckets 3 and 41 in dirty-only dump, got %+v", dirtyMeta.savedDump)
	}
	if len(dirtyMeta.savedDirty) != 2 || !dirtyMeta.savedDirty[3] || !dirtyMeta.savedDirty[41] {
		t.Fatalf("expected dirty map to contain only dirty vBuckets, got %+v", dirtyMeta.savedDirty)
	}

	// Full-state metadata (e.g. fileMetadata) still receives all 64 vBuckets.
	fullMeta := &fakeCheckpointMetadata{}
	fullStream := &fakeCheckpointStream{offsets: offsets, dirtyOffsets: dirtyOffsets, anyDirty: true}
	fullCP := NewCheckpoint(fullStream, vbIDs, &fakeCheckpointClient{numVBuckets: totalVBs}, fullMeta, cfg, offset.NewOffsetLatestSeqNoInit(cfg))
	fullCP.Save()

	if len(fullMeta.savedDump) != totalVBs {
		t.Fatalf("expected full-state dump len=%d, got %d", totalVBs, len(fullMeta.savedDump))
	}
}

func TestCheckpoint_ExplicitOffsetsSeek(t *testing.T) {
	cfg := &config.Dcp{
		Checkpoint: config.Checkpoint{
			AutoReset: CheckpointAutoResetTypeOffsets,
			InitialOffsets: map[uint16]config.CheckpointOffset{
				0: {VbUUID: 777, SeqNo: 25, StartSeqNo: 20, EndSeqNo: 30},
				1: {SeqNo: 15}, // omits VbUUID & snapshot bounds -> resolves from failover log
			},
		},
	}

	seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](3)
	seqNos.Store(0, 100)
	seqNos.Store(1, 100)
	seqNos.Store(2, 100)

	dump := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](3)
	dump.Store(0, models.NewEmptyCheckpointDocument("b1"))
	dump.Store(1, models.NewEmptyCheckpointDocument("b1"))
	dump.Store(2, models.NewEmptyCheckpointDocument("b1"))

	meta := &fakeCheckpointMetadata{loadState: dump, loadExist: false}
	client := &fakeCheckpointClient{
		numVBuckets:  3,
		seqNos:       seqNos,
		failoverLogs: map[uint16][]gocbcore.FailoverEntry{1: {{VbUUID: 555, SeqNo: 0}}},
	}

	cp := NewCheckpoint(nil, []uint16{0, 1, 2}, client, meta, cfg, offset.NewOffsetLatestSeqNoInit(cfg))
	offsets, dirty, anyDirty := cp.Load()
	if !anyDirty {
		t.Fatal("expected explicit non-zero offsets to mark dirty")
	}

	o0, _ := offsets.Load(0)
	if o0.VbUUID != 777 || o0.SeqNo != 25 || o0.StartSeqNo != 20 || o0.EndSeqNo != 30 {
		t.Fatalf("unexpected vb 0 explicit offset: %+v", o0)
	}
	o1, _ := offsets.Load(1)
	if o1.VbUUID != 555 || o1.SeqNo != 15 || o1.StartSeqNo != 15 || o1.EndSeqNo != 15 {
		t.Fatalf("unexpected vb 1 auto-resolved offset: %+v", o1)
	}
	o2, _ := offsets.Load(2)
	if o2.VbUUID != 0 || o2.SeqNo != 0 {
		t.Fatalf("expected unconfigured vb 2 to default to seqNo 0, got %+v", o2)
	}
	if d2, _ := dirty.Load(2); d2 {
		t.Fatal("expected unconfigured vb 2 not to be dirty")
	}
}

func TestCheckpoint_RollbackAllToZeroPreservesKeptVBucketsOnFullStateMetadata(t *testing.T) {
	cfg := &config.Dcp{
		Checkpoint: config.Checkpoint{
			Type:                        CheckpointTypeAuto,
			AutoReset:                   config.CheckpointAutoResetEarliest,
			RollbackToZeroWhenCorrupted: true,
		},
	}

	// Simulate existing kept vBucket 0 already held by stream while added vBucket 1 has corrupted checkpoint.
	existingOffsets := wrapper.CreateConcurrentSwissMap[uint16, *models.Offset](2)
	existingOffsets.Store(0, &models.Offset{
		SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 10, EndSeqNo: 20},
		VbUUID:         777,
		SeqNo:          15,
	})
	existingDirty := wrapper.CreateConcurrentSwissMap[uint16, bool](2)
	fs := &fakeCheckpointStream{offsets: existingOffsets, dirtyOffsets: existingDirty}

	seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](2)
	seqNos.Store(0, 100)
	seqNos.Store(1, 5) // lower than corrupted checkpoint seqNo 50

	loadState := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](2)
	loadState.Store(1, &models.CheckpointDocument{
		BucketUUID: "b1",
		Checkpoint: &models.CheckpointDocumentCheckpoint{
			VbUUID:   888,
			SeqNo:    50, // corrupted: > server seqNo 5
			Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 0, EndSeqNo: 50},
		},
	})

	meta := &fakeCheckpointMetadata{loadState: loadState, loadExist: true}
	client := &fakeCheckpointClient{numVBuckets: 2, seqNos: seqNos}

	addedCP := NewCheckpoint(fs, []uint16{1}, client, meta, cfg, offset.NewOffsetLatestSeqNoInit(cfg))
	addedCP.Load()

	meta.mu.Lock()
	saved := meta.savedDump
	meta.mu.Unlock()
	if saved == nil {
		t.Fatal("expected rollbackAllToZero to save reset dump")
	}
	if doc0, ok := saved[0]; !ok || doc0 == nil || doc0.Checkpoint.SeqNo != 15 || doc0.Checkpoint.VbUUID != 777 {
		t.Fatalf("expected kept vb 0 checkpoint to be preserved in full-state metadata save, got %+v", doc0)
	}
	if doc1, ok := saved[1]; !ok || doc1 == nil || doc1.Checkpoint.SeqNo != 0 {
		t.Fatalf("expected corrupted vb 1 to be reset to seqNo 0, got %+v", doc1)
	}
}

func TestCheckpoint_ConcurrentLoadRollbackAndClearNoABBADeadlock(t *testing.T) {
	cfg := &config.Dcp{
		Checkpoint: config.Checkpoint{
			Type:                        CheckpointTypeAuto,
			AutoReset:                   config.CheckpointAutoResetEarliest,
			RollbackToZeroWhenCorrupted: true,
		},
	}
	seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](2)
	seqNos.Store(0, 5)
	loadState := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](2)
	loadState.Store(0, &models.CheckpointDocument{
		BucketUUID: "b1",
		Checkpoint: &models.CheckpointDocumentCheckpoint{
			VbUUID:   100,
			SeqNo:    50, // corrupted (> 5) -> triggers rollbackAllToZero
			Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 0, EndSeqNo: 50},
		},
	})
	meta := &fakeCheckpointMetadata{loadState: loadState, loadExist: true}
	client := &fakeCheckpointClient{numVBuckets: 2, seqNos: seqNos}
	fs := &fakeCheckpointStream{
		offsets:      wrapper.CreateConcurrentSwissMap[uint16, *models.Offset](2),
		dirtyOffsets: wrapper.CreateConcurrentSwissMap[uint16, bool](2),
	}

	cp := NewCheckpoint(fs, []uint16{0}, client, meta, cfg, offset.NewOffsetLatestSeqNoInit(cfg))

	done := make(chan struct{})
	go func() {
		defer close(done)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			for range 50 {
				cp.Load()
			}
		}()
		go func() {
			defer wg.Done()
			for range 50 {
				cp.Clear()
			}
		}()
		wg.Wait()
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("AB-BA deadlock between checkpoint.Load() (rollbackAllToZero) and checkpoint.Clear()")
	}
}

func TestCheckpoint_InvalidatedSnapshotBoundsAndMissingFailoverLogDirty(t *testing.T) {
	t.Run("invalidated checkpoint skips Save", func(t *testing.T) {
		fs, fm, fc, cfg := newCheckpointFixture()
		fs.anyDirty = true
		cp := NewCheckpoint(fs, []uint16{0}, fc, fm, cfg, offset.NewOffsetLatestSeqNoInit(cfg)).(*checkpoint)
		var sharedLock sync.Mutex
		var sharedSeq atomic.Uint64
		cp.bindSharedSaveLock(&sharedLock, &sharedSeq)

		cp.invalidate()
		cp.Save()
		if fm.saveCalls.Load() != 0 {
			t.Fatalf("expected invalidated checkpoint Save to be skipped, got %d calls", fm.saveCalls.Load())
		}
	})

	t.Run("detectCorruptedCheckpoint enforces full snapshot bounds", func(t *testing.T) {
		cases := []*models.CheckpointDocument{
			{
				BucketUUID: "b1",
				Checkpoint: &models.CheckpointDocumentCheckpoint{
					VbUUID:   10,
					SeqNo:    5,
					Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 8, EndSeqNo: 10},
				},
			},
			{
				BucketUUID: "b1",
				Checkpoint: &models.CheckpointDocumentCheckpoint{
					VbUUID:   10,
					SeqNo:    5,
					Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 0, EndSeqNo: 0},
				},
			},
		}
		for i, doc := range cases {
			if bad, _ := detectCorruptedCheckpoint(doc, 10, "b1"); !bad {
				t.Errorf("case %d: expected corrupted=true for %+v", i, doc)
			}
		}
	})

	t.Run("rollbackAllToZero under autoReset latest marks dirty when failover lookup fails", func(t *testing.T) {
		seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](2)
		seqNos.Store(0, 10)
		seqNos.Store(1, 20)
		loadState := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](2)
		loadState.Store(0, &models.CheckpointDocument{
			BucketUUID: "b1",
			Checkpoint: &models.CheckpointDocumentCheckpoint{
				VbUUID:   0,
				SeqNo:    5,
				Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 1, EndSeqNo: 5},
			},
		})
		loadState.Store(1, models.NewEmptyCheckpointDocument("b1"))

		meta := &fakeCheckpointMetadata{loadState: loadState, loadExist: true}
		fc := &fakeCheckpointClient{
			numVBuckets: 2,
			seqNos:      seqNos,
			failoverErr: errors.New("failover log unavailable"),
		}
		cfg := &config.Dcp{
			Checkpoint: config.Checkpoint{
				AutoReset:                   CheckpointAutoResetTypeLatest,
				RollbackToZeroWhenCorrupted: true,
			},
		}
		cp := NewCheckpoint(nil, []uint16{0, 1}, fc, meta, cfg, offset.NewOffsetLatestSeqNoInit(cfg)).(*checkpoint)
		cp.bucketUUID = "b1"

		_, dirty, anyDirty := cp.Load()
		if !anyDirty {
			t.Fatal("expected anyDirty=true when failover log lookup failed under autoReset=latest")
		}
		for _, vb := range []uint16{0, 1} {
			if d, _ := dirty.Load(vb); !d {
				t.Fatalf("expected vb %d to remain dirty when vbUUID could not be resolved", vb)
			}
		}
	})
}

type blockingFailoverClient struct {
	fakeCheckpointClient
	started chan struct{}
}

func (c *blockingFailoverClient) GetFailOverLogsWithContext(ctx context.Context, _ uint16) ([]gocbcore.FailoverEntry, error) {
	select {
	case c.started <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestCheckpoint_IncompleteDumpOffsetsRollbackAndCancelableResolve(t *testing.T) {
	t.Run("panics on nil or incomplete metadata dump", func(t *testing.T) {
		seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](2)
		seqNos.Store(0, 10)
		seqNos.Store(1, 20)
		fc := &fakeCheckpointClient{numVBuckets: 2, seqNos: seqNos}
		cfg := &config.Dcp{
			Checkpoint: config.Checkpoint{AutoReset: config.CheckpointAutoResetEarliest},
		}

		for _, tc := range []struct {
			name string
			dump *wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument]
		}{
			{name: "nil dump", dump: nil},
			{
				name: "missing vbID",
				dump: func() *wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument] {
					m := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](2)
					m.Store(0, models.NewEmptyCheckpointDocument("b1"))
					return m
				}(),
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				meta := &fakeCheckpointMetadata{loadState: tc.dump, loadExist: true}
				cp := NewCheckpoint(nil, []uint16{0, 1}, fc, meta, cfg, offset.NewOffsetLatestSeqNoInit(cfg)).(*checkpoint)
				cp.bucketUUID = "b1"
				defer func() {
					if r := recover(); r == nil {
						t.Fatalf("expected panic for %s", tc.name)
					}
				}()
				cp.Load()
			})
		}
	})

	t.Run("rollbackAllToZero resolves non-zero VbUUID for autoReset=offsets", func(t *testing.T) {
		seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](2)
		seqNos.Store(0, 10)
		seqNos.Store(1, 0)
		loadState := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](2)
		loadState.Store(0, &models.CheckpointDocument{
			BucketUUID: "b1",
			Checkpoint: &models.CheckpointDocumentCheckpoint{
				VbUUID:   11,
				SeqNo:    99,
				Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 1, EndSeqNo: 99},
			},
		})
		loadState.Store(1, models.NewEmptyCheckpointDocument("b1"))

		meta := &fakeCheckpointMetadata{loadState: loadState, loadExist: true}
		fc := &fakeCheckpointClient{
			numVBuckets: 2,
			seqNos:      seqNos,
			failoverLogs: map[uint16][]gocbcore.FailoverEntry{
				0: {{VbUUID: 700, SeqNo: 0}},
				1: {{VbUUID: 800, SeqNo: 0}},
			},
		}
		cfg := &config.Dcp{
			Checkpoint: config.Checkpoint{
				AutoReset:                   config.CheckpointAutoResetOffsets,
				RollbackToZeroWhenCorrupted: true,
			},
		}
		cp := NewCheckpoint(nil, []uint16{0, 1}, fc, meta, cfg, offset.NewOffsetLatestSeqNoInit(cfg)).(*checkpoint)
		cp.bucketUUID = "b1"

		offsets, _, _ := cp.Load()
		o0, _ := offsets.Load(0)
		o1, _ := offsets.Load(1)
		if o0 == nil || o0.VbUUID != 700 || o0.SeqNo != 0 {
			t.Fatalf("vb 0 offset = %+v, want VbUUID=700 SeqNo=0", o0)
		}
		if o1 == nil || o1.VbUUID != 800 || o1.SeqNo != 0 {
			t.Fatalf("vb 1 offset = %+v, want VbUUID=800 SeqNo=0", o1)
		}
	})

	t.Run("resolveZeroVbUUIDs exits promptly when closedCh closes", func(t *testing.T) {
		closedCh := make(chan struct{})
		bc := &blockingFailoverClient{
			fakeCheckpointClient: fakeCheckpointClient{numVBuckets: 1},
			started:              make(chan struct{}, 1),
		}
		cfg := &config.Dcp{
			Checkpoint: config.Checkpoint{AutoReset: CheckpointAutoResetTypeLatest},
		}
		cp := NewCheckpoint(nil, []uint16{0}, bc, &fakeCheckpointMetadata{}, cfg, offset.NewOffsetLatestSeqNoInit(cfg)).(*checkpoint)
		cp.bindCloseChannel(closedCh)

		ctx, cancel := cp.newLoadContext()
		defer cancel()
		done := make(chan map[uint16]gocbcore.VbUUID, 1)
		go func() {
			done <- cp.resolveZeroVbUUIDs(ctx, []uint16{0})
		}()
		<-bc.started
		close(closedCh)

		select {
		case res := <-done:
			if len(res) != 0 {
				t.Fatalf("expected empty result on cancel, got %+v", res)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("resolveZeroVbUUIDs did not exit promptly after closedCh closed")
		}
	})
}
