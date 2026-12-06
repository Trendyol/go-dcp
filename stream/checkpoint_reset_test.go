package stream

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/membership"
	"github.com/Trendyol/go-dcp/metadata"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/tracing"
	"github.com/Trendyol/go-dcp/wrapper"
	"github.com/asaskevich/EventBus"
	"github.com/couchbase/gocbcore/v10"
)

func TestPendingAckState_OldestUnackedAge(t *testing.T) {
	pa := newPendingAckState()
	now := time.Now()
	if got := pa.oldestUnackedAge(now); got != 0 {
		t.Fatalf("empty oldestUnackedAge = %v, want 0", got)
	}

	pa.addUnackedEntry(0, pendingEventEntry{
		offVal:      models.EventOffset{VbUUID: 1, SeqNo: 1},
		isVal:       true,
		addedAtNano: now.Add(-5 * time.Second).UnixNano(),
	})
	pa.addUnackedEntry(0, pendingEventEntry{
		offVal:      models.EventOffset{VbUUID: 1, SeqNo: 2},
		isVal:       true,
		addedAtNano: now.Add(-2 * time.Second).UnixNano(),
	})
	pa.addUnackedEntry(1, pendingEventEntry{
		offVal:      models.EventOffset{VbUUID: 2, SeqNo: 10},
		isVal:       true,
		addedAtNano: now.Add(-3 * time.Second).UnixNano(),
	})

	if got := pa.oldestUnackedAge(now); got < 4900*time.Millisecond || got > 5100*time.Millisecond {
		t.Fatalf("oldestUnackedAge = %v, want ~5s", got)
	}

	// Acking newer entry on vb 0 leaves head (5s old) as oldest.
	pa.ackEvent(0, 1, 2, false)
	if got := pa.oldestUnackedAge(now); got < 4900*time.Millisecond {
		t.Fatalf("after out-of-order ack, oldestUnackedAge = %v, want ~5s", got)
	}

	// Acking head on vb 0 advances oldest to vb 1 (3s old).
	pa.ackEvent(0, 1, 1, false)
	if got := pa.oldestUnackedAge(now); got < 2900*time.Millisecond || got > 3100*time.Millisecond {
		t.Fatalf("after head ack, oldestUnackedAge = %v, want ~3s", got)
	}

	pa.resetVB(1)
	if got := pa.oldestUnackedAge(now); got != 0 {
		t.Fatalf("after resetVB, oldestUnackedAge = %v, want 0", got)
	}
}

func TestResetCheckpoints_OfflineModesAndPartialFilePreservation(t *testing.T) {
	ctx := context.Background()
	seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](4)
	seqNos.Store(0, 100)
	seqNos.Store(1, 200)
	seqNos.Store(2, 300)
	seqNos.Store(3, 400)
	fc := &fakeCheckpointClient{
		numVBuckets: 4,
		seqNos:      seqNos,
		failoverLogs: map[uint16][]gocbcore.FailoverEntry{
			0: {{VbUUID: 1000, SeqNo: 0}},
			1: {{VbUUID: 1001, SeqNo: 0}},
			2: {{VbUUID: 1002, SeqNo: 0}},
			3: {{VbUUID: 1003, SeqNo: 0}},
		},
	}

	t.Run("validation and read-only guard", func(t *testing.T) {
		roCfg := &config.Dcp{Metadata: config.Metadata{ReadOnly: true}}
		if _, err := ResetCheckpoints(ctx, fc, &fakeCheckpointMetadata{}, roCfg, models.CheckpointResetRequest{Mode: "clear"}); !errors.Is(err, ErrReadOnlyMetadata) {
			t.Fatalf("expected ErrReadOnlyMetadata, got %v", err)
		}
		for _, bad := range []models.CheckpointResetRequest{
			{Mode: "bogus"},
			{Mode: "clear", VBuckets: []uint16{9}},
			{Mode: "offsets"},
			{Mode: "offsets", VBuckets: []uint16{0, 1}, Offsets: map[uint16]models.CheckpointResetOffset{0: {SeqNo: 10}}},
			{Mode: "offsets", Offsets: map[uint16]models.CheckpointResetOffset{0: {SeqNo: 5, StartSeqNo: 10, EndSeqNo: 20}}},
			{Mode: "offsets", Offsets: map[uint16]models.CheckpointResetOffset{0: {SeqNo: 5, StartSeqNo: 10, EndSeqNo: 4}}},
		} {
			if err := ValidateCheckpointResetRequest(bad, 4); !errors.Is(err, ErrInvalidCheckpointReset) {
				t.Fatalf("expected ErrInvalidCheckpointReset for %+v, got %v", bad, err)
			}
		}
	})

	t.Run("latest, earliest with autoReset=latest, offsets, and partial file metadata preservation", func(t *testing.T) {
		filePath := filepath.Join(t.TempDir(), "cp.json")
		cfg := &config.Dcp{
			Metadata: config.Metadata{
				Type:   config.MetadataTypeFile,
				Config: map[string]string{config.FileMetadataFileNameConfig: filePath},
			},
			Checkpoint: config.Checkpoint{AutoReset: config.CheckpointAutoResetLatest},
		}
		fsMeta := metadata.NewFSMetadata(cfg, 4)

		// Seed all 4 vBuckets to latest.
		res, err := ResetCheckpoints(ctx, fc, fsMeta, cfg, models.CheckpointResetRequest{Mode: models.CheckpointResetModeLatest})
		if err != nil || res.ResetCount != 4 {
			t.Fatalf("latest reset failed: res=%+v err=%v", res, err)
		}

		// Partial earliest reset of vb 1 only must keep vb 0, 2, 3 untouched and resolve non-zero vbUUID for vb 1.
		res, err = ResetCheckpoints(ctx, fc, fsMeta, cfg, models.CheckpointResetRequest{
			Mode:     models.CheckpointResetModeEarliest,
			VBuckets: []uint16{1},
		})
		if err != nil || res.ResetCount != 1 {
			t.Fatalf("partial earliest reset failed: res=%+v err=%v", res, err)
		}
		loaded, _, err := fsMeta.Load([]uint16{0, 1, 2, 3}, "")
		if err != nil {
			t.Fatal(err)
		}
		d0, _ := loaded.Load(0)
		d1, _ := loaded.Load(1)
		if d0.Checkpoint.SeqNo != 100 || d1.Checkpoint.SeqNo != 0 || d1.Checkpoint.VbUUID != 1001 {
			t.Fatalf("unexpected docs after partial earliest: d0=%+v d1=%+v", d0.Checkpoint, d1.Checkpoint)
		}

		// Partial offsets reset of vb 2 omitting vbUUID resolves failover UUID automatically.
		_, err = ResetCheckpoints(ctx, fc, fsMeta, cfg, models.CheckpointResetRequest{
			Mode: models.CheckpointResetModeOffsets,
			Offsets: map[uint16]models.CheckpointResetOffset{
				2: {SeqNo: 250},
			},
		})
		if err != nil {
			t.Fatalf("offsets reset failed: %v", err)
		}
		loaded, _, _ = fsMeta.Load([]uint16{0, 2, 3}, "")
		d2, _ := loaded.Load(2)
		d3, _ := loaded.Load(3)
		if d2.Checkpoint.SeqNo != 250 || d2.Checkpoint.VbUUID != 1002 || d3.Checkpoint.SeqNo != 400 {
			t.Fatalf("unexpected docs after offsets reset: d2=%+v d3=%+v", d2.Checkpoint, d3.Checkpoint)
		}

		// Partial clear of vb 3 removes only vb 3 and leaves vb 0 intact.
		_, err = ResetCheckpoints(ctx, fc, fsMeta, cfg, models.CheckpointResetRequest{
			Mode:     models.CheckpointResetModeClear,
			VBuckets: []uint16{3},
		})
		if err != nil {
			t.Fatalf("partial clear failed: %v", err)
		}
		loaded, _, _ = fsMeta.Load([]uint16{0, 3}, "")
		d0, _ = loaded.Load(0)
		d3, _ = loaded.Load(3)
		if d0.Checkpoint.SeqNo != 100 || d3.Checkpoint.SeqNo != 0 {
			t.Fatalf("unexpected docs after partial clear: d0=%+v d3=%+v", d0.Checkpoint, d3.Checkpoint)
		}
	})

	t.Run("live stream ResetCheckpoints skips stale Save and reopens cleanly", func(t *testing.T) {
		filePath := filepath.Join(t.TempDir(), "live-cp.json")
		cfg := &config.Dcp{
			Metadata: config.Metadata{
				Type:   config.MetadataTypeFile,
				Config: map[string]string{config.FileMetadataFileNameConfig: filePath},
			},
			Checkpoint:         config.Checkpoint{Type: CheckpointTypeAuto, AutoReset: config.CheckpointAutoResetEarliest, Interval: time.Hour},
			RollbackMitigation: config.RollbackMitigation{Disabled: true},
			Dcp: config.ExternalDcp{
				Group: config.DCPGroup{
					Membership: config.DCPGroupMembership{
						Type:         membership.StaticMembershipType,
						MemberNumber: 1,
						TotalMembers: 1,
					},
				},
			},
		}
		liveSeq := wrapper.CreateConcurrentSwissMap[uint16, uint64](2)
		liveSeq.Store(0, 50)
		liveSeq.Store(1, 60)
		mc := &fullStreamMockClient{numVBuckets: 2, seqNos: liveSeq}
		fsMeta := metadata.NewFSMetadata(cfg, 2)
		vbd := NewVBucketDiscovery(mc, cfg, 2, EventBus.New())
		defer vbd.Close()

		stopCh := make(chan struct{})
		st := NewStream(
			mc, fsMeta, cfg, couchbase.SrvVer720, &couchbase.BucketInfo{},
			vbd, &recordingConsumer{ack: true}, map[uint32]string{}, stopCh, &models.EmptyEventHandler{}, tracing.NewTracerComponent(),
		).(*stream)
		st.Open()
		defer st.Close(true)

		// Dirty local offset that must NOT overwrite the reset.
		st.setOffset(0, &models.Offset{
			SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 1, EndSeqNo: 45},
			VbUUID:         77,
			SeqNo:          45,
		}, true)

		res, err := st.ResetCheckpoints(ctx, models.CheckpointResetRequest{
			Mode: models.CheckpointResetModeOffsets,
			Offsets: map[uint16]models.CheckpointResetOffset{
				0: {SeqNo: 12, VbUUID: 77},
			},
		})
		if err != nil {
			t.Fatalf("live ResetCheckpoints failed: %v", err)
		}
		if !res.Reopened || !st.IsOpen() {
			t.Fatalf("expected stream reopened after live reset, res=%+v open=%v", res, st.IsOpen())
		}
		select {
		case <-stopCh:
			t.Fatal("live ResetCheckpoints must not close stopCh")
		default:
		}
		off, _ := st.offsets.Load(0)
		if off == nil || off.SeqNo != 12 {
			t.Fatalf("expected reopened stream to load reset seqNo=12, got %+v", off)
		}
	})
}

type sharedResetStore struct {
	mu      sync.Mutex
	docs    map[uint16]*models.CheckpointDocument
	cas     map[uint16]uint64
	nextCas uint64
	reset   *models.CheckpointResetState
}

func newSharedResetStore() *sharedResetStore {
	return &sharedResetStore{
		docs: make(map[uint16]*models.CheckpointDocument),
		cas:  make(map[uint16]uint64),
	}
}

func cloneCheckpointDoc(doc *models.CheckpointDocument) *models.CheckpointDocument {
	if doc == nil {
		return nil
	}
	cp := *doc
	if doc.Checkpoint != nil {
		inner := *doc.Checkpoint
		if doc.Checkpoint.Snapshot != nil {
			snap := *doc.Checkpoint.Snapshot
			inner.Snapshot = &snap
		}
		cp.Checkpoint = &inner
	}
	return &cp
}

func cloneResetState(st *models.CheckpointResetState) *models.CheckpointResetState {
	if st == nil {
		return nil
	}
	cp := *st
	if len(st.VBuckets) > 0 {
		cp.VBuckets = make(map[uint16]uint64, len(st.VBuckets))
		for k, v := range st.VBuckets {
			cp.VBuckets[k] = v
		}
	}
	if len(st.ClearVBuckets) > 0 {
		cp.ClearVBuckets = make(map[uint16]uint64, len(st.ClearVBuckets))
		for k, v := range st.ClearVBuckets {
			cp.ClearVBuckets[k] = v
		}
	}
	return &cp
}

func (s *sharedResetStore) newPodView(numVBuckets int) *podResetMetadata {
	return &podResetMetadata{
		store:       s,
		numVBuckets: numVBuckets,
		trackedCas:  make(map[uint16]uint64),
		absent:      make(map[uint16]bool),
	}
}

type podResetMetadata struct {
	store       *sharedResetStore
	mu          sync.Mutex
	trackedCas  map[uint16]uint64
	absent      map[uint16]bool
	numVBuckets int
}

func (p *podResetMetadata) SupportsDirtyOnlySave() bool { return true }

func (p *podResetMetadata) Save(state map[uint16]*models.CheckpointDocument, dirty map[uint16]bool, _ string) error {
	return p.save(state, dirty, false)
}

func (p *podResetMetadata) SaveReset(state map[uint16]*models.CheckpointDocument, dirty map[uint16]bool, _ string) error {
	return p.save(state, dirty, true)
}

func (p *podResetMetadata) save(state map[uint16]*models.CheckpointDocument, dirty map[uint16]bool, force bool) error {
	p.store.mu.Lock()
	defer p.store.mu.Unlock()
	p.mu.Lock()
	defer p.mu.Unlock()

	var errs []error
	for vbID, doc := range state {
		if !dirty[vbID] {
			continue
		}
		if !force {
			curCas, exists := p.store.cas[vbID]
			if p.absent[vbID] && exists {
				errs = append(errs, metadata.ErrCheckpointFenced)
				continue
			}
			if expected, tracked := p.trackedCas[vbID]; tracked && (!exists || curCas != expected) {
				errs = append(errs, metadata.ErrCheckpointFenced)
				continue
			}
		}
		p.store.nextCas++
		p.store.docs[vbID] = cloneCheckpointDoc(doc)
		p.store.cas[vbID] = p.store.nextCas
		delete(p.absent, vbID)
		p.trackedCas[vbID] = p.store.nextCas
	}
	return errors.Join(errs...)
}

func (p *podResetMetadata) Load(vbIDs []uint16, bucketUUID string) (*wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument], bool, error) {
	p.store.mu.Lock()
	defer p.store.mu.Unlock()
	p.mu.Lock()
	defer p.mu.Unlock()

	out := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](uint64(p.numVBuckets))
	exist := false
	for _, vbID := range vbIDs {
		if doc, ok := p.store.docs[vbID]; ok {
			out.Store(vbID, cloneCheckpointDoc(doc))
			delete(p.absent, vbID)
			p.trackedCas[vbID] = p.store.cas[vbID]
			exist = true
		} else {
			out.Store(vbID, models.NewEmptyCheckpointDocument(bucketUUID))
			delete(p.trackedCas, vbID)
			p.absent[vbID] = true
		}
	}
	return out, exist, nil
}

func (p *podResetMetadata) Clear(vbIDs []uint16) error {
	p.store.mu.Lock()
	defer p.store.mu.Unlock()
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, vbID := range vbIDs {
		delete(p.store.docs, vbID)
		delete(p.store.cas, vbID)
		delete(p.trackedCas, vbID)
		delete(p.absent, vbID)
	}
	return nil
}

func (p *podResetMetadata) LoadResetState(_ context.Context) (*models.CheckpointResetState, error) {
	p.store.mu.Lock()
	defer p.store.mu.Unlock()
	return cloneResetState(p.store.reset), nil
}

func (p *podResetMetadata) ReserveResetEpoch(_ context.Context) (uint64, error) {
	p.store.mu.Lock()
	defer p.store.mu.Unlock()
	if p.store.reset == nil {
		p.store.reset = &models.CheckpointResetState{}
	}
	next := max(p.store.reset.Epoch, p.store.reset.NextEpoch) + 1
	p.store.reset.NextEpoch = next
	return next, nil
}

func (p *podResetMetadata) PublishResetEpoch(_ context.Context, reserved uint64, mode string, vbIDs []uint16, all bool) (uint64, error) {
	p.store.mu.Lock()
	defer p.store.mu.Unlock()
	if p.store.reset == nil {
		p.store.reset = &models.CheckpointResetState{}
	}
	st := p.store.reset
	pub := reserved
	if pub <= st.Epoch {
		pub = st.Epoch + 1
	}
	st.Epoch = pub
	if st.NextEpoch < pub {
		st.NextEpoch = pub
	}
	isClear := mode == models.CheckpointResetModeClear
	if all {
		st.AllEpoch = pub
		st.VBuckets = nil
		if isClear && reserved > st.ClearAllEpoch {
			st.ClearAllEpoch = reserved
		}
		st.ClearVBuckets = nil
		return pub, nil
	}
	if st.VBuckets == nil {
		st.VBuckets = make(map[uint16]uint64)
	}
	for _, vb := range vbIDs {
		st.VBuckets[vb] = pub
		if isClear {
			if st.ClearVBuckets == nil {
				st.ClearVBuckets = make(map[uint16]uint64)
			}
			if reserved > st.ClearVBuckets[vb] {
				st.ClearVBuckets[vb] = reserved
			}
		} else {
			delete(st.ClearVBuckets, vb)
		}
	}
	return pub, nil
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestClusterWideReset_MultiPodConvergenceFencingAndZombieClear(t *testing.T) {
	ctx := context.Background()
	shared := newSharedResetStore()
	for vb := range uint16(4) {
		shared.nextCas++
		shared.cas[vb] = shared.nextCas
		// Legacy pre-reset checkpoint docs with ResetEpoch == 0.
		shared.docs[vb] = &models.CheckpointDocument{
			Checkpoint: &models.CheckpointDocumentCheckpoint{
				VbUUID:   77,
				SeqNo:    40 + uint64(vb),
				Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 40 + uint64(vb), EndSeqNo: 40 + uint64(vb)},
			},
		}
	}

	// Verify ReadMetadata exposes ResetStateReader without exposing write ResetCoordinator.
	roMeta := metadata.NewReadMetadata(shared.newPodView(4))
	if _, ok := roMeta.(metadata.ResetStateReader); !ok {
		t.Fatal("expected readMetadata to implement ResetStateReader")
	}
	if _, ok := roMeta.(metadata.ResetCoordinator); ok {
		t.Fatal("readMetadata must not implement ResetCoordinator")
	}

	makePod := func(memberNum int) (*stream, chan struct{}, *podResetMetadata) {
		cfg := &config.Dcp{
			Checkpoint:         config.Checkpoint{Type: CheckpointTypeAuto, AutoReset: config.CheckpointAutoResetEarliest, Interval: time.Hour},
			RollbackMitigation: config.RollbackMitigation{Disabled: true},
			Dcp: config.ExternalDcp{
				Group: config.DCPGroup{
					Membership: config.DCPGroupMembership{
						Type:               membership.StaticMembershipType,
						AssignmentStrategy: "range",
						MemberNumber:       memberNum,
						TotalMembers:       2,
					},
				},
			},
		}
		seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](4)
		for vb := range uint16(4) {
			seqNos.Store(vb, 1000)
		}
		mc := &fullStreamMockClient{numVBuckets: 4, seqNos: seqNos}
		metaView := shared.newPodView(4)
		vbd := NewVBucketDiscovery(mc, cfg, 4, EventBus.New())
		t.Cleanup(vbd.Close)
		stopCh := make(chan struct{})
		st := NewStream(
			mc, metaView, cfg, couchbase.SrvVer720, &couchbase.BucketInfo{},
			vbd, &recordingConsumer{ack: true}, map[uint32]string{}, stopCh, &models.EmptyEventHandler{}, tracing.NewTracerComponent(),
		).(*stream)
		st.resetWatchInterval = 15 * time.Millisecond
		st.Open()
		t.Cleanup(func() { st.Close(true) })
		return st, stopCh, metaView
	}

	podA, stopA, _ := makePod(1) // owns [0, 1]
	podB, stopB, _ := makePod(2) // owns [2, 3]

	// Pod B holds dirty in-memory offset seqNo=99 that must be fenced and never overwrite the reset.
	podB.setOffset(2, &models.Offset{
		SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 1, EndSeqNo: 99},
		VbUUID:         77,
		SeqNo:          99,
	}, true)

	// 1. Cluster-wide allVBuckets reset sent only to Pod A converges both pods.
	res, err := podA.ResetCheckpoints(ctx, models.CheckpointResetRequest{
		Mode:        models.CheckpointResetModeEarliest,
		AllVBuckets: true,
	})
	if err != nil || res.ResetCount != 4 || res.ResetEpoch != 1 || !res.Reopened {
		t.Fatalf("unexpected allVBuckets reset result: res=%+v err=%v", res, err)
	}
	// Simulate an in-flight stale Save on Pod B immediately after reset: must be fenced, not overwrite 0.
	podB.Save()

	waitForCondition(t, 2*time.Second, "podB to converge to epoch 1 seqNo=0", func() bool {
		if podB.resetEpoch.Load() != 1 || !podB.IsOpen() {
			return false
		}
		offs, _, _ := podB.GetOffsets()
		if offs == nil {
			return false
		}
		off2, ok := offs.Load(2)
		return ok && off2 != nil && off2.SeqNo == 0
	})
	for _, ch := range []chan struct{}{stopA, stopB} {
		select {
		case <-ch:
			t.Fatal("cluster-wide reset closed stopCh on live pod")
		default:
		}
	}

	// 2. Partial reset for Pod B's vb 2 sent via Pod A does NOT bounce Pod A and updates only vb 2 on Pod B.
	podB.setOffset(3, &models.Offset{
		SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 33, EndSeqNo: 33},
		VbUUID:         77,
		SeqNo:          33,
	}, true)
	podB.Save()
	res, err = podA.ResetCheckpoints(ctx, models.CheckpointResetRequest{
		Mode: models.CheckpointResetModeOffsets,
		Offsets: map[uint16]models.CheckpointResetOffset{
			2: {SeqNo: 17, VbUUID: 77},
		},
	})
	if err != nil || res.Reopened || res.ResetEpoch != 2 {
		t.Fatalf("expected remote-only partial reset without local reopen, res=%+v err=%v", res, err)
	}
	waitForCondition(t, 2*time.Second, "podB to reload vb 2 at seqNo=17 and preserve vb 3", func() bool {
		if podB.resetEpoch.Load() != 2 || !podB.IsOpen() {
			return false
		}
		offs, _, _ := podB.GetOffsets()
		if offs == nil {
			return false
		}
		off2, _ := offs.Load(2)
		off3, _ := offs.Load(3)
		return off2 != nil && off2.SeqNo == 17 && off3 != nil && off3.SeqNo == 33
	})
	waitForCondition(t, 2*time.Second, "podA to advance resetEpoch to 2 without bouncing", func() bool {
		return podA.resetEpoch.Load() == 2 && podA.IsOpen()
	})

	// 3. Partial clear on vb 2 discards a stale pre-clear zombie doc (ResetEpoch=1 < ClearEpoch=3)
	// while keeping untouched legacy doc vb 3 (ResetEpoch=0) intact.
	shared.mu.Lock()
	shared.docs[3] = &models.CheckpointDocument{
		ResetEpoch: 0,
		Checkpoint: &models.CheckpointDocumentCheckpoint{
			VbUUID:   77,
			SeqNo:    33,
			Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 33, EndSeqNo: 33},
		},
	}
	shared.nextCas++
	shared.cas[3] = shared.nextCas
	shared.mu.Unlock()

	// Offline/API clear of vb 2 (epoch 3), then inject stale pre-clear zombie doc for vb 2 before reload.
	ep3, err := shared.newPodView(4).ReserveResetEpoch(ctx)
	if err != nil || ep3 != 3 {
		t.Fatalf("reserve ep3 = %d, %v", ep3, err)
	}
	if err := shared.newPodView(4).Clear([]uint16{2}); err != nil {
		t.Fatal(err)
	}
	shared.mu.Lock()
	shared.nextCas++
	shared.cas[2] = shared.nextCas
	shared.docs[2] = &models.CheckpointDocument{
		ResetEpoch: ep3 - 1,
		Checkpoint: &models.CheckpointDocumentCheckpoint{
			VbUUID:   77,
			SeqNo:    888,
			Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: 888, EndSeqNo: 888},
		},
	}
	shared.mu.Unlock()
	if _, err := shared.newPodView(4).PublishResetEpoch(ctx, ep3, models.CheckpointResetModeClear, []uint16{2}, false); err != nil {
		t.Fatal(err)
	}

	waitForCondition(t, 2*time.Second, "podB to discard zombie vb 2 and keep legacy vb 3", func() bool {
		if podB.resetEpoch.Load() != 3 || !podB.IsOpen() {
			return false
		}
		offs, _, _ := podB.GetOffsets()
		if offs == nil {
			return false
		}
		off2, _ := offs.Load(2)
		off3, _ := offs.Load(3)
		return off2 != nil && off2.SeqNo == 0 && off3 != nil && off3.SeqNo == 33
	})

	// Post-clear progress saved on vb 2 is stamped with ResetEpoch=3 so future loads keep it.
	podB.setOffset(2, &models.Offset{
		SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 5, EndSeqNo: 5},
		VbUUID:         77,
		SeqNo:          5,
	}, true)
	podB.Save()
	shared.mu.Lock()
	savedDoc2 := cloneCheckpointDoc(shared.docs[2])
	shared.mu.Unlock()
	if savedDoc2 == nil || savedDoc2.Checkpoint.SeqNo != 5 || savedDoc2.ResetEpoch != 3 {
		t.Fatalf("expected post-clear save stamped with resetEpoch=3, got %+v", savedDoc2)
	}
}

type errLoadAllMetadata struct {
	metadata.Metadata
	loadErr error
}

func (e *errLoadAllMetadata) LoadAll() (map[uint16]*models.CheckpointDocument, bool, error) {
	return nil, false, e.loadErr
}

func TestResetCheckpoints_ValidationCorruptionContextAndWatchGuards(t *testing.T) {
	// 1. Combining vBuckets and allVBuckets is rejected.
	err := ValidateCheckpointResetRequest(models.CheckpointResetRequest{
		Mode:        models.CheckpointResetModeClear,
		VBuckets:    []uint16{0},
		AllVBuckets: true,
	}, 4)
	if !errors.Is(err, ErrInvalidCheckpointReset) {
		t.Fatalf("expected ErrInvalidCheckpointReset for vBuckets+allVBuckets, got %v", err)
	}

	// 2. Canceled context aborts before touching metadata.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	cpFile := filepath.Join(t.TempDir(), "cp.json")
	cfg := &config.Dcp{
		Metadata: config.Metadata{
			Type:   config.MetadataTypeFile,
			Config: map[string]string{config.FileMetadataFileNameConfig: cpFile},
		},
		Checkpoint: config.Checkpoint{AutoReset: config.CheckpointAutoResetEarliest},
	}
	fsMeta := metadata.NewFSMetadata(cfg, 2)
	if _, err := ResetCheckpoints(canceledCtx, nil, fsMeta, cfg, models.CheckpointResetRequest{
		Mode:     models.CheckpointResetModeEarliest,
		VBuckets: []uint16{0},
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if _, statErr := os.Stat(cpFile); !os.IsNotExist(statErr) {
		t.Fatalf("expected checkpoint file untouched on canceled ctx, statErr=%v", statErr)
	}

	// 3. Partial fileMetadata reset returns LoadAll errors instead of wiping untouched vBuckets.
	wantErr := errors.New("disk read failed")
	wrappedMeta := &errLoadAllMetadata{Metadata: fsMeta, loadErr: wantErr}
	if _, err := clearResetDocs(context.Background(), wrappedMeta, []uint16{0}, true, "", 0); !errors.Is(err, wantErr) {
		t.Fatalf("clearResetDocs expected %v, got %v", wantErr, err)
	}
	docs := map[uint16]*models.CheckpointDocument{0: models.NewEmptyCheckpointDocument("")}
	if _, err := saveResetDocs(context.Background(), wrappedMeta, docs, []uint16{0}, 2, "", 0); !errors.Is(err, wantErr) {
		t.Fatalf("saveResetDocs expected %v, got %v", wantErr, err)
	}

	// 4. buildResetDocsEarliest requires client & active vbUUID when autoReset=latest.
	latestCfg := &config.Dcp{Checkpoint: config.Checkpoint{AutoReset: config.CheckpointAutoResetLatest}}
	if _, err := buildResetDocsEarliest(context.Background(), &checkpoint{config: latestCfg}, []uint16{0}, ""); !errors.Is(err, ErrInvalidCheckpointReset) {
		t.Fatalf("expected ErrInvalidCheckpointReset without client for autoReset=latest, got %v", err)
	}
	failClient := &fakeCheckpointClient{numVBuckets: 2, failoverErr: errors.New("kv down")}
	if _, err := buildResetDocsEarliest(context.Background(), &checkpoint{client: failClient, config: latestCfg}, []uint16{0}, ""); err == nil {
		t.Fatal("expected failover log error when autoReset=latest")
	}

	// 5. applyResetStateOnLoad preserves doc.Corrupted even after ClearAllEpoch > 0.
	cp := &checkpoint{}
	dump := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](2)
	corruptDoc := models.NewEmptyCheckpointDocument("")
	corruptDoc.Corrupted = true
	dump.Store(0, corruptDoc)
	cp.applyResetStateOnLoad(dump, []uint16{0}, "", &models.CheckpointResetState{Epoch: 2, AllEpoch: 2, ClearAllEpoch: 2}, true)
	gotDoc, _ := dump.Load(0)
	if !gotDoc.Corrupted {
		t.Fatal("applyResetStateOnLoad cleared Corrupted flag after clear reset")
	}

	// 6. Empty assigned vBuckets on live stream does NOT escalate to full cluster reset.
	st := &stream{
		config:   cfg,
		metadata: fsMeta,
	}
	st.numVBuckets.Store(4)
	if _, err := st.ResetCheckpoints(context.Background(), models.CheckpointResetRequest{
		Mode: models.CheckpointResetModeClear,
	}); !errors.Is(err, ErrInvalidCheckpointReset) {
		t.Fatalf("expected ErrInvalidCheckpointReset for empty assigned vBuckets, got %v", err)
	}

	// 7. reopenAfterResetLocked defers while balancing is active.
	st.balancing = true
	if reopened := st.reopenAfterResetLocked(); reopened {
		t.Fatal("expected reopenAfterResetLocked to defer while balancing")
	}
	if !st.rebalancePending {
		t.Fatal("expected rebalancePending=true when no timer/barrier cancel is active")
	}
}

type failingOutcomeCoordinator struct {
	metadata.Metadata
	reserveEpoch uint64
	clearErr     error
	saveErr      error
	publishCalls atomic.Int32
	loadStateErr error
	state        *models.CheckpointResetState
}

func (f *failingOutcomeCoordinator) SupportsDirtyOnlySave() bool { return true }
func (f *failingOutcomeCoordinator) LoadResetState(_ context.Context) (*models.CheckpointResetState, error) {
	return f.state, f.loadStateErr
}

func (f *failingOutcomeCoordinator) ReserveResetEpoch(_ context.Context) (uint64, error) {
	f.reserveEpoch++
	return f.reserveEpoch, nil
}

func (f *failingOutcomeCoordinator) PublishResetEpoch(_ context.Context, reserved uint64, _ string, _ []uint16, _ bool) (uint64, error) {
	f.publishCalls.Add(1)
	return reserved, nil
}

func (f *failingOutcomeCoordinator) PublishResetOutcome(_ context.Context, reserved uint64, _ string, _, _ []uint16, _ bool) (uint64, error) {
	f.publishCalls.Add(1)
	return reserved, nil
}

func (f *failingOutcomeCoordinator) SaveReset(_ map[uint16]*models.CheckpointDocument, _ map[uint16]bool, _ string) error {
	return f.saveErr
}

func (f *failingOutcomeCoordinator) SaveResetWithOutcome(
	_ context.Context,
	_ map[uint16]*models.CheckpointDocument,
	_ map[uint16]bool,
	_ string,
	_ uint64,
) (metadata.ResetMutationResult, error) {
	return metadata.ResetMutationResult{}, f.saveErr
}

func (f *failingOutcomeCoordinator) ClearWithOutcome(_ context.Context, _ []uint16, _ uint64) (metadata.ResetMutationResult, error) {
	return metadata.ResetMutationResult{}, f.clearErr
}

func TestResetCheckpoints_NoPublishOnZeroAttemptValidationGenerationAndSafeReopen(t *testing.T) {
	// 1. Failed clear / non-clear with zero attempted vBuckets must NOT publish reset epoch.
	fc := &failingOutcomeCoordinator{clearErr: errors.New("kv down"), saveErr: errors.New("kv down")}
	if _, err := ResetCheckpoints(context.Background(), &fakeCheckpointClient{numVBuckets: 2}, fc, &config.Dcp{}, models.CheckpointResetRequest{
		Mode:        models.CheckpointResetModeClear,
		AllVBuckets: true,
	}); err == nil {
		t.Fatal("expected clear error")
	}
	if fc.publishCalls.Load() != 0 {
		t.Fatalf("expected 0 PublishReset calls on zero-attempt failed clear, got %d", fc.publishCalls.Load())
	}

	// 2. Read-only wrapper is rejected even if cfg.Metadata.ReadOnly is false.
	ro := metadata.NewReadMetadata(metadata.NewNoopMetadata(&config.Dcp{Metadata: config.Metadata{Type: config.MetadataTypeNoop}}, 2))
	if _, err := ResetCheckpoints(context.Background(), nil, ro, &config.Dcp{}, models.CheckpointResetRequest{
		Mode:     models.CheckpointResetModeClear,
		VBuckets: []uint16{0},
	}); !errors.Is(err, ErrReadOnlyMetadata) {
		t.Fatalf("expected ErrReadOnlyMetadata for NewReadMetadata wrapper, got %v", err)
	}

	// 3. resetPublishContext caps deadline to 5s when parent is already canceled.
	cxlCtx, cxl := context.WithCancel(context.Background())
	cxl()
	pubCtx, pubCancel := resetPublishContext(cxlCtx, &config.Dcp{Checkpoint: config.Checkpoint{Timeout: time.Minute}})
	defer pubCancel()
	if dl, ok := pubCtx.Deadline(); !ok || time.Until(dl) > 6*time.Second {
		t.Fatalf("expected canceled resetPublishContext capped to ~5s, got ok=%v remaining=%v", ok, time.Until(dl))
	}

	// 4. validateResetOffset rejects SeqNo > EndSeqNo and StartSeqNo > 0 with EndSeqNo == 0.
	if err := validateResetOffset(0, models.CheckpointResetOffset{SeqNo: 50, StartSeqNo: 10, EndSeqNo: 20}); !errors.Is(err, ErrInvalidCheckpointReset) {
		t.Fatalf("expected ErrInvalidCheckpointReset for SeqNo > EndSeqNo, got %v", err)
	}
	if err := validateResetOffset(0, models.CheckpointResetOffset{SeqNo: 15, StartSeqNo: 10, EndSeqNo: 0}); !errors.Is(err, ErrInvalidCheckpointReset) {
		t.Fatalf("expected ErrInvalidCheckpointReset for StartSeqNo > 0 && EndSeqNo == 0, got %v", err)
	}

	// 5. buildResetDocsLatest / buildResetDocsOffsets reject zero vbUUID from failover logs.
	seqMap := wrapper.CreateConcurrentSwissMap[uint16, uint64](2)
	seqMap.Store(0, 10)
	zeroUUIDClient := &fakeCheckpointClient{
		numVBuckets:  2,
		seqNos:       seqMap,
		failoverLogs: map[uint16][]gocbcore.FailoverEntry{0: {{VbUUID: 0}}},
	}
	if _, err := buildResetDocsLatest(context.Background(), &checkpoint{client: zeroUUIDClient, config: &config.Dcp{}}, []uint16{0}, ""); err == nil {
		t.Fatal("expected buildResetDocsLatest to reject zero vbUUID when seqNo > 0")
	}
	if _, err := buildResetDocsOffsets(context.Background(), &checkpoint{client: zeroUUIDClient, config: &config.Dcp{}}, []uint16{0}, map[uint16]models.CheckpointResetOffset{
		0: {SeqNo: 10},
	}, ""); err == nil {
		t.Fatal("expected buildResetDocsOffsets to reject zero vbUUID when seqNo > 0")
	}

	// 6. Corrupted reset control doc honors RollbackToZeroWhenCorrupted instead of panicking.
	corruptReader := &failingOutcomeCoordinator{loadStateErr: fmt.Errorf("%w: bad json", metadata.ErrCorruptedCheckpoint)}
	cpCorrupt := &checkpoint{
		metadata: corruptReader,
		config:   &config.Dcp{Checkpoint: config.Checkpoint{RollbackToZeroWhenCorrupted: true}},
	}
	if rs, canceled := cpCorrupt.loadResetStateBeforeLoad(context.Background()); rs != nil || canceled {
		t.Fatalf("expected nil reset state under RollbackToZeroWhenCorrupted, got rs=%+v canceled=%v", rs, canceled)
	}

	// 7. isResetGenerationChanged detects recreated control doc even when Epoch regresses.
	if !isResetGenerationChanged(&models.CheckpointResetState{Generation: "gen-2", Epoch: 1}, "gen-1", 10) {
		t.Fatal("expected generation change detected on regressed epoch")
	}
	if isResetGenerationChanged(&models.CheckpointResetState{Generation: "gen-1", Epoch: 1}, "", 0) {
		t.Fatal("initial generation adoption at epoch 0 should not be treated as recreation")
	}

	// 8. finishLiveResetLocked recovers reopen panic and sets resetReopenPending without crashing.
	st := &stream{
		config:       &config.Dcp{Metadata: config.Metadata{Type: config.MetadataTypeNoop}},
		metadata:     metadata.NewNoopMetadata(&config.Dcp{Metadata: config.Metadata{Type: config.MetadataTypeNoop}}, 2),
		closedCh:     make(chan struct{}),
		eventHandler: models.DefaultEventHandler,
	}
	st.resetWatchInterval = time.Hour
	res := &models.CheckpointResetResult{Mode: models.CheckpointResetModeClear}
	// vBucketDiscovery is nil so openLockedForEpoch panics; finishLiveResetLocked must recover it cleanly.
	rErr := st.finishLiveResetLocked(true, res, nil)
	if rErr == nil {
		t.Fatal("expected reopen error when openLockedForEpoch panicked")
	}
	if !st.resetReopenPending.Load() || res.Reopened {
		t.Fatalf("expected resetReopenPending=true and Reopened=false, got pending=%v reopened=%v", st.resetReopenPending.Load(), res.Reopened)
	}
	st.closed.Store(true)
	close(st.closedCh)
	st.stopResetWatcher()
}
