package stream

import (
	"context"
	"errors"
	"path/filepath"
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

		st := NewStream(
			mc, fsMeta, cfg, couchbase.SrvVer720, &couchbase.BucketInfo{},
			vbd, &recordingConsumer{ack: true}, map[uint32]string{}, make(chan struct{}), &models.EmptyEventHandler{}, tracing.NewTracerComponent(),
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
		off, _ := st.offsets.Load(0)
		if off == nil || off.SeqNo != 12 {
			t.Fatalf("expected reopened stream to load reset seqNo=12, got %+v", off)
		}
	})
}
