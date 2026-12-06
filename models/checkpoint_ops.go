package models

// Supported modes for CheckpointResetRequest.
const (
	CheckpointResetModeClear    = "clear"
	CheckpointResetModeEarliest = "earliest"
	CheckpointResetModeLatest   = "latest"
	CheckpointResetModeOffsets  = "offsets"
)

// CheckpointResetOffset specifies target coordinates for a single vBucket when
// resetting checkpoints with mode "offsets".
type CheckpointResetOffset struct {
	SeqNo      uint64 `json:"seqNo"`
	VbUUID     uint64 `json:"vbUUID,omitempty"`
	StartSeqNo uint64 `json:"startSeqNo,omitempty"`
	EndSeqNo   uint64 `json:"endSeqNo,omitempty"`
}

// CheckpointResetRequest describes a checkpoint reset operation invoked via
// dcp.ResetCheckpoints, stream.ResetCheckpoints, or POST /checkpoints/reset.
type CheckpointResetRequest struct {
	Offsets     map[uint16]CheckpointResetOffset `json:"offsets,omitempty"`
	Mode        string                           `json:"mode"`
	VBuckets    []uint16                         `json:"vBuckets,omitempty"`
	AllVBuckets bool                             `json:"allVBuckets,omitempty"`
}

// CheckpointResetResult summarizes the outcome of a checkpoint reset operation.
type CheckpointResetResult struct {
	Mode       string   `json:"mode"`
	BucketUUID string   `json:"bucketUUID,omitempty"`
	VBuckets   []uint16 `json:"vBuckets"`
	ResetEpoch uint64   `json:"resetEpoch,omitempty"`
	ResetCount int      `json:"resetCount"`
	Reopened   bool     `json:"reopened,omitempty"`
}

// CheckpointResetState stores the per-group cluster-wide checkpoint reset epoch
// in shared metadata so peer pods converge without pod-to-pod RPC.
//
// Epoch / AllEpoch / VBuckets track monotonic notification epochs (used to detect
// peer reload triggers even when concurrent resets publish out of order).
// ReservedAllEpoch / ReservedVBuckets / ClearAllEpoch / ClearVBuckets track the
// winning reservedEpoch namespace matching CheckpointDocument.ResetEpoch in KV.
type CheckpointResetState struct {
	VBuckets         map[uint16]uint64 `json:"vBuckets,omitempty"`
	ReservedVBuckets map[uint16]uint64 `json:"reservedVBuckets,omitempty"`
	ClearVBuckets    map[uint16]uint64 `json:"clearVBuckets,omitempty"`
	Generation       string            `json:"generation,omitempty"`
	Epoch            uint64            `json:"epoch"`
	NextEpoch        uint64            `json:"nextEpoch,omitempty"`
	AllEpoch         uint64            `json:"allEpoch,omitempty"`
	ReservedAllEpoch uint64            `json:"reservedAllEpoch,omitempty"`
	ClearAllEpoch    uint64            `json:"clearAllEpoch,omitempty"`
}

// TargetEpochForVB returns the highest published notification epoch covering vbID.
func (s *CheckpointResetState) TargetEpochForVB(vbID uint16) uint64 {
	if s == nil {
		return 0
	}
	return max(s.AllEpoch, s.VBuckets[vbID])
}

// ReservedEpochForVB returns the highest winning reserved reset epoch covering vbID
// (matching CheckpointDocument.ResetEpoch). Falls back to TargetEpochForVB for
// legacy control documents written before ReservedAllEpoch/ReservedVBuckets existed.
func (s *CheckpointResetState) ReservedEpochForVB(vbID uint16) uint64 {
	if s == nil {
		return 0
	}
	if s.ReservedAllEpoch == 0 && len(s.ReservedVBuckets) == 0 {
		return max(s.TargetEpochForVB(vbID), s.ClearEpochForVB(vbID))
	}
	return max(s.ReservedAllEpoch, s.ReservedVBuckets[vbID], s.ClearEpochForVB(vbID))
}

// ClearEpochForVB returns the highest published clear reset epoch covering vbID.
func (s *CheckpointResetState) ClearEpochForVB(vbID uint16) uint64 {
	if s == nil {
		return 0
	}
	return max(s.ClearAllEpoch, s.ClearVBuckets[vbID])
}

// AffectsAny reports whether any published reset strictly newer than sinceEpoch
// targeted at least one vBucket in vbIDs.
func (s *CheckpointResetState) AffectsAny(vbIDs []uint16, sinceEpoch uint64) bool {
	if s == nil || s.Epoch <= sinceEpoch || len(vbIDs) == 0 {
		return false
	}
	if s.AllEpoch > sinceEpoch {
		return true
	}
	for _, vbID := range vbIDs {
		if s.VBuckets[vbID] > sinceEpoch {
			return true
		}
	}
	return false
}

// VBucketLagInfo captures current offset and lag state for a single assigned vBucket.
type VBucketLagInfo struct {
	VbUUID    uint64 `json:"vbUUID"`
	SeqNo     uint64 `json:"seqNo"`
	HighSeqNo uint64 `json:"highSeqNo"`
	Lag       uint64 `json:"lag"`
	VbID      uint16 `json:"vbID"`
}

// LagSnapshot is the JSON response returned by GET /states/lag.
type LagSnapshot struct {
	VBuckets                []VBucketLagInfo `json:"vBuckets"`
	TotalLag                uint64           `json:"totalLag"`
	UnackedEvents           int64            `json:"unackedEvents"`
	OldestUnackedAgeSeconds float64          `json:"oldestUnackedAgeSeconds"`
	ActiveStreams           int32            `json:"activeStreams"`
	ExpectedStreams         int32            `json:"expectedStreams"`
	Open                    bool             `json:"open"`
}
