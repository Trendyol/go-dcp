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
	ResetCount int      `json:"resetCount"`
	Reopened   bool     `json:"reopened,omitempty"`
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
