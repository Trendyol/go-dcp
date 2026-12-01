package offset

import (
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/helpers"
)

type OffsetLatestSeqNoInit struct {
	config *config.Dcp
	nowFn  func() time.Time
}

func NewOffsetLatestSeqNoInit(
	config *config.Dcp,
) *OffsetLatestSeqNoInit {
	return &OffsetLatestSeqNoInit{
		config: config,
		nowFn:  time.Now,
	}
}

// NewOffsetLatestSeqNoInitAt pins the reference clock for an entire checkpoint
// Load pass so all vBuckets agree on whether Dcp.EndTime is in the future.
func NewOffsetLatestSeqNoInitAt(
	config *config.Dcp,
	fixedNow time.Time,
) *OffsetLatestSeqNoInit {
	return &OffsetLatestSeqNoInit{
		config: config,
		nowFn:  func() time.Time { return fixedNow },
	}
}

func (l *OffsetLatestSeqNoInit) InitializeLatestSeqNo(vBucketSeqNo uint64) uint64 {
	if !l.config.IsDcpModeFinite() {
		return helpers.MaxIntValue
	}
	if l.config.Dcp.EndTime != nil {
		now := time.Now()
		if l.nowFn != nil {
			now = l.nowFn()
		}
		// Future endTime must stream live until the deadline rather than stopping at startup seqNo.
		if l.config.Dcp.EndTime.After(now) {
			return helpers.MaxIntValue
		}
	}
	return vBucketSeqNo
}
