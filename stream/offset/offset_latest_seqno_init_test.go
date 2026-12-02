package offset

import (
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/helpers"
)

func TestOffsetLatestSeqNoInit_InitializeLatestSeqNo(t *testing.T) {
	t.Run("it should return max integer value when dcp mode infinite", func(t *testing.T) {
		// Arrange
		c := &config.Dcp{
			Dcp: config.ExternalDcp{
				Mode: config.DcpModeInfinite,
			},
		}
		initializer := NewOffsetLatestSeqNoInit(c)
		var vBucketLatestSeqNo uint64 = 14
		expectedOffsetLatestSeqNo := helpers.MaxIntValue

		// Act
		actualOffsetLatestSeqNo := initializer.InitializeLatestSeqNo(vBucketLatestSeqNo)

		// Assert
		if expectedOffsetLatestSeqNo != actualOffsetLatestSeqNo {
			t.Errorf("offsetLatestSeqNo is not set to expected value. got %v want %v", actualOffsetLatestSeqNo, expectedOffsetLatestSeqNo)
		}
	})

	t.Run("it should return max integer when dcp mode empty", func(t *testing.T) {
		// Arrange
		c := &config.Dcp{
			Dcp: config.ExternalDcp{
				Mode: "",
			},
		}
		initializer := NewOffsetLatestSeqNoInit(c)
		var vBucketLatestSeqNo uint64 = 14
		expectedOffsetLatestSeqNo := helpers.MaxIntValue

		// Act
		actualOffsetLatestSeqNo := initializer.InitializeLatestSeqNo(vBucketLatestSeqNo)

		// Assert
		if expectedOffsetLatestSeqNo != actualOffsetLatestSeqNo {
			t.Errorf("offsetLatestSeqNo is not set to expected value. got %v want %v", actualOffsetLatestSeqNo, expectedOffsetLatestSeqNo)
		}
	})

	t.Run("it should return vBucket latestSeqNo when dcp mode finite", func(t *testing.T) {
		// Arrange
		c := &config.Dcp{
			Dcp: config.ExternalDcp{
				Mode: config.DcpModeFinite,
			},
		}
		initializer := NewOffsetLatestSeqNoInit(c)
		var vBucketLatestSeqNo uint64 = 14

		// Act
		actualOffsetLatestSeqNo := initializer.InitializeLatestSeqNo(vBucketLatestSeqNo)

		// Assert
		if vBucketLatestSeqNo != actualOffsetLatestSeqNo {
			t.Errorf("offsetLatestSeqNo is not set to expected value. got %v want %v", actualOffsetLatestSeqNo, vBucketLatestSeqNo)
		}
	})

	t.Run("it should return vBucket latestSeqNo when finite endTime is in the past", func(t *testing.T) {
		now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
		past := now.Add(-time.Hour)
		c := &config.Dcp{
			Dcp: config.ExternalDcp{Mode: config.DcpModeFinite, EndTime: &past},
		}
		init := NewOffsetLatestSeqNoInit(c)
		init.nowFn = func() time.Time { return now }
		if got := init.InitializeLatestSeqNo(42); got != 42 {
			t.Fatalf("got %d, want 42", got)
		}
	})

	t.Run("it should return max int when finite endTime is in the future", func(t *testing.T) {
		now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
		future := now.Add(time.Hour)
		c := &config.Dcp{
			Dcp: config.ExternalDcp{Mode: config.DcpModeFinite, EndTime: &future},
		}
		init := NewOffsetLatestSeqNoInit(c)
		init.nowFn = func() time.Time { return now }
		if got := init.InitializeLatestSeqNo(42); got != helpers.MaxIntValue {
			t.Fatalf("got %d, want %d", got, helpers.MaxIntValue)
		}
	})

	t.Run("NewOffsetLatestSeqNoInitAt pins reference time for past and future endTime", func(t *testing.T) {
		fixedNow := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
		future := fixedNow.Add(time.Minute)
		past := fixedNow.Add(-time.Minute)

		futureInit := NewOffsetLatestSeqNoInitAt(&config.Dcp{
			Dcp: config.ExternalDcp{Mode: config.DcpModeFinite, EndTime: &future},
		}, fixedNow)
		if got := futureInit.InitializeLatestSeqNo(77); got != helpers.MaxIntValue {
			t.Fatalf("future pinned init = %d, want %d", got, helpers.MaxIntValue)
		}

		pastInit := NewOffsetLatestSeqNoInitAt(&config.Dcp{
			Dcp: config.ExternalDcp{Mode: config.DcpModeFinite, EndTime: &past},
		}, fixedNow)
		if got := pastInit.InitializeLatestSeqNo(77); got != 77 {
			t.Fatalf("past pinned init = %d, want 77", got)
		}
	})
}
