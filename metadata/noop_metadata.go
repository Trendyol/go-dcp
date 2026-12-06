package metadata

import (
	"errors"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/wrapper"

	"github.com/Trendyol/go-dcp/models"

	"github.com/Trendyol/go-dcp/logger"
)

type noopMetadata struct {
	vBuckets int
}

func (s *noopMetadata) SupportsDirtyOnlySave() bool {
	return true
}

func (s *noopMetadata) Save(state map[uint16]*models.CheckpointDocument, _ map[uint16]bool, _ string) error {
	return nil
}

func (s *noopMetadata) Load(
	vbIds []uint16,
	bucketUUID string,
) (*wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument], bool, error) {
	state := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](uint64(max(s.vBuckets, 0)))

	for _, vbID := range vbIds {
		state.Store(vbID, models.NewEmptyCheckpointDocument(bucketUUID))
	}

	return state, false, nil
}

func (s *noopMetadata) Clear(_ []uint16) error {
	return nil
}

func NewNoopMetadata(config *config.Dcp, vBuckets int) Metadata {
	if !config.IsNoopMetadata() {
		err := errors.New("unsupported metadata type")
		logger.Log.Error("error while initialize noop metadata", "error", err)
		panic(err)
	}

	return &noopMetadata{
		vBuckets: vBuckets,
	}
}
