package metadata

import (
	"context"

	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/wrapper"
)

type readMetadata struct {
	metadata Metadata
}

func (s *readMetadata) Save(_ map[uint16]*models.CheckpointDocument, _ map[uint16]bool, _ string) error {
	return nil
}

func (s *readMetadata) Load(
	vbIds []uint16,
	bucketUUID string,
) (*wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument], bool, error) {
	return s.metadata.Load(vbIds, bucketUUID)
}

func (s *readMetadata) Clear(_ []uint16) error {
	return nil
}

func (s *readMetadata) LoadResetState(ctx context.Context) (*models.CheckpointResetState, error) {
	if reader, ok := s.metadata.(ResetStateReader); ok {
		return reader.LoadResetState(ctx)
	}
	return nil, nil
}

func NewReadMetadata(metadata Metadata) Metadata {
	return &readMetadata{
		metadata: metadata,
	}
}
