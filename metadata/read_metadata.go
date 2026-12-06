package metadata

import (
	"context"

	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/wrapper"
)

type readMetadata struct {
	metadata Metadata
}

type readMetadataWithResetReader struct {
	readMetadata
	reader ResetStateReader
}

func (s *readMetadata) IsReadOnly() bool {
	return true
}

func (s *readMetadata) SupportsDirtyOnlySave() bool {
	return true
}

func (s *readMetadata) Save(_ map[uint16]*models.CheckpointDocument, _ map[uint16]bool, _ string) error {
	return nil
}

func (s *readMetadata) SaveContext(
	_ context.Context,
	_ map[uint16]*models.CheckpointDocument,
	_ map[uint16]bool,
	_ string,
) error {
	return nil
}

func (s *readMetadata) Load(
	vbIds []uint16,
	bucketUUID string,
) (*wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument], bool, error) {
	return s.metadata.Load(vbIds, bucketUUID)
}

func (s *readMetadata) LoadContext(
	ctx context.Context,
	vbIds []uint16,
	bucketUUID string,
) (*wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument], bool, error) {
	if cm, ok := s.metadata.(ContextMetadata); ok {
		return cm.LoadContext(ctx, vbIds, bucketUUID)
	}
	return s.metadata.Load(vbIds, bucketUUID)
}

func (s *readMetadata) Clear(_ []uint16) error {
	return nil
}

func (s *readMetadataWithResetReader) LoadResetState(ctx context.Context) (*models.CheckpointResetState, error) {
	return s.reader.LoadResetState(ctx)
}

func NewReadMetadata(metadata Metadata) Metadata {
	base := readMetadata{metadata: metadata}
	if reader, ok := metadata.(ResetStateReader); ok && reader != nil {
		return &readMetadataWithResetReader{
			readMetadata: base,
			reader:       reader,
		}
	}
	return &base
}
