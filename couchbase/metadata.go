package couchbase

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/metadata"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/wrapper"
	"github.com/bytedance/sonic"
	"github.com/couchbase/gocbcore/v10"
	"github.com/couchbase/gocbcore/v10/memd"
	"golang.org/x/sync/errgroup"
)

type cbMetadata struct {
	client         Client
	config         *config.Dcp
	scopeName      string
	collectionName string
}

func (s *cbMetadata) checkpointTimeout() time.Duration {
	if s.config.Checkpoint.Timeout > 0 {
		return s.config.Checkpoint.Timeout
	}
	return time.Minute
}

func (s *cbMetadata) Save(state map[uint16]*models.CheckpointDocument, dirtyOffsets map[uint16]bool, _ string) error {
	ctx, cancel := context.WithTimeout(context.Background(), s.checkpointTimeout())
	defer cancel()

	eg, ctx := errgroup.WithContext(ctx)

	for vbID := range state {
		if dirtyOffsets[vbID] {
			eg.Go(s.saveVBucketCheckpoint(ctx, vbID, state[vbID]))
		}
	}
	return eg.Wait()
}

func (s *cbMetadata) saveVBucketCheckpoint(ctx context.Context, vbID uint16, checkpointDocument *models.CheckpointDocument) func() error {
	return func() error {
		id := getCheckpointID(vbID, s.config.Dcp.Group.Name)
		payload, err := sonic.Marshal(checkpointDocument)
		if err != nil {
			return err
		}

		err = upsertXattrsFn(ctx, s.client.GetMetaAgent(), s.scopeName, s.collectionName, id, helpers.Name, payload, 0)

		var kvErr *gocbcore.KeyValueError
		if err != nil && errors.As(err, &kvErr) && kvErr.StatusCode == memd.StatusKeyNotFound {
			err = createDocumentFn(ctx, s.client.GetMetaAgent(), s.scopeName, s.collectionName, id, []byte{}, helpers.JSONFlags, 0)

			if err == nil {
				err = upsertXattrsFn(ctx, s.client.GetMetaAgent(), s.scopeName, s.collectionName, id, helpers.Name, payload, 0)
			}
		}
		return err
	}
}

func isCheckpointNotFoundErr(err error) bool {
	if errors.Is(err, gocbcore.ErrPathNotFound) {
		return true
	}
	var kvErr *gocbcore.KeyValueError
	return errors.As(err, &kvErr) &&
		(kvErr.StatusCode == memd.StatusKeyNotFound || kvErr.StatusCode == memd.StatusSubDocPathNotFound)
}

func (s *cbMetadata) Load(
	vbIds []uint16,
	bucketUUID string,
) (*wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument], bool, error) {
	vBuckets := s.client.GetNumVBuckets()

	state := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](uint64(vBuckets))

	ctx, cancel := context.WithTimeout(context.Background(), s.checkpointTimeout())
	defer cancel()

	wg := &sync.WaitGroup{}
	wg.Add(len(vbIds))

	var exist atomic.Bool
	var loadErrMu sync.Mutex
	var loadErr error

	for _, vbID := range vbIds {
		go func(vbID uint16) {
			defer wg.Done()

			id := getCheckpointID(vbID, s.config.Dcp.Group.Name)

			data, err := getXattrsFn(ctx, s.client.GetMetaAgent(), s.scopeName, s.collectionName, id, helpers.Name)

			var doc *models.CheckpointDocument

			if err == nil {
				err = sonic.Unmarshal(data, &doc)

				if err != nil || doc == nil || doc.Checkpoint == nil || doc.Checkpoint.Snapshot == nil {
					doc = models.NewEmptyCheckpointDocument(bucketUUID)
					doc.Corrupted = true
					logger.Log.Warn("corrupted checkpoint", "vbID", vbID, "key", string(id), "error", err)
					err = nil
				} else {
					exist.Store(true)
				}
			} else {
				doc = models.NewEmptyCheckpointDocument(bucketUUID)
			}

			if err == nil || isCheckpointNotFoundErr(err) {
				state.Store(vbID, doc)
			} else {
				logger.Log.Error("error while load checkpoint", "vbID", vbID, "error", err)
				loadErrMu.Lock()
				if loadErr == nil {
					loadErr = err
				}
				loadErrMu.Unlock()
			}
		}(vbID)
	}

	wg.Wait()

	if loadErr != nil {
		return nil, false, loadErr
	}

	return state, exist.Load(), nil
}

func (s *cbMetadata) Clear(vbIds []uint16) error {
	ctx, cancel := context.WithTimeout(context.Background(), s.checkpointTimeout())
	defer cancel()

	var errs []error
	for _, vbID := range vbIds {
		id := getCheckpointID(vbID, s.config.Dcp.Group.Name)

		err := deleteDocumentFn(ctx, s.client.GetMetaAgent(), s.scopeName, s.collectionName, id)
		if err != nil && !isCheckpointNotFoundErr(err) {
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}

func NewCBMetadata(client Client, config *config.Dcp) metadata.Metadata {
	if !config.IsCouchbaseMetadata() {
		err := errors.New("unsupported metadata type")
		logger.Log.Error("error while initialize couchbase metadata", "error", err)
		panic(err)
	}

	couchbaseMetadataConfig := config.GetCouchbaseMetadata()

	return &cbMetadata{
		client:         client,
		config:         config,
		scopeName:      couchbaseMetadataConfig.Scope,
		collectionName: couchbaseMetadataConfig.Collection,
	}
}

func getCheckpointID(vbID uint16, groupName string) []byte {
	// _connector:cbgo:groupName:stdout-listener:checkpoint:vbId
	return []byte(helpers.Prefix + groupName + ":checkpoint:" + strconv.Itoa(int(vbID)))
}
