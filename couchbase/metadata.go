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

const defaultMetadataMaxConcurrency = 64

type cbMetadata struct {
	client         Client
	config         *config.Dcp
	scopeName      string
	collectionName string
	maxConc        int
}

func (s *cbMetadata) SupportsDirtyOnlySave() bool {
	return true
}

func (s *cbMetadata) maxConcurrency() int {
	if s.maxConc > 0 {
		return s.maxConc
	}
	return defaultMetadataMaxConcurrency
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

	var (
		mu   sync.Mutex
		errs []error
	)
	eg := &errgroup.Group{}
	eg.SetLimit(s.maxConcurrency())

	for vbID, doc := range state {
		if dirtyOffsets[vbID] {
			if err := ctx.Err(); err != nil {
				mu.Lock()
				errs = append(errs, err)
				mu.Unlock()
				break
			}
			vb := vbID
			d := doc
			eg.Go(func() error {
				if err := ctx.Err(); err != nil {
					mu.Lock()
					errs = append(errs, err)
					mu.Unlock()
					return nil
				}
				if err := s.saveVBucketCheckpoint(ctx, vb, d)(); err != nil {
					mu.Lock()
					errs = append(errs, err)
					mu.Unlock()
				}
				return nil
			})
		}
	}
	_ = eg.Wait()
	return errors.Join(errs...)
}

func isDocumentNotFoundErr(err error) bool {
	if errors.Is(err, gocbcore.ErrDocumentNotFound) {
		return true
	}
	var kvErr *gocbcore.KeyValueError
	return errors.As(err, &kvErr) && kvErr.StatusCode == memd.StatusKeyNotFound
}

func isDocumentExistsErr(err error) bool {
	if errors.Is(err, gocbcore.ErrDocumentExists) {
		return true
	}
	var kvErr *gocbcore.KeyValueError
	return errors.As(err, &kvErr) && kvErr.StatusCode == memd.StatusKeyExists
}

func (s *cbMetadata) saveVBucketCheckpoint(ctx context.Context, vbID uint16, checkpointDocument *models.CheckpointDocument) func() error {
	return func() error {
		id := getCheckpointID(vbID, s.config.Dcp.Group.Name)
		payload, err := sonic.Marshal(checkpointDocument)
		if err != nil {
			return err
		}

		agent := s.client.GetMetaAgent()
		if err := ctx.Err(); err != nil {
			return err
		}
		err = upsertXattrsFn(ctx, agent, s.scopeName, s.collectionName, id, helpers.Name, payload, 0)
		if err != nil && isDocumentNotFoundErr(err) {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			err = addDocumentFn(ctx, agent, s.scopeName, s.collectionName, id, []byte{}, helpers.JSONFlags, 0)
			if err == nil || isDocumentExistsErr(err) {
				if ctxErr := ctx.Err(); ctxErr != nil {
					return ctxErr
				}
				err = upsertXattrsFn(ctx, agent, s.scopeName, s.collectionName, id, helpers.Name, payload, 0)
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

	var exist atomic.Bool
	eg, loadCtx := errgroup.WithContext(ctx)
	eg.SetLimit(s.maxConcurrency())

	var loopErr error
	for _, vbID := range vbIds {
		if err := loadCtx.Err(); err != nil {
			loopErr = err
			break
		}
		vb := vbID
		eg.Go(func() error {
			if err := loadCtx.Err(); err != nil {
				return err
			}
			id := getCheckpointID(vb, s.config.Dcp.Group.Name)

			data, err := getXattrsFn(loadCtx, s.client.GetMetaAgent(), s.scopeName, s.collectionName, id, helpers.Name)

			var doc *models.CheckpointDocument

			if err == nil {
				err = sonic.Unmarshal(data, &doc)

				if err != nil || doc == nil || doc.Checkpoint == nil || doc.Checkpoint.Snapshot == nil {
					doc = models.NewEmptyCheckpointDocument(bucketUUID)
					doc.Corrupted = true
					logger.Log.Warn("corrupted checkpoint", "vbID", vb, "key", string(id), "error", err)
					err = nil
				} else {
					exist.Store(true)
				}
			} else {
				doc = models.NewEmptyCheckpointDocument(bucketUUID)
			}

			if err == nil || isCheckpointNotFoundErr(err) {
				state.Store(vb, doc)
				return nil
			}

			logger.Log.Error("error while load checkpoint", "vbID", vb, "error", err)
			return err
		})
	}

	if err := eg.Wait(); err != nil {
		return nil, false, err
	}
	if loopErr != nil {
		return nil, false, loopErr
	}

	return state, exist.Load(), nil
}

func (s *cbMetadata) Clear(vbIds []uint16) error {
	ctx, cancel := context.WithTimeout(context.Background(), s.checkpointTimeout())
	defer cancel()

	var (
		mu   sync.Mutex
		errs []error
	)
	eg := &errgroup.Group{}
	eg.SetLimit(s.maxConcurrency())

	for _, vbID := range vbIds {
		if err := ctx.Err(); err != nil {
			mu.Lock()
			errs = append(errs, err)
			mu.Unlock()
			break
		}
		vb := vbID
		eg.Go(func() error {
			if err := ctx.Err(); err != nil {
				mu.Lock()
				errs = append(errs, err)
				mu.Unlock()
				return nil
			}
			id := getCheckpointID(vb, s.config.Dcp.Group.Name)

			err := deleteDocumentFn(ctx, s.client.GetMetaAgent(), s.scopeName, s.collectionName, id)
			if err != nil && !isCheckpointNotFoundErr(err) {
				mu.Lock()
				errs = append(errs, err)
				mu.Unlock()
			}
			return nil
		})
	}
	_ = eg.Wait()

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
		maxConc:        couchbaseMetadataConfig.MaxConcurrency,
	}
}

func getCheckpointID(vbID uint16, groupName string) []byte {
	// _connector:cbgo:groupName:stdout-listener:checkpoint:vbId
	return []byte(helpers.Prefix + groupName + ":checkpoint:" + strconv.Itoa(int(vbID)))
}
