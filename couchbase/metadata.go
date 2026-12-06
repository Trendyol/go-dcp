package couchbase

import (
	"context"
	"errors"
	"fmt"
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

const (
	defaultMetadataMaxConcurrency = 64
	maxResetControlCasRetries     = 16
)

type trackedCas struct {
	cas    gocbcore.Cas
	absent bool
}

type cbMetadata struct {
	client         Client
	config         *config.Dcp
	casByVB        map[uint16]trackedCas
	scopeName      string
	collectionName string
	casMu          sync.RWMutex
	maxConc        int
}

func (s *cbMetadata) getTrackedCas(vbID uint16) (trackedCas, bool) {
	s.casMu.RLock()
	entry, ok := s.casByVB[vbID]
	s.casMu.RUnlock()
	return entry, ok
}

func (s *cbMetadata) setTrackedCas(vbID uint16, cas gocbcore.Cas) {
	s.casMu.Lock()
	if cas == 0 {
		delete(s.casByVB, vbID)
	} else {
		if s.casByVB == nil {
			s.casByVB = make(map[uint16]trackedCas)
		}
		s.casByVB[vbID] = trackedCas{cas: cas}
	}
	s.casMu.Unlock()
}

func (s *cbMetadata) setTrackedAbsent(vbID uint16) {
	s.casMu.Lock()
	if s.casByVB == nil {
		s.casByVB = make(map[uint16]trackedCas)
	}
	s.casByVB[vbID] = trackedCas{absent: true}
	s.casMu.Unlock()
}

func (s *cbMetadata) clearTrackedCas(vbID uint16) {
	s.casMu.Lock()
	delete(s.casByVB, vbID)
	s.casMu.Unlock()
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
	return s.saveInternal(context.Background(), state, dirtyOffsets, false)
}

func (s *cbMetadata) SaveReset(state map[uint16]*models.CheckpointDocument, dirtyOffsets map[uint16]bool, _ string) error {
	return s.saveInternal(context.Background(), state, dirtyOffsets, true)
}

func (s *cbMetadata) SaveResetContext(
	ctx context.Context,
	state map[uint16]*models.CheckpointDocument,
	dirtyOffsets map[uint16]bool,
	_ string,
) error {
	return s.saveInternal(ctx, state, dirtyOffsets, true)
}

func (s *cbMetadata) saveInternal(
	parent context.Context,
	state map[uint16]*models.CheckpointDocument,
	dirtyOffsets map[uint16]bool,
	forceUnconditional bool,
) error {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeout(parent, s.checkpointTimeout())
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
				if err := s.saveVBucketCheckpointWithMode(ctx, vb, d, forceUnconditional); err != nil {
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
		return s.saveVBucketCheckpointWithMode(ctx, vbID, checkpointDocument, false)
	}
}

func (s *cbMetadata) saveVBucketCheckpointWithMode(
	ctx context.Context,
	vbID uint16,
	checkpointDocument *models.CheckpointDocument,
	forceUnconditional bool,
) error {
	id := getCheckpointID(vbID, s.config.Dcp.Group.Name)
	payload, err := sonic.Marshal(checkpointDocument)
	if err != nil {
		return err
	}

	agent := s.client.GetMetaAgent()
	if err := ctx.Err(); err != nil {
		return err
	}
	if !forceUnconditional {
		if tracked, ok := s.getTrackedCas(vbID); ok {
			return s.saveVBucketFenced(ctx, agent, id, vbID, payload, tracked)
		}
	}
	return s.saveVBucketUnconditional(ctx, agent, id, vbID, payload)
}

func (s *cbMetadata) saveVBucketFenced(
	ctx context.Context,
	agent *gocbcore.Agent,
	id []byte,
	vbID uint16,
	payload []byte,
	tracked trackedCas,
) error {
	cas := tracked.cas
	if tracked.absent {
		addCas, err := addDocumentWithCasFn(ctx, agent, s.scopeName, s.collectionName, id, []byte{}, helpers.JSONFlags, 0)
		if err != nil {
			if isDocumentExistsErr(err) {
				return fmt.Errorf("%w: vbID %d created concurrently", metadata.ErrCheckpointFenced, vbID)
			}
			return err
		}
		// Record addCas immediately so a transient XATTR upsert failure retries against
		// the shell document we created instead of failing CmdAdd with StatusKeyExists.
		s.setTrackedCas(vbID, addCas)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		cas = addCas
	}

	newCas, err := upsertXattrsWithCasFn(ctx, agent, s.scopeName, s.collectionName, id, helpers.Name, payload, 0, cas)
	if err != nil {
		if isCasMismatchErr(err) || isDocumentNotFoundErr(err) {
			return fmt.Errorf("%w: vbID %d modified concurrently", metadata.ErrCheckpointFenced, vbID)
		}
		return err
	}
	s.setTrackedCas(vbID, newCas)
	return nil
}

func (s *cbMetadata) saveVBucketUnconditional(
	ctx context.Context,
	agent *gocbcore.Agent,
	id []byte,
	vbID uint16,
	payload []byte,
) error {
	newCas, err := upsertXattrsWithCasFn(ctx, agent, s.scopeName, s.collectionName, id, helpers.Name, payload, 0, 0)
	if err != nil && isDocumentNotFoundErr(err) {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		var addCas gocbcore.Cas
		addCas, err = addDocumentWithCasFn(ctx, agent, s.scopeName, s.collectionName, id, []byte{}, helpers.JSONFlags, 0)
		if err == nil {
			s.setTrackedCas(vbID, addCas)
		}
		if err == nil || isDocumentExistsErr(err) {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			newCas, err = upsertXattrsWithCasFn(ctx, agent, s.scopeName, s.collectionName, id, helpers.Name, payload, 0, 0)
		}
	}
	if err == nil {
		s.setTrackedCas(vbID, newCas)
	}
	return err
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

			data, cas, err := getXattrsWithCasFn(loadCtx, s.client.GetMetaAgent(), s.scopeName, s.collectionName, id, helpers.Name)

			var doc *models.CheckpointDocument

			if err == nil {
				s.setTrackedCas(vb, cas)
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
				if isDocumentNotFoundErr(err) {
					s.setTrackedAbsent(vb)
				} else if isCheckpointNotFoundErr(err) {
					s.setTrackedCas(vb, cas)
				}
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
	return s.ClearContext(context.Background(), vbIds)
}

func (s *cbMetadata) ClearContext(parent context.Context, vbIds []uint16) error {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeout(parent, s.checkpointTimeout())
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
			if err == nil || isCheckpointNotFoundErr(err) {
				s.setTrackedAbsent(vb)
			} else {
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

func (s *cbMetadata) LoadResetState(ctx context.Context) (*models.CheckpointResetState, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	id := getCheckpointResetID(s.config.Dcp.Group.Name)
	res, err := getDocumentFn(ctx, s.client.GetMetaAgent(), s.scopeName, s.collectionName, id)
	if err != nil {
		if isDocumentNotFoundErr(err) {
			return nil, nil
		}
		return nil, err
	}
	if res == nil || len(res.Value) == 0 {
		return nil, nil
	}
	var state models.CheckpointResetState
	if err := sonic.Unmarshal(res.Value, &state); err != nil {
		return nil, fmt.Errorf("unmarshal checkpoint reset state: %w", err)
	}
	return &state, nil
}

func (s *cbMetadata) ReserveResetEpoch(ctx context.Context) (uint64, error) {
	return s.mutateResetState(ctx, func(state *models.CheckpointResetState) uint64 {
		next := max(state.Epoch, state.NextEpoch) + 1
		state.NextEpoch = next
		return next
	})
}

func isResetSupersededByClear(
	state *models.CheckpointResetState,
	reservedEpoch uint64,
	mode string,
	vbIDs []uint16,
	allVBuckets bool,
) bool {
	if state == nil || mode == models.CheckpointResetModeClear {
		return false
	}
	if state.ClearAllEpoch > reservedEpoch {
		return true
	}
	if allVBuckets {
		for _, ep := range state.ClearVBuckets {
			if ep > reservedEpoch {
				return true
			}
		}
		return false
	}
	for _, vb := range vbIDs {
		if state.ClearEpochForVB(vb) > reservedEpoch {
			return true
		}
	}
	return false
}

func (s *cbMetadata) PublishResetEpoch(
	ctx context.Context,
	reservedEpoch uint64,
	mode string,
	vbIDs []uint16,
	allVBuckets bool,
) (uint64, error) {
	superseded := false
	published, err := s.mutateResetState(ctx, func(state *models.CheckpointResetState) uint64 {
		superseded = isResetSupersededByClear(state, reservedEpoch, mode, vbIDs, allVBuckets)
		return applyPublishedResetState(state, reservedEpoch, mode, vbIDs, allVBuckets)
	})
	if err != nil {
		return 0, err
	}
	if superseded {
		return published, fmt.Errorf(
			"%w: checkpoint reset epoch %d superseded by newer clear reset",
			metadata.ErrCheckpointFenced, reservedEpoch,
		)
	}
	return published, nil
}

func (s *cbMetadata) mutateResetState(
	ctx context.Context,
	mutateFn func(state *models.CheckpointResetState) uint64,
) (uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	id := getCheckpointResetID(s.config.Dcp.Group.Name)
	agent := s.client.GetMetaAgent()

	for range maxResetControlCasRetries {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		res, err := getDocumentFn(ctx, agent, s.scopeName, s.collectionName, id)
		if err != nil {
			if !isDocumentNotFoundErr(err) {
				return 0, err
			}
			state := &models.CheckpointResetState{}
			val := mutateFn(state)
			payload, mErr := sonic.Marshal(state)
			if mErr != nil {
				return 0, mErr
			}
			_, addErr := addDocumentWithCasFn(
				ctx, agent, s.scopeName, s.collectionName, id, payload, helpers.JSONFlags, 0,
			)
			if addErr != nil {
				if isDocumentExistsErr(addErr) {
					continue
				}
				return 0, addErr
			}
			return val, nil
		}

		state := &models.CheckpointResetState{}
		if res != nil && len(res.Value) > 0 {
			if uErr := sonic.Unmarshal(res.Value, state); uErr != nil {
				logger.Log.Warn("corrupted checkpoint reset state document, replacing", "key", string(id), "error", uErr)
				state = &models.CheckpointResetState{}
			}
		}
		val := mutateFn(state)
		payload, mErr := sonic.Marshal(state)
		if mErr != nil {
			return 0, mErr
		}
		var docCas gocbcore.Cas
		if res != nil {
			docCas = res.Cas
		}
		_, repErr := replaceDocumentWithCasFn(
			ctx, agent, s.scopeName, s.collectionName, id, payload, helpers.JSONFlags, 0, docCas,
		)
		if repErr != nil {
			if isCasMismatchErr(repErr) || isDocumentNotFoundErr(repErr) {
				continue
			}
			return 0, repErr
		}
		return val, nil
	}

	return 0, errors.New("exceeded CAS retries updating checkpoint reset state")
}

func pruneClearVBuckets(state *models.CheckpointResetState, threshold uint64) {
	for vb, ep := range state.ClearVBuckets {
		if ep <= threshold {
			delete(state.ClearVBuckets, vb)
		}
	}
	if len(state.ClearVBuckets) == 0 {
		state.ClearVBuckets = nil
	}
}

func applyPublishedResetState(
	state *models.CheckpointResetState,
	reservedEpoch uint64,
	mode string,
	vbIDs []uint16,
	allVBuckets bool,
) uint64 {
	publishEpoch := reservedEpoch
	if publishEpoch <= state.Epoch {
		publishEpoch = state.Epoch + 1
	}
	state.Epoch = publishEpoch
	if state.NextEpoch < publishEpoch {
		state.NextEpoch = publishEpoch
	}
	isClear := mode == models.CheckpointResetModeClear
	if allVBuckets {
		state.AllEpoch = publishEpoch
		state.VBuckets = nil
		if isClear {
			if reservedEpoch > state.ClearAllEpoch {
				state.ClearAllEpoch = reservedEpoch
			}
			pruneClearVBuckets(state, state.ClearAllEpoch)
		} else {
			pruneClearVBuckets(state, reservedEpoch)
		}
		return publishEpoch
	}

	if state.VBuckets == nil {
		state.VBuckets = make(map[uint16]uint64, len(vbIDs))
	}
	for _, vb := range vbIDs {
		if publishEpoch > state.VBuckets[vb] {
			state.VBuckets[vb] = publishEpoch
		}
		if isClear {
			if reservedEpoch > state.ClearAllEpoch {
				if state.ClearVBuckets == nil {
					state.ClearVBuckets = make(map[uint16]uint64, len(vbIDs))
				}
				if reservedEpoch > state.ClearVBuckets[vb] {
					state.ClearVBuckets[vb] = reservedEpoch
				}
			}
		} else if ep, ok := state.ClearVBuckets[vb]; ok && ep <= reservedEpoch {
			delete(state.ClearVBuckets, vb)
		}
	}
	if len(state.ClearVBuckets) == 0 {
		state.ClearVBuckets = nil
	}
	return publishEpoch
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
		casByVB:        make(map[uint16]trackedCas),
		scopeName:      couchbaseMetadataConfig.Scope,
		collectionName: couchbaseMetadataConfig.Collection,
		maxConc:        couchbaseMetadataConfig.MaxConcurrency,
	}
}

func getCheckpointID(vbID uint16, groupName string) []byte {
	// _connector:cbgo:groupName:stdout-listener:checkpoint:vbId
	return []byte(helpers.Prefix + groupName + ":checkpoint:" + strconv.Itoa(int(vbID)))
}

func getCheckpointResetID(groupName string) []byte {
	// _connector:cbgo:groupName:reset
	return []byte(helpers.Prefix + groupName + ":reset")
}
