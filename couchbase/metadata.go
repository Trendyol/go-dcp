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
	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"
)

const (
	defaultMetadataMaxConcurrency = 64
	maxResetControlCasRetries     = 16
	resetCasRetryBaseDelay        = 5 * time.Millisecond
	maxResetCasRetryShift         = 5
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

func (s *cbMetadata) SaveContext(
	ctx context.Context,
	state map[uint16]*models.CheckpointDocument,
	dirtyOffsets map[uint16]bool,
	_ string,
) error {
	return s.saveInternal(ctx, state, dirtyOffsets, false)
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

func (s *cbMetadata) SaveResetWithOutcome(
	parent context.Context,
	state map[uint16]*models.CheckpointDocument,
	dirtyOffsets map[uint16]bool,
	_ string,
	reservedEpoch uint64,
) (metadata.ResetMutationResult, error) {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeout(parent, s.checkpointTimeout())
	defer cancel()

	var (
		mu      sync.Mutex
		outcome metadata.ResetMutationResult
		errs    []error
	)
	eg := &errgroup.Group{}
	eg.SetLimit(s.maxConcurrency())

	for vbID, doc := range state {
		if !dirtyOffsets[vbID] {
			continue
		}
		if err := ctx.Err(); err != nil {
			mu.Lock()
			errs = append(errs, err)
			mu.Unlock()
			break
		}
		vb := vbID
		d := doc
		eg.Go(func() error {
			attempted, err := s.saveVBucketResetOutcome(ctx, vb, d, reservedEpoch)
			mu.Lock()
			if attempted {
				outcome.Attempted = append(outcome.Attempted, vb)
			}
			if err == nil {
				outcome.Succeeded = append(outcome.Succeeded, vb)
			} else {
				errs = append(errs, err)
			}
			mu.Unlock()
			return nil
		})
	}
	_ = eg.Wait()
	return outcome, errors.Join(errs...)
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

func isSubdocAddUnsupportedErr(err error) bool {
	var kvErr *gocbcore.KeyValueError
	if !errors.As(err, &kvErr) {
		return false
	}
	return kvErr.StatusCode == memd.StatusInvalidArgs ||
		kvErr.StatusCode == memd.StatusNotSupported ||
		kvErr.StatusCode == memd.StatusSubDocBadCombo ||
		kvErr.StatusCode == memd.StatusSubDocXattrInvalidFlagCombo
}

func waitCasRetryBackoff(ctx context.Context, attempt int) bool {
	delay := resetCasRetryBaseDelay << min(attempt, maxResetCasRetryShift)
	timer := time.NewTimer(delay)
	select {
	case <-ctx.Done():
		timer.Stop()
		return false
	case <-timer.C:
		return true
	}
}

func existingDocResetEpoch(data []byte) uint64 {
	var existing models.CheckpointDocument
	if err := sonic.Unmarshal(data, &existing); err != nil {
		return 0
	}
	return existing.ResetEpoch
}

func (s *cbMetadata) createXattrsFenced(
	ctx context.Context,
	agent *gocbcore.Agent,
	id []byte,
	vbID uint16,
	payload []byte,
) error {
	newCas, err := addXattrsWithCasFn(ctx, agent, s.scopeName, s.collectionName, id, helpers.Name, payload, 0)
	if err == nil {
		s.setTrackedCas(vbID, newCas)
		return nil
	}
	if isDocumentExistsErr(err) {
		return fmt.Errorf("%w: vbID %d created concurrently", metadata.ErrCheckpointFenced, vbID)
	}
	if !isSubdocAddUnsupportedErr(err) {
		return err
	}
	// Defensive fallback for legacy KV servers rejecting XATTR-only SubdocDocFlagAddDoc.
	addCas, addErr := addDocumentWithCasFn(ctx, agent, s.scopeName, s.collectionName, id, []byte{}, helpers.JSONFlags, 0)
	if addErr != nil {
		if isDocumentExistsErr(addErr) {
			return fmt.Errorf("%w: vbID %d created concurrently", metadata.ErrCheckpointFenced, vbID)
		}
		return addErr
	}
	s.setTrackedCas(vbID, addCas)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	newCas, upErr := upsertXattrsWithCasFn(ctx, agent, s.scopeName, s.collectionName, id, helpers.Name, payload, 0, addCas)
	if upErr != nil {
		if isCasMismatchErr(upErr) || isDocumentNotFoundErr(upErr) {
			return fmt.Errorf("%w: vbID %d modified concurrently", metadata.ErrCheckpointFenced, vbID)
		}
		return upErr
	}
	s.setTrackedCas(vbID, newCas)
	return nil
}

func (s *cbMetadata) saveVBucketResetOutcome(
	ctx context.Context,
	vbID uint16,
	checkpointDocument *models.CheckpointDocument,
	reservedEpoch uint64,
) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	agent := s.client.GetMetaAgent()
	id := getCheckpointID(vbID, s.config.Dcp.Group.Name)
	payload, err := sonic.Marshal(checkpointDocument)
	if err != nil {
		return false, err
	}
	if reservedEpoch == 0 {
		opErr := s.saveVBucketUnconditional(ctx, agent, id, vbID, payload)
		return !errors.Is(opErr, errNilAgent), opErr
	}

	attempted := false
	for attempt := range maxResetControlCasRetries {
		if err := ctx.Err(); err != nil {
			return attempted, err
		}
		didAttempt, done, opErr := s.trySaveVBucketAtEpoch(ctx, agent, id, vbID, payload, reservedEpoch)
		if didAttempt {
			attempted = true
		}
		if done {
			return attempted, opErr
		}
		if !waitCasRetryBackoff(ctx, attempt) {
			return attempted, ctx.Err()
		}
	}
	return attempted, fmt.Errorf("%w: exceeded CAS retries resetting vbID %d", metadata.ErrCheckpointFenced, vbID)
}

func (s *cbMetadata) trySaveVBucketAtEpoch(
	ctx context.Context,
	agent *gocbcore.Agent,
	id []byte,
	vbID uint16,
	payload []byte,
	reservedEpoch uint64,
) (bool, bool, error) {
	data, cas, getErr := getXattrsWithCasFn(ctx, agent, s.scopeName, s.collectionName, id, helpers.Name)
	if getErr != nil {
		if isDocumentNotFoundErr(getErr) {
			addErr := s.createXattrsFenced(ctx, agent, id, vbID, payload)
			if addErr == nil {
				return true, true, nil
			}
			if errors.Is(addErr, metadata.ErrCheckpointFenced) || isDocumentExistsErr(addErr) {
				return true, false, nil
			}
			return true, true, addErr
		}
		if !isCheckpointNotFoundErr(getErr) {
			return false, true, getErr
		}
	} else if curEpoch := existingDocResetEpoch(data); curEpoch > reservedEpoch {
		return false, true, fmt.Errorf(
			"%w: vbID %d reset epoch %d supersedes %d",
			metadata.ErrCheckpointFenced, vbID, curEpoch, reservedEpoch,
		)
	}
	newCas, upErr := upsertXattrsWithCasFn(ctx, agent, s.scopeName, s.collectionName, id, helpers.Name, payload, 0, cas)
	if upErr == nil {
		s.setTrackedCas(vbID, newCas)
		return true, true, nil
	}
	if isCasMismatchErr(upErr) || isDocumentNotFoundErr(upErr) {
		return true, false, nil
	}
	return true, true, upErr
}

func (s *cbMetadata) saveVBucketFenced(
	ctx context.Context,
	agent *gocbcore.Agent,
	id []byte,
	vbID uint16,
	payload []byte,
	tracked trackedCas,
) error {
	if tracked.absent {
		return s.createXattrsFenced(ctx, agent, id, vbID, payload)
	}

	newCas, err := upsertXattrsWithCasFn(ctx, agent, s.scopeName, s.collectionName, id, helpers.Name, payload, 0, tracked.cas)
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
	for retry := 0; retry < 3 && err != nil && isDocumentNotFoundErr(err); retry++ {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		var addCas gocbcore.Cas
		addCas, err = addDocumentWithCasFn(ctx, agent, s.scopeName, s.collectionName, id, []byte{}, helpers.JSONFlags, 0)
		if err == nil {
			s.setTrackedCas(vbID, addCas)
		}
		if err != nil && !isDocumentExistsErr(err) {
			return err
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		newCas, err = upsertXattrsWithCasFn(ctx, agent, s.scopeName, s.collectionName, id, helpers.Name, payload, 0, 0)
	}
	if err == nil {
		s.setTrackedCas(vbID, newCas)
	}
	return err
}

func isCheckpointNotFoundErr(err error) bool {
	if errors.Is(err, gocbcore.ErrPathNotFound) || errors.Is(err, gocbcore.ErrDocumentNotFound) {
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
	return s.LoadContext(context.Background(), vbIds, bucketUUID)
}

func (s *cbMetadata) LoadContext(
	parent context.Context,
	vbIds []uint16,
	bucketUUID string,
) (*wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument], bool, error) {
	if parent == nil {
		parent = context.Background()
	}
	vBuckets := s.client.GetNumVBuckets()

	state := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](uint64(max(vBuckets, 0)))

	ctx, cancel := context.WithTimeout(parent, s.checkpointTimeout())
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

func (s *cbMetadata) ClearWithOutcome(
	parent context.Context,
	vbIds []uint16,
	reservedEpoch uint64,
) (metadata.ResetMutationResult, error) {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeout(parent, s.checkpointTimeout())
	defer cancel()

	var (
		mu      sync.Mutex
		outcome metadata.ResetMutationResult
		errs    []error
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
			attempted, succeeded, err := s.clearVBucketResetOutcome(ctx, vb, reservedEpoch)
			mu.Lock()
			if attempted {
				outcome.Attempted = append(outcome.Attempted, vb)
			}
			if succeeded {
				outcome.Succeeded = append(outcome.Succeeded, vb)
			}
			if err != nil {
				errs = append(errs, err)
			}
			mu.Unlock()
			return nil
		})
	}
	_ = eg.Wait()
	return outcome, errors.Join(errs...)
}

func (s *cbMetadata) clearVBucketResetOutcome(
	ctx context.Context,
	vbID uint16,
	reservedEpoch uint64,
) (bool, bool, error) {
	if err := ctx.Err(); err != nil {
		return false, false, err
	}
	agent := s.client.GetMetaAgent()
	id := getCheckpointID(vbID, s.config.Dcp.Group.Name)
	if reservedEpoch == 0 {
		err := deleteDocumentFn(ctx, agent, s.scopeName, s.collectionName, id)
		if err == nil || isCheckpointNotFoundErr(err) {
			s.setTrackedAbsent(vbID)
			return true, true, nil
		}
		return !errors.Is(err, errNilAgent), false, err
	}

	attempted := false
	for attempt := range maxResetControlCasRetries {
		if err := ctx.Err(); err != nil {
			return attempted, false, err
		}
		data, cas, getErr := getXattrsWithCasFn(ctx, agent, s.scopeName, s.collectionName, id, helpers.Name)
		if getErr != nil {
			if isDocumentNotFoundErr(getErr) {
				s.setTrackedAbsent(vbID)
				return true, true, nil
			}
			if !isCheckpointNotFoundErr(getErr) {
				return attempted, false, getErr
			}
		} else if curEpoch := existingDocResetEpoch(data); curEpoch > reservedEpoch {
			return attempted, false, fmt.Errorf(
				"%w: vbID %d reset epoch %d supersedes %d",
				metadata.ErrCheckpointFenced, vbID, curEpoch, reservedEpoch,
			)
		}
		attempted = true
		delErr := deleteDocumentWithCasFn(ctx, agent, s.scopeName, s.collectionName, id, cas)
		if delErr == nil || isCheckpointNotFoundErr(delErr) {
			s.setTrackedAbsent(vbID)
			return true, true, nil
		}
		if !isCasMismatchErr(delErr) {
			return true, false, delErr
		}
		if !waitCasRetryBackoff(ctx, attempt) {
			return true, false, ctx.Err()
		}
	}
	return attempted, false, fmt.Errorf("%w: exceeded CAS retries clearing vbID %d", metadata.ErrCheckpointFenced, vbID)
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
		return nil, fmt.Errorf("%w: unmarshal checkpoint reset state: %w", metadata.ErrCorruptedCheckpoint, err)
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

func isVBSuperseded(state *models.CheckpointResetState, reservedEpoch uint64, vb uint16) bool {
	return state.ReservedEpochForVB(vb) > reservedEpoch
}

func isResetSuperseded(
	state *models.CheckpointResetState,
	reservedEpoch uint64,
	vbIDs []uint16,
	allVBuckets bool,
) bool {
	if state == nil || reservedEpoch == 0 {
		return false
	}
	legacy := state.ReservedAllEpoch == 0 && len(state.ReservedVBuckets) == 0
	if state.ReservedAllEpoch > reservedEpoch || state.ClearAllEpoch > reservedEpoch || (legacy && state.AllEpoch > reservedEpoch) {
		return true
	}
	if allVBuckets {
		vbMap := state.ReservedVBuckets
		if legacy {
			vbMap = state.VBuckets
		}
		for _, ep := range vbMap {
			if ep > reservedEpoch {
				return true
			}
		}
		for _, ep := range state.ClearVBuckets {
			if ep > reservedEpoch {
				return true
			}
		}
		return false
	}
	for _, vb := range vbIDs {
		if isVBSuperseded(state, reservedEpoch, vb) {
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
	return s.PublishResetOutcome(ctx, reservedEpoch, mode, vbIDs, vbIDs, allVBuckets)
}

func (s *cbMetadata) PublishResetOutcome(
	ctx context.Context,
	reservedEpoch uint64,
	mode string,
	attempted []uint16,
	succeeded []uint16,
	allSucceeded bool,
) (uint64, error) {
	superseded := false
	published, err := s.mutateResetState(ctx, func(state *models.CheckpointResetState) uint64 {
		superseded = isResetSuperseded(state, reservedEpoch, attempted, allSucceeded) ||
			isResetSuperseded(state, reservedEpoch, succeeded, allSucceeded)
		return applyPublishedResetOutcome(state, reservedEpoch, mode, attempted, succeeded, allSucceeded)
	})
	if err != nil {
		return 0, err
	}
	if superseded {
		return published, fmt.Errorf(
			"%w: checkpoint reset epoch %d superseded by newer reset",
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

	for attempt := range maxResetControlCasRetries {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		res, err := getDocumentFn(ctx, agent, s.scopeName, s.collectionName, id)
		if err != nil {
			if !isDocumentNotFoundErr(err) {
				return 0, err
			}
			val, done, addErr := s.addNewResetState(ctx, agent, id, mutateFn)
			if done {
				return val, addErr
			}
			if !waitCasRetryBackoff(ctx, attempt) {
				return 0, ctx.Err()
			}
			continue
		}

		val, done, repErr := s.replaceResetState(ctx, agent, id, res, mutateFn)
		if done {
			return val, repErr
		}
		if !waitCasRetryBackoff(ctx, attempt) {
			return 0, ctx.Err()
		}
	}

	return 0, errors.New("exceeded CAS retries updating checkpoint reset state")
}

func (s *cbMetadata) addNewResetState(
	ctx context.Context,
	agent *gocbcore.Agent,
	id []byte,
	mutateFn func(state *models.CheckpointResetState) uint64,
) (uint64, bool, error) {
	state := &models.CheckpointResetState{Generation: uuid.NewString()}
	val := mutateFn(state)
	payload, mErr := sonic.Marshal(state)
	if mErr != nil {
		return 0, true, mErr
	}
	_, addErr := addDocumentWithCasFn(
		ctx, agent, s.scopeName, s.collectionName, id, payload, helpers.JSONFlags, 0,
	)
	if addErr != nil {
		if isDocumentExistsErr(addErr) {
			return 0, false, nil
		}
		return 0, true, addErr
	}
	return val, true, nil
}

func (s *cbMetadata) replaceResetState(
	ctx context.Context,
	agent *gocbcore.Agent,
	id []byte,
	res *gocbcore.GetResult,
	mutateFn func(state *models.CheckpointResetState) uint64,
) (uint64, bool, error) {
	state := &models.CheckpointResetState{}
	corruptOrNew := false
	if res != nil && len(res.Value) > 0 {
		if uErr := sonic.Unmarshal(res.Value, state); uErr != nil {
			logger.Log.Warn("corrupted checkpoint reset state document, replacing", "key", string(id), "error", uErr)
			state = &models.CheckpointResetState{Generation: uuid.NewString()}
			corruptOrNew = true
		} else if state.Generation == "" {
			state.Generation = uuid.NewString()
			corruptOrNew = true
		}
	} else {
		state.Generation = uuid.NewString()
		corruptOrNew = true
	}
	beforeEpoch, beforeNext := state.Epoch, state.NextEpoch
	val := mutateFn(state)
	if !corruptOrNew && state.Epoch == beforeEpoch && state.NextEpoch == beforeNext {
		return val, true, nil
	}
	payload, mErr := sonic.Marshal(state)
	if mErr != nil {
		return 0, true, mErr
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
			return 0, false, nil
		}
		return 0, true, repErr
	}
	return val, true, nil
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

func backfillLegacyReservedEpochs(state *models.CheckpointResetState, extraCap int) {
	if state.ReservedAllEpoch != 0 || len(state.ReservedVBuckets) != 0 {
		return
	}
	if state.AllEpoch == 0 && len(state.VBuckets) == 0 {
		return
	}
	state.ReservedAllEpoch = state.AllEpoch
	if len(state.VBuckets) > 0 {
		state.ReservedVBuckets = make(map[uint16]uint64, len(state.VBuckets)+extraCap)
		for vb, ep := range state.VBuckets {
			state.ReservedVBuckets[vb] = ep
		}
	}
}

func applyPublishedResetOutcome(
	state *models.CheckpointResetState,
	reservedEpoch uint64,
	mode string,
	attempted []uint16,
	succeeded []uint16,
	allSucceeded bool,
) uint64 {
	isClear := mode == models.CheckpointResetModeClear
	if allSucceeded && !isResetSuperseded(state, reservedEpoch, succeeded, true) {
		publishEpoch := nextPublishEpoch(state, reservedEpoch)
		state.AllEpoch = publishEpoch
		state.VBuckets = nil
		if reservedEpoch > state.ReservedAllEpoch {
			state.ReservedAllEpoch = reservedEpoch
		}
		state.ReservedVBuckets = nil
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

	activeAttempted := filterUnsupersededVBs(state, reservedEpoch, attempted)
	activeSucceeded := filterUnsupersededVBs(state, reservedEpoch, succeeded)
	if len(activeAttempted) == 0 && len(activeSucceeded) == 0 {
		return state.Epoch
	}

	publishEpoch := nextPublishEpoch(state, reservedEpoch)
	backfillLegacyReservedEpochs(state, len(activeAttempted)+len(activeSucceeded))
	if state.VBuckets == nil {
		state.VBuckets = make(map[uint16]uint64, len(activeAttempted)+len(activeSucceeded))
	}
	if state.ReservedVBuckets == nil {
		state.ReservedVBuckets = make(map[uint16]uint64, len(activeAttempted)+len(activeSucceeded))
	}
	for _, vb := range activeAttempted {
		if publishEpoch > state.VBuckets[vb] {
			state.VBuckets[vb] = publishEpoch
		}
		if reservedEpoch > state.ReservedVBuckets[vb] {
			state.ReservedVBuckets[vb] = reservedEpoch
		}
	}
	for _, vb := range activeSucceeded {
		if publishEpoch > state.VBuckets[vb] {
			state.VBuckets[vb] = publishEpoch
		}
		if reservedEpoch > state.ReservedVBuckets[vb] {
			state.ReservedVBuckets[vb] = reservedEpoch
		}
		applySucceededClearState(state, vb, reservedEpoch, isClear)
	}
	if len(state.ClearVBuckets) == 0 {
		state.ClearVBuckets = nil
	}
	return publishEpoch
}

func nextPublishEpoch(state *models.CheckpointResetState, reservedEpoch uint64) uint64 {
	publishEpoch := reservedEpoch
	if publishEpoch <= state.Epoch {
		publishEpoch = state.Epoch + 1
	}
	state.Epoch = publishEpoch
	if state.NextEpoch < publishEpoch {
		state.NextEpoch = publishEpoch
	}
	return publishEpoch
}

func filterUnsupersededVBs(state *models.CheckpointResetState, reservedEpoch uint64, vbIDs []uint16) []uint16 {
	if len(vbIDs) == 0 {
		return nil
	}
	out := make([]uint16, 0, len(vbIDs))
	for _, vb := range vbIDs {
		if reservedEpoch == 0 || !isVBSuperseded(state, reservedEpoch, vb) {
			out = append(out, vb)
		}
	}
	return out
}

func applySucceededClearState(state *models.CheckpointResetState, vb uint16, reservedEpoch uint64, isClear bool) {
	if isClear {
		if reservedEpoch > state.ClearAllEpoch {
			if state.ClearVBuckets == nil {
				state.ClearVBuckets = make(map[uint16]uint64)
			}
			if reservedEpoch > state.ClearVBuckets[vb] {
				state.ClearVBuckets[vb] = reservedEpoch
			}
		}
	} else if ep, ok := state.ClearVBuckets[vb]; ok && ep <= reservedEpoch {
		delete(state.ClearVBuckets, vb)
	}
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
