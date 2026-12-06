package couchbase

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/membership"
	"github.com/asaskevich/EventBus"
	"github.com/bytedance/sonic"
	"github.com/couchbase/gocbcore/v10"
	"github.com/couchbase/gocbcore/v10/memd"
	"github.com/google/uuid"
)

const (
	defaultMonitorInterval         = 10 * time.Second
	defaultHeartbeatInterval       = 5 * time.Second
	defaultDeregisterTimeout       = 5 * time.Second
	defaultMembershipWatchInterval = time.Second
	defaultBarrierPollInterval     = 200 * time.Millisecond
	maxSubdocDeleteOps             = 16
	pruneCasBackoffBase            = 25 * time.Millisecond
	pruneCasBackoffMaxShift        = 6
	_type                          = "instance"
	_heartbeatPath                 = "heartbeatTime"
	_releasedEpochPath             = "releasedEpoch"
)

type MembershipMetric struct {
	DeadPruned     int64
	SelfReregister int64
	ErrorHeartbeat int64
	ErrorMonitor   int64
	ErrorPrune     int64
	ErrorRegister  int64
}

type MembershipMetricProvider interface {
	GetMetric() *MembershipMetric
}

type peerObservation struct {
	observedAt      time.Time
	heartbeatTime   int64
	clusterJoinTime int64
}

type cbMembership struct {
	client                 Client
	bus                    EventBus.Bus
	membershipConfig       *config.CouchbaseMembership
	infoChan               chan struct{}
	stopCh                 chan struct{}
	triggerMonitorCh       chan struct{}
	ctx                    context.Context
	cancel                 context.CancelFunc
	config                 *config.Dcp
	info                   *membership.Model
	nowFn                  func() time.Time
	peerSeen               map[string]peerObservation
	lastFullCheck          time.Time
	earliestExpiry         time.Time
	hbMu                   sync.Mutex
	lastHeartbeatOK        time.Time
	heartbeatFenced        atomic.Bool
	scopeName              string
	collectionName         string
	lastActiveInstances    []Instance
	instanceAll            []byte
	id                     []byte
	heartbeatPath          []byte
	releasedEpochPath      []byte
	lastIndexCas           gocbcore.Cas
	lastPublishedJoinTime  int64
	consecutiveSelfMissing int
	pruneCasRetries        int
	barrierMu              sync.Mutex
	barrierCh              chan struct{}
	barrierInstances       []Instance
	barrierMemberIDs       []string
	barrierDepartureAt     time.Time
	barrierEpoch           uint64
	publishedEpoch         uint64
	barrierHasDeparture    bool
	metricDeadPruned       atomic.Int64
	metricSelfReregister   atomic.Int64
	metricErrorHeartbeat   atomic.Int64
	metricErrorMonitor     atomic.Int64
	metricErrorPrune       atomic.Int64
	metricErrorRegister    atomic.Int64
	lastJoinTime           atomic.Int64
	lastHeartbeatNano      atomic.Int64
	registerGen            atomic.Uint64
	registerMu             sync.Mutex
	forceRebalance         atomic.Bool
	infoMu                 sync.RWMutex
	wg                     sync.WaitGroup
	infoOnce               sync.Once
	stopOnce               sync.Once
}

func (h *cbMembership) GetMetric() *MembershipMetric {
	return &MembershipMetric{
		DeadPruned:     h.metricDeadPruned.Load(),
		SelfReregister: h.metricSelfReregister.Load(),
		ErrorHeartbeat: h.metricErrorHeartbeat.Load(),
		ErrorMonitor:   h.metricErrorMonitor.Load(),
		ErrorPrune:     h.metricErrorPrune.Load(),
		ErrorRegister:  h.metricErrorRegister.Load(),
	}
}

type Instance struct {
	ID                 *string `json:"id,omitempty"`
	Type               string  `json:"type"`
	AssignmentStrategy string  `json:"assignmentStrategy,omitempty"`
	HeartbeatTime      int64   `json:"heartbeatTime"`
	ClusterJoinTime    int64   `json:"clusterJoinTime"`
	ReleasedEpoch      uint64  `json:"releasedEpoch,omitempty"`
}

func buildSubdocPath(id []byte, field string) []byte {
	path := make([]byte, 0, len(id)+1+len(field))
	path = append(path, id...)
	path = append(path, '.')
	path = append(path, field...)
	return path
}

func buildHeartbeatPath(id []byte) []byte {
	return buildSubdocPath(id, _heartbeatPath)
}

func negotiateCBAssignmentStrategy(instances []Instance, fallback string) string {
	if len(instances) == 0 {
		return fallback
	}
	for _, inst := range instances {
		if inst.AssignmentStrategy != config.VBucketAssignmentConsistent {
			return config.VBucketAssignmentRange
		}
	}
	return config.VBucketAssignmentConsistent
}

func sortedInstanceIDs(instances []Instance) []string {
	ids := make([]string, 0, len(instances))
	for _, inst := range instances {
		if id := instanceIDString(inst); id != "" {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

func effectiveMonitorInterval(cfg *config.CouchbaseMembership) time.Duration {
	if cfg != nil && cfg.MonitorInterval > 0 {
		return cfg.MonitorInterval
	}
	return defaultMonitorInterval
}

func effectiveWatchInterval(cfg *config.CouchbaseMembership) time.Duration {
	monitorInterval := effectiveMonitorInterval(cfg)
	if cfg != nil && cfg.WatchInterval > 0 {
		if cfg.WatchInterval < monitorInterval {
			return cfg.WatchInterval
		}
		return monitorInterval
	}
	if defaultMembershipWatchInterval < monitorInterval {
		return defaultMembershipWatchInterval
	}
	return monitorInterval
}

func effectiveDeregisterTimeout(cfg *config.CouchbaseMembership) time.Duration {
	if cfg != nil && cfg.Timeout > 0 && cfg.Timeout < defaultDeregisterTimeout {
		return cfg.Timeout
	}
	return defaultDeregisterTimeout
}

func effectiveStartupDelay(rebalanceDelay, watchInterval time.Duration, hasPeers bool) time.Duration {
	if rebalanceDelay <= 0 {
		return 0
	}
	target := watchInterval
	if hasPeers {
		target = 2 * watchInterval
	}
	if target > 0 && target < rebalanceDelay {
		return target
	}
	return rebalanceDelay
}

func upperWaitLimitDuration(cfg *config.CouchbaseMembership) time.Duration {
	if cfg == nil {
		return defaultHeartbeatInterval
	}
	if cfg.HeartbeatInterval > time.Duration(math.MaxInt64)-cfg.HeartbeatToleranceDuration {
		return time.Duration(math.MaxInt64)
	}
	return cfg.HeartbeatInterval + cfg.HeartbeatToleranceDuration
}

func nextMonotonicNano(counter *atomic.Int64, candidate int64) int64 {
	for {
		prev := counter.Load()
		next := candidate
		if next <= prev {
			next = prev + 1
		}
		if counter.CompareAndSwap(prev, next) {
			return next
		}
	}
}

func (h *cbMembership) now() time.Time {
	if h.nowFn != nil {
		return h.nowFn()
	}
	return time.Now()
}

func (h *cbMembership) recordHeartbeatSuccess(ts time.Time) {
	h.hbMu.Lock()
	h.lastHeartbeatOK = ts
	h.hbMu.Unlock()
	if h.heartbeatFenced.Swap(false) {
		h.triggerMonitor()
	}
}

func (h *cbMembership) heartbeatRPCTimeout(now time.Time) time.Duration {
	timeout := h.membershipConfig.Timeout
	if timeout <= 0 {
		return timeout
	}
	if h.heartbeatFenced.Load() {
		return timeout
	}
	h.hbMu.Lock()
	lastOK := h.lastHeartbeatOK
	h.hbMu.Unlock()
	if lastOK.IsZero() {
		return timeout
	}
	limit := upperWaitLimitDuration(h.membershipConfig)
	remaining := limit - now.Sub(lastOK)
	if remaining <= 0 {
		return min(timeout, 250*time.Millisecond)
	}
	if remaining < timeout {
		return max(remaining, min(timeout, 250*time.Millisecond))
	}
	return timeout
}

func (h *cbMembership) publishFence() {
	if h.bus != nil {
		h.bus.Publish(helpers.MembershipFenceBusEventName)
	}
}

func (h *cbMembership) maybeFenceOnHeartbeatFailure(now time.Time) {
	h.hbMu.Lock()
	lastOK := h.lastHeartbeatOK
	h.hbMu.Unlock()
	if lastOK.IsZero() {
		return
	}
	if now.Sub(lastOK) >= upperWaitLimitDuration(h.membershipConfig) {
		h.forceRebalance.Store(true)
		if h.heartbeatFenced.CompareAndSwap(false, true) {
			logger.Log.Warn("couchbase membership heartbeat elapsed beyond tolerance, fencing checkpoints",
				"elapsed", now.Sub(lastOK),
				"limit", upperWaitLimitDuration(h.membershipConfig),
			)
			h.publishFence()
		}
	}
}

func isBenignDeleteErr(err error) bool {
	if err == nil ||
		errors.Is(err, gocbcore.ErrDocumentNotFound) ||
		errors.Is(err, gocbcore.ErrPathNotFound) {
		return true
	}
	var kvErr *gocbcore.KeyValueError
	if errors.As(err, &kvErr) {
		return kvErr.StatusCode == memd.StatusKeyNotFound ||
			kvErr.StatusCode == memd.StatusSubDocPathNotFound
	}
	return false
}

func instanceIDString(inst Instance) string {
	if inst.ID == nil {
		return ""
	}
	return *inst.ID
}

func isCasMismatchErr(err error) bool {
	if errors.Is(err, gocbcore.ErrCasMismatch) {
		return true
	}
	var kvErr *gocbcore.KeyValueError
	if errors.As(err, &kvErr) {
		return kvErr.StatusCode == memd.StatusKeyExists
	}
	return false
}

func pruneDeadPaths(
	ctx context.Context,
	agent *gocbcore.Agent,
	scopeName string,
	collectionName string,
	docID []byte,
	deadIDs []string,
	cas gocbcore.Cas,
) error {
	_, err := pruneDeadPathsWithCount(ctx, agent, scopeName, collectionName, docID, deadIDs, cas)
	return err
}

func pruneDeadPathsWithCount(
	ctx context.Context,
	agent *gocbcore.Agent,
	scopeName string,
	collectionName string,
	docID []byte,
	deadIDs []string,
	cas gocbcore.Cas,
) (int, error) {
	if len(deadIDs) == 0 {
		return 0, nil
	}

	deleted := 0
	curCas := cas
	for start := 0; start < len(deadIDs); start += maxSubdocDeleteOps {
		end := min(start+maxSubdocDeleteOps, len(deadIDs))
		batch := deadIDs[start:end]
		nextCas, err := deletePathsWithCasFn(ctx, agent, scopeName, collectionName, docID, batch, curCas)
		if err != nil {
			if isBenignDeleteErr(err) {
				deleted += len(batch)
				continue
			}
			return deleted, err
		}
		deleted += len(batch)
		if nextCas != 0 {
			curCas = nextCas
		}
	}
	return deleted, nil
}

func (h *cbMembership) setInfo(model *membership.Model) {
	h.infoMu.Lock()
	h.info = model
	h.infoMu.Unlock()
	h.infoOnce.Do(func() {
		close(h.infoChan)
	})
}

func (h *cbMembership) getInfo() *membership.Model {
	h.infoMu.RLock()
	info := h.info
	h.infoMu.RUnlock()
	return info
}

func (h *cbMembership) GetInfo() *membership.Model {
	if info := h.getInfo(); info != nil {
		return info
	}

	select {
	case <-h.infoChan:
		return h.getInfo()
	case <-h.stopCh:
		return h.getInfo()
	}
}

func (h *cbMembership) baseCtx() context.Context {
	if h.ctx != nil {
		return h.ctx
	}
	return context.Background()
}

func (h *cbMembership) incErrorIfActive(counter *atomic.Int64) {
	if h.baseCtx().Err() == nil {
		counter.Add(1)
	}
}

func (h *cbMembership) triggerMonitor() {
	if h.triggerMonitorCh == nil {
		return
	}
	select {
	case h.triggerMonitorCh <- struct{}{}:
	default:
	}
}

func (h *cbMembership) registerSelf() error {
	h.registerMu.Lock()
	defer h.registerMu.Unlock()
	return h.registerSelfLocked()
}

func (h *cbMembership) reregisterSelfIfGen(expectedGen uint64) (bool, error) {
	h.registerMu.Lock()
	defer h.registerMu.Unlock()
	if h.registerGen.Load() != expectedGen {
		return false, nil
	}
	if err := h.registerSelfLocked(); err != nil {
		return false, err
	}
	return true, nil
}

func (h *cbMembership) registerSelfLocked() error {
	ctx, cancel := context.WithTimeout(h.baseCtx(), h.membershipConfig.Timeout)
	defer cancel()

	nowTime := h.now()
	floor := max(nowTime.UnixNano(), h.lastHeartbeatNano.Load())
	now := nextMonotonicNano(&h.lastJoinTime, floor)
	for {
		prev := h.lastHeartbeatNano.Load()
		if prev >= now || h.lastHeartbeatNano.CompareAndSwap(prev, now) {
			break
		}
	}

	if err := h.createIndex(ctx, now); err != nil {
		h.incErrorIfActive(&h.metricErrorRegister)
		logger.Log.Error("error register while create index", "error", err)
		return err
	}
	h.recordHeartbeatSuccess(nowTime)
	h.registerGen.Add(1)
	return nil
}

func (h *cbMembership) register() {
	if err := h.registerSelf(); err != nil {
		panic(err)
	}
}

func (h *cbMembership) deregisterSelf() {
	if h.client == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), effectiveDeregisterTimeout(h.membershipConfig))
	defer cancel()

	err := deletePathFn(ctx, h.client.GetMetaAgent(), h.scopeName, h.collectionName, h.instanceAll, h.id)
	if !isBenignDeleteErr(err) && !errors.Is(err, errNilAgent) {
		logger.Log.Warn("error while removing self from couchbase membership index on close", "error", err)
	}
}

func (h *cbMembership) createIndex(ctx context.Context, clusterJoinTime int64) error {
	id := string(h.id)

	strategy := config.VBucketAssignmentConsistent
	if h.config != nil {
		strategy = h.config.EffectiveAssignmentStrategy()
	}

	instance := Instance{
		ID:                 &id,
		Type:               _type,
		AssignmentStrategy: strategy,
		HeartbeatTime:      clusterJoinTime,
		ClusterJoinTime:    clusterJoinTime,
	}
	payload, err := sonic.Marshal(instance)
	if err != nil {
		return err
	}

	return createPathFn(
		ctx, h.client.GetMetaAgent(), h.scopeName, h.collectionName,
		h.instanceAll, h.id, payload, memd.SubdocDocFlagMkDoc,
	)
}

func (h *cbMembership) stageBarrierState(
	instances []Instance,
	memberIDs []string,
	epoch uint64,
	markPublished bool,
	wake bool,
) {
	h.stageBarrierStateWithDeparture(instances, memberIDs, epoch, markPublished, wake, false)
}

func (h *cbMembership) stageBarrierStateWithDeparture(
	instances []Instance,
	memberIDs []string,
	epoch uint64,
	markPublished bool,
	wake bool,
	forceDeparture bool,
) {
	copied := slices.Clone(instances)
	now := h.now()
	h.barrierMu.Lock()
	if h.barrierEpoch != epoch || forceDeparture {
		departed := forceDeparture || membership.HasDepartedMember(h.barrierMemberIDs, memberIDs)
		if departed {
			h.barrierHasDeparture = true
			h.barrierDepartureAt = now
		} else if h.barrierHasDeparture {
			// Preserve an active departure safety window across rapid replacement
			// joins until RebalanceDelay has elapsed.
			var depWindow time.Duration
			if h.config != nil {
				depWindow = h.config.Dcp.Group.Membership.RebalanceDelay
			}
			if depWindow <= 0 || now.Sub(h.barrierDepartureAt) >= depWindow {
				h.barrierHasDeparture = false
			}
		}
		h.barrierMemberIDs = slices.Clone(memberIDs)
		h.barrierEpoch = epoch
	}
	h.barrierInstances = copied
	if markPublished {
		h.publishedEpoch = epoch
	}
	if wake && h.barrierCh != nil {
		close(h.barrierCh)
		h.barrierCh = make(chan struct{})
	}
	h.barrierMu.Unlock()
}

func (h *cbMembership) markBarrierEpochPublished(epoch uint64) {
	h.barrierMu.Lock()
	if h.barrierEpoch == epoch {
		h.publishedEpoch = epoch
	}
	if h.barrierCh != nil {
		close(h.barrierCh)
		h.barrierCh = make(chan struct{})
	}
	h.barrierMu.Unlock()
}

func (h *cbMembership) checkBarrierState(epoch uint64) (allReleased bool, topologyChanged bool, waitCh <-chan struct{}) {
	h.barrierMu.Lock()
	defer h.barrierMu.Unlock()

	if h.barrierCh == nil {
		h.barrierCh = make(chan struct{})
	}
	waitCh = h.barrierCh

	if h.barrierEpoch != 0 && h.barrierEpoch != epoch && h.publishedEpoch == h.barrierEpoch {
		return false, true, waitCh
	}
	// When a peer departed, hold the rebalanceDelay safety window before acquiring its vBuckets.
	if h.barrierHasDeparture || len(h.barrierInstances) == 0 {
		return false, false, waitCh
	}
	for _, inst := range h.barrierInstances {
		// Legacy peers without AssignmentStrategy never publish ReleasedEpoch; let rebalanceDelay govern.
		if inst.AssignmentStrategy == "" {
			return false, false, waitCh
		}
		if inst.ReleasedEpoch != epoch {
			return false, false, waitCh
		}
	}
	return true, false, waitCh
}

func (h *cbMembership) MarkReleased(ctx context.Context, epoch uint64) error {
	if epoch == 0 || h.client == nil {
		return nil
	}
	// Suppress releasedEpoch publication during an active departure safety window
	// (or for a superseded epoch) so newly joined replacement pods cannot observe
	// all peers released early while a departed peer may still be streaming.
	h.barrierMu.Lock()
	skip := h.barrierHasDeparture || (h.barrierEpoch != 0 && h.barrierEpoch != epoch)
	h.barrierMu.Unlock()
	if skip {
		return nil
	}
	if ctx == nil {
		ctx = h.baseCtx()
	}

	callCtx, cancel := context.WithTimeout(ctx, h.membershipConfig.Timeout)
	defer cancel()

	var buf [24]byte
	payload := strconv.AppendUint(buf[:0], epoch, 10)

	path := h.releasedEpochPath
	if len(path) == 0 {
		path = buildSubdocPath(h.id, _releasedEpochPath)
	}

	err := createPathFn(
		callCtx, h.client.GetMetaAgent(),
		h.scopeName, h.collectionName, h.instanceAll, path, payload, memd.SubdocDocFlagMkDoc,
	)
	if err != nil {
		logger.Log.Warn("error while publishing released epoch", "epoch", epoch, "error", err)
		return err
	}
	h.triggerMonitor()
	return nil
}

func (h *cbMembership) WaitAllReleased(ctx context.Context, epoch uint64) bool {
	if epoch == 0 {
		return true
	}
	if ctx == nil {
		ctx = h.baseCtx()
	}

	pollInterval := defaultBarrierPollInterval
	if watch := effectiveWatchInterval(h.membershipConfig); watch > 0 && watch < pollInterval {
		pollInterval = watch
	}

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		allReleased, topologyChanged, waitCh := h.checkBarrierState(epoch)
		if allReleased {
			return true
		}
		if topologyChanged {
			return false
		}

		select {
		case <-waitCh:
		case <-ticker.C:
			h.triggerMonitor()
		case <-h.stopCh:
			return false
		case <-ctx.Done():
			return false
		}
	}
}

func (h *cbMembership) Close() {
	h.stopOnce.Do(func() {
		if h.bus != nil {
			if err := h.bus.Unsubscribe(helpers.MembershipChangedBusEventName, h.membershipChangedListener); err != nil {
				logger.Log.Error("error while unsubscribe", "error", err)
			}
		}
		if h.cancel != nil {
			h.cancel()
		}
		if h.stopCh != nil {
			close(h.stopCh)
		}
		h.wg.Wait()
		h.deregisterSelf()
	})
}

func (h *cbMembership) membershipChangedListener(model *membership.Model) {
	h.setInfo(model)
}

func (h *cbMembership) startHeartbeat() {
	interval := h.membershipConfig.HeartbeatInterval
	if interval <= 0 {
		interval = defaultHeartbeatInterval
	}

	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-h.stopCh:
				return
			case <-ticker.C:
				h.heartbeat()
			}
		}
	}()
}

func (h *cbMembership) heartbeat() {
	nowTime := h.now()
	ctx, cancel := context.WithTimeout(h.baseCtx(), h.heartbeatRPCTimeout(nowTime))
	defer cancel()

	regGen := h.registerGen.Load()
	nowNano := nextMonotonicNano(&h.lastHeartbeatNano, max(nowTime.UnixNano(), h.lastJoinTime.Load()))
	var buf [24]byte
	payload := strconv.AppendInt(buf[:0], nowNano, 10)

	heartbeatPath := h.heartbeatPath
	if len(heartbeatPath) == 0 {
		heartbeatPath = buildHeartbeatPath(h.id)
	}

	err := createPathFn(
		ctx, h.client.GetMetaAgent(),
		h.scopeName, h.collectionName, h.instanceAll, heartbeatPath, payload, memd.SubdocDocFlagMkDoc,
	)
	if err != nil {
		if isCheckpointNotFoundErr(err) {
			// Mark forced full rebalance and fence checkpoints BEFORE re-registering so a
			// concurrent monitor() pass or periodic save cannot use stale pre-eviction offsets.
			h.forceRebalance.Store(true)
			h.publishFence()
			registered, regErr := h.reregisterSelfIfGen(regGen)
			if regErr != nil {
				logger.Log.Error("error while re-registering couchbase membership", "error", regErr)
			} else if registered {
				h.metricSelfReregister.Add(1)
				h.triggerMonitor()
			}
			return
		}
		h.incErrorIfActive(&h.metricErrorHeartbeat)
		logger.Log.Error("error while heartbeat", "error", err)
		h.maybeFenceOnHeartbeatFailure(h.now())
		return
	}
	h.recordHeartbeatSuccess(nowTime)
}

func (h *cbMembership) hasOtherLivePeers() bool {
	ctx, cancel := context.WithTimeout(h.baseCtx(), h.membershipConfig.Timeout)
	defer cancel()

	data, err := getDocumentFn(ctx, h.client.GetMetaAgent(), h.scopeName, h.collectionName, h.instanceAll)
	if err != nil {
		return true
	}
	all := map[string]Instance{}
	if err = sonic.Unmarshal(data.Value, &all); err != nil {
		return true
	}
	selfID := string(h.id)
	now := h.now()
	if h.peerSeen == nil {
		h.peerSeen = make(map[string]peerObservation, len(all))
	}
	hasOther := false
	for id, inst := range all {
		if id == selfID {
			continue
		}
		hasOther = true
		h.peerSeen[id] = peerObservation{
			observedAt:      now,
			heartbeatTime:   inst.HeartbeatTime,
			clusterJoinTime: inst.ClusterJoinTime,
		}
	}
	return hasOther
}

func (h *cbMembership) startMonitor() {
	watchInterval := effectiveWatchInterval(h.membershipConfig)

	h.wg.Add(1)
	go func() {
		defer h.wg.Done()

		select {
		case <-h.stopCh:
			return
		default:
		}

		startupDelay := effectiveStartupDelay(
			h.config.Dcp.Group.Membership.RebalanceDelay,
			watchInterval,
			h.hasOtherLivePeers(),
		)
		logger.Log.Info("couchbase membership will start", "delay", startupDelay, "watchInterval", watchInterval)
		if startupDelay > 0 {
			delayTimer := time.NewTimer(startupDelay)
			select {
			case <-h.stopCh:
				delayTimer.Stop()
				return
			case <-delayTimer.C:
			}
		}

		ticker := time.NewTicker(watchInterval)
		defer ticker.Stop()

		for {
			select {
			case <-h.stopCh:
				return
			default:
			}
			h.monitor()
			select {
			case <-h.stopCh:
				return
			case <-h.triggerMonitorCh:
			case <-ticker.C:
			}
		}
	}()
}

func (h *cbMembership) partitionInstances(all map[string]Instance, now time.Time) ([]Instance, []string, time.Time) {
	ids := make([]string, 0, len(all))
	for k := range all {
		ids = append(ids, k)
	}
	sort.SliceStable(ids, func(i, j int) bool {
		if all[ids[i]].ClusterJoinTime == all[ids[j]].ClusterJoinTime {
			return ids[i] < ids[j]
		}
		return all[ids[i]].ClusterJoinTime < all[ids[j]].ClusterJoinTime
	})

	if h.peerSeen == nil {
		h.peerSeen = make(map[string]peerObservation, len(all))
	}
	for id := range h.peerSeen {
		if _, ok := all[id]; !ok {
			delete(h.peerSeen, id)
		}
	}

	upperWaitLimit := upperWaitLimitDuration(h.membershipConfig)
	filteredInstances := make([]Instance, 0, len(ids))
	var deadIDs []string
	var earliestExpiry time.Time
	selfID := string(h.id)

	for _, id := range ids {
		instance := all[id]
		copyID := id
		instance.ID = &copyID

		if id == selfID {
			// Never prune self on a local GC/scheduler pause; treat self as alive locally
			// while heartbeat refreshes our timestamp in Couchbase.
			filteredInstances = append(filteredInstances, instance)
			continue
		}

		obs, seen := h.peerSeen[id]
		if !seen || obs.heartbeatTime != instance.HeartbeatTime || obs.clusterJoinTime != instance.ClusterJoinTime {
			obs = peerObservation{
				observedAt:      now,
				heartbeatTime:   instance.HeartbeatTime,
				clusterJoinTime: instance.ClusterJoinTime,
			}
			h.peerSeen[id] = obs
		}

		if now.Sub(obs.observedAt) < upperWaitLimit {
			filteredInstances = append(filteredInstances, instance)
			exp := obs.observedAt.Add(upperWaitLimit)
			if earliestExpiry.IsZero() || exp.Before(earliestExpiry) {
				earliestExpiry = exp
			}
		} else {
			logger.Log.Info("instance is not alive", "id", id)
			deadIDs = append(deadIDs, id)
		}
	}

	return filteredInstances, deadIDs, earliestExpiry
}

func computeCBTopologyEpoch(strategy string, instances []Instance) uint64 {
	if len(instances) == 0 {
		return 0
	}
	keys := make([]string, 0, len(instances))
	for _, inst := range instances {
		keys = append(keys, instanceIDString(inst)+"@"+strconv.FormatInt(inst.ClusterJoinTime, 10))
	}
	slices.Sort(keys)
	return membership.ComputeTopologyEpoch(strategy, keys)
}

func (h *cbMembership) waitPruneCasBackoff() bool {
	shift := min(h.pruneCasRetries, pruneCasBackoffMaxShift)
	h.pruneCasRetries++
	backoff := pruneCasBackoffBase << shift
	jitter := time.Duration(rand.Int64N(int64(pruneCasBackoffBase))) //nolint:gosec // non-cryptographic retry backoff jitter
	timer := time.NewTimer(backoff + jitter)
	select {
	case <-h.stopCh:
		timer.Stop()
		return false
	case <-timer.C:
		return true
	}
}

func (h *cbMembership) canSkipMonitorFastPath(cas gocbcore.Cas, now time.Time) bool {
	return h.getInfo() != nil &&
		!h.forceRebalance.Load() &&
		cas != 0 &&
		cas == h.lastIndexCas &&
		(h.earliestExpiry.IsZero() || now.Before(h.earliestExpiry)) &&
		now.Sub(h.lastFullCheck) < effectiveMonitorInterval(h.membershipConfig)
}

func (h *cbMembership) monitor() {
	h.maybeFenceOnHeartbeatFailure(h.now())
	if h.heartbeatFenced.Load() {
		return
	}
	ctx, cancel := context.WithTimeout(h.baseCtx(), h.membershipConfig.Timeout)
	defer cancel()

	regGen := h.registerGen.Load()
	data, err := getDocumentFn(ctx, h.client.GetMetaAgent(), h.scopeName, h.collectionName, h.instanceAll)
	if err != nil {
		h.incErrorIfActive(&h.metricErrorMonitor)
		logger.Log.Error("error while monitor try to get index", "error", err)
		return
	}

	now := h.now()
	if h.canSkipMonitorFastPath(data.Cas, now) {
		return
	}

	all := map[string]Instance{}
	if err = sonic.Unmarshal(data.Value, &all); err != nil {
		h.incErrorIfActive(&h.metricErrorMonitor)
		logger.Log.Error("error while monitor try to unmarshal index", "error", err)
		return
	}

	filteredInstances, deadIDs, earliestExpiry := h.partitionInstances(all, now)

	pruned, ok := h.pruneDeadInstances(ctx, deadIDs, data.Cas)
	if !ok {
		return
	}
	if pruned {
		for _, id := range deadIDs {
			delete(h.peerSeen, id)
		}
	}

	if len(filteredInstances) == 0 {
		h.lastIndexCas = 0
		h.earliestExpiry = time.Time{}
		h.stageBarrierStateWithDeparture(nil, nil, 0, false, false, pruned)
		h.rebalanceAtGen(filteredInstances, regGen, pruned)
		return
	}

	h.lastFullCheck = now
	h.earliestExpiry = earliestExpiry
	if pruned {
		h.lastIndexCas = 0
	} else {
		h.lastIndexCas = data.Cas
	}

	fallbackStrategy := config.VBucketAssignmentConsistent
	if h.config != nil {
		fallbackStrategy = h.config.EffectiveAssignmentStrategy()
	}
	effectiveStrategy := negotiateCBAssignmentStrategy(filteredInstances, fallbackStrategy)
	memberIDs := sortedInstanceIDs(filteredInstances)
	epoch := computeCBTopologyEpoch(effectiveStrategy, filteredInstances)

	if h.isClusterChanged(filteredInstances) || h.getInfo() == nil || h.forceRebalance.Load() {
		if h.rebalanceAtGen(filteredInstances, regGen, pruned) {
			// Record departure timing on self-eviction without marking the unpublished
			// epoch as published or waking WaitAllReleased(oldEpoch) early.
			h.stageBarrierStateWithDeparture(filteredInstances, memberIDs, epoch, false, false, pruned)
			h.lastIndexCas = 0
		}
		return
	}
	curInfo := h.getInfo()
	h.stageBarrierStateWithDeparture(filteredInstances, memberIDs, epoch, curInfo != nil && curInfo.Epoch == epoch, true, pruned)
}

func (h *cbMembership) pruneDeadInstances(ctx context.Context, deadIDs []string, cas gocbcore.Cas) (bool, bool) {
	if len(deadIDs) == 0 {
		h.pruneCasRetries = 0
		return false, true
	}
	deleted, pruneErr := pruneDeadPathsWithCount(
		ctx, h.client.GetMetaAgent(), h.scopeName, h.collectionName, h.instanceAll, deadIDs, cas,
	)
	if deleted > 0 {
		h.metricDeadPruned.Add(int64(deleted))
	}
	if pruneErr != nil {
		if isCasMismatchErr(pruneErr) {
			// Another member refreshed its heartbeat or modified the membership doc;
			// abort pruning and re-read fresh state after jittered backoff to prevent
			// N-pod CAS retry storms.
			h.lastIndexCas = 0
			if h.waitPruneCasBackoff() {
				h.triggerMonitor()
			}
			return true, false
		}
		h.incErrorIfActive(&h.metricErrorPrune)
		logger.Log.Error("error while pruning dead instances", "error", pruneErr)
		return true, false
	}
	h.pruneCasRetries = 0
	return true, true
}

func (h *cbMembership) rebalance(instances []Instance) {
	h.rebalanceAtGen(instances, h.registerGen.Load(), false)
}

func (h *cbMembership) rebalanceAtGen(instances []Instance, regGen uint64, prunedDead bool) bool {
	selfOrder := 0
	selfID := string(h.id)
	var selfJoinTime int64

	for index, instance := range instances {
		if instanceIDString(instance) == selfID {
			selfOrder = index + 1
			selfJoinTime = instance.ClusterJoinTime
			break
		}
	}

	if selfOrder == 0 {
		logger.Log.Warn("cant find self in cluster, attempting re-registration", "self", selfID)
		h.forceRebalance.Store(true)
		h.publishFence()
		registered, err := h.reregisterSelfIfGen(regGen)
		if err != nil {
			logger.Log.Error("error while re-registering self after eviction", "self", selfID, "error", err)
			return true
		}
		if registered {
			h.metricSelfReregister.Add(1)
		}
		if h.consecutiveSelfMissing == 0 {
			h.triggerMonitor()
		}
		h.consecutiveSelfMissing++
		return true
	}

	h.consecutiveSelfMissing = 0
	fallbackStrategy := config.VBucketAssignmentConsistent
	if h.config != nil {
		fallbackStrategy = h.config.EffectiveAssignmentStrategy()
	}
	effectiveStrategy := negotiateCBAssignmentStrategy(instances, fallbackStrategy)
	memberIDs := sortedInstanceIDs(instances)
	epoch := computeCBTopologyEpoch(effectiveStrategy, instances)

	forced := h.forceRebalance.Swap(false)
	if selfJoinTime != 0 && h.lastPublishedJoinTime != 0 && selfJoinTime != h.lastPublishedJoinTime {
		forced = true
	}
	newInfo := &membership.Model{
		MemberNumber:       selfOrder,
		TotalMembers:       len(instances),
		MemberID:           selfID,
		MemberIDs:          memberIDs,
		Epoch:              epoch,
		AssignmentStrategy: effectiveStrategy,
		ForceFullRebalance: forced,
	}

	changed := forced || newInfo.IsChanged(h.getInfo())
	if changed {
		if selfJoinTime != 0 {
			h.lastPublishedJoinTime = selfJoinTime
		}
		// Stage barrier state before publishing so MarkReleased(newEpoch) sees it,
		// then publish info + EventBus synchronously (delivering ForceFullRebalance)
		// BEFORE marking publishedEpoch and waking WaitAllReleased(oldEpoch).
		h.stageBarrierStateWithDeparture(instances, memberIDs, epoch, false, false, prunedDead)
		h.setInfo(newInfo)
		logger.Log.Debug(
			"new info arrived for member",
			"memberNumber", newInfo.MemberNumber,
			"totalMembers", newInfo.TotalMembers,
			"strategy", newInfo.AssignmentStrategy,
			"epoch", newInfo.Epoch,
		)
		h.bus.Publish(helpers.MembershipChangedBusEventName, newInfo)
		h.markBarrierEpochPublished(epoch)
	} else {
		h.stageBarrierStateWithDeparture(instances, memberIDs, epoch, true, true, prunedDead)
	}

	h.lastActiveInstances = instances
	return false
}

func (h *cbMembership) isClusterChanged(currentActiveInstances []Instance) bool {
	return !slices.EqualFunc(h.lastActiveInstances, currentActiveInstances, func(a, b Instance) bool {
		return instanceIDString(a) == instanceIDString(b) &&
			a.ClusterJoinTime == b.ClusterJoinTime &&
			a.AssignmentStrategy == b.AssignmentStrategy
	})
}

func NewCBMembership(config *config.Dcp, client Client, bus EventBus.Bus) membership.Membership {
	couchbaseMetadataConfig := config.GetCouchbaseMetadata()
	ctx, cancel := context.WithCancel(context.Background())
	id := []byte(uuid.New().String())

	cbm := &cbMembership{
		infoChan:          make(chan struct{}),
		stopCh:            make(chan struct{}),
		triggerMonitorCh:  make(chan struct{}, 1),
		barrierCh:         make(chan struct{}),
		ctx:               ctx,
		cancel:            cancel,
		client:            client,
		id:                id,
		heartbeatPath:     buildHeartbeatPath(id),
		releasedEpochPath: buildSubdocPath(id, _releasedEpochPath),
		instanceAll:       []byte(helpers.Prefix + config.Dcp.Group.Name + ":" + _type + ":members"),
		bus:               bus,
		scopeName:         couchbaseMetadataConfig.Scope,
		collectionName:    couchbaseMetadataConfig.Collection,
		membershipConfig:  config.GetCouchbaseMembership(),
		config:            config,
	}

	cbm.register()

	err := bus.Subscribe(helpers.MembershipChangedBusEventName, cbm.membershipChangedListener)
	if err != nil {
		logger.Log.Error("error while subscribe membership changed event", "error", err)
		panic(err)
	}

	cbm.startHeartbeat()
	cbm.startMonitor()

	return cbm
}
