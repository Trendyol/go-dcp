package couchbase

import (
	"context"
	"errors"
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
	_type                          = "instance"
	_heartbeatPath                 = "heartbeatTime"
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
	lastFullCheck          time.Time
	scopeName              string
	collectionName         string
	lastActiveInstances    []Instance
	instanceAll            []byte
	id                     []byte
	heartbeatPath          []byte
	lastIndexCas           gocbcore.Cas
	earliestExpiryNano     int64
	consecutiveSelfMissing int
	metricDeadPruned       atomic.Int64
	metricSelfReregister   atomic.Int64
	metricErrorHeartbeat   atomic.Int64
	metricErrorMonitor     atomic.Int64
	metricErrorPrune       atomic.Int64
	metricErrorRegister    atomic.Int64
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
	ID              *string `json:"id,omitempty"`
	Type            string  `json:"type"`
	HeartbeatTime   int64   `json:"heartbeatTime"`
	ClusterJoinTime int64   `json:"clusterJoinTime"`
}

func buildHeartbeatPath(id []byte) []byte {
	path := make([]byte, 0, len(id)+1+len(_heartbeatPath))
	path = append(path, id...)
	path = append(path, '.')
	path = append(path, _heartbeatPath...)
	return path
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

func upperWaitLimitNanos(cfg *config.CouchbaseMembership) int64 {
	return cfg.HeartbeatInterval.Nanoseconds() + cfg.HeartbeatToleranceDuration.Nanoseconds()
}

func isHeartbeatAliveAt(heartbeatTime, nowNano, upperWaitLimit int64) bool {
	return nowNano-heartbeatTime < upperWaitLimit
}

func isBenignDeleteErr(err error) bool {
	if err == nil || errors.Is(err, errNilAgent) ||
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

func pruneDeadPaths(
	ctx context.Context,
	agent *gocbcore.Agent,
	scopeName string,
	collectionName string,
	docID []byte,
	deadIDs []string,
) error {
	if len(deadIDs) == 0 {
		return nil
	}

	deleteOne := func(id string) error {
		err := deletePathFn(ctx, agent, scopeName, collectionName, docID, []byte(id))
		if isBenignDeleteErr(err) {
			return nil
		}
		return err
	}

	if len(deadIDs) == 1 {
		return deleteOne(deadIDs[0])
	}

	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)
	for _, id := range deadIDs {
		wg.Add(1)
		go func(deadID string) {
			defer wg.Done()
			if err := deleteOne(deadID); err != nil {
				errMu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				errMu.Unlock()
			}
		}(id)
	}
	wg.Wait()
	return firstErr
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
	ctx, cancel := context.WithTimeout(h.baseCtx(), h.membershipConfig.Timeout)
	defer cancel()

	now := time.Now().UnixNano()

	if err := h.createIndex(ctx, now); err != nil {
		h.incErrorIfActive(&h.metricErrorRegister)
		logger.Log.Error("error register while create index", "error", err)
		return err
	}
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
	if !isBenignDeleteErr(err) {
		logger.Log.Warn("error while removing self from couchbase membership index on close", "error", err)
	}
}

func (h *cbMembership) createIndex(ctx context.Context, clusterJoinTime int64) error {
	id := string(h.id)

	instance := Instance{
		ID:              &id,
		Type:            _type,
		HeartbeatTime:   clusterJoinTime,
		ClusterJoinTime: clusterJoinTime,
	}
	payload, err := sonic.Marshal(instance)
	if err != nil {
		return err
	}

	return createPathFn(ctx, h.client.GetMetaAgent(), h.scopeName, h.collectionName, h.instanceAll, h.id, payload, memd.SubdocDocFlagMkDoc) //nolint:lll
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
	h.infoMu.Lock()
	h.info = model
	h.infoMu.Unlock()
	h.infoOnce.Do(func() {
		close(h.infoChan)
	})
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
	ctx, cancel := context.WithTimeout(h.baseCtx(), h.membershipConfig.Timeout)
	defer cancel()

	var buf [24]byte
	payload := strconv.AppendInt(buf[:0], time.Now().UnixNano(), 10)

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
			if regErr := h.registerSelf(); regErr != nil {
				logger.Log.Error("error while re-registering couchbase membership", "error", regErr)
			} else {
				h.metricSelfReregister.Add(1)
				h.triggerMonitor()
			}
			return
		}
		h.incErrorIfActive(&h.metricErrorHeartbeat)
		logger.Log.Error("error while heartbeat", "error", err)
		return
	}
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
	nowNano := time.Now().UnixNano()
	upperWaitLimit := upperWaitLimitNanos(h.membershipConfig)
	for id, inst := range all {
		if id != selfID && isHeartbeatAliveAt(inst.HeartbeatTime, nowNano, upperWaitLimit) {
			return true
		}
	}
	return false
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

func (h *cbMembership) partitionInstances(all map[string]Instance, nowNano int64) ([]Instance, []string, int64) {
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

	upperWaitLimit := upperWaitLimitNanos(h.membershipConfig)
	filteredInstances := make([]Instance, 0, len(ids))
	var deadIDs []string
	var earliestExpiry int64

	for _, id := range ids {
		instance := all[id]
		copyID := id
		instance.ID = &copyID

		if isHeartbeatAliveAt(instance.HeartbeatTime, nowNano, upperWaitLimit) {
			filteredInstances = append(filteredInstances, instance)
			exp := instance.HeartbeatTime + upperWaitLimit
			if earliestExpiry == 0 || exp < earliestExpiry {
				earliestExpiry = exp
			}
		} else {
			logger.Log.Info("instance is not alive", "id", id)
			deadIDs = append(deadIDs, id)
		}
	}

	return filteredInstances, deadIDs, earliestExpiry
}

func (h *cbMembership) monitor() {
	ctx, cancel := context.WithTimeout(h.baseCtx(), h.membershipConfig.Timeout)
	defer cancel()

	data, err := getDocumentFn(ctx, h.client.GetMetaAgent(), h.scopeName, h.collectionName, h.instanceAll)
	if err != nil {
		h.incErrorIfActive(&h.metricErrorMonitor)
		logger.Log.Error("error while monitor try to get index", "error", err)
		return
	}

	now := time.Now()
	nowNano := now.UnixNano()
	fullCheckInterval := effectiveMonitorInterval(h.membershipConfig)
	if h.getInfo() != nil &&
		data.Cas != 0 &&
		data.Cas == h.lastIndexCas &&
		nowNano < h.earliestExpiryNano &&
		now.Sub(h.lastFullCheck) < fullCheckInterval {
		return
	}

	all := map[string]Instance{}
	if err = sonic.Unmarshal(data.Value, &all); err != nil {
		h.incErrorIfActive(&h.metricErrorMonitor)
		logger.Log.Error("error while monitor try to unmarshal index", "error", err)
		return
	}

	filteredInstances, deadIDs, earliestExpiry := h.partitionInstances(all, nowNano)

	pruned := len(deadIDs) > 0
	if pruned {
		err = pruneDeadPaths(ctx, h.client.GetMetaAgent(), h.scopeName, h.collectionName, h.instanceAll, deadIDs)
		if err != nil {
			h.incErrorIfActive(&h.metricErrorPrune)
			logger.Log.Error("error while pruning dead instances", "error", err)
			return
		}
		h.metricDeadPruned.Add(int64(len(deadIDs)))
	}

	if len(filteredInstances) == 0 {
		h.lastIndexCas = 0
		h.earliestExpiryNano = 0
		h.rebalance(filteredInstances)
		return
	}

	h.lastFullCheck = now
	h.earliestExpiryNano = earliestExpiry
	if pruned {
		h.lastIndexCas = 0
	} else {
		h.lastIndexCas = data.Cas
	}

	if h.isClusterChanged(filteredInstances) || h.getInfo() == nil {
		if h.rebalance(filteredInstances) {
			h.lastIndexCas = 0
		}
	}
}

func (h *cbMembership) rebalance(instances []Instance) bool {
	selfOrder := 0
	selfID := string(h.id)

	for index, instance := range instances {
		if instanceIDString(instance) == selfID {
			selfOrder = index + 1
			break
		}
	}

	if selfOrder == 0 {
		logger.Log.Warn("cant find self in cluster, attempting re-registration", "self", selfID)
		if err := h.registerSelf(); err != nil {
			logger.Log.Error("error while re-registering self after eviction", "self", selfID, "error", err)
			return true
		}
		h.metricSelfReregister.Add(1)
		if h.consecutiveSelfMissing == 0 {
			h.triggerMonitor()
		}
		h.consecutiveSelfMissing++
		return true
	}

	h.consecutiveSelfMissing = 0
	newInfo := &membership.Model{
		MemberNumber: selfOrder,
		TotalMembers: len(instances),
	}

	if newInfo.IsChanged(h.getInfo()) {
		logger.Log.Debug("new info arrived for member", "memberNumber", newInfo.MemberNumber, "totalMembers", newInfo.TotalMembers)
		h.bus.Publish(helpers.MembershipChangedBusEventName, newInfo)
	}

	h.lastActiveInstances = instances
	return false
}

func (h *cbMembership) isClusterChanged(currentActiveInstances []Instance) bool {
	if len(h.lastActiveInstances) != len(currentActiveInstances) {
		return true
	}
	for i := range h.lastActiveInstances {
		if instanceIDString(h.lastActiveInstances[i]) != instanceIDString(currentActiveInstances[i]) {
			return true
		}
	}
	return false
}

func NewCBMembership(config *config.Dcp, client Client, bus EventBus.Bus) membership.Membership {
	couchbaseMetadataConfig := config.GetCouchbaseMetadata()
	ctx, cancel := context.WithCancel(context.Background())
	id := []byte(uuid.New().String())

	cbm := &cbMembership{
		infoChan:         make(chan struct{}),
		stopCh:           make(chan struct{}),
		triggerMonitorCh: make(chan struct{}, 1),
		ctx:              ctx,
		cancel:           cancel,
		client:           client,
		id:               id,
		heartbeatPath:    buildHeartbeatPath(id),
		instanceAll:      []byte(helpers.Prefix + config.Dcp.Group.Name + ":" + _type + ":members"),
		bus:              bus,
		scopeName:        couchbaseMetadataConfig.Scope,
		collectionName:   couchbaseMetadataConfig.Collection,
		membershipConfig: config.GetCouchbaseMembership(),
		config:           config,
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
