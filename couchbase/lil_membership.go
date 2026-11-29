package couchbase

import (
	"context"
	"errors"
	"sort"
	"sync"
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

type lilCbMembership struct {
	client              Client
	bus                 EventBus.Bus
	membershipConfig    *config.CouchbaseMembership
	infoChan            chan struct{}
	stopCh              chan struct{}
	ctx                 context.Context
	cancel              context.CancelFunc
	config              *config.Dcp
	info                *membership.Model
	scopeName           string
	collectionName      string
	lastActiveInstances []Instance
	instanceAll         []byte
	id                  []byte
	infoMu              sync.RWMutex
	wg                  sync.WaitGroup
	infoOnce            sync.Once
	stopOnce            sync.Once
}

const (
	_heartbeatPath = "heartbeatTime"
)

func (h *lilCbMembership) getInfo() *membership.Model {
	h.infoMu.RLock()
	info := h.info
	h.infoMu.RUnlock()
	return info
}

func (h *lilCbMembership) GetInfo() *membership.Model {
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

func (h *lilCbMembership) baseCtx() context.Context {
	if h.ctx != nil {
		return h.ctx
	}
	return context.Background()
}

func (h *lilCbMembership) registerSelf() error {
	ctx, cancel := context.WithTimeout(h.baseCtx(), h.membershipConfig.Timeout)
	defer cancel()

	now := time.Now().UnixNano()

	err := h.createIndex(ctx, now)
	if err != nil {
		logger.Log.Error("error register while create index", "error", err)
		return err
	}
	return nil
}

func (h *lilCbMembership) register() {
	if err := h.registerSelf(); err != nil {
		panic(err)
	}
}

func (h *lilCbMembership) createIndex(ctx context.Context, clusterJoinTime int64) error {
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

func (h *lilCbMembership) Close() {
	err := h.bus.Unsubscribe(helpers.MembershipChangedBusEventName, h.membershipChangedListener)
	if err != nil {
		logger.Log.Error("error while unsubscribe", "error", err)
	}

	h.stopOnce.Do(func() {
		if h.cancel != nil {
			h.cancel()
		}
		close(h.stopCh)
	})
	h.wg.Wait()
}

func (h *lilCbMembership) membershipChangedListener(model *membership.Model) {
	h.infoMu.Lock()
	h.info = model
	h.infoMu.Unlock()
	h.infoOnce.Do(func() {
		close(h.infoChan)
	})
}

func (h *lilCbMembership) startHeartbeat() {
	interval := h.membershipConfig.HeartbeatInterval
	if interval <= 0 {
		interval = 10 * time.Second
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

func (h *lilCbMembership) heartbeat() {
	ctx, cancel := context.WithTimeout(h.baseCtx(), h.membershipConfig.Timeout)
	defer cancel()

	now := time.Now().UnixNano()

	payload, err := sonic.Marshal(now)
	if err != nil {
		logger.Log.Error("error while marshal heartbeat", "error", err)
		return
	}

	heartbeatPath := make([]byte, 0, len(h.id)+1+len(_heartbeatPath))
	heartbeatPath = append(heartbeatPath, h.id...)
	heartbeatPath = append(heartbeatPath, '.')
	heartbeatPath = append(heartbeatPath, _heartbeatPath...)

	err = createPathFn(
		ctx, h.client.GetMetaAgent(),
		h.scopeName, h.collectionName, h.instanceAll, heartbeatPath, payload, memd.SubdocDocFlagMkDoc,
	)
	if err != nil {
		if isCheckpointNotFoundErr(err) {
			if regErr := h.registerSelf(); regErr != nil {
				logger.Log.Error("error while re-registering lil membership", "error", regErr)
			}
			return
		}
		logger.Log.Error("error while heartbeat", "error", err)
		return
	}
}

func (h *lilCbMembership) startMonitor() {
	interval := h.membershipConfig.MonitorInterval
	if interval <= 0 {
		interval = 30 * time.Second
	}

	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		logger.Log.Info("lil couchbase membership will start", "delay", h.config.Dcp.Group.Membership.RebalanceDelay)
		delayTimer := time.NewTimer(h.config.Dcp.Group.Membership.RebalanceDelay)
		select {
		case <-h.stopCh:
			delayTimer.Stop()
			return
		case <-delayTimer.C:
		}

		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			h.monitor()
			select {
			case <-h.stopCh:
				return
			case <-ticker.C:
			}
		}
	}()
}

func (h *lilCbMembership) monitor() {
	for attempt := 0; attempt < maxMembershipCasRetries; attempt++ {
		if attempt > 0 {
			timer := time.NewTimer(casRetryBackoff(attempt))
			select {
			case <-h.stopCh:
				timer.Stop()
				return
			case <-timer.C:
			}
		}

		if !h.monitorOnce() {
			return
		}
	}
	logger.Log.Warn("exceeded max cas retry attempts in lil couchbase membership monitor", "attempts", maxMembershipCasRetries)
}

func (h *lilCbMembership) monitorOnce() bool {
	ctx, cancel := context.WithTimeout(h.baseCtx(), h.membershipConfig.Timeout)
	defer cancel()

	data, err := getDocumentFn(ctx, h.client.GetMetaAgent(), h.scopeName, h.collectionName, h.instanceAll)
	if err != nil {
		logger.Log.Error("error while monitor try to get index", "error", err)
		return false
	}

	all := map[string]Instance{}
	if err = sonic.Unmarshal(data.Value, &all); err != nil {
		logger.Log.Error("error while monitor try to unmarshal index", "error", err)
		return false
	}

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

	filteredInstances := make([]Instance, 0, len(ids))
	for _, id := range ids {
		instance := all[id]
		copyID := id
		instance.ID = &copyID

		if h.isAlive(instance.HeartbeatTime) {
			filteredInstances = append(filteredInstances, instance)
		} else {
			logger.Log.Info("instance is not alive", "id", id)
		}
	}

	if len(filteredInstances) == 0 {
		h.rebalance(filteredInstances)
		return false
	}

	if h.isClusterChanged(filteredInstances) {
		if len(filteredInstances) != len(all) {
			err = h.updateIndex(ctx, filteredInstances, data.Cas)
			if err != nil {
				if errors.Is(err, gocbcore.ErrCasMismatch) {
					logger.Log.Debug("cannot update instances: cas mismatch")
					return true
				}
				logger.Log.Error("error while update instances", "error", err)
				return false
			}
		}
		h.rebalance(filteredInstances)
	}
	return false
}

func (h *lilCbMembership) updateIndex(ctx context.Context, instances []Instance, cas gocbcore.Cas) error {
	all := map[string]Instance{}

	for _, instance := range instances {
		if id := instanceIDString(instance); id != "" {
			all[id] = instance
		}
	}

	payload, err := sonic.Marshal(all)
	if err != nil {
		return err
	}

	return updateDocumentFn(ctx, h.client.GetMetaAgent(), h.scopeName, h.collectionName, h.instanceAll, payload, 0, &cas)
}

func (h *lilCbMembership) rebalance(instances []Instance) {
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
		}
		return
	}

	newInfo := &membership.Model{
		MemberNumber: selfOrder,
		TotalMembers: len(instances),
	}

	if newInfo.IsChanged(h.getInfo()) {
		logger.Log.Debug("new info arrived for member", "memberNumber", newInfo.MemberNumber, "totalMembers", newInfo.TotalMembers)

		h.bus.Publish(helpers.MembershipChangedBusEventName, newInfo)
	}

	h.lastActiveInstances = instances
}

func (h *lilCbMembership) isClusterChanged(currentActiveInstances []Instance) bool {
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

func (h *lilCbMembership) isAlive(heartbeatTime int64) bool {
	upperWaitLimit := h.membershipConfig.HeartbeatInterval.Nanoseconds() + h.membershipConfig.HeartbeatToleranceDuration.Nanoseconds()
	passedTimeSinceLastHeartbeat := time.Now().UnixNano() - heartbeatTime
	logger.Log.Debug(
		"heartbeat age",
		"passedSeconds", passedTimeSinceLastHeartbeat/1000000000,
		"upperWaitLimitSeconds", upperWaitLimit/1000000000,
	)
	return passedTimeSinceLastHeartbeat < upperWaitLimit
}

func NewLilCBMembership(config *config.Dcp, client Client, bus EventBus.Bus) membership.Membership {
	couchbaseMetadataConfig := config.GetCouchbaseMetadata()
	ctx, cancel := context.WithCancel(context.Background())

	lcbm := &lilCbMembership{
		infoChan:         make(chan struct{}),
		stopCh:           make(chan struct{}),
		ctx:              ctx,
		cancel:           cancel,
		client:           client,
		id:               []byte(uuid.New().String()),
		instanceAll:      []byte(helpers.Prefix + config.Dcp.Group.Name + ":" + _type + ":lil"),
		bus:              bus,
		scopeName:        couchbaseMetadataConfig.Scope,
		collectionName:   couchbaseMetadataConfig.Collection,
		membershipConfig: config.GetCouchbaseMembership(),
		config:           config,
	}

	lcbm.register()

	err := bus.Subscribe(helpers.MembershipChangedBusEventName, lcbm.membershipChangedListener)
	if err != nil {
		logger.Log.Error("error while subscribe membership changed event", "error", err)
		panic(err)
	}

	lcbm.startHeartbeat()
	lcbm.startMonitor()

	return lcbm
}
