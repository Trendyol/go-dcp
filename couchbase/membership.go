package couchbase

import (
	"bytes"
	"context"
	"errors"
	"math/rand/v2"
	"sort"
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

const maxMembershipCasRetries = 10

type cbMembership struct {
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
	clusterJoinTime     atomic.Int64
	infoMu              sync.RWMutex
	wg                  sync.WaitGroup
	infoOnce            sync.Once
	stopOnce            sync.Once
}

type Instance struct {
	ID              *string `json:"id,omitempty"`
	Type            string  `json:"type"`
	HeartbeatTime   int64   `json:"heartbeatTime"`
	ClusterJoinTime int64   `json:"clusterJoinTime"`
}

const (
	_type = "instance"
)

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

func (h *cbMembership) registerSelf() error {
	ctx, cancel := context.WithTimeout(h.baseCtx(), h.membershipConfig.Timeout)
	defer cancel()

	now := time.Now().UnixNano()

	if err := h.createIndex(ctx, now); err != nil {
		logger.Log.Error("error while create index", "error", err)
		return err
	}

	h.clusterJoinTime.Store(now)

	instance := Instance{
		Type:            _type,
		HeartbeatTime:   now,
		ClusterJoinTime: now,
	}

	payload, err := sonic.Marshal(instance)
	if err != nil {
		return err
	}

	err = updateDocumentFn(ctx, h.client.GetMetaAgent(), h.scopeName, h.collectionName, h.id, payload, h.membershipConfig.ExpirySeconds, nil) //nolint:lll

	var kvErr *gocbcore.KeyValueError
	if err != nil && errors.As(err, &kvErr) && kvErr.StatusCode == memd.StatusKeyNotFound {
		err = createDocumentFn(
			ctx,
			h.client.GetMetaAgent(),
			h.scopeName,
			h.collectionName,
			h.id,
			payload,
			helpers.JSONFlags,
			h.membershipConfig.ExpirySeconds,
		)
	}

	if err != nil {
		logger.Log.Error("error while register", "error", err)
		return err
	}
	return nil
}

func (h *cbMembership) register() {
	if err := h.registerSelf(); err != nil {
		panic(err)
	}
}

func (h *cbMembership) createIndex(ctx context.Context, clusterJoinTime int64) error {
	payload, err := sonic.Marshal(clusterJoinTime)
	if err != nil {
		return err
	}

	var path bytes.Buffer
	path.WriteByte('`')
	path.Write(h.id)
	path.WriteByte('`')

	return createPathFn(ctx, h.client.GetMetaAgent(), h.scopeName, h.collectionName, h.instanceAll, path.Bytes(), payload, memd.SubdocDocFlagMkDoc) //nolint:lll
}

func instanceIDString(inst Instance) string {
	if inst.ID == nil {
		return ""
	}
	return *inst.ID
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

func (h *cbMembership) heartbeat() {
	ctx, cancel := context.WithTimeout(h.baseCtx(), h.membershipConfig.Timeout)
	defer cancel()

	instance := &Instance{
		Type:            _type,
		HeartbeatTime:   time.Now().UnixNano(),
		ClusterJoinTime: h.clusterJoinTime.Load(),
	}

	payload, err := sonic.Marshal(instance)
	if err != nil {
		logger.Log.Error("error while marshal heartbeat", "error", err)
		return
	}

	err = updateDocumentFn(ctx, h.client.GetMetaAgent(), h.scopeName, h.collectionName, h.id, payload, h.membershipConfig.ExpirySeconds, nil) //nolint:lll
	var kvErr *gocbcore.KeyValueError
	if err != nil && errors.As(err, &kvErr) && kvErr.StatusCode == memd.StatusKeyNotFound {
		// Document expired during transient outage; recreate and re-index self.
		if regErr := h.registerSelf(); regErr != nil {
			logger.Log.Error("error while re-registering expired membership doc", "error", regErr)
		}
		return
	}
	if err != nil {
		logger.Log.Error("error while heartbeat", "error", err)
		return
	}
}

func (h *cbMembership) isAlive(heartbeatTime int64) bool {
	upperWaitLimit := h.membershipConfig.HeartbeatInterval.Nanoseconds() + h.membershipConfig.HeartbeatToleranceDuration.Nanoseconds()
	passedTimeSinceLastHeartbeat := time.Now().UnixNano() - heartbeatTime
	logger.Log.Debug(
		"heartbeat age",
		"passedSeconds", passedTimeSinceLastHeartbeat/1000000000,
		"upperWaitLimitSeconds", upperWaitLimit/1000000000,
	)
	return passedTimeSinceLastHeartbeat < upperWaitLimit
}

func casRetryBackoff(attempt int) time.Duration {
	base := time.Duration(attempt) * 15 * time.Millisecond
	jitter := time.Duration(rand.IntN(25)) * time.Millisecond
	return base + jitter
}

func (h *cbMembership) monitor() {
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
	logger.Log.Warn("exceeded max cas retry attempts in couchbase membership monitor", "attempts", maxMembershipCasRetries)
}

func (h *cbMembership) fetchActiveInstances(ctx context.Context, ids []string) ([]Instance, bool) {
	instances := make([]*Instance, len(ids))
	var fetchFailed bool
	var failMu sync.Mutex

	var wg sync.WaitGroup
	for i, id := range ids {
		wg.Add(1)
		go func(i int, id string) {
			defer wg.Done()
			doc, err := getDocumentFn(ctx, h.client.GetMetaAgent(), h.scopeName, h.collectionName, []byte(id))
			var kvErr *gocbcore.KeyValueError
			if err != nil {
				if errors.As(err, &kvErr) && kvErr.StatusCode == memd.StatusKeyNotFound {
					logger.Log.Debug("instance no longer available", "id", id)
					return
				}
				logger.Log.Error("error while monitor try to get instance", "id", id, "error", err)
				failMu.Lock()
				fetchFailed = true
				failMu.Unlock()
				return
			}

			instance := &Instance{}
			if err = sonic.Unmarshal(doc.Value, instance); err != nil {
				logger.Log.Error("error while monitor try to unmarshal instance", "id", id, "error", err)
				return
			}
			copyID := id
			instance.ID = &copyID

			if h.isAlive(instance.HeartbeatTime) {
				instances[i] = instance
			} else {
				logger.Log.Info("instance is not alive", "id", id)
			}
		}(i, id)
	}
	wg.Wait()

	if fetchFailed {
		return nil, false
	}

	filteredInstances := make([]Instance, 0, len(instances))
	for _, instance := range instances {
		if instance != nil {
			filteredInstances = append(filteredInstances, *instance)
		}
	}
	return filteredInstances, true
}

func (h *cbMembership) monitorOnce() bool {
	ctx, cancel := context.WithTimeout(h.baseCtx(), h.membershipConfig.Timeout)
	defer cancel()

	data, err := getDocumentFn(ctx, h.client.GetMetaAgent(), h.scopeName, h.collectionName, h.instanceAll)
	if err != nil {
		logger.Log.Error("error while monitor try to get index", "error", err)
		return false
	}

	all := map[string]int64{}
	if err = sonic.Unmarshal(data.Value, &all); err != nil {
		logger.Log.Error("error while monitor try to unmarshal index", "error", err)
		return false
	}

	ids := make([]string, 0, len(all))
	for k := range all {
		ids = append(ids, k)
	}
	sort.SliceStable(ids, func(i, j int) bool {
		if all[ids[i]] == all[ids[j]] {
			return ids[i] < ids[j]
		}
		return all[ids[i]] < all[ids[j]]
	})

	filteredInstances, ok := h.fetchActiveInstances(ctx, ids)
	if !ok {
		return false
	}

	if len(filteredInstances) == 0 {
		h.rebalance(filteredInstances)
		return false
	}

	if h.isClusterChanged(filteredInstances) {
		// Only write back instanceAll when dead/missing entries actually need pruning;
		// avoids needless CAS contention across all pods when every entry in all is alive.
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

func (h *cbMembership) updateIndex(ctx context.Context, instances []Instance, cas gocbcore.Cas) error {
	all := map[string]int64{}

	for _, instance := range instances {
		if id := instanceIDString(instance); id != "" {
			all[id] = instance.ClusterJoinTime
		}
	}

	payload, err := sonic.Marshal(all)
	if err != nil {
		return err
	}

	return updateDocumentFn(ctx, h.client.GetMetaAgent(), h.scopeName, h.collectionName, h.instanceAll, payload, 0, &cas)
}

func (h *cbMembership) rebalance(instances []Instance) {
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

func (h *cbMembership) startHeartbeat() {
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

func (h *cbMembership) startMonitor() {
	interval := h.membershipConfig.MonitorInterval
	if interval <= 0 {
		interval = 30 * time.Second
	}

	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		logger.Log.Info("couchbase membership will start", "delay", h.config.Dcp.Group.Membership.RebalanceDelay)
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

func (h *cbMembership) Close() {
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

func (h *cbMembership) membershipChangedListener(model *membership.Model) {
	h.infoMu.Lock()
	h.info = model
	h.infoMu.Unlock()
	h.infoOnce.Do(func() {
		close(h.infoChan)
	})
}

func NewCBMembership(config *config.Dcp, client Client, bus EventBus.Bus) membership.Membership {
	couchbaseMetadataConfig := config.GetCouchbaseMetadata()
	ctx, cancel := context.WithCancel(context.Background())

	cbm := &cbMembership{
		infoChan:         make(chan struct{}),
		stopCh:           make(chan struct{}),
		ctx:              ctx,
		cancel:           cancel,
		client:           client,
		id:               []byte(helpers.Prefix + config.Dcp.Group.Name + ":" + _type + ":" + uuid.New().String()),
		instanceAll:      []byte(helpers.Prefix + config.Dcp.Group.Name + ":" + _type + ":all"),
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
