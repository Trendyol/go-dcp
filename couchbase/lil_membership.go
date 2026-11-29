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

	<-h.infoChan
	return h.getInfo()
}

func (h *lilCbMembership) register() {
	ctx, cancel := context.WithTimeout(context.Background(), h.membershipConfig.Timeout)
	defer cancel()

	now := time.Now().UnixNano()

	err := h.createIndex(ctx, now)
	if err != nil {
		logger.Log.Error("error register while create index", "error", err)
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
	payload, _ := sonic.Marshal(instance)

	return createPathFn(ctx, h.client.GetMetaAgent(), h.scopeName, h.collectionName, h.instanceAll, h.id, payload, memd.SubdocDocFlagMkDoc) //nolint:lll
}

func (h *lilCbMembership) Close() {
	err := h.bus.Unsubscribe(helpers.MembershipChangedBusEventName, h.membershipChangedListener)
	if err != nil {
		logger.Log.Error("error while unsubscribe", "error", err)
	}

	h.stopOnce.Do(func() {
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
	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		ticker := time.NewTicker(h.membershipConfig.HeartbeatInterval)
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
	ctx, cancel := context.WithTimeout(context.Background(), h.membershipConfig.Timeout)
	defer cancel()

	now := time.Now().UnixNano()

	payload, _ := sonic.Marshal(now)

	heartbeatPath := make([]byte, 0, len(h.id)+1+len(_heartbeatPath))
	heartbeatPath = append(heartbeatPath, h.id...)
	heartbeatPath = append(heartbeatPath, '.')
	heartbeatPath = append(heartbeatPath, _heartbeatPath...)

	err := createPathFn(
		ctx, h.client.GetMetaAgent(),
		h.scopeName, h.collectionName, h.instanceAll, heartbeatPath, payload, memd.SubdocDocFlagMkDoc,
	)
	if err != nil {
		logger.Log.Error("error while heartbeat", "error", err)
		return
	}
}

func (h *lilCbMembership) startMonitor() {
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

		ticker := time.NewTicker(h.membershipConfig.MonitorInterval)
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

//nolint:funlen
func (h *lilCbMembership) monitor() {
	ctx, cancel := context.WithTimeout(context.Background(), h.membershipConfig.Timeout)
	defer cancel()

	data, err := getDocumentFn(ctx, h.client.GetMetaAgent(), h.scopeName, h.collectionName, h.instanceAll)
	if err != nil {
		logger.Log.Error("error while monitor try to get index", "error", err)
		return
	}

	all := map[string]Instance{}

	err = sonic.Unmarshal(data.Value, &all)
	if err != nil {
		logger.Log.Error("error while monitor try to unmarshal index", "error", err)
		return
	}

	ids := make([]string, 0, len(all))

	for k := range all {
		ids = append(ids, k)
	}
	sort.SliceStable(ids, func(i, j int) bool {
		return all[ids[i]].ClusterJoinTime < all[ids[j]].ClusterJoinTime
	})

	instances := make([]*Instance, len(ids))

	for i, id := range ids {
		instance, ok := all[id]
		if !ok {
			logger.Log.Error("error while monitor instance", "id", id, "error", err)
			panic(err)
		}

		if h.isAlive(instance.HeartbeatTime) {
			instances[i] = &instance
		} else {
			logger.Log.Info("instance is not alive", "id", instance.ID)
		}
	}

	var filteredInstances []Instance
	for _, instance := range instances {
		if instance != nil {
			filteredInstances = append(filteredInstances, *instance)
		}
	}

	if h.isClusterChanged(filteredInstances) {
		err = h.updateIndex(ctx, filteredInstances, data.Cas)
		if err == nil {
			h.rebalance(filteredInstances)
		} else {
			if errors.Is(err, gocbcore.ErrCasMismatch) {
				logger.Log.Debug("cannot update instances: cas mismatch")
				h.monitor()
			} else {
				logger.Log.Error("error while update instances", "error", err)
			}
		}
	}
}

func (h *lilCbMembership) updateIndex(ctx context.Context, instances []Instance, cas gocbcore.Cas) error {
	all := map[string]Instance{}

	for _, instance := range instances {
		all[*instance.ID] = instance
	}

	payload, _ := sonic.Marshal(all)

	err := updateDocumentFn(ctx, h.client.GetMetaAgent(), h.scopeName, h.collectionName, h.instanceAll, payload, 0, &cas)
	if err != nil {
		return err
	}
	return nil
}

func (h *lilCbMembership) rebalance(instances []Instance) {
	selfOrder := 0

	for index, instance := range instances {
		if *instance.ID == string(h.id) {
			selfOrder = index + 1
			break
		}
	}

	if selfOrder == 0 {
		err := errors.New("cant find self in cluster")
		logger.Log.Error("error while rebalance", "self", string(h.id), "error", err)
		panic(err)
	} else {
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
}

func (h *lilCbMembership) isClusterChanged(currentActiveInstances []Instance) bool {
	if len(h.lastActiveInstances) != len(currentActiveInstances) {
		return true
	}

	for i := range h.lastActiveInstances {
		if *h.lastActiveInstances[i].ID != *currentActiveInstances[i].ID {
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

	lcbm := &lilCbMembership{
		infoChan:         make(chan struct{}),
		stopCh:           make(chan struct{}),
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

	lcbm.startHeartbeat()
	lcbm.startMonitor()

	err := bus.SubscribeAsync(helpers.MembershipChangedBusEventName, lcbm.membershipChangedListener, true)
	if err != nil {
		logger.Log.Error("error while subscribe membership changed event", "error", err)
		panic(err)
	}

	return lcbm
}
