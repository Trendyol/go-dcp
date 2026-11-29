package couchbase

import (
	"bytes"
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/bytedance/sonic"

	"github.com/asaskevich/EventBus"

	"github.com/Trendyol/go-dcp/config"

	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/membership"

	"github.com/google/uuid"

	"github.com/couchbase/gocbcore/v10"
	"github.com/couchbase/gocbcore/v10/memd"
)

type cbMembership struct {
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
	clusterJoinTime     int64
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

	<-h.infoChan
	return h.getInfo()
}

func (h *cbMembership) register() {
	ctx, cancel := context.WithTimeout(context.Background(), h.membershipConfig.Timeout)
	defer cancel()

	now := time.Now().UnixNano()

	err := h.createIndex(ctx, now)
	if err != nil {
		logger.Log.Error("error while create index", "error", err)
		panic(err)
	}

	h.clusterJoinTime = now

	instance := Instance{
		Type:            _type,
		HeartbeatTime:   now,
		ClusterJoinTime: now,
	}

	payload, _ := sonic.Marshal(instance)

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

		if err == nil {
			err = updateDocumentFn(ctx, h.client.GetMetaAgent(), h.scopeName, h.collectionName, h.id, payload, h.membershipConfig.ExpirySeconds, nil) //nolint:lll
		}
	}

	if err != nil {
		logger.Log.Error("error while register", "error", err)
		panic(err)
	}
}

func (h *cbMembership) createIndex(ctx context.Context, clusterJoinTime int64) error {
	payload, _ := sonic.Marshal(clusterJoinTime)

	var path bytes.Buffer
	path.WriteByte('`')
	path.Write(h.id)
	path.WriteByte('`')

	return createPathFn(ctx, h.client.GetMetaAgent(), h.scopeName, h.collectionName, h.instanceAll, path.Bytes(), payload, memd.SubdocDocFlagMkDoc) //nolint:lll
}

func (h *cbMembership) isClusterChanged(currentActiveInstances []Instance) bool {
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

func (h *cbMembership) heartbeat() {
	ctx, cancel := context.WithTimeout(context.Background(), h.membershipConfig.Timeout)
	defer cancel()

	instance := &Instance{
		Type:            _type,
		HeartbeatTime:   time.Now().UnixNano(),
		ClusterJoinTime: h.clusterJoinTime,
	}

	payload, _ := sonic.Marshal(instance)

	err := updateDocumentFn(ctx, h.client.GetMetaAgent(), h.scopeName, h.collectionName, h.id, payload, h.membershipConfig.ExpirySeconds, nil) //nolint:lll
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

//nolint:funlen
func (h *cbMembership) monitor() {
	ctx, cancel := context.WithTimeout(context.Background(), h.membershipConfig.Timeout)
	defer cancel()

	data, err := getDocumentFn(ctx, h.client.GetMetaAgent(), h.scopeName, h.collectionName, h.instanceAll)
	if err != nil {
		logger.Log.Error("error while monitor try to get index", "error", err)
		return
	}

	all := map[string]int64{}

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
		return all[ids[i]] < all[ids[j]]
	})

	instances := make([]*Instance, len(ids))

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
				} else {
					logger.Log.Error("error while monitor try to get instance", "error", err)
					panic(err)
				}
			}

			copyID := id
			instance := &Instance{ID: &copyID}
			err = sonic.Unmarshal(doc.Value, instance)
			if err != nil {
				logger.Log.Error("error while monitor try to unmarshal instance", "instance", string(doc.Value), "error", err)
				panic(err)
			}

			if h.isAlive(instance.HeartbeatTime) {
				instances[i] = instance
			} else {
				logger.Log.Info("instance is not alive", "id", instance.ID)
			}
		}(i, id)
	}
	wg.Wait()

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

func (h *cbMembership) updateIndex(ctx context.Context, instances []Instance, cas gocbcore.Cas) error {
	all := map[string]int64{}

	for _, instance := range instances {
		all[*instance.ID] = instance.ClusterJoinTime
	}

	payload, _ := sonic.Marshal(all)

	err := updateDocumentFn(ctx, h.client.GetMetaAgent(), h.scopeName, h.collectionName, h.instanceAll, payload, 0, &cas)
	if err != nil {
		return err
	}
	return nil
}

func (h *cbMembership) rebalance(instances []Instance) {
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

func (h *cbMembership) startHeartbeat() {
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

func (h *cbMembership) startMonitor() {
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

func (h *cbMembership) Close() {
	err := h.bus.Unsubscribe(helpers.MembershipChangedBusEventName, h.membershipChangedListener)
	if err != nil {
		logger.Log.Error("error while unsubscribe", "error", err)
	}

	h.stopOnce.Do(func() {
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

	cbm := &cbMembership{
		infoChan:         make(chan struct{}),
		stopCh:           make(chan struct{}),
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

	cbm.startHeartbeat()
	cbm.startMonitor()

	err := bus.SubscribeAsync(helpers.MembershipChangedBusEventName, cbm.membershipChangedListener, true)
	if err != nil {
		logger.Log.Error("error while subscribe membership changed event", "error", err)
		panic(err)
	}

	return cbm
}
