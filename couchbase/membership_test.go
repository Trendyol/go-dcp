package couchbase

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/membership"
	"github.com/Trendyol/go-dcp/models"
	"github.com/asaskevich/EventBus"
	"github.com/bytedance/sonic"
	"github.com/couchbase/gocbcore/v10"
	"github.com/couchbase/gocbcore/v10/memd"
)

func newFastMembershipConfig() *config.Dcp {
	return &config.Dcp{
		Metadata: config.Metadata{Type: config.MetadataTypeCouchbase},
		Dcp: config.ExternalDcp{
			Group: config.DCPGroup{
				Name: "test-grp",
				Membership: config.DCPGroupMembership{
					RebalanceDelay: 10 * time.Millisecond,
					Config: map[string]string{
						config.CouchbaseMembershipExpirySecondsConfig:      "60",
						config.CouchbaseMembershipHeartbeatIntervalConfig:  "15ms",
						config.CouchbaseMembershipHeartbeatToleranceConfig: "50ms",
						config.CouchbaseMembershipMonitorIntervalConfig:    "15ms",
						config.CouchbaseMembershipTimeoutConfig:            "1s",
					},
				},
			},
		},
	}
}

type cbMembershipStore struct {
	mu     sync.Mutex
	allMap map[string]Instance
	cas    atomic.Uint64
}

func (s *cbMembershipStore) createPath(path, value []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := string(path)
	if strings.HasSuffix(p, "."+_heartbeatPath) {
		id := strings.TrimSuffix(p, "."+_heartbeatPath)
		inst, ok := s.allMap[id]
		if !ok {
			return &gocbcore.KeyValueError{StatusCode: memd.StatusSubDocPathNotFound}
		}
		var hb int64
		_ = sonic.Unmarshal(value, &hb)
		inst.HeartbeatTime = hb
		s.allMap[id] = inst
		s.cas.Add(1)
		return nil
	}
	if strings.HasSuffix(p, "."+_releasedEpochPath) {
		id := strings.TrimSuffix(p, "."+_releasedEpochPath)
		inst, ok := s.allMap[id]
		if !ok {
			return &gocbcore.KeyValueError{StatusCode: memd.StatusSubDocPathNotFound}
		}
		var ep uint64
		_ = sonic.Unmarshal(value, &ep)
		inst.ReleasedEpoch = ep
		s.allMap[id] = inst
		s.cas.Add(1)
		return nil
	}
	var inst Instance
	_ = sonic.Unmarshal(value, &inst)
	s.allMap[p] = inst
	s.cas.Add(1)
	return nil
}

func (s *cbMembershipStore) deletePath(path []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := string(path)
	if _, ok := s.allMap[p]; !ok {
		return &gocbcore.KeyValueError{StatusCode: memd.StatusSubDocPathNotFound}
	}
	delete(s.allMap, p)
	s.cas.Add(1)
	return nil
}

func (s *cbMembershipStore) deletePathsWithCas(paths []string, cas gocbcore.Cas) (gocbcore.Cas, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cas != 0 && gocbcore.Cas(s.cas.Load()) != cas {
		return 0, gocbcore.ErrCasMismatch
	}
	for _, p := range paths {
		if _, ok := s.allMap[p]; !ok {
			return 0, &gocbcore.KeyValueError{StatusCode: memd.StatusSubDocPathNotFound}
		}
	}
	for _, p := range paths {
		delete(s.allMap, p)
	}
	return gocbcore.Cas(s.cas.Add(1)), nil
}

func setupCBMembershipDocOps(t *testing.T) *cbMembershipStore {
	t.Helper()
	deadID := "dead-peer"
	s := &cbMembershipStore{
		allMap: map[string]Instance{
			deadID: {ID: &deadID, Type: _type, HeartbeatTime: 1, ClusterJoinTime: 1},
		},
	}
	s.cas.Store(1)

	createPathFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, path, value []byte, _ memd.SubdocDocFlag) error {
		return s.createPath(path, value)
	}
	deletePathFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, path []byte) error {
		return s.deletePath(path)
	}
	deletePathsWithCasFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, paths []string, cas gocbcore.Cas) (gocbcore.Cas, error) {
		return s.deletePathsWithCas(paths, cas)
	}
	getDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte) (*gocbcore.GetResult, error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		b, _ := sonic.Marshal(s.allMap)
		return &gocbcore.GetResult{Value: b, Cas: gocbcore.Cas(s.cas.Load())}, nil
	}
	return s
}

func TestCBMembership_LifecycleAndRebalance(t *testing.T) {
	restoreDocOps(t)
	store := setupCBMembershipDocOps(t)

	bus := EventBus.New()
	cfg := newFastMembershipConfig()
	m := NewCBMembership(cfg, &mockClient{}, bus)

	deadline := time.Now().Add(2 * time.Second)
	for {
		info := m.GetInfo()
		if info != nil && info.MemberNumber == 1 && info.TotalMembers == 1 {
			break
		}
		if time.Now().After(deadline) {
			m.Close()
			t.Fatalf("timed out waiting for dead peer prune and 1/1 topology, got %+v", info)
		}
		time.Sleep(10 * time.Millisecond)
	}

	if got := m.GetInfo(); got.MemberNumber != 1 {
		t.Fatalf("cached GetInfo = %+v", got)
	}
	m.Close()
	m.Close()

	// Verify dead peer was pruned and self was deregistered cleanly on Close().
	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.allMap) != 0 {
		t.Fatalf("expected empty membership map after Close deregistration, got %v", store.allMap)
	}
}

func newTestCBMembership(cfg *config.Dcp, bus EventBus.Bus) *cbMembership {
	return &cbMembership{
		id:               []byte("self"),
		heartbeatPath:    buildHeartbeatPath([]byte("self")),
		instanceAll:      []byte("all"),
		client:           &mockClient{},
		bus:              bus,
		membershipConfig: cfg.GetCouchbaseMembership(),
		config:           cfg,
		infoChan:         make(chan struct{}),
		stopCh:           make(chan struct{}),
		triggerMonitorCh: make(chan struct{}, 1),
	}
}

func TestCBMembership_HeartbeatAndSelfEvictionWakeup(t *testing.T) {
	restoreDocOps(t)

	cbm := newTestCBMembership(newFastMembershipConfig(), EventBus.New())

	createPathFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _, _, _ []byte, _ memd.SubdocDocFlag) error {
		return errors.New("hb fail")
	}
	cbm.heartbeat()

	var reReg atomic.Bool
	createPathFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _, path, _ []byte, _ memd.SubdocDocFlag) error {
		if strings.HasSuffix(string(path), "."+_heartbeatPath) {
			return &gocbcore.KeyValueError{StatusCode: memd.StatusSubDocPathNotFound}
		}
		reReg.Store(true)
		return nil
	}
	cbm.heartbeat()
	if !reReg.Load() {
		t.Fatal("expected heartbeat StatusSubDocPathNotFound to re-register self")
	}
	select {
	case <-cbm.triggerMonitorCh:
	default:
		t.Fatal("expected heartbeat re-registration to trigger immediate monitor wakeup")
	}

	// Missing self triggers re-registration + immediate monitor wakeup once (without tight-looping).
	idA := "a"
	reReg.Store(false)
	createPathFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _, _, _ []byte, _ memd.SubdocDocFlag) error {
		reReg.Store(true)
		return nil
	}
	cbm.rebalance([]Instance{{ID: &idA}})
	if !reReg.Load() {
		t.Fatal("expected missing self in rebalance to trigger re-registration")
	}
	select {
	case <-cbm.triggerMonitorCh:
	default:
		t.Fatal("expected first self-missing rebalance to trigger immediate monitor wakeup")
	}
	cbm.rebalance([]Instance{{ID: &idA}})
	select {
	case <-cbm.triggerMonitorCh:
		t.Fatal("expected consecutive self-missing rebalance to back off to watch ticker")
	default:
	}
}

func TestCBMembership_MonitorEdgeCases(t *testing.T) {
	restoreDocOps(t)

	cbm := newTestCBMembership(newFastMembershipConfig(), EventBus.New())

	idA, idB := "a", "b"
	cbm.lastActiveInstances = []Instance{{ID: &idA}}
	if cbm.isClusterChanged([]Instance{{ID: &idA}}) || !cbm.isClusterChanged([]Instance{{ID: &idB}}) {
		t.Fatal("unexpected isClusterChanged result")
	}

	getDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte) (*gocbcore.GetResult, error) {
		return nil, errors.New("get fail")
	}
	cbm.monitor()
	getDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte) (*gocbcore.GetResult, error) {
		return &gocbcore.GetResult{Value: []byte("{bad")}, nil
	}
	cbm.monitor()

	now := time.Now().UnixNano()
	getDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte) (*gocbcore.GetResult, error) {
		raw := map[string]Instance{
			"b-peer": {ID: nil, Type: _type, HeartbeatTime: now, ClusterJoinTime: 100},
			"self":   {ID: nil, Type: _type, HeartbeatTime: now, ClusterJoinTime: 100},
		}
		b, _ := sonic.Marshal(raw)
		return &gocbcore.GetResult{Value: b, Cas: 1}, nil
	}
	cbm.monitor()
}

func TestCBMembership_LockFreePruning(t *testing.T) {
	restoreDocOps(t)

	bus := EventBus.New()
	cbm := newTestCBMembership(newFastMembershipConfig(), bus)
	_ = bus.Subscribe(helpers.MembershipChangedBusEventName, cbm.membershipChangedListener)

	var deletedPaths sync.Map
	now := time.Now().UnixNano()
	allMap := map[string]Instance{
		"self":   {Type: _type, HeartbeatTime: now, ClusterJoinTime: now - 100},
		"dead-1": {Type: _type, HeartbeatTime: 1, ClusterJoinTime: 1},
		"dead-2": {Type: _type, HeartbeatTime: 1, ClusterJoinTime: 2},
	}

	getDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte) (*gocbcore.GetResult, error) {
		b, _ := sonic.Marshal(allMap)
		return &gocbcore.GetResult{Value: b, Cas: 1}, nil
	}
	deletePathsWithCasFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, paths []string, cas gocbcore.Cas) (gocbcore.Cas, error) {
		if cas != 1 {
			t.Errorf("expected prune CAS=1, got %d", cas)
		}
		for _, key := range paths {
			deletedPaths.Store(key, true)
		}
		return cas + 1, nil
	}

	curTime := time.Now()
	cbm.nowFn = func() time.Time { return curTime }
	cbm.monitor() // seed observation window for peers
	curTime = curTime.Add(upperWaitLimitDuration(cbm.membershipConfig) + time.Millisecond)
	cbm.monitor()
	if _, ok := deletedPaths.Load("dead-1"); !ok {
		t.Fatal("expected dead-1 to be pruned via deletePathsWithCasFn")
	}
	if _, ok := deletedPaths.Load("dead-2"); !ok {
		t.Fatal("expected dead-2 to be pruned via deletePathsWithCasFn")
	}
	if info := cbm.getInfo(); info == nil || info.TotalMembers != 1 || info.MemberNumber != 1 {
		t.Fatalf("expected rebalance to (1,1) after pruning, got %+v", info)
	}

	// Non-benign prune error must not advance lastIndexCas.
	deletePathsWithCasFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, _ []string, _ gocbcore.Cas) (gocbcore.Cas, error) {
		return 0, errors.New("transient kv timeout")
	}
	cbm.monitor() // re-seed since previous prune cleared peerSeen while mock doc still contains dead peers
	curTime = curTime.Add(upperWaitLimitDuration(cbm.membershipConfig) + time.Millisecond)
	cbm.lastIndexCas = 99
	cbm.monitor()
	if cbm.lastIndexCas != 99 {
		t.Fatalf("expected failed prune not to advance lastIndexCas, got %d", cbm.lastIndexCas)
	}
}

func TestCBMembership_FastCasWatchSkipsParseAndTriggersOnChange(t *testing.T) {
	restoreDocOps(t)

	cfg := newFastMembershipConfig()
	cfg.Dcp.Group.Membership.Config[config.CouchbaseMembershipMonitorIntervalConfig] = "10s"
	cfg.Dcp.Group.Membership.Config[config.CouchbaseMembershipHeartbeatIntervalConfig] = "1s"
	cfg.Dcp.Group.Membership.Config[config.CouchbaseMembershipHeartbeatToleranceConfig] = "10s"

	bus := EventBus.New()
	cbm := newTestCBMembership(cfg, bus)
	_ = bus.Subscribe(helpers.MembershipChangedBusEventName, cbm.membershipChangedListener)

	now := time.Now().UnixNano()
	allMap := map[string]Instance{
		"self": {Type: _type, HeartbeatTime: now, ClusterJoinTime: now - 100},
	}
	getDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte) (*gocbcore.GetResult, error) {
		b, _ := sonic.Marshal(allMap)
		return &gocbcore.GetResult{Value: b, Cas: 10}, nil
	}
	cbm.monitor()
	if cbm.lastIndexCas != 10 {
		t.Fatalf("expected lastIndexCas=10, got %d", cbm.lastIndexCas)
	}

	// Corrupt body while keeping identical CAS to prove fast path skips JSON unmarshal.
	getDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte) (*gocbcore.GetResult, error) {
		return &gocbcore.GetResult{Value: []byte("{not-parsed-on-fast-path"), Cas: 10}, nil
	}
	cbm.monitor()

	// New peer joins and bumps CAS -> immediately detected!
	allMap["peer-2"] = Instance{Type: _type, HeartbeatTime: now, ClusterJoinTime: now}
	getDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte) (*gocbcore.GetResult, error) {
		b, _ := sonic.Marshal(allMap)
		return &gocbcore.GetResult{Value: b, Cas: 11}, nil
	}
	cbm.monitor()
	if info := cbm.getInfo(); info == nil || info.TotalMembers != 2 {
		t.Fatalf("expected immediate detection of peer-2 (TotalMembers=2), got %+v", info)
	}
}

func TestCBMembership_CloseUnblocksGetInfoAndEmptyIndex(t *testing.T) {
	restoreDocOps(t)

	var reReg atomic.Bool
	createPathFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _, _, _ []byte, _ memd.SubdocDocFlag) error {
		reReg.Store(true)
		return nil
	}
	deletePathFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _, _ []byte) error {
		return &gocbcore.KeyValueError{StatusCode: memd.StatusSubDocPathNotFound}
	}
	getDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte) (*gocbcore.GetResult, error) {
		return &gocbcore.GetResult{Value: []byte(`{}`), Cas: 1}, nil
	}
	cbm := newTestCBMembership(newFastMembershipConfig(), EventBus.New())
	cbm.monitor()
	if !reReg.Load() {
		t.Fatal("expected empty instanceAll to trigger self re-registration")
	}

	gotCh := make(chan *membership.Model, 1)
	go func() { gotCh <- cbm.GetInfo() }()
	time.Sleep(10 * time.Millisecond)
	cbm.Close()
	select {
	case <-gotCh:
	case <-time.After(time.Second):
		t.Fatal("cbMembership.GetInfo deadlocked on Close")
	}
}

func TestMembershipTimingHelpersAndDeletePathNilAgent(t *testing.T) {
	if err := DeletePath(context.Background(), nil, "_default", "_default", []byte("doc"), []byte("path")); !errors.Is(err, errNilAgent) {
		t.Fatalf("expected errNilAgent from DeletePath, got %v", err)
	}

	if got := effectiveWatchInterval(&config.CouchbaseMembership{MonitorInterval: 30 * time.Second}); got != time.Second {
		t.Fatalf("expected 1s default watchInterval for 30s monitorInterval, got %s", got)
	}
	if got := effectiveWatchInterval(&config.CouchbaseMembership{MonitorInterval: 200 * time.Millisecond}); got != 200*time.Millisecond {
		t.Fatalf("expected watchInterval capped by monitorInterval (200ms), got %s", got)
	}
	if got := effectiveWatchInterval(&config.CouchbaseMembership{
		MonitorInterval: 30 * time.Second,
		WatchInterval:   250 * time.Millisecond,
	}); got != 250*time.Millisecond {
		t.Fatalf("expected explicit watchInterval 250ms, got %s", got)
	}
	if got := effectiveWatchInterval(&config.CouchbaseMembership{
		MonitorInterval: 2 * time.Second,
		WatchInterval:   5 * time.Second,
	}); got != 2*time.Second {
		t.Fatalf("expected watchInterval capped by monitorInterval (2s), got %s", got)
	}

	if got := effectiveStartupDelay(30*time.Second, time.Second, false); got != time.Second {
		t.Fatalf("expected 1s solo startupDelay, got %s", got)
	}
	if got := effectiveStartupDelay(30*time.Second, time.Second, true); got != 2*time.Second {
		t.Fatalf("expected 2s peer-join startupDelay, got %s", got)
	}
	if got := effectiveStartupDelay(500*time.Millisecond, time.Second, true); got != 500*time.Millisecond {
		t.Fatalf("expected startupDelay capped by rebalanceDelay (500ms), got %s", got)
	}
	if got := effectiveStartupDelay(0, time.Second, true); got != 0 {
		t.Fatalf("expected 0 startupDelay when rebalanceDelay=0, got %s", got)
	}
}

func TestCBMembership_HeartbeatMetrics(t *testing.T) {
	restoreDocOps(t)

	cbm := newTestCBMembership(newFastMembershipConfig(), EventBus.New())

	// 1. Heartbeat generic error -> ErrorHeartbeat++
	createPathFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _, _, _ []byte, _ memd.SubdocDocFlag) error {
		return errors.New("kv temp fail")
	}
	cbm.heartbeat()
	if got := cbm.GetMetric().ErrorHeartbeat; got != 1 {
		t.Fatalf("ErrorHeartbeat = %d, want 1", got)
	}

	// 2. Heartbeat path-not-found -> registerSelf fails -> ErrorRegister++
	calls := 0
	createPathFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _, _, _ []byte, _ memd.SubdocDocFlag) error {
		calls++
		if calls == 1 {
			return gocbcore.ErrPathNotFound
		}
		return errors.New("register fail")
	}
	cbm.heartbeat()
	if m := cbm.GetMetric(); m.ErrorRegister != 1 || m.SelfReregister != 0 {
		t.Fatalf("unexpected metric after failed reregister: %+v", m)
	}

	// 3. Heartbeat path-not-found -> registerSelf succeeds -> SelfReregister++
	calls = 0
	createPathFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _, _, _ []byte, _ memd.SubdocDocFlag) error {
		calls++
		if calls == 1 {
			return gocbcore.ErrPathNotFound
		}
		return nil
	}
	cbm.heartbeat()
	if got := cbm.GetMetric().SelfReregister; got != 1 {
		t.Fatalf("SelfReregister = %d, want 1", got)
	}
}

func TestCBMembership_MonitorMetrics(t *testing.T) {
	restoreDocOps(t)

	cbm := newTestCBMembership(newFastMembershipConfig(), EventBus.New())
	now := time.Now().UnixNano()
	deadTs := now - int64(time.Minute)

	// 1. Monitor get error -> ErrorMonitor++
	getDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte) (*gocbcore.GetResult, error) {
		return nil, errors.New("get fail")
	}
	cbm.monitor()
	if got := cbm.GetMetric().ErrorMonitor; got != 1 {
		t.Fatalf("ErrorMonitor = %d, want 1", got)
	}

	// 2. Monitor prune error -> ErrorPrune++, then prune success -> DeadPruned += 2
	docBytes, _ := sonic.Marshal(map[string]Instance{
		string(cbm.id): {HeartbeatTime: now, ClusterJoinTime: now},
		"dead-1":       {HeartbeatTime: deadTs, ClusterJoinTime: deadTs},
		"dead-2":       {HeartbeatTime: deadTs, ClusterJoinTime: deadTs},
	})
	getDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte) (*gocbcore.GetResult, error) {
		return &gocbcore.GetResult{Value: docBytes, Cas: 10}, nil
	}
	deletePathsWithCasFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, _ []string, _ gocbcore.Cas) (gocbcore.Cas, error) {
		return 0, errors.New("delete fail")
	}
	curTime := time.Now()
	cbm.nowFn = func() time.Time { return curTime }
	cbm.monitor() // first observation seeds monotonic peerSeen
	curTime = curTime.Add(upperWaitLimitDuration(cbm.membershipConfig) + time.Millisecond)
	cbm.monitor()
	if m := cbm.GetMetric(); m.ErrorPrune != 1 || m.DeadPruned != 0 {
		t.Fatalf("unexpected metric after prune fail: %+v", m)
	}

	deletePathsWithCasFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, _ []string, cas gocbcore.Cas) (gocbcore.Cas, error) {
		return cas + 1, nil
	}
	cbm.monitor()
	if m := cbm.GetMetric(); m.DeadPruned != 2 {
		t.Fatalf("DeadPruned = %d, want 2", m.DeadPruned)
	}

	// 3. Self missing from doc -> monitor rebalance re-registers self -> SelfReregister++
	createPathFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _, _, _ []byte, _ memd.SubdocDocFlag) error {
		return nil
	}
	getDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte) (*gocbcore.GetResult, error) {
		return &gocbcore.GetResult{Value: []byte(`{}`), Cas: 11}, nil
	}
	cbm.monitor()
	if got := cbm.GetMetric().SelfReregister; got != 1 {
		t.Fatalf("SelfReregister = %d, want 1", got)
	}
}

func TestCBMembership_RollingUpgradeNegotiationAndBarrier(t *testing.T) {
	restoreDocOps(t)
	store := setupCBMembershipDocOps(t)
	store.mu.Lock()
	clear(store.allMap)
	now := time.Now().UnixNano()
	// Pre-seed a legacy peer with empty AssignmentStrategy.
	store.allMap["legacy-peer"] = Instance{
		Type:            _type,
		HeartbeatTime:   now,
		ClusterJoinTime: now - int64(time.Second),
	}
	store.mu.Unlock()

	cfg := newFastMembershipConfig()
	cfg.Dcp.Group.Membership.AssignmentStrategy = config.VBucketAssignmentConsistent
	cfg.Dcp.Group.Membership.Config[config.CouchbaseMembershipHeartbeatToleranceConfig] = "10s"
	cfg.Dcp.Group.Membership.Config[config.CouchbaseMembershipWatchIntervalConfig] = "10ms"
	bus := EventBus.New()
	modelCh := make(chan *membership.Model, 8)
	_ = bus.Subscribe(helpers.MembershipChangedBusEventName, func(m *membership.Model) {
		modelCh <- m
	})

	cbm := NewCBMembership(cfg, &mockClient{}, bus).(*cbMembership)
	defer cbm.Close()

	// 1. Mixed cluster [legacy(""), self("consistent")] -> negotiates "range".
	var mixedModel *membership.Model
	select {
	case mixedModel = <-modelCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for mixed-cluster model")
	}
	if mixedModel.AssignmentStrategy != config.VBucketAssignmentRange {
		t.Fatalf("mixed cluster strategy = %q, want range", mixedModel.AssignmentStrategy)
	}
	if mixedModel.Epoch == 0 || len(mixedModel.MemberIDs) != 2 || mixedModel.MemberID != string(cbm.id) {
		t.Fatalf("unexpected mixed cluster model: %+v", mixedModel)
	}

	// Self published AssignmentStrategy="consistent" in KV store.
	store.mu.Lock()
	selfInst := store.allMap[string(cbm.id)]
	store.mu.Unlock()
	if selfInst.AssignmentStrategy != config.VBucketAssignmentConsistent {
		t.Fatalf("self stored strategy = %q, want consistent", selfInst.AssignmentStrategy)
	}

	// Barrier must NOT clear early while legacy peer ("") is present.
	if err := cbm.MarkReleased(context.Background(), mixedModel.Epoch); err != nil {
		t.Fatalf("MarkReleased failed: %v", err)
	}
	shortCtx, shortCancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	satisfied := cbm.WaitAllReleased(shortCtx, mixedModel.Epoch)
	shortCancel()
	if satisfied {
		t.Fatal("barrier must not clear early while legacy peer without AssignmentStrategy is active")
	}

	// 2. Replace legacy peer with upgraded peer ("consistent") -> negotiates "consistent".
	store.mu.Lock()
	delete(store.allMap, "legacy-peer")
	store.allMap["new-peer"] = Instance{
		Type:               _type,
		AssignmentStrategy: config.VBucketAssignmentConsistent,
		HeartbeatTime:      time.Now().UnixNano(),
		ClusterJoinTime:    now - int64(time.Millisecond),
	}
	store.cas.Add(1)
	store.mu.Unlock()

	var upgradedModel *membership.Model
	deadline := time.After(2 * time.Second)
	for upgradedModel == nil || upgradedModel.AssignmentStrategy != config.VBucketAssignmentConsistent {
		select {
		case upgradedModel = <-modelCh:
		case <-deadline:
			t.Fatalf("timed out waiting for consistent transition; last=%+v", upgradedModel)
		}
	}
	if upgradedModel.Epoch == mixedModel.Epoch || len(upgradedModel.MemberIDs) != 2 {
		t.Fatalf("unexpected upgraded model: %+v", upgradedModel)
	}

	// Allow the departure safety window (RebalanceDelay=10ms) from removing
	// legacy-peer to elapse so the next step is a pure scale-up -> 3 members.
	time.Sleep(20 * time.Millisecond)

	// 3. Scale-up [self, new-peer] -> [self, new-peer, third-peer]: no departures, barrier clears fast!
	store.mu.Lock()
	store.allMap["third-peer"] = Instance{
		Type:               _type,
		AssignmentStrategy: config.VBucketAssignmentConsistent,
		HeartbeatTime:      time.Now().UnixNano(),
		ClusterJoinTime:    time.Now().UnixNano(),
	}
	store.cas.Add(1)
	store.mu.Unlock()

	var scaleUpModel *membership.Model
	deadline = time.After(2 * time.Second)
	for scaleUpModel == nil || len(scaleUpModel.MemberIDs) != 3 {
		select {
		case scaleUpModel = <-modelCh:
		case <-deadline:
			t.Fatalf("timed out waiting for 3-member scale-up model; last=%+v", scaleUpModel)
		}
	}

	if err := cbm.MarkReleased(context.Background(), scaleUpModel.Epoch); err != nil {
		t.Fatalf("MarkReleased scale-up failed: %v", err)
	}
	// Simulate both peers releasing shortly after WaitAllReleased starts.
	go func(ep uint64) {
		time.Sleep(25 * time.Millisecond)
		store.mu.Lock()
		for _, id := range []string{"new-peer", "third-peer"} {
			inst := store.allMap[id]
			inst.ReleasedEpoch = ep
			store.allMap[id] = inst
		}
		store.cas.Add(1)
		store.mu.Unlock()
	}(scaleUpModel.Epoch)

	start := time.Now()
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 2*time.Second)
	ok := cbm.WaitAllReleased(waitCtx, scaleUpModel.Epoch)
	waitCancel()
	if !ok {
		t.Fatal("expected scale-up barrier to satisfy once all peers published releasedEpoch")
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("scale-up barrier took too long: %s", elapsed)
	}

	// 4. Departure [self, new-peer, third-peer] -> [self, new-peer]: barrier holds full delay ceiling.
	store.mu.Lock()
	delete(store.allMap, "third-peer")
	store.cas.Add(1)
	store.mu.Unlock()

	var scaleDownModel *membership.Model
	deadline = time.After(2 * time.Second)
	for scaleDownModel == nil || len(scaleDownModel.MemberIDs) != 2 {
		select {
		case scaleDownModel = <-modelCh:
		case <-deadline:
			t.Fatalf("timed out waiting for 2-member scale-down model; last=%+v", scaleDownModel)
		}
	}
	if err := cbm.MarkReleased(context.Background(), scaleDownModel.Epoch); err != nil {
		t.Fatalf("MarkReleased scale-down failed: %v", err)
	}
	store.mu.Lock()
	inst := store.allMap["new-peer"]
	inst.ReleasedEpoch = scaleDownModel.Epoch
	store.allMap["new-peer"] = inst
	store.cas.Add(1)
	store.mu.Unlock()

	depCtx, depCancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	depOK := cbm.WaitAllReleased(depCtx, scaleDownModel.Epoch)
	depCancel()
	if depOK {
		t.Fatal("barrier must hold delay ceiling when a peer departed")
	}
}

func TestCBMembership_NeverPrunesSelfAndForcesRebalanceAfterEviction(t *testing.T) {
	restoreDocOps(t)
	store := setupCBMembershipDocOps(t)

	cfg := newFastMembershipConfig()
	bus := EventBus.New()
	modelsCh := make(chan *membership.Model, 8)
	_ = bus.Subscribe(helpers.MembershipChangedBusEventName, func(m *membership.Model) {
		modelsCh <- m
	})

	cbm := newTestCBMembership(cfg, bus)
	_ = bus.Subscribe(helpers.MembershipChangedBusEventName, cbm.membershipChangedListener)

	// 1. partitionInstances must NEVER mark selfID as dead even after monotonic expiry window.
	t0 := time.Now()
	now := t0.UnixNano()
	staleTs := now - int64(time.Hour)
	all := map[string]Instance{
		string(cbm.id): {Type: _type, HeartbeatTime: staleTs, ClusterJoinTime: staleTs, AssignmentStrategy: config.VBucketAssignmentConsistent},
		"dead-peer":    {Type: _type, HeartbeatTime: staleTs, ClusterJoinTime: staleTs, AssignmentStrategy: config.VBucketAssignmentConsistent},
	}
	cbm.partitionInstances(all, t0)
	active, deadIDs, _ := cbm.partitionInstances(all, t0.Add(upperWaitLimitDuration(cbm.membershipConfig)+time.Millisecond))
	for _, id := range deadIDs {
		if id == string(cbm.id) {
			t.Fatal("partitionInstances must never mark selfID for deletion")
		}
	}
	if len(deadIDs) != 1 || deadIDs[0] != "dead-peer" {
		t.Fatalf("expected only dead-peer in deadIDs, got %v", deadIDs)
	}
	if len(active) != 1 || instanceIDString(active[0]) != string(cbm.id) {
		t.Fatalf("expected self retained in active instances, got %+v", active)
	}

	// 2. Register self + peer, publish initial topology, then simulate eviction & re-registration.
	if err := cbm.registerSelf(); err != nil {
		t.Fatalf("initial registerSelf failed: %v", err)
	}
	store.mu.Lock()
	store.allMap["peer-1"] = Instance{
		Type:               _type,
		AssignmentStrategy: config.VBucketAssignmentConsistent,
		HeartbeatTime:      time.Now().UnixNano(),
		ClusterJoinTime:    now - int64(time.Second),
	}
	store.cas.Add(1)
	store.mu.Unlock()

	cbm.monitor()
	m1 := <-modelsCh

	// Evict self from the index -> heartbeat gets PathNotFound and re-registers with newer ClusterJoinTime.
	store.mu.Lock()
	delete(store.allMap, string(cbm.id))
	store.cas.Add(1)
	store.mu.Unlock()

	cbm.heartbeat()
	if cbm.GetMetric().SelfReregister != 1 {
		t.Fatalf("expected SelfReregister=1, got %d", cbm.GetMetric().SelfReregister)
	}

	// Next monitor pass sees identical member IDs [self, peer-1] but newer ClusterJoinTime & forced rebalance!
	cbm.monitor()
	select {
	case m2 := <-modelsCh:
		if m2.Epoch == m1.Epoch {
			t.Fatalf("expected distinct non-ABA epoch after self re-registration, got identical epoch %d", m2.Epoch)
		}
	case <-time.After(time.Second):
		t.Fatal("expected rebalance MembershipChanged event after self-eviction re-registration")
	}
}

func TestCBMembership_DepartureWindowPreservedAndInfoUpdatedBeforeBarrierWake(t *testing.T) {
	restoreDocOps(t)
	store := setupCBMembershipDocOps(t)

	cfg := newFastMembershipConfig()
	cfg.Dcp.Group.Membership.RebalanceDelay = 300 * time.Millisecond
	bus := EventBus.New()
	modelsCh := make(chan *membership.Model, 8)
	_ = bus.Subscribe(helpers.MembershipChangedBusEventName, func(m *membership.Model) {
		modelsCh <- m
	})

	cbm := newTestCBMembership(cfg, bus)
	_ = bus.Subscribe(helpers.MembershipChangedBusEventName, cbm.membershipChangedListener)

	if err := cbm.registerSelf(); err != nil {
		t.Fatalf("registerSelf failed: %v", err)
	}
	now := time.Now().UnixNano()
	store.mu.Lock()
	delete(store.allMap, "dead-peer")
	store.allMap["peer-b"] = Instance{
		Type:               _type,
		AssignmentStrategy: config.VBucketAssignmentConsistent,
		HeartbeatTime:      now,
		ClusterJoinTime:    now - int64(time.Second),
	}
	store.cas.Add(1)
	store.mu.Unlock()

	cbm.monitor()
	m1 := <-modelsCh

	// 1. Verify WaitAllReleased(m1) waking on transition to m2 ALREADY sees cbm.GetInfo().Epoch == m2.Epoch.
	seenEpochOnWake := make(chan uint64, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = cbm.WaitAllReleased(ctx, m1.Epoch)
		seenEpochOnWake <- cbm.GetInfo().Epoch
	}()
	time.Sleep(20 * time.Millisecond)

	// peer-b departs -> opens 300ms departure safety window.
	store.mu.Lock()
	delete(store.allMap, "peer-b")
	store.cas.Add(1)
	store.mu.Unlock()

	cbm.monitor()
	m2 := <-modelsCh

	select {
	case gotEpoch := <-seenEpochOnWake:
		if gotEpoch != m2.Epoch {
			t.Fatalf("WaitAllReleased(m1) woke before GetInfo() reflected m2: got %d want %d", gotEpoch, m2.Epoch)
		}
	case <-time.After(time.Second):
		t.Fatal("WaitAllReleased(m1) did not wake on transition to m2")
	}

	// 2. Replacement peer-c joins immediately (within 300ms departure window):
	// self must preserve barrierHasDeparture AND suppress MarkReleased so peer-c cannot clear early!
	store.mu.Lock()
	store.allMap["peer-c"] = Instance{
		Type:               _type,
		AssignmentStrategy: config.VBucketAssignmentConsistent,
		HeartbeatTime:      time.Now().UnixNano(),
		ClusterJoinTime:    time.Now().UnixNano(),
	}
	store.cas.Add(1)
	store.mu.Unlock()

	cbm.monitor()
	m3 := <-modelsCh

	if err := cbm.MarkReleased(context.Background(), m3.Epoch); err != nil {
		t.Fatalf("MarkReleased returned error: %v", err)
	}
	store.mu.Lock()
	selfReleased := store.allMap[string(cbm.id)].ReleasedEpoch
	peerC := store.allMap["peer-c"]
	peerC.ReleasedEpoch = m3.Epoch
	store.allMap["peer-c"] = peerC
	store.cas.Add(1)
	store.mu.Unlock()

	if selfReleased == m3.Epoch {
		t.Fatalf("expected self MarkReleased suppressed during active departure window, but ReleasedEpoch=%d was written", selfReleased)
	}

	cbm.monitor()
	shortCtx, shortCancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer shortCancel()
	if cbm.WaitAllReleased(shortCtx, m3.Epoch) {
		t.Fatal("barrier cleared early across replacement join while departure window was still active")
	}
}

func TestCBMembership_CasGuardedPruneAbortsOnCasMismatchChunksAndForceFullRebalance(t *testing.T) {
	restoreDocOps(t)

	bus := EventBus.New()
	modelsCh := make(chan *membership.Model, 8)
	_ = bus.Subscribe(helpers.MembershipChangedBusEventName, func(m *membership.Model) {
		modelsCh <- m
	})
	cbm := newTestCBMembership(newFastMembershipConfig(), bus)
	_ = bus.Subscribe(helpers.MembershipChangedBusEventName, cbm.membershipChangedListener)

	now := time.Now().UnixNano()
	deadTs := now - int64(time.Minute)

	// 1. CAS mismatch aborts pruning without incrementing ErrorPrune and triggers monitor re-read.
	docBytes, _ := sonic.Marshal(map[string]Instance{
		string(cbm.id): {HeartbeatTime: now, ClusterJoinTime: now},
		"flapping":     {HeartbeatTime: deadTs, ClusterJoinTime: deadTs},
	})
	getDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte) (*gocbcore.GetResult, error) {
		return &gocbcore.GetResult{Value: docBytes, Cas: 42}, nil
	}
	deletePathsWithCasFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, _ []string, cas gocbcore.Cas) (gocbcore.Cas, error) {
		if cas != 42 {
			t.Fatalf("expected CAS=42, got %d", cas)
		}
		return 0, gocbcore.ErrCasMismatch
	}
	curTime := time.Now()
	cbm.nowFn = func() time.Time { return curTime }
	cbm.monitor() // seed observation window
	curTime = curTime.Add(upperWaitLimitDuration(cbm.membershipConfig) + time.Millisecond)
	cbm.monitor()
	if m := cbm.GetMetric(); m.ErrorPrune != 0 || m.DeadPruned != 0 {
		t.Fatalf("CAS mismatch must not count as prune error or pruned peer: %+v", m)
	}
	select {
	case <-cbm.triggerMonitorCh:
	default:
		t.Fatal("expected CAS mismatch during prune to trigger immediate monitor re-read")
	}

	// 2. >16 dead IDs chunk cleanly across maxSubdocDeleteOps=16 chaining CAS across chunks.
	var chunkSizes []int
	var seenCases []gocbcore.Cas
	deletePathsWithCasFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, paths []string, cas gocbcore.Cas) (gocbcore.Cas, error) {
		chunkSizes = append(chunkSizes, len(paths))
		seenCases = append(seenCases, cas)
		return cas + 10, nil
	}
	deadIDs := make([]string, 20)
	for i := range deadIDs {
		deadIDs[i] = "dead-" + string(rune('a'+i))
	}
	if err := pruneDeadPaths(context.Background(), nil, "_default", "_default", []byte("doc"), deadIDs, 100); err != nil {
		t.Fatalf("pruneDeadPaths failed: %v", err)
	}
	if len(chunkSizes) != 2 || chunkSizes[0] != 16 || chunkSizes[1] != 4 || seenCases[0] != 100 || seenCases[1] != 110 {
		t.Fatalf("unexpected chunking/CAS chain: sizes=%v cas=%v", chunkSizes, seenCases)
	}

	// Drain seeding model before asserting ForceFullRebalance=true.
	for len(modelsCh) > 0 {
		<-modelsCh
	}

	// 3. Self re-registration publishes ForceFullRebalance=true on the next model.
	cbm.forceRebalance.Store(true)
	selfDoc, _ := sonic.Marshal(map[string]Instance{
		string(cbm.id): {HeartbeatTime: now, ClusterJoinTime: now, AssignmentStrategy: config.VBucketAssignmentConsistent},
	})
	getDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte) (*gocbcore.GetResult, error) {
		return &gocbcore.GetResult{Value: selfDoc, Cas: 50}, nil
	}
	cbm.monitor()
	select {
	case m := <-modelsCh:
		if !m.ForceFullRebalance {
			t.Fatalf("expected ForceFullRebalance=true after self re-registration, got %+v", m)
		}
	case <-time.After(time.Second):
		t.Fatal("expected MembershipChanged event after forced rebalance")
	}
}

func TestCBMembership_ForceRebalanceOrderingJoinTimeChangeAndCasBackoff(t *testing.T) {
	origCreate := createPathFn
	origGet := getDocumentFn
	origDel := deletePathsWithCasFn
	t.Cleanup(func() {
		createPathFn = origCreate
		getDocumentFn = origGet
		deletePathsWithCasFn = origDel
	})

	bus := EventBus.New()
	modelsCh := make(chan *membership.Model, 8)
	if err := bus.Subscribe(helpers.MembershipChangedBusEventName, func(m *membership.Model) {
		modelsCh <- m
	}); err != nil {
		t.Fatal(err)
	}

	id := "self-node"
	cbm := &cbMembership{
		client:           &mockClient{},
		bus:              bus,
		config:           &config.Dcp{},
		membershipConfig: &config.CouchbaseMembership{Timeout: time.Second, HeartbeatInterval: time.Second, HeartbeatToleranceDuration: 2 * time.Second, MonitorInterval: time.Minute},
		id:               []byte(id),
		instanceAll:      []byte("all"),
		scopeName:        "_default",
		collectionName:   "_default",
		stopCh:           make(chan struct{}),
		triggerMonitorCh: make(chan struct{}, 1),
		infoChan:         make(chan struct{}),
	}

	// 1. heartbeat() must set forceRebalance=true BEFORE registerSelf() runs.
	var forceSeenDuringRegister bool
	callIdx := 0
	createPathFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _, _ []byte, _ []byte, _ memd.SubdocDocFlag) error {
		callIdx++
		if callIdx == 1 {
			return gocbcore.ErrPathNotFound
		}
		forceSeenDuringRegister = cbm.forceRebalance.Load()
		return nil
	}
	cbm.heartbeat()
	if !forceSeenDuringRegister {
		t.Fatal("expected forceRebalance=true BEFORE registerSelf() writes to Couchbase")
	}

	// 2. monitor() must NOT skip on matching CAS when forceRebalance=true.
	now := time.Now().UnixNano()
	docBytes, _ := sonic.Marshal(map[string]Instance{
		id: {HeartbeatTime: now, ClusterJoinTime: 1000, AssignmentStrategy: config.VBucketAssignmentConsistent},
	})
	getDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte) (*gocbcore.GetResult, error) {
		return &gocbcore.GetResult{Value: docBytes, Cas: 77}, nil
	}
	cbm.setInfo(&membership.Model{MemberNumber: 1, TotalMembers: 1, MemberID: id, MemberIDs: []string{id}, AssignmentStrategy: config.VBucketAssignmentConsistent})
	cbm.lastIndexCas = 77
	cbm.earliestExpiry = time.Now().Add(time.Hour)
	cbm.lastFullCheck = time.Now()
	cbm.forceRebalance.Store(true)

	cbm.monitor()
	select {
	case m := <-modelsCh:
		if !m.ForceFullRebalance {
			t.Fatalf("expected forced rebalance bypassing CAS fast-path, got %+v", m)
		}
	case <-time.After(time.Second):
		t.Fatal("monitor() wrongly skipped via CAS fast-path while forceRebalance=true")
	}

	// 3. Changing self ClusterJoinTime forces ForceFullRebalance=true even if flag is false.
	cbm.forceRebalance.Store(false)
	doc2, _ := sonic.Marshal(map[string]Instance{
		id: {HeartbeatTime: now, ClusterJoinTime: 2000, AssignmentStrategy: config.VBucketAssignmentConsistent},
	})
	getDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte) (*gocbcore.GetResult, error) {
		return &gocbcore.GetResult{Value: doc2, Cas: 78}, nil
	}
	cbm.monitor()
	select {
	case m := <-modelsCh:
		if !m.ForceFullRebalance {
			t.Fatalf("expected ForceFullRebalance=true when self ClusterJoinTime changed, got %+v", m)
		}
	case <-time.After(time.Second):
		t.Fatal("expected MembershipChanged event on self ClusterJoinTime change")
	}

	// 4. ErrCasMismatch during dead-member pruning backs off instead of zero-delay spinning.
	deadDoc, _ := sonic.Marshal(map[string]Instance{
		id:          {HeartbeatTime: now, ClusterJoinTime: 2000, AssignmentStrategy: config.VBucketAssignmentConsistent},
		"dead-peer": {HeartbeatTime: now - int64(time.Minute), ClusterJoinTime: 1, AssignmentStrategy: config.VBucketAssignmentConsistent},
	})
	getDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte) (*gocbcore.GetResult, error) {
		return &gocbcore.GetResult{Value: deadDoc, Cas: 79}, nil
	}
	deletePathsWithCasFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, _ []string, _ gocbcore.Cas) (gocbcore.Cas, error) {
		return 0, gocbcore.ErrCasMismatch
	}
	curTime := time.Now()
	cbm.nowFn = func() time.Time { return curTime }
	cbm.monitor() // seed peer observation
	curTime = curTime.Add(upperWaitLimitDuration(cbm.membershipConfig) + time.Millisecond)
	cbm.recordHeartbeatSuccess(curTime)
	start := time.Now()
	cbm.monitor()
	if elapsed := time.Since(start); elapsed < pruneCasBackoffBase {
		t.Fatalf("expected ErrCasMismatch prune retry to back off >= %v, took %v", pruneCasBackoffBase, elapsed)
	}
	if cbm.pruneCasRetries != 1 {
		t.Fatalf("expected pruneCasRetries=1, got %d", cbm.pruneCasRetries)
	}
}

func TestCBMembership_UnpublishedBarrierAndReregisterDedup(t *testing.T) {
	// 1. Self-eviction staging an unpublished epoch must NOT signal topologyChanged for old epoch.
	cbm := &cbMembership{
		id:          []byte("self"),
		instanceAll: []byte("doc"),
		config:      &config.Dcp{},
		membershipConfig: &config.CouchbaseMembership{
			Timeout: time.Second,
		},
	}
	cbm.stageBarrierState([]Instance{}, []string{"peer-1", "peer-2"}, 200, false, false)
	allRel, topoChanged, _ := cbm.checkBarrierState(100)
	if allRel || topoChanged {
		t.Fatalf("expected unpublished epoch not to trigger topologyChanged, got allRel=%v topoChanged=%v", allRel, topoChanged)
	}
	cbm.markBarrierEpochPublished(200)
	_, topoChanged, _ = cbm.checkBarrierState(100)
	if !topoChanged {
		t.Fatal("expected published epoch 200 to trigger topologyChanged for old epoch 100")
	}

	// 2. reregisterSelfIfGen deduplicates stale concurrent re-registration attempts.
	origCreate := createPathFn
	defer func() { createPathFn = origCreate }()
	var createCalls atomic.Int32
	createPathFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _, _, _ []byte, _ memd.SubdocDocFlag) error {
		createCalls.Add(1)
		return nil
	}
	cbm.client = &mockClient{}
	gen := cbm.registerGen.Load()
	reg1, err1 := cbm.reregisterSelfIfGen(gen)
	reg2, err2 := cbm.reregisterSelfIfGen(gen)
	if err1 != nil || !reg1 || err2 != nil || reg2 || createCalls.Load() != 1 {
		t.Fatalf("expected single reregister, got (%v,%v) (%v,%v) calls=%d", reg1, err1, reg2, err2, createCalls.Load())
	}

	// 3. pruneDeadPathsWithCount does not treat errNilAgent as benign deletion and returns partial counts.
	origDel := deletePathsWithCasFn
	defer func() { deletePathsWithCasFn = origDel }()
	deletePathsWithCasFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, _ []string, _ gocbcore.Cas) (gocbcore.Cas, error) {
		return 0, errNilAgent
	}
	deleted, err := pruneDeadPathsWithCount(context.Background(), nil, "_default", "_default", []byte("doc"), []string{"a"}, 1)
	if !errors.Is(err, errNilAgent) || deleted != 0 {
		t.Fatalf("expected (0, errNilAgent), got (%d, %v)", deleted, err)
	}
	batchCall := 0
	deletePathsWithCasFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, _ []string, _ gocbcore.Cas) (gocbcore.Cas, error) {
		batchCall++
		if batchCall == 1 {
			return 2, nil
		}
		return 0, gocbcore.ErrCasMismatch
	}
	ids := make([]string, maxSubdocDeleteOps+2)
	for i := range ids {
		ids[i] = "peer"
	}
	deleted, err = pruneDeadPathsWithCount(context.Background(), nil, "_default", "_default", []byte("doc"), ids, 1)
	if !errors.Is(err, gocbcore.ErrCasMismatch) || deleted != maxSubdocDeleteOps {
		t.Fatalf("expected partial deleted=%d with ErrCasMismatch, got (%d, %v)", maxSubdocDeleteOps, deleted, err)
	}
}

func TestCBMembership_Iteration3Hardening(t *testing.T) {
	restoreDocOps(t)

	t.Run("monotonic peer liveness tolerates lagging clock and prunes stalled future clock", func(t *testing.T) {
		cfg := newFastMembershipConfig()
		bus := EventBus.New()
		cbm := newTestCBMembership(cfg, bus)
		limit := upperWaitLimitDuration(cbm.membershipConfig)
		base := time.Now()
		cur := base
		cbm.nowFn = func() time.Time { return cur }

		lagHB := base.Add(-25 * time.Second).UnixNano()
		futureHB := base.Add(time.Hour).UnixNano()
		all := map[string]Instance{
			"self":        {Type: _type, HeartbeatTime: base.UnixNano(), ClusterJoinTime: 1},
			"lagging":     {Type: _type, HeartbeatTime: lagHB, ClusterJoinTime: 2},
			"future-dead": {Type: _type, HeartbeatTime: futureHB, ClusterJoinTime: 3},
		}

		// Pass 1: seed observations.
		active, dead, _ := cbm.partitionInstances(all, cur)
		if len(active) != 3 || len(dead) != 0 {
			t.Fatalf("pass 1: active=%d dead=%v", len(active), dead)
		}

		// Advance past upperWaitLimit in two steps; lagging peer advances its skewed heartbeat once, future-dead stops.
		cur = base.Add(limit / 2)
		lagInst := all["lagging"]
		lagInst.HeartbeatTime += int64(time.Millisecond)
		all["lagging"] = lagInst
		active, dead, _ = cbm.partitionInstances(all, cur)
		if len(active) != 3 || len(dead) != 0 {
			t.Fatalf("pass 2: active=%d dead=%v", len(active), dead)
		}

		cur = base.Add(limit + time.Millisecond)
		active, dead, _ = cbm.partitionInstances(all, cur)
		if len(dead) != 1 || dead[0] != "future-dead" {
			t.Fatalf("pass 3: expected only future-dead pruned, got dead=%v active=%d", dead, len(active))
		}
		if len(active) != 2 {
			t.Fatalf("pass 3: expected self + lagging alive, got %d", len(active))
		}
	})

	t.Run("heartbeat writer stays strictly monotonic across backward NTP step", func(t *testing.T) {
		cbm := newTestCBMembership(newFastMembershipConfig(), EventBus.New())
		cur := time.Now()
		cbm.nowFn = func() time.Time { return cur }

		var written []int64
		createPathFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, _, value []byte, _ memd.SubdocDocFlag) error {
			var v int64
			_ = sonic.Unmarshal(value, &v)
			written = append(written, v)
			return nil
		}
		cbm.heartbeat()
		cur = cur.Add(-time.Hour) // backward NTP jump
		cbm.heartbeat()
		cbm.heartbeat()
		if len(written) != 3 || written[1] <= written[0] || written[2] <= written[1] {
			t.Fatalf("expected strictly monotonic heartbeats across NTP step, got %v", written)
		}
	})

	t.Run("heartbeat failures beyond upperWaitLimit and eviction publish fence", func(t *testing.T) {
		bus := EventBus.New()
		var fences atomic.Int32
		_ = bus.Subscribe(helpers.MembershipFenceBusEventName, func() {
			fences.Add(1)
		})
		cbm := newTestCBMembership(newFastMembershipConfig(), bus)
		cur := time.Now()
		cbm.nowFn = func() time.Time { return cur }
		cbm.recordHeartbeatSuccess(cur)

		createPathFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, _, _ []byte, _ memd.SubdocDocFlag) error {
			return errors.New("kv partitioned")
		}
		cbm.heartbeat()
		if fences.Load() != 0 {
			t.Fatalf("should not fence before upperWaitLimit, got %d", fences.Load())
		}
		cur = cur.Add(upperWaitLimitDuration(cbm.membershipConfig) + time.Millisecond)
		cbm.heartbeat()
		cbm.heartbeat()
		if fences.Load() != 1 || !cbm.forceRebalance.Load() {
			t.Fatalf("expected single fence event and forceRebalance=true, got fences=%d force=%v", fences.Load(), cbm.forceRebalance.Load())
		}

		// Recovery resets heartbeatFenced.
		createPathFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, _, _ []byte, _ memd.SubdocDocFlag) error {
			return nil
		}
		cbm.heartbeat()
		if cbm.heartbeatFenced.Load() {
			t.Fatal("expected heartbeatFenced cleared after successful heartbeat")
		}
	})

	t.Run("fresh pod pruning dead peer sets barrierHasDeparture", func(t *testing.T) {
		cfg := newFastMembershipConfig()
		cfg.Dcp.Group.Membership.RebalanceDelay = 5 * time.Second
		bus := EventBus.New()
		cbm := newTestCBMembership(cfg, bus)
		_ = bus.Subscribe(helpers.MembershipChangedBusEventName, cbm.membershipChangedListener)
		cur := time.Now()
		cbm.nowFn = func() time.Time { return cur }

		raw, _ := sonic.Marshal(map[string]Instance{
			"self":      {Type: _type, HeartbeatTime: cur.UnixNano(), ClusterJoinTime: 2, AssignmentStrategy: config.VBucketAssignmentConsistent},
			"dead-peer": {Type: _type, HeartbeatTime: 1, ClusterJoinTime: 1, AssignmentStrategy: config.VBucketAssignmentConsistent},
		})
		getDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte) (*gocbcore.GetResult, error) {
			return &gocbcore.GetResult{Value: raw, Cas: 1}, nil
		}
		deletePathsWithCasFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, _ []string, cas gocbcore.Cas) (gocbcore.Cas, error) {
			return cas + 1, nil
		}
		cbm.monitor()
		cur = cur.Add(upperWaitLimitDuration(cbm.membershipConfig) + time.Millisecond)
		// Reset barrierMemberIDs to simulate first-time topology view where peer is pruned immediately.
		cbm.barrierMu.Lock()
		cbm.barrierMemberIDs = nil
		cbm.barrierHasDeparture = false
		cbm.barrierMu.Unlock()
		cbm.monitor()
		cbm.barrierMu.Lock()
		hasDep := cbm.barrierHasDeparture
		cbm.barrierMu.Unlock()
		if !hasDep {
			t.Fatal("expected barrierHasDeparture=true when fresh pod prunes dead peer")
		}
	})

	t.Run("monitor does not consume forceRebalance while heartbeatFenced is true", func(t *testing.T) {
		bus := EventBus.New()
		var published atomic.Int32
		_ = bus.Subscribe(helpers.MembershipChangedBusEventName, func(_ *membership.Model) {
			published.Add(1)
		})
		cbm := newTestCBMembership(newFastMembershipConfig(), bus)
		cbm.heartbeatFenced.Store(true)
		cbm.forceRebalance.Store(true)
		raw, _ := sonic.Marshal(map[string]Instance{
			"self": {Type: _type, HeartbeatTime: time.Now().UnixNano(), ClusterJoinTime: 1},
		})
		getDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte) (*gocbcore.GetResult, error) {
			return &gocbcore.GetResult{Value: raw, Cas: 1}, nil
		}
		cbm.monitor()
		if published.Load() != 0 || !cbm.forceRebalance.Load() {
			t.Fatalf("expected monitor skipped while fenced: published=%d force=%v", published.Load(), cbm.forceRebalance.Load())
		}
	})

	t.Run("out-of-order reset publish epochs do not falsely supersede newer reservedEpoch", func(t *testing.T) {
		st := &models.CheckpointResetState{Generation: "g1"}
		// R3(vb=2), R2(vb=1), R1(vb=0) publish out of order -> R1 gets publishEpoch=5 while reservedEpoch=1.
		applyPublishedResetOutcome(st, 3, models.CheckpointResetModeEarliest, []uint16{2}, []uint16{2}, false)
		applyPublishedResetOutcome(st, 2, models.CheckpointResetModeEarliest, []uint16{1}, []uint16{1}, false)
		applyPublishedResetOutcome(st, 1, models.CheckpointResetModeEarliest, []uint16{0}, []uint16{0}, false)
		if st.Epoch != 5 || st.VBuckets[0] != 5 || st.ReservedVBuckets[0] != 1 {
			t.Fatalf("unexpected intermediate reset state: %+v", st)
		}
		// R4 (reserved=4 > R1's reserved=1) targeting vb 0 MUST NOT be considered superseded!
		if isResetSuperseded(st, 4, []uint16{0}, false) {
			t.Fatal("newer reservedEpoch=4 falsely superseded by inflated publishEpoch=5 of reservedEpoch=1")
		}
		pub := applyPublishedResetOutcome(st, 4, models.CheckpointResetModeClear, []uint16{0}, []uint16{0}, false)
		if pub != 6 || st.ReservedVBuckets[0] != 4 || st.ClearVBuckets[0] != 4 {
			t.Fatalf("expected R4 clear published at epoch 6, got pub=%d state=%+v", pub, st)
		}

		// Legacy control doc backfill preserves AllEpoch and untouched VBuckets on first partial reset.
		legacy := &models.CheckpointResetState{
			Generation: "leg",
			Epoch:      10,
			NextEpoch:  10,
			AllEpoch:   10,
			VBuckets:   map[uint16]uint64{1: 8},
		}
		applyPublishedResetOutcome(legacy, 11, models.CheckpointResetModeEarliest, []uint16{5}, []uint16{5}, false)
		if legacy.ReservedEpochForVB(6) != 10 || legacy.ReservedEpochForVB(1) != 10 || legacy.ReservedEpochForVB(5) != 11 {
			t.Fatalf("legacy partial reset dropped untouched epoch floors: %+v", legacy)
		}
	})
}
