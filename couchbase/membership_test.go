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

	infoCh := make(chan *membership.Model, 1)
	go func() {
		infoCh <- m.GetInfo()
	}()

	select {
	case info := <-infoCh:
		if info.MemberNumber != 1 || info.TotalMembers != 1 {
			t.Fatalf("unexpected info: %+v", info)
		}
	case <-time.After(2 * time.Second):
		m.Close()
		t.Fatal("timed out waiting for GetInfo")
	}

	if got := m.GetInfo(); got.MemberNumber != 1 {
		t.Fatalf("cached GetInfo = %+v", got)
	}
	time.Sleep(30 * time.Millisecond)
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
	deletePathFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, path []byte) error {
		key := string(path)
		deletedPaths.Store(key, true)
		if key == "dead-1" {
			return &gocbcore.KeyValueError{StatusCode: memd.StatusSubDocPathNotFound}
		}
		return nil
	}

	cbm.monitor()
	if _, ok := deletedPaths.Load("dead-1"); !ok {
		t.Fatal("expected dead-1 to be pruned via deletePathFn")
	}
	if _, ok := deletedPaths.Load("dead-2"); !ok {
		t.Fatal("expected dead-2 to be pruned via deletePathFn")
	}
	if info := cbm.getInfo(); info == nil || info.TotalMembers != 1 || info.MemberNumber != 1 {
		t.Fatalf("expected rebalance to (1,1) after pruning, got %+v", info)
	}

	// Non-benign prune error must not advance lastIndexCas.
	deletePathFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _, _ []byte) error {
		return errors.New("transient kv timeout")
	}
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
	deletePathFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _, _ []byte) error {
		return errors.New("delete fail")
	}
	cbm.monitor()
	if m := cbm.GetMetric(); m.ErrorPrune != 1 || m.DeadPruned != 0 {
		t.Fatalf("unexpected metric after prune fail: %+v", m)
	}

	deletePathFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _, _ []byte) error {
		return nil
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
