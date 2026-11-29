package couchbase

import (
	"context"
	"errors"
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

func runMembershipLifecycleTest(
	t *testing.T,
	setup func(*testing.T),
	ctor func(*config.Dcp, Client, EventBus.Bus) membership.Membership,
) {
	t.Helper()
	restoreDocOps(t)
	setup(t)

	bus := EventBus.New()
	cfg := newFastMembershipConfig()
	m := ctor(cfg, &mockClient{}, bus)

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
}

type cbMembershipStore struct {
	mu       sync.Mutex
	indexMap map[string]int64
	docs     map[string][]byte
	cas      atomic.Uint64
}

func setupCBMembershipDocOps(t *testing.T) {
	t.Helper()
	s := &cbMembershipStore{
		indexMap: map[string]int64{"dead-peer": 1, "missing-peer": 2},
		docs:     map[string][]byte{},
	}
	s.cas.Store(1)
	s.docs["dead-peer"], _ = sonic.Marshal(Instance{Type: _type, HeartbeatTime: 1, ClusterJoinTime: 1})

	createPathFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, path, value []byte, _ memd.SubdocDocFlag) error {
		s.mu.Lock()
		defer s.mu.Unlock()
		var joinTime int64
		_ = sonic.Unmarshal(value, &joinTime)
		s.indexMap[string(path[1:len(path)-1])] = joinTime
		return nil
	}
	createDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, id, value []byte, _, _ uint32) error {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.docs[string(id)] = append([]byte(nil), value...)
		return nil
	}
	updateDocumentFn = func(
		_ context.Context, _ *gocbcore.Agent, _, _ string, id, value []byte, _ uint32, expectedCas *gocbcore.Cas,
	) error {
		s.mu.Lock()
		defer s.mu.Unlock()
		if expectedCas != nil {
			var updated map[string]int64
			_ = sonic.Unmarshal(value, &updated)
			s.indexMap = updated
			s.cas.Add(1)
			return nil
		}
		if _, ok := s.docs[string(id)]; !ok {
			return &gocbcore.KeyValueError{StatusCode: memd.StatusKeyNotFound}
		}
		s.docs[string(id)] = append([]byte(nil), value...)
		return nil
	}
	getDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, id []byte) (*gocbcore.GetResult, error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		if string(id) == helpers.Prefix+"test-grp:"+_type+":all" {
			b, _ := sonic.Marshal(s.indexMap)
			return &gocbcore.GetResult{Value: b, Cas: gocbcore.Cas(s.cas.Load())}, nil
		}
		val, ok := s.docs[string(id)]
		if !ok {
			return nil, &gocbcore.KeyValueError{StatusCode: memd.StatusKeyNotFound}
		}
		return &gocbcore.GetResult{Value: append([]byte(nil), val...), Cas: 1}, nil
	}
}

func TestCBMembership_LifecycleAndRebalance(t *testing.T) {
	runMembershipLifecycleTest(t, setupCBMembershipDocOps, NewCBMembership)
}

func TestCBMembership_EdgeCases(t *testing.T) {
	restoreDocOps(t)

	cfg := newFastMembershipConfig()
	cbm := &cbMembership{
		id:               []byte("self"),
		instanceAll:      []byte("all"),
		client:           &mockClient{},
		bus:              EventBus.New(),
		membershipConfig: cfg.GetCouchbaseMembership(),
		config:           cfg,
		infoChan:         make(chan struct{}),
		stopCh:           make(chan struct{}),
	}

	// isClusterChanged comparisons
	idA, idB := "a", "b"
	cbm.lastActiveInstances = []Instance{{ID: &idA}}
	if cbm.isClusterChanged([]Instance{{ID: &idA}}) {
		t.Fatal("expected unchanged cluster")
	}
	if !cbm.isClusterChanged([]Instance{{ID: &idB}}) {
		t.Fatal("expected changed cluster for different ID")
	}

	// monitor handles get error and invalid JSON gracefully.
	getDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte) (*gocbcore.GetResult, error) {
		return nil, errors.New("get fail")
	}
	cbm.monitor()

	getDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte) (*gocbcore.GetResult, error) {
		return &gocbcore.GetResult{Value: []byte("{bad-json")}, nil
	}
	cbm.monitor()

	// heartbeat error logged without panic, and KeyNotFound triggers self re-registration.
	var reRegistered atomic.Bool
	createPathFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _, _, _ []byte, _ memd.SubdocDocFlag) error {
		reRegistered.Store(true)
		return nil
	}
	createDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _, _ []byte, _, _ uint32) error {
		return nil
	}
	updateDocumentFn = func(
		_ context.Context, _ *gocbcore.Agent, _, _ string, _, _ []byte, _ uint32, _ *gocbcore.Cas,
	) error {
		return &gocbcore.KeyValueError{StatusCode: memd.StatusKeyNotFound}
	}
	cbm.heartbeat()
	if !reRegistered.Load() {
		t.Fatal("expected heartbeat StatusKeyNotFound to re-register self")
	}

	// rebalance with self missing triggers re-registration instead of crashing monitor goroutine.
	reRegistered.Store(false)
	cbm.rebalance([]Instance{{ID: &idA}})
	if !reRegistered.Load() {
		t.Fatal("expected missing self in rebalance to trigger re-registration")
	}
}

func TestCBMembership_BoundedCasRetriesAndConcurrentRegister(t *testing.T) {
	restoreDocOps(t)
	cfg := newFastMembershipConfig()
	cbm := &cbMembership{
		id:               []byte("self"),
		instanceAll:      []byte("all"),
		client:           &mockClient{},
		bus:              EventBus.New(),
		membershipConfig: cfg.GetCouchbaseMembership(),
		config:           cfg,
		infoChan:         make(chan struct{}),
		stopCh:           make(chan struct{}),
	}

	// Include a dead peer so updateIndex is actually needed and triggers CAS contention.
	var casAttempts atomic.Int32
	getDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, id []byte) (*gocbcore.GetResult, error) {
		now := time.Now().UnixNano()
		if string(id) == "all" {
			b, _ := sonic.Marshal(map[string]int64{"self": now, "dead": 1})
			return &gocbcore.GetResult{Value: b, Cas: 1}, nil
		}
		if string(id) == "dead" {
			b, _ := sonic.Marshal(Instance{Type: _type, HeartbeatTime: 1, ClusterJoinTime: 1})
			return &gocbcore.GetResult{Value: b, Cas: 1}, nil
		}
		b, _ := sonic.Marshal(Instance{Type: _type, HeartbeatTime: now, ClusterJoinTime: now})
		return &gocbcore.GetResult{Value: b, Cas: 1}, nil
	}
	updateDocumentFn = func(
		_ context.Context, _ *gocbcore.Agent, _, _ string, _, _ []byte, _ uint32, _ *gocbcore.Cas,
	) error {
		casAttempts.Add(1)
		return gocbcore.ErrCasMismatch
	}
	cbm.monitor()
	if casAttempts.Load() != maxMembershipCasRetries {
		t.Fatalf("expected %d bounded CAS retries, got %d", maxMembershipCasRetries, casAttempts.Load())
	}

	// Concurrent heartbeat and registerSelf must be race-free on clusterJoinTime.
	createPathFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _, _, _ []byte, _ memd.SubdocDocFlag) error {
		return nil
	}
	updateDocumentFn = func(
		_ context.Context, _ *gocbcore.Agent, _, _ string, _, _ []byte, _ uint32, _ *gocbcore.Cas,
	) error {
		return nil
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 20 {
			cbm.heartbeat()
		}
	}()
	go func() {
		defer wg.Done()
		for range 20 {
			_ = cbm.registerSelf()
		}
	}()
	wg.Wait()
}

func setupLilMembershipDocOps(t *testing.T) {
	t.Helper()
	var mu sync.Mutex
	allMap := map[string]Instance{}
	var cas atomic.Uint64
	cas.Store(1)
	var casMismatchOnce atomic.Bool
	casMismatchOnce.Store(true)

	deadID := "dead-lil"
	allMap[deadID] = Instance{ID: &deadID, Type: _type, HeartbeatTime: 1, ClusterJoinTime: 1}

	createPathFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte, path, value []byte, _ memd.SubdocDocFlag) error {
		mu.Lock()
		defer mu.Unlock()
		p := string(path)
		if len(p) > len(_heartbeatPath)+1 && p[len(p)-len(_heartbeatPath)-1:] == "."+_heartbeatPath {
			id := p[:len(p)-len(_heartbeatPath)-1]
			var hb int64
			_ = sonic.Unmarshal(value, &hb)
			if inst, ok := allMap[id]; ok {
				inst.HeartbeatTime = hb
				allMap[id] = inst
			}
			return nil
		}
		var inst Instance
		_ = sonic.Unmarshal(value, &inst)
		allMap[p] = inst
		return nil
	}
	getDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte) (*gocbcore.GetResult, error) {
		mu.Lock()
		defer mu.Unlock()
		b, _ := sonic.Marshal(allMap)
		return &gocbcore.GetResult{Value: b, Cas: gocbcore.Cas(cas.Load())}, nil
	}
	updateDocumentFn = func(
		_ context.Context, _ *gocbcore.Agent, _, _ string, _, value []byte, _ uint32, _ *gocbcore.Cas,
	) error {
		if casMismatchOnce.CompareAndSwap(true, false) {
			return gocbcore.ErrCasMismatch
		}
		mu.Lock()
		defer mu.Unlock()
		var updated map[string]Instance
		_ = sonic.Unmarshal(value, &updated)
		allMap = updated
		cas.Add(1)
		return nil
	}
}

func TestLilCBMembership_Lifecycle(t *testing.T) {
	runMembershipLifecycleTest(t, setupLilMembershipDocOps, NewLilCBMembership)
}

func TestLilCBMembership_EdgeCases(t *testing.T) {
	restoreDocOps(t)

	cfg := newFastMembershipConfig()
	l := &lilCbMembership{
		id:               []byte("self"),
		instanceAll:      []byte("all"),
		client:           &mockClient{},
		bus:              EventBus.New(),
		membershipConfig: cfg.GetCouchbaseMembership(),
		config:           cfg,
		infoChan:         make(chan struct{}),
		stopCh:           make(chan struct{}),
	}

	idA, idB := "a", "b"
	l.lastActiveInstances = []Instance{{ID: &idA}}
	if l.isClusterChanged([]Instance{{ID: &idA}}) || !l.isClusterChanged([]Instance{{ID: &idB}}) {
		t.Fatal("unexpected isClusterChanged result")
	}

	createPathFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _, _, _ []byte, _ memd.SubdocDocFlag) error {
		return errors.New("hb fail")
	}
	l.heartbeat()

	getDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte) (*gocbcore.GetResult, error) {
		return nil, errors.New("get fail")
	}
	l.monitor()

	getDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte) (*gocbcore.GetResult, error) {
		return &gocbcore.GetResult{Value: []byte("{bad")}, nil
	}
	l.monitor()

	// Missing "id" / null "id" in lil index JSON must not panic.
	now := time.Now().UnixNano()
	getDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte) (*gocbcore.GetResult, error) {
		// Two entries with identical ClusterJoinTime and missing/null ID fields.
		raw := map[string]Instance{
			"b-peer": {ID: nil, Type: _type, HeartbeatTime: now, ClusterJoinTime: 100},
			"self":   {ID: nil, Type: _type, HeartbeatTime: now, ClusterJoinTime: 100},
		}
		b, _ := sonic.Marshal(raw)
		return &gocbcore.GetResult{Value: b, Cas: 1}, nil
	}
	updateDocumentFn = func(
		_ context.Context, _ *gocbcore.Agent, _, _ string, _, _ []byte, _ uint32, _ *gocbcore.Cas,
	) error {
		return nil
	}
	l.monitor()

	// Missing self triggers re-registration without panicking.
	var reReg atomic.Bool
	createPathFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _, _, _ []byte, _ memd.SubdocDocFlag) error {
		reReg.Store(true)
		return nil
	}
	l.rebalance([]Instance{{ID: &idA}})
	if !reReg.Load() {
		t.Fatal("expected lil rebalance to re-register self when missing")
	}
}

func TestLilCBMembership_CloseUnblocksGetInfoAndEmptyIndex(t *testing.T) {
	restoreDocOps(t)

	// Empty filteredInstances on startup triggers registerSelf instead of hanging forever.
	var reReg atomic.Bool
	createPathFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _, _, _ []byte, _ memd.SubdocDocFlag) error {
		reReg.Store(true)
		return nil
	}
	getDocumentFn = func(_ context.Context, _ *gocbcore.Agent, _, _ string, _ []byte) (*gocbcore.GetResult, error) {
		return &gocbcore.GetResult{Value: []byte(`{}`), Cas: 1}, nil
	}
	cfg := newFastMembershipConfig()
	l := &lilCbMembership{
		id:               []byte("self"),
		instanceAll:      []byte("all"),
		client:           &mockClient{},
		bus:              EventBus.New(),
		membershipConfig: cfg.GetCouchbaseMembership(),
		config:           cfg,
		infoChan:         make(chan struct{}),
		stopCh:           make(chan struct{}),
	}
	l.monitor()
	if !reReg.Load() {
		t.Fatal("expected empty instanceAll to trigger self re-registration")
	}

	gotCh := make(chan *membership.Model, 1)
	go func() { gotCh <- l.GetInfo() }()
	time.Sleep(10 * time.Millisecond)
	l.Close()
	select {
	case <-gotCh:
	case <-time.After(time.Second):
		t.Fatal("lilCbMembership.GetInfo deadlocked on Close")
	}
}
