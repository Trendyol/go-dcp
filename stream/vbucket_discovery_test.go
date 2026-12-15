package stream

import (
	"sync"
	"testing"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/membership"
	"github.com/asaskevich/EventBus"
)

func TestVBucketDiscovery_StaticAndMetric(t *testing.T) {
	t.Run("default range strategy", func(t *testing.T) {
		cfg := &config.Dcp{}
		cfg.Dcp.Group.Membership.Type = membership.StaticMembershipType
		cfg.Dcp.Group.Membership.MemberNumber = 2
		cfg.Dcp.Group.Membership.TotalMembers = 4

		vbd := NewVBucketDiscovery(nil, cfg, 16, EventBus.New())
		defer vbd.Close()

		vbIDs := vbd.Get()
		if len(vbIDs) != 4 || vbIDs[0] != 4 || vbIDs[3] != 7 {
			t.Fatalf("unexpected vbIDs: %v", vbIDs)
		}

		m := vbd.GetMetric()
		if m.Type != membership.StaticMembershipType || m.AssignmentStrategy != config.VBucketAssignmentRange ||
			m.TotalMembers != 4 || m.MemberNumber != 2 ||
			m.VBucketCount != 16 || m.AssignedVBucketCount != 4 || m.VBucketRangeStart != 4 || m.VBucketRangeEnd != 7 {
			t.Fatalf("unexpected metric: %+v", m)
		}
	})

	t.Run("explicit consistent strategy", func(t *testing.T) {
		cfg := &config.Dcp{}
		cfg.Dcp.Group.Membership.Type = membership.StaticMembershipType
		cfg.Dcp.Group.Membership.AssignmentStrategy = config.VBucketAssignmentConsistent
		cfg.Dcp.Group.Membership.MemberNumber = 2
		cfg.Dcp.Group.Membership.TotalMembers = 4

		vbd := NewVBucketDiscovery(nil, cfg, 16, EventBus.New())
		defer vbd.Close()

		vbIDs := vbd.Get()
		if len(vbIDs) == 0 {
			t.Fatal("expected non-empty consistent vbIDs")
		}
		m := vbd.GetMetric()
		if m.AssignmentStrategy != config.VBucketAssignmentConsistent || m.AssignedVBucketCount != len(vbIDs) {
			t.Fatalf("unexpected explicit consistent metric: %+v", m)
		}
	})
}

func TestVBucketDiscovery_DynamicAndHaAndConcurrent(t *testing.T) {
	for _, mType := range []string{membership.DynamicMembershipType, membership.KubernetesHaMembershipType} {
		t.Run(mType, func(t *testing.T) {
			bus := EventBus.New()
			cfg := &config.Dcp{}
			cfg.Dcp.Group.Membership.Type = mType
			cfg.Dcp.Group.Membership.AssignmentStrategy = config.VBucketAssignmentRange

			vbd := NewVBucketDiscovery(nil, cfg, 8, bus)
			defer vbd.Close()

			bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{MemberNumber: 1, TotalMembers: 2})
			bus.WaitAsync()

			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				for range 30 {
					ids := vbd.Get()
					if len(ids) != 4 {
						t.Errorf("expected 4 vbs, got %d", len(ids))
					}
				}
			}()
			go func() {
				defer wg.Done()
				for range 30 {
					_ = vbd.GetMetric()
				}
			}()
			wg.Wait()
		})
	}
}

func TestVBucketDiscovery_UnknownMembershipPanics(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic on unknown membership type")
		}
	}()
	cfg := &config.Dcp{}
	cfg.Dcp.Group.Membership.Type = "unknown-type"
	NewVBucketDiscovery(nil, cfg, 8, EventBus.New())
}

func TestVBucketDiscovery_OverscaledAndInvalidMembershipNoPanic(t *testing.T) {
	// TotalMembers (6) > vBucketNumber (4): member 6 receives 0 vBuckets cleanly without panicking.
	cfg := &config.Dcp{}
	cfg.Dcp.Group.Membership.Type = membership.StaticMembershipType
	cfg.Dcp.Group.Membership.MemberNumber = 6
	cfg.Dcp.Group.Membership.TotalMembers = 6

	vbd := NewVBucketDiscovery(nil, cfg, 4, EventBus.New())
	defer vbd.Close()
	if ids := vbd.Get(); len(ids) != 0 {
		t.Fatalf("expected 0 vBuckets for overscaled member, got %v", ids)
	}

	// Invalid membership info (TotalMembers=0) returns nil instead of dividing by zero.
	badCfg := &config.Dcp{}
	badCfg.Dcp.Group.Membership.Type = membership.StaticMembershipType
	badCfg.Dcp.Group.Membership.MemberNumber = 0
	badCfg.Dcp.Group.Membership.TotalMembers = 0
	badVBD := NewVBucketDiscovery(nil, badCfg, 4, EventBus.New())
	defer badVBD.Close()
	if ids := badVBD.Get(); ids != nil {
		t.Fatalf("expected nil for invalid membership, got %v", ids)
	}
}

func TestVBucketDiscovery_ConsistentAssignmentMinimalMovement(t *testing.T) {
	const numVBs = 1024

	ownerMap := func(total int) map[uint16]int {
		owners := make(map[uint16]int, numVBs)
		for m := 1; m <= total; m++ {
			cfg := &config.Dcp{}
			cfg.Dcp.Group.Membership.Type = membership.StaticMembershipType
			cfg.Dcp.Group.Membership.AssignmentStrategy = config.VBucketAssignmentConsistent
			cfg.Dcp.Group.Membership.MemberNumber = m
			cfg.Dcp.Group.Membership.TotalMembers = total

			vbd := NewVBucketDiscovery(nil, cfg, numVBs, EventBus.New())
			ids := vbd.Get()
			vbd.Close()

			for i, vb := range ids {
				if i > 0 && vb <= ids[i-1] {
					t.Fatalf("vbIDs not strictly sorted for member %d/%d", m, total)
				}
				if prev, dup := owners[vb]; dup {
					t.Fatalf("duplicate owner for vb %d: member %d and %d", vb, prev, m)
				}
				owners[vb] = m
			}
		}
		if len(owners) != numVBs {
			t.Fatalf("expected all %d vBuckets assigned for total=%d, got %d", numVBs, total, len(owners))
		}
		return owners
	}

	// Scale up 3 -> 4: no vBucket may move between existing members 1..3; only moves to member 4.
	o3 := ownerMap(3)
	o4 := ownerMap(4)
	movedTo4 := 0
	for vb := range uint16(numVBs) {
		if o3[vb] != o4[vb] {
			if o4[vb] != 4 {
				t.Fatalf("vb %d moved between existing members %d -> %d on scale up 3->4", vb, o3[vb], o4[vb])
			}
			movedTo4++
		}
	}
	// Expected ~256 (~25%), verify reasonable balance around 1/4.
	if movedTo4 < 200 || movedTo4 > 312 {
		t.Fatalf("unexpected movement count on 3->4 scale up: %d (want ~256)", movedTo4)
	}

	// Scale down 4 -> 3: every vBucket on members 1..3 stays put; only member 4's vBuckets redistribute.
	for vb := range uint16(numVBs) {
		if o4[vb] != 4 && o3[vb] != o4[vb] {
			t.Fatalf("vb %d on surviving member %d moved to %d on scale down 4->3", vb, o4[vb], o3[vb])
		}
	}
}

func TestVBucketDiscovery_HRWAssignmentAndLeaderCrashZeroChurn(t *testing.T) {
	const numVBs = 1024

	ownerMap := func(memberIDs []string, strategy string) map[uint16]string {
		owners := make(map[uint16]string, numVBs)
		for idx, id := range memberIDs {
			bus := EventBus.New()
			cfg := &config.Dcp{}
			cfg.Dcp.Group.Membership.Type = membership.KubernetesHaMembershipType
			vbd := NewVBucketDiscovery(nil, cfg, numVBs, bus)
			bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{
				MemberNumber:       idx + 1,
				TotalMembers:       len(memberIDs),
				MemberID:           id,
				MemberIDs:          memberIDs,
				Epoch:              membership.ComputeTopologyEpoch(strategy, memberIDs),
				AssignmentStrategy: strategy,
			})
			bus.WaitAsync()

			ids := vbd.Get()
			vbd.Close()

			for i, vb := range ids {
				if i > 0 && vb <= ids[i-1] {
					t.Fatalf("vbIDs not sorted for %s", id)
				}
				if prev, dup := owners[vb]; dup {
					t.Fatalf("duplicate owner for vb %d: %s and %s", vb, prev, id)
				}
				owners[vb] = id
			}
		}
		if len(owners) != numVBs {
			t.Fatalf("assigned %d vBuckets, want %d", len(owners), numVBs)
		}
		return owners
	}

	initial := []string{"pod-a", "pod-b", "pod-c", "pod-d"}
	oInitial := ownerMap(initial, config.VBucketAssignmentConsistent)

	// Leader / Member 1 ("pod-a") crashes: surviving pods b, c, d keep 100% of their vBuckets!
	afterLeaderCrash := []string{"pod-b", "pod-c", "pod-d"}
	oCrash := ownerMap(afterLeaderCrash, config.VBucketAssignmentConsistent)
	for vb := range uint16(numVBs) {
		if oInitial[vb] != "pod-a" && oCrash[vb] != oInitial[vb] {
			t.Fatalf("HRW survivor churn: vb %d moved %s -> %s when leader pod-a crashed", vb, oInitial[vb], oCrash[vb])
		}
	}

	// Scale up by adding "pod-e": 0 vBuckets move between surviving pods a..d.
	scaledUp := []string{"pod-a", "pod-b", "pod-c", "pod-d", "pod-e"}
	oScaleUp := ownerMap(scaledUp, config.VBucketAssignmentConsistent)
	movedToE := 0
	for vb := range uint16(numVBs) {
		if oInitial[vb] != oScaleUp[vb] {
			if oScaleUp[vb] != "pod-e" {
				t.Fatalf("HRW scale-up churn: vb %d moved %s -> %s instead of pod-e", vb, oInitial[vb], oScaleUp[vb])
			}
			movedToE++
		}
	}
	if movedToE < 150 || movedToE > 260 {
		t.Fatalf("unexpected HRW share for pod-e: %d (want ~205)", movedToE)
	}

	// Rolling-upgrade fallback: negotiated strategy="range" overrides default consistent.
	bus := EventBus.New()
	cfg := &config.Dcp{}
	cfg.Dcp.Group.Membership.Type = membership.KubernetesHaMembershipType
	vbd := NewVBucketDiscovery(nil, cfg, 16, bus)
	defer vbd.Close()
	bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{
		MemberNumber:       2,
		TotalMembers:       4,
		MemberID:           "pod-b",
		MemberIDs:          initial,
		Epoch:              42,
		AssignmentStrategy: config.VBucketAssignmentRange,
	})
	bus.WaitAsync()

	got := vbd.Get()
	if len(got) != 4 || got[0] != 4 || got[3] != 7 {
		t.Fatalf("negotiated range fallback returned %v, want [4 5 6 7]", got)
	}
	if m := vbd.GetMetric(); m.AssignmentStrategy != config.VBucketAssignmentRange {
		t.Fatalf("metric strategy = %q, want range", m.AssignmentStrategy)
	}
}

func TestVBucketDiscovery_HasPendingMembershipChange_NoSpuriousRebalanceOnEmptyStrategy(t *testing.T) {
	t.Run("static membership reports no pending change after Get", func(t *testing.T) {
		cfg := &config.Dcp{}
		cfg.Dcp.Group.Membership.Type = membership.StaticMembershipType
		cfg.Dcp.Group.Membership.MemberNumber = 1
		cfg.Dcp.Group.Membership.TotalMembers = 1

		vbd := NewVBucketDiscovery(nil, cfg, 16, EventBus.New()).(*vBucketDiscovery)
		defer vbd.Close()

		_ = vbd.Get()
		if vbd.HasPendingMembershipChange() {
			t.Fatal("static membership must not report pending membership change when unchanged")
		}
	})

	t.Run("dynamic membership reports change only on real update", func(t *testing.T) {
		bus := EventBus.New()
		cfg := &config.Dcp{}
		cfg.Dcp.Group.Membership.Type = membership.DynamicMembershipType

		vbd := NewVBucketDiscovery(nil, cfg, 16, bus).(*vBucketDiscovery)
		defer vbd.Close()

		bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{MemberNumber: 1, TotalMembers: 2})
		bus.WaitAsync()

		_ = vbd.Get()
		if vbd.HasPendingMembershipChange() {
			t.Fatal("unchanged dynamic membership with empty AssignmentStrategy must not report pending change")
		}

		bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{MemberNumber: 1, TotalMembers: 3})
		bus.WaitAsync()
		if !vbd.HasPendingMembershipChange() {
			t.Fatal("expected pending membership change after TotalMembers changed 2 -> 3")
		}
	})

	t.Run("negotiated strategy change still triggers pending change", func(t *testing.T) {
		bus := EventBus.New()
		cfg := &config.Dcp{}
		cfg.Dcp.Group.Membership.Type = membership.KubernetesHaMembershipType

		vbd := NewVBucketDiscovery(nil, cfg, 16, bus).(*vBucketDiscovery)
		defer vbd.Close()

		bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{
			MemberNumber:       1,
			TotalMembers:       2,
			MemberID:           "pod-a",
			MemberIDs:          []string{"pod-a", "pod-b"},
			AssignmentStrategy: config.VBucketAssignmentConsistent,
		})
		bus.WaitAsync()

		_ = vbd.Get()
		if vbd.HasPendingMembershipChange() {
			t.Fatal("unchanged kubernetesHa membership must not report pending change")
		}

		bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{
			MemberNumber:       1,
			TotalMembers:       2,
			MemberID:           "pod-a",
			MemberIDs:          []string{"pod-a", "pod-b"},
			AssignmentStrategy: config.VBucketAssignmentRange,
		})
		bus.WaitAsync()
		if !vbd.HasPendingMembershipChange() {
			t.Fatal("expected pending membership change when negotiated AssignmentStrategy changed consistent -> range")
		}
	})
}

type metricProviderMembership struct {
	membership.Membership
	m *couchbase.MembershipMetric
}

func (m *metricProviderMembership) GetMetric() *couchbase.MembershipMetric { return m.m }

func TestVBucketDiscovery_HasAppliedAssignmentMetricsAndUnknownType(t *testing.T) {
	cfg := &config.Dcp{}
	cfg.Dcp.Group.Membership.Type = membership.StaticMembershipType
	cfg.Dcp.Group.Membership.MemberNumber = 1
	cfg.Dcp.Group.Membership.TotalMembers = 2

	vbd := NewVBucketDiscovery(nil, cfg, 8, EventBus.New()).(*vBucketDiscovery)
	defer vbd.Close()

	if vbd.HasAppliedAssignment() {
		t.Fatal("expected HasAppliedAssignment=false before Get()")
	}
	if vbd.AppliedEpoch() != 0 || vbd.AppliedTotalMembers() != 0 {
		t.Fatal("expected zero AppliedEpoch/AppliedTotalMembers before Get()")
	}
	if vbd.normalizeModel(nil) != nil {
		t.Fatal("expected normalizeModel(nil) == nil")
	}
	if vbd.GetMembershipMetric() != nil {
		t.Fatal("expected nil GetMembershipMetric for static membership")
	}

	_ = vbd.Get()
	if !vbd.HasAppliedAssignment() {
		t.Fatal("expected HasAppliedAssignment=true after Get()")
	}

	// MembershipMetricProvider delegation.
	wantMetric := &couchbase.MembershipMetric{DeadPruned: 3}
	vbd.membership = &metricProviderMembership{Membership: vbd.membership, m: wantMetric}
	if got := vbd.GetMembershipMetric(); got == nil || got.DeadPruned != 3 {
		t.Fatalf("GetMembershipMetric() = %+v, want DeadPruned=3", got)
	}

	// Unknown membership type panics.
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic on unknown membership type")
		}
	}()
	badCfg := &config.Dcp{}
	badCfg.Dcp.Group.Membership.Type = "unknown-type"
	NewVBucketDiscovery(nil, badCfg, 8, EventBus.New())
}

type mutableTestMembership struct {
	mu   sync.RWMutex
	info *membership.Model
}

func (m *mutableTestMembership) GetInfo() *membership.Model {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.info
}

func (m *mutableTestMembership) Close() {}

func (m *mutableTestMembership) set(info *membership.Model) {
	m.mu.Lock()
	m.info = info
	m.mu.Unlock()
}

func TestVBucketDiscovery_PendingForceFullAndZeroEpoch(t *testing.T) {
	mm := &mutableTestMembership{
		info: &membership.Model{MemberNumber: 1, TotalMembers: 2, Epoch: 5},
	}
	vbd := &vBucketDiscovery{
		membership:             mm,
		vBucketDiscoveryMetric: &VBucketDiscoveryMetric{},
		vBucketNumber:          4,
		assignmentStrategy:     config.VBucketAssignmentRange,
		closedCh:               make(chan struct{}),
	}

	_ = vbd.Get()
	if got := vbd.CurrentEpoch(); got != 5 {
		t.Fatalf("CurrentEpoch() = %d, want 5", got)
	}
	if changed, forceFull := vbd.PendingMembershipChange(); changed || forceFull {
		t.Fatalf("expected no pending change right after Get(), got changed=%v forceFull=%v", changed, forceFull)
	}

	// Same topology & epoch, new pointer with ForceFullRebalance: true.
	mm.set(&membership.Model{MemberNumber: 1, TotalMembers: 2, Epoch: 5, ForceFullRebalance: true})
	if changed, forceFull := vbd.PendingMembershipChange(); !changed || !forceFull {
		t.Fatalf("expected (true, true) for ForceFullRebalance model, got (%v, %v)", changed, forceFull)
	}
	if !vbd.HasPendingMembershipChange() {
		t.Fatal("expected HasPendingMembershipChange() == true for ForceFullRebalance model")
	}

	// Applying the ForceFullRebalance model clears pending status for that pointer.
	_ = vbd.Get()
	if changed, forceFull := vbd.PendingMembershipChange(); changed || forceFull {
		t.Fatalf("expected (false, false) after applying ForceFullRebalance model, got (%v, %v)", changed, forceFull)
	}

	// Epoch reset to 0 must be reported verbatim instead of falling back to lastAppliedInfo.Epoch (5).
	mm.set(&membership.Model{MemberNumber: 1, TotalMembers: 2, Epoch: 0})
	if got := vbd.CurrentEpoch(); got != 0 {
		t.Fatalf("CurrentEpoch() = %d, want 0 when current model has Epoch=0", got)
	}
}
