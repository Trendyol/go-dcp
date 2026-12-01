package stream

import (
	"sync"
	"testing"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/membership"
	"github.com/asaskevich/EventBus"
)

func TestVBucketDiscovery_StaticAndMetric(t *testing.T) {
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
	if m.Type != membership.StaticMembershipType || m.TotalMembers != 4 || m.MemberNumber != 2 ||
		m.VBucketCount != 16 || m.AssignedVBucketCount != 4 || m.VBucketRangeStart != 4 || m.VBucketRangeEnd != 7 {
		t.Fatalf("unexpected metric: %+v", m)
	}
}

func TestVBucketDiscovery_DynamicAndHaAndConcurrent(t *testing.T) {
	for _, mType := range []string{membership.DynamicMembershipType, membership.KubernetesHaMembershipType} {
		t.Run(mType, func(t *testing.T) {
			bus := EventBus.New()
			cfg := &config.Dcp{}
			cfg.Dcp.Group.Membership.Type = mType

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
