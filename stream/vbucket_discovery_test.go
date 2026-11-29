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
		m.VBucketCount != 16 || m.VBucketRangeStart != 4 || m.VBucketRangeEnd != 7 {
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
