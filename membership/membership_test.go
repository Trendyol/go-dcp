package membership

import (
	"sync"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/asaskevich/EventBus"
)

func TestModel_IsChanged(t *testing.T) {
	m := &Model{
		MemberNumber:       1,
		TotalMembers:       3,
		MemberID:           "pod-a",
		AssignmentStrategy: config.VBucketAssignmentConsistent,
		MemberIDs:          []string{"pod-a", "pod-b", "pod-c"},
	}

	if !m.IsChanged(nil) {
		t.Fatal("expected IsChanged(nil) to be true")
	}
	if m.IsChanged(&Model{
		MemberNumber:       1,
		TotalMembers:       3,
		MemberID:           "pod-a",
		AssignmentStrategy: config.VBucketAssignmentConsistent,
		MemberIDs:          []string{"pod-a", "pod-b", "pod-c"},
	}) {
		t.Fatal("expected IsChanged to be false for equal model")
	}
	if !m.IsChanged(&Model{MemberNumber: 2, TotalMembers: 3, MemberID: "pod-a", AssignmentStrategy: config.VBucketAssignmentConsistent, MemberIDs: m.MemberIDs}) {
		t.Fatal("expected IsChanged to be true when MemberNumber differs")
	}
	if !m.IsChanged(&Model{MemberNumber: 1, TotalMembers: 4, MemberID: "pod-a", AssignmentStrategy: config.VBucketAssignmentConsistent, MemberIDs: m.MemberIDs}) {
		t.Fatal("expected IsChanged to be true when TotalMembers differs")
	}
	if !m.IsChanged(&Model{MemberNumber: 1, TotalMembers: 3, MemberID: "pod-b", AssignmentStrategy: config.VBucketAssignmentConsistent, MemberIDs: m.MemberIDs}) {
		t.Fatal("expected IsChanged to be true when MemberID differs")
	}
	if !m.IsChanged(&Model{MemberNumber: 1, TotalMembers: 3, MemberID: "pod-a", AssignmentStrategy: config.VBucketAssignmentRange, MemberIDs: m.MemberIDs}) {
		t.Fatal("expected IsChanged to be true when AssignmentStrategy differs")
	}
	if !m.IsChanged(&Model{MemberNumber: 1, TotalMembers: 3, MemberID: "pod-a", AssignmentStrategy: config.VBucketAssignmentConsistent, MemberIDs: []string{"pod-a", "pod-b", "pod-d"}}) {
		t.Fatal("expected IsChanged to be true when MemberIDs differ")
	}

	mWithEpoch := &Model{
		MemberNumber:       1,
		TotalMembers:       3,
		MemberID:           "pod-a",
		AssignmentStrategy: config.VBucketAssignmentConsistent,
		MemberIDs:          []string{"pod-a", "pod-b", "pod-c"},
		Epoch:              100,
	}
	if mWithEpoch.IsChanged(&Model{
		MemberNumber:       1,
		TotalMembers:       3,
		MemberID:           "pod-a",
		AssignmentStrategy: config.VBucketAssignmentConsistent,
		MemberIDs:          []string{"pod-a", "pod-b", "pod-c"},
		Epoch:              100,
	}) {
		t.Fatal("expected IsChanged to be false when Epoch matches")
	}
	if !mWithEpoch.IsChanged(&Model{
		MemberNumber:       1,
		TotalMembers:       3,
		MemberID:           "pod-a",
		AssignmentStrategy: config.VBucketAssignmentConsistent,
		MemberIDs:          []string{"pod-a", "pod-b", "pod-c"},
		Epoch:              101,
	}) {
		t.Fatal("expected IsChanged to be true when non-zero Epochs differ")
	}

	forced := *mWithEpoch
	forced.ForceFullRebalance = true
	if !forced.IsChanged(mWithEpoch) {
		t.Fatal("expected IsChanged to be true when ForceFullRebalance is set")
	}
	if mWithEpoch.IsChanged(&forced) {
		t.Fatal("expected IsChanged to be false when only previous model had ForceFullRebalance")
	}
}

func TestComputeTopologyEpochAndDepartedMember(t *testing.T) {
	if got := ComputeTopologyEpoch(config.VBucketAssignmentConsistent, nil); got != 0 {
		t.Fatalf("empty topology epoch = %d, want 0", got)
	}

	e1 := ComputeTopologyEpoch(config.VBucketAssignmentConsistent, []string{"pod-a", "pod-b"})
	e2 := ComputeTopologyEpoch(config.VBucketAssignmentConsistent, []string{"pod-a", "pod-b"})
	eRange := ComputeTopologyEpoch(config.VBucketAssignmentRange, []string{"pod-a", "pod-b"})
	eScale := ComputeTopologyEpoch(config.VBucketAssignmentConsistent, []string{"pod-a", "pod-b", "pod-c"})
	if e1 == 0 || e1 != e2 {
		t.Fatalf("expected deterministic non-zero epoch, got e1=%d e2=%d", e1, e2)
	}
	if e1 == eRange {
		t.Fatal("expected different epoch when strategy changes")
	}
	if e1 == eScale {
		t.Fatal("expected different epoch when member set changes")
	}

	if HasDepartedMember(nil, []string{"a"}) {
		t.Fatal("empty previous list should not report departure")
	}
	if HasDepartedMember([]string{"a", "b"}, []string{"a", "b", "c"}) {
		t.Fatal("scale-up should not report departure")
	}
	if HasDepartedMember([]string{"a", "b"}, []string{"a", "b"}) {
		t.Fatal("identical member set should not report departure")
	}
	if !HasDepartedMember([]string{"a", "b", "c"}, []string{"a", "c"}) {
		t.Fatal("missing member b should report departure")
	}
	if !HasDepartedMember([]string{"a", "b"}, []string{"a", "c"}) {
		t.Fatal("member replacement b->c should report departure")
	}
}

func TestStaticMembership(t *testing.T) {
	cfg := &config.Dcp{
		Dcp: config.ExternalDcp{
			Group: config.DCPGroup{
				Membership: config.DCPGroupMembership{
					MemberNumber: 2,
					TotalMembers: 5,
				},
			},
		},
	}

	sm := NewStaticMembership(cfg)
	info := sm.GetInfo()
	if info.MemberNumber != 2 || info.TotalMembers != 5 {
		t.Fatalf("unexpected info: %+v", info)
	}
	sm.Close()
}

func TestDynamicMembership_WaitAndUpdate(t *testing.T) {
	bus := EventBus.New()
	dm := NewDynamicMembership(bus)
	defer dm.Close()

	gotCh := make(chan *Model, 1)
	go func() {
		gotCh <- dm.GetInfo()
	}()

	time.Sleep(15 * time.Millisecond)
	bus.Publish(helpers.MembershipChangedBusEventName, &Model{MemberNumber: 1, TotalMembers: 2})

	select {
	case got := <-gotCh:
		if got.MemberNumber != 1 || got.TotalMembers != 2 {
			t.Fatalf("unexpected initial info: %+v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for initial dynamic membership info")
	}

	bus.Publish(helpers.MembershipChangedBusEventName, &Model{MemberNumber: 2, TotalMembers: 4})
	bus.WaitAsync()

	updated := dm.GetInfo()
	if updated.MemberNumber != 2 || updated.TotalMembers != 4 {
		t.Fatalf("unexpected updated info: %+v", updated)
	}
}

func TestDynamicMembership_EventBeforeGetInfoAndConcurrent(t *testing.T) {
	bus := EventBus.New()
	dm := NewDynamicMembership(bus)

	bus.Publish(helpers.MembershipChangedBusEventName, &Model{MemberNumber: 1, TotalMembers: 3})
	bus.WaitAsync()

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				info := dm.GetInfo()
				if info == nil {
					t.Error("got nil info")
				}
			}
		}()
	}

	for i := range 20 {
		bus.Publish(helpers.MembershipChangedBusEventName, &Model{MemberNumber: 1, TotalMembers: i + 1})
	}
	bus.WaitAsync()
	wg.Wait()

	dm.Close()
	// Calling Close twice exercises the unsubscribe error path cleanly.
	dm.Close()

	// GetInfo unblocks when Close is called before any membership event arrives.
	dm2 := NewDynamicMembership(EventBus.New())
	gotCh := make(chan *Model, 1)
	go func() {
		gotCh <- dm2.GetInfo()
	}()
	time.Sleep(15 * time.Millisecond)
	dm2.Close()
	select {
	case m := <-gotCh:
		if m != nil {
			t.Fatalf("expected nil info after Close without events, got %+v", m)
		}
	case <-time.After(time.Second):
		t.Fatal("DynamicMembership.GetInfo deadlocked after Close")
	}
}
