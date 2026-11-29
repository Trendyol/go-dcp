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
	m := &Model{MemberNumber: 1, TotalMembers: 3}

	if !m.IsChanged(nil) {
		t.Fatal("expected IsChanged(nil) to be true")
	}
	if m.IsChanged(&Model{MemberNumber: 1, TotalMembers: 3}) {
		t.Fatal("expected IsChanged to be false for equal model")
	}
	if !m.IsChanged(&Model{MemberNumber: 2, TotalMembers: 3}) {
		t.Fatal("expected IsChanged to be true when MemberNumber differs")
	}
	if !m.IsChanged(&Model{MemberNumber: 1, TotalMembers: 4}) {
		t.Fatal("expected IsChanged to be true when TotalMembers differs")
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
