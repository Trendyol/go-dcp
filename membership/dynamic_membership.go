package membership

import (
	"sync"

	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/asaskevich/EventBus"
)

type dynamicMembership struct {
	info     *Model
	infoChan chan struct{}
	bus      EventBus.Bus
	mu       sync.RWMutex
	once     sync.Once
}

func (d *dynamicMembership) GetInfo() *Model {
	d.mu.RLock()
	info := d.info
	d.mu.RUnlock()
	if info != nil {
		return info
	}

	logger.Log.Info("dynamic membership waiting first request")
	<-d.infoChan

	d.mu.RLock()
	info = d.info
	d.mu.RUnlock()
	return info
}

func (d *dynamicMembership) Close() {
	err := d.bus.Unsubscribe(helpers.MembershipChangedBusEventName, d.membershipChangedListener)
	if err != nil {
		logger.Log.Error("error while unsubscribe", "error", err)
	}
}

func (d *dynamicMembership) membershipChangedListener(m *Model) {
	d.mu.Lock()
	d.info = m
	d.mu.Unlock()
	d.once.Do(func() {
		close(d.infoChan)
	})
}

func NewDynamicMembership(bus EventBus.Bus) Membership {
	dm := &dynamicMembership{
		infoChan: make(chan struct{}),
		bus:      bus,
	}

	err := bus.SubscribeAsync(helpers.MembershipChangedBusEventName, dm.membershipChangedListener, true)
	if err != nil {
		logger.Log.Error("error while subscribe membership changed event", "error", err)
		panic(err)
	}

	return dm
}
