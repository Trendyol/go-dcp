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
	stopCh   chan struct{}
	bus      EventBus.Bus
	mu       sync.RWMutex
	once     sync.Once
	stopOnce sync.Once
}

func (d *dynamicMembership) getInfo() *Model {
	d.mu.RLock()
	info := d.info
	d.mu.RUnlock()
	return info
}

func (d *dynamicMembership) GetInfo() *Model {
	if info := d.getInfo(); info != nil {
		return info
	}

	logger.Log.Info("dynamic membership waiting first request")
	select {
	case <-d.infoChan:
		return d.getInfo()
	case <-d.stopCh:
		return d.getInfo()
	}
}

func (d *dynamicMembership) Close() {
	d.stopOnce.Do(func() {
		if err := d.bus.Unsubscribe(helpers.MembershipChangedBusEventName, d.membershipChangedListener); err != nil {
			logger.Log.Debug("dynamic membership unsubscribe skipped", "error", err)
		}
		close(d.stopCh)
	})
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
		stopCh:   make(chan struct{}),
		bus:      bus,
	}

	err := bus.Subscribe(helpers.MembershipChangedBusEventName, dm.membershipChangedListener)
	if err != nil {
		logger.Log.Error("error while subscribe membership changed event", "error", err)
		panic(err)
	}

	return dm
}
