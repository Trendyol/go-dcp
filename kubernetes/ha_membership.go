package kubernetes

import (
	"sync"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/membership"
	"github.com/asaskevich/EventBus"
)

type haMembership struct {
	info     *membership.Model
	infoChan chan struct{}
	bus      EventBus.Bus
	mu       sync.RWMutex
	once     sync.Once
}

func (h *haMembership) GetInfo() *membership.Model {
	h.mu.RLock()
	info := h.info
	h.mu.RUnlock()
	if info != nil {
		return info
	}

	<-h.infoChan

	h.mu.RLock()
	info = h.info
	h.mu.RUnlock()
	return info
}

func (h *haMembership) Close() {
	err := h.bus.Unsubscribe(helpers.MembershipChangedBusEventName, h.membershipChangedListener)
	if err != nil {
		logger.Log.Error("error while unsubscribe", "error", err)
	}
}

func (h *haMembership) membershipChangedListener(model *membership.Model) {
	h.mu.Lock()
	h.info = model
	h.mu.Unlock()
	h.once.Do(func() {
		close(h.infoChan)
	})
}

func NewHaMembership(_ *config.Dcp, bus EventBus.Bus) membership.Membership {
	ham := &haMembership{
		infoChan: make(chan struct{}),
		bus:      bus,
	}

	err := bus.SubscribeAsync(helpers.MembershipChangedBusEventName, ham.membershipChangedListener, true)
	if err != nil {
		logger.Log.Error("error while subscribe membership changed event", "error", err)
		panic(err)
	}

	return ham
}
