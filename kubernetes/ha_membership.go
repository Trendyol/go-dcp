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
	stopCh   chan struct{}
	bus      EventBus.Bus
	mu       sync.RWMutex
	once     sync.Once
	stopOnce sync.Once
}

func (h *haMembership) getInfo() *membership.Model {
	h.mu.RLock()
	info := h.info
	h.mu.RUnlock()
	return info
}

func (h *haMembership) GetInfo() *membership.Model {
	if info := h.getInfo(); info != nil {
		return info
	}

	select {
	case <-h.infoChan:
		return h.getInfo()
	case <-h.stopCh:
		return h.getInfo()
	}
}

func (h *haMembership) Close() {
	h.stopOnce.Do(func() {
		if err := h.bus.Unsubscribe(helpers.MembershipChangedBusEventName, h.membershipChangedListener); err != nil {
			logger.Log.Debug("ha membership unsubscribe skipped", "error", err)
		}
		close(h.stopCh)
	})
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
		stopCh:   make(chan struct{}),
		bus:      bus,
	}

	err := bus.Subscribe(helpers.MembershipChangedBusEventName, ham.membershipChangedListener)
	if err != nil {
		logger.Log.Error("error while subscribe membership changed event", "error", err)
		panic(err)
	}

	return ham
}
