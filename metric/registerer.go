package metric

import (
	"errors"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
)

type Registerer struct {
	wrap prometheus.Registerer
	cs   map[prometheus.Collector]struct{}
	mu   sync.Mutex
}

func WrapWithRegisterer(reg prometheus.Registerer) *Registerer {
	return &Registerer{
		wrap: reg,
		cs:   make(map[prometheus.Collector]struct{}),
	}
}

func (u *Registerer) Register(c prometheus.Collector) error {
	u.mu.Lock()
	defer u.mu.Unlock()

	if u.wrap == nil {
		return nil
	}

	err := u.wrap.Register(c)
	if err != nil {
		return err
	}
	u.cs[c] = struct{}{}
	return nil
}

func (u *Registerer) unregisterLocked(c prometheus.Collector) bool {
	if u.wrap != nil {
		unregistered := u.wrap.Unregister(c)
		delete(u.cs, c)
		return unregistered
	}
	return false
}

func (u *Registerer) Unregister(c prometheus.Collector) bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.unregisterLocked(c)
}

func (u *Registerer) UnregisterAll() bool {
	u.mu.Lock()
	defer u.mu.Unlock()

	success := true
	for c := range u.cs {
		if !u.unregisterLocked(c) {
			success = false
		}
	}
	return success
}

func (u *Registerer) RegisterAll(cs []prometheus.Collector) error {
	var errs []error
	for i := range cs {
		err := u.Register(cs[i])
		if err != nil {
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}
