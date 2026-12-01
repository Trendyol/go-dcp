package metric

import (
	"errors"
	"reflect"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
)

type Registerer struct {
	wrap prometheus.Registerer
	cs   []prometheus.Collector
	mu   sync.Mutex
}

func WrapWithRegisterer(reg prometheus.Registerer) *Registerer {
	return &Registerer{
		wrap: reg,
	}
}

func sameCollector(a, b prometheus.Collector) bool {
	if a == nil || b == nil {
		return a == b
	}
	ta, tb := reflect.TypeOf(a), reflect.TypeOf(b)
	if ta != tb {
		return false
	}
	if ta.Comparable() {
		return a == b
	}
	if ta.Kind() == reflect.Func {
		return reflect.ValueOf(a).Pointer() == reflect.ValueOf(b).Pointer()
	}
	return reflect.DeepEqual(a, b)
}

func (u *Registerer) Register(c prometheus.Collector) error {
	if c == nil {
		return errors.New("collector cannot be nil")
	}

	u.mu.Lock()
	defer u.mu.Unlock()

	if u.wrap == nil {
		return nil
	}

	err := u.wrap.Register(c)
	if err != nil {
		return err
	}
	u.cs = append(u.cs, c)
	return nil
}

func (u *Registerer) removeTrackedLocked(c prometheus.Collector) {
	for i, existing := range u.cs {
		if sameCollector(existing, c) {
			u.cs = append(u.cs[:i], u.cs[i+1:]...)
			return
		}
	}
}

func (u *Registerer) unregisterLocked(c prometheus.Collector) bool {
	if c == nil || u.wrap == nil {
		return false
	}
	unregistered := u.wrap.Unregister(c)
	u.removeTrackedLocked(c)
	return unregistered
}

func (u *Registerer) Unregister(c prometheus.Collector) bool {
	if c == nil {
		return false
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.unregisterLocked(c)
}

func (u *Registerer) UnregisterAll() bool {
	u.mu.Lock()
	defer u.mu.Unlock()

	collectors := u.cs
	u.cs = nil

	success := true
	for _, c := range collectors {
		if u.wrap == nil || !u.wrap.Unregister(c) {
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
