package stream

import "sync"

// systemEventDispatcher invokes SystemEventHandler callbacks serially on a
// dedicated goroutine so callbacks execute in order without ever blocking or
// deadlocking gocbcore's DCP reader goroutines.
type systemEventDispatcher struct {
	cond    *sync.Cond
	doneCh  chan struct{}
	queue   []func()
	mu      sync.Mutex
	stopped bool
}

func newSystemEventDispatcher() *systemEventDispatcher {
	d := &systemEventDispatcher{
		doneCh: make(chan struct{}),
	}
	d.cond = sync.NewCond(&d.mu)
	go d.run()
	return d
}

func (d *systemEventDispatcher) run() {
	defer close(d.doneCh)
	for {
		d.mu.Lock()
		for len(d.queue) == 0 && !d.stopped {
			d.cond.Wait()
		}
		if len(d.queue) == 0 && d.stopped {
			d.mu.Unlock()
			return
		}
		fn := d.queue[0]
		d.queue[0] = nil
		d.queue = d.queue[1:]
		if len(d.queue) == 0 {
			d.queue = nil
		}
		d.mu.Unlock()

		fn()
	}
}

func (d *systemEventDispatcher) enqueue(fn func()) {
	if d == nil || fn == nil {
		return
	}
	d.mu.Lock()
	if d.stopped {
		d.mu.Unlock()
		return
	}
	d.queue = append(d.queue, fn)
	d.cond.Signal()
	d.mu.Unlock()
}

// stop prevents new enqueues and waits for all already-queued callbacks to finish.
func (d *systemEventDispatcher) stop() {
	if d == nil {
		return
	}
	d.mu.Lock()
	if d.stopped {
		d.mu.Unlock()
		<-d.doneCh
		return
	}
	d.stopped = true
	d.cond.Broadcast()
	d.mu.Unlock()
	<-d.doneCh
}
