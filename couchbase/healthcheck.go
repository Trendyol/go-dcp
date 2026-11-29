package couchbase

import (
	"context"
	"sync"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/logger"
)

type HealthCheck interface {
	Start()
	Stop()
}

type healthCheck struct {
	config        *config.HealthCheck
	client        Client
	cancelFunc    context.CancelFunc
	retryInterval time.Duration
	mu            sync.Mutex
	wg            sync.WaitGroup
	startOnce     sync.Once
	stopOnce      sync.Once
	stopped       bool
}

func NewHealthCheck(config *config.HealthCheck, client Client) HealthCheck {
	return &healthCheck{
		config:        config,
		client:        client,
		retryInterval: time.Second,
	}
}

func (h *healthCheck) Start() {
	h.startOnce.Do(func() {
		h.mu.Lock()
		if h.stopped {
			h.mu.Unlock()
			return
		}
		ctx, cancel := context.WithCancel(context.Background())
		h.cancelFunc = cancel
		h.wg.Add(1)
		h.mu.Unlock()
		go h.run(ctx)
	})
}

func (h *healthCheck) Stop() {
	h.stopOnce.Do(func() {
		h.mu.Lock()
		h.stopped = true
		cancel := h.cancelFunc
		h.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		h.wg.Wait()
	})
}

func (h *healthCheck) run(ctx context.Context) {
	defer h.wg.Done()

	ticker := time.NewTicker(h.config.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			logger.Log.Info("Health check stopped.")
			return
		case <-ticker.C:
			h.performHealthCheck(ctx)
		}
	}
}

func (h *healthCheck) performHealthCheck(ctx context.Context) {
	const maxRetries = 5
	retryInterval := h.retryInterval
	if retryInterval <= 0 {
		retryInterval = time.Second
	}

	for attempt := 1; attempt <= maxRetries; attempt++ {
		_, err := h.client.Ping()
		if err == nil {
			logger.Log.Trace("Health check success")
			return
		}

		logger.Log.Warn("health check attempt failed", "attempt", attempt, "maxRetries", maxRetries, "error", err)

		if attempt < maxRetries {
			select {
			case <-ctx.Done():
				logger.Log.Info("Health check canceled during retry.")
				return
			case <-time.After(retryInterval):
				// Retry after waiting.
			}
		} else {
			logger.Log.Error("health check failed", "attempts", maxRetries, "error", err)
			panic(err)
		}
	}
}
