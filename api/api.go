package api

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	dcp "github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/membership"
	"github.com/Trendyol/go-dcp/metric"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/servicediscovery"
	"github.com/Trendyol/go-dcp/stream"
	"github.com/ansrivas/fiberprometheus/v2"
	"github.com/asaskevich/EventBus"
	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/pprof"
	"github.com/gofiber/fiber/v2/middleware/recover"
	"github.com/prometheus/client_golang/prometheus"
	promcollectors "github.com/prometheus/client_golang/prometheus/collectors"
)

const (
	defaultAPIReadTimeout     = 10 * time.Second
	defaultAPIWriteTimeout    = 10 * time.Second
	defaultAPIIdleTimeout     = 30 * time.Second
	defaultAPIShutdownTimeout = 5 * time.Second
	defaultAPIBodyLimit       = 1024 * 1024
)

type API interface {
	Listen()
	Shutdown()
	UnregisterMetricCollectors()
}

type api struct {
	client           couchbase.Client
	stream           stream.Stream
	serviceDiscovery servicediscovery.ServiceDiscovery
	app              *fiber.App
	config           *dcp.Dcp
	registerer       *metric.Registerer
	membershipInfo   *membership.Model
	bus              EventBus.Bus
	listener         net.Listener
	membershipInfoMu sync.Mutex
	lifecycleMu      sync.Mutex
	shutdownCalled   bool
}

func (s *api) Listen() {
	logger.Log.Info("api starting", "port", s.config.API.Port)

	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", fmt.Sprintf(":%d", s.config.API.Port))
	if err != nil {
		logger.Log.Error("api cannot start", "port", s.config.API.Port, "error", err)
		return
	}

	s.lifecycleMu.Lock()
	if s.shutdownCalled {
		s.lifecycleMu.Unlock()
		_ = ln.Close()
		logger.Log.Info("api stopped before listen")
		return
	}
	s.listener = ln
	s.lifecycleMu.Unlock()

	err = s.app.Listener(ln)
	if err != nil {
		logger.Log.Error("api cannot start", "port", s.config.API.Port, "error", err)
	} else {
		logger.Log.Info("api stopped")
	}
}

func (s *api) Shutdown() {
	s.lifecycleMu.Lock()
	s.shutdownCalled = true
	ln := s.listener
	s.listener = nil
	s.lifecycleMu.Unlock()

	if ln != nil {
		_ = ln.Close()
	}

	if err := s.app.ShutdownWithTimeout(defaultAPIShutdownTimeout); err != nil && !errors.Is(err, net.ErrClosed) {
		logger.Log.Error("error while api shutdown", "error", err)
	}
}

func (s *api) UnregisterMetricCollectors() {
	s.registerer.UnregisterAll()
}

type streamStatusProvider interface {
	ActiveStreamStatus() (open bool, active int32, expected int32)
}

func (s *api) activeStreamStatus() (bool, int32, int32) {
	if s.stream == nil {
		return false, 0, 0
	}
	if provider, ok := s.stream.(streamStatusProvider); ok {
		return provider.ActiveStreamStatus()
	}
	if !s.stream.IsOpen() {
		return false, 0, 0
	}
	offsets, _, _ := s.stream.GetOffsets()
	if offsets == nil {
		return false, 0, 0
	}
	expected := int32(offsets.Count())
	_, active := s.stream.GetMetric()
	if !s.stream.IsOpen() {
		return false, 0, 0
	}
	return true, active, expected
}

func (s *api) status(c *fiber.Ctx) error {
	if _, err := s.client.Ping(); err != nil {
		logger.Log.Warn("status health check failed", "error", err)
		return c.Status(fiber.StatusServiceUnavailable).SendString("unhealthy")
	}

	// In finite mode, vBucket streams naturally finish one by one as they reach
	// their endSeqNo, so activeStreams < expected is normal progress, not unhealthy.
	if s.config != nil && s.config.IsDcpModeFinite() {
		return c.SendString("OK")
	}

	if open, activeStreams, expected := s.activeStreamStatus(); open && activeStreams < expected {
		return fiber.NewError(
			fiber.StatusServiceUnavailable,
			fmt.Sprintf("only %d/%d dcp streams are active", activeStreams, expected),
		)
	}

	return c.SendString("OK")
}

func (s *api) offset(c *fiber.Ctx) error {
	if !s.stream.IsOpen() {
		return c.SendString("offset could not get, stream is not open")
	}
	offsets, _, _ := s.stream.GetOffsets()
	return c.JSON(offsets)
}

func (s *api) rebalance(c *fiber.Ctx) error {
	if !s.stream.IsOpen() {
		return c.SendString("rebalance skipped, stream is not open")
	}
	s.stream.Rebalance()
	return c.SendString("OK")
}

func (s *api) info(c *fiber.Ctx) error {
	var req models.SetInfoRequest
	if err := c.BodyParser(&req); err != nil {
		return c.Status(fiber.StatusBadRequest).SendString("invalid request body")
	}

	if req.TotalMembers < 1 || req.TotalMembers > dcp.MaxTotalMembers ||
		req.MemberNumber < 1 || req.MemberNumber > req.TotalMembers {
		return c.Status(fiber.StatusBadRequest).SendString("invalid memberNumber or totalMembers")
	}

	newInfo := &membership.Model{
		MemberNumber: req.MemberNumber,
		TotalMembers: req.TotalMembers,
	}

	s.membershipInfoMu.Lock()
	defer s.membershipInfoMu.Unlock()

	if newInfo.IsChanged(s.membershipInfo) {
		s.membershipInfo = newInfo

		logger.Log.Debug("new info arrived for member", "memberNumber", newInfo.MemberNumber, "totalMembers", newInfo.TotalMembers)

		s.bus.Publish(helpers.MembershipChangedBusEventName, newInfo)
	}

	return c.SendString("OK")
}

func (s *api) followers(c *fiber.Ctx) error {
	if s.serviceDiscovery == nil {
		return c.SendString("service discovery is not enabled")
	}

	return c.JSON(s.serviceDiscovery.GetAll())
}

func NewAPI(config *dcp.Dcp,
	client couchbase.Client,
	stream stream.Stream,
	serviceDiscovery servicediscovery.ServiceDiscovery,
	collectors []prometheus.Collector,
	bus EventBus.Bus,
) API {
	app := fiber.New(fiber.Config{
		DisableStartupMessage: true,
		ReadTimeout:           defaultAPIReadTimeout,
		WriteTimeout:          defaultAPIWriteTimeout,
		IdleTimeout:           defaultAPIIdleTimeout,
		BodyLimit:             defaultAPIBodyLimit,
	})
	app.Use(recover.New())

	registry := prometheus.NewRegistry()
	_ = registry.Register(promcollectors.NewGoCollector())
	_ = registry.Register(promcollectors.NewProcessCollector(promcollectors.ProcessCollectorOpts{}))

	api := &api{
		app:              app,
		config:           config,
		client:           client,
		stream:           stream,
		serviceDiscovery: serviceDiscovery,
		registerer:       metric.WrapWithRegisterer(registry),
		bus:              bus,
	}

	if err := api.registerer.RegisterAll(collectors); err != nil {
		logger.Log.Error("some metric collectors cannot be registered", "error", err)
	}

	app.Use(newMetricMiddleware(app, config, registry))

	if config.Debug {
		app.Use(pprof.New())
		app.Get("/states/offset", api.offset)
		app.Get("/states/followers", api.followers)
	}

	if !config.HealthCheck.Disabled {
		app.Get("/status", api.status)
	}

	app.Get("/rebalance", api.rebalance)
	if config.Dcp.Group.Membership.Type == membership.DynamicMembershipType {
		app.Put("/membership/info", api.info)
	}

	return api
}

func newMetricMiddleware(app *fiber.App, config *dcp.Dcp, registry prometheus.Registerer) func(ctx *fiber.Ctx) error {
	metricPath := config.Metric.Path
	if metricPath == "" {
		metricPath = "/metrics"
	}
	fiberPrometheus := fiberprometheus.NewWithRegistry(registry, config.Dcp.Group.Name, "http", "", nil)
	fiberPrometheus.RegisterAt(app, metricPath)

	logger.Log.Info("metric middleware registered", "path", metricPath)

	return fiberPrometheus.Middleware
}
