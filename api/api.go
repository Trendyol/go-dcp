package api

import (
	"context"
	"errors"
	"fmt"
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
	"github.com/asaskevich/EventBus"
	"github.com/gofiber/fiber/v2"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/singleflight"
)

const (
	defaultAPIReadTimeout     = 10 * time.Second
	defaultAPIWriteTimeout    = 10 * time.Second
	defaultAPIIdleTimeout     = 30 * time.Second
	defaultAPIShutdownTimeout = 5 * time.Second
	defaultStatusPingTimeout  = 5 * time.Second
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
	server           *sharedServer
	config           *dcp.Dcp
	registry         *prometheus.Registry
	gatherer         prometheus.Gatherer
	registerer       *metric.Registerer
	membershipInfo   *membership.Model
	bus              EventBus.Bus
	doneCh           chan struct{}
	metricLabels     prometheus.Labels
	labelFingerprint string
	instanceID       string
	metricPath       string
	pingGroup        singleflight.Group
	inFlight         sync.WaitGroup
	membershipInfoMu sync.Mutex
	lifecycleMu      sync.Mutex
	shutdownCalled   bool
}

func (s *api) Listen() {
	s.lifecycleMu.Lock()
	if s.shutdownCalled {
		s.lifecycleMu.Unlock()
		logger.Log.Info("api stopped before listen")
		return
	}
	s.lifecycleMu.Unlock()

	if !s.server.ensureListening(s) {
		return
	}

	select {
	case <-s.doneCh:
	case <-s.server.serveDoneCh:
	}
}

func (s *api) Shutdown() {
	s.lifecycleMu.Lock()
	if s.shutdownCalled {
		s.lifecycleMu.Unlock()
		return
	}
	s.shutdownCalled = true
	close(s.doneCh)
	s.lifecycleMu.Unlock()

	if s.server != nil {
		s.server.detach(s)
	}
}

func (s *api) UnregisterMetricCollectors() {
	s.registerer.UnregisterAll()
}

func (s *api) isDebug() bool {
	return s.config != nil && s.config.Debug
}

func (s *api) healthCheckEnabled() bool {
	return s.config == nil || !s.config.HealthCheck.Disabled
}

func (s *api) isDynamicMembership() bool {
	return s.config != nil && s.config.Dcp.Group.Membership.Type == membership.DynamicMembershipType
}

func (s *api) groupName() string {
	if s.config == nil {
		return ""
	}
	return s.config.Dcp.Group.Name
}

func (s *api) bucketName() string {
	if s.config == nil {
		return ""
	}
	return s.config.BucketName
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

var errPingFailed = errors.New("ping failed")

type pingWithContextClient interface {
	PingWithContext(ctx context.Context) (*models.PingResult, error)
}

func (s *api) statusPingTimeout() time.Duration {
	if s.config != nil && s.config.HealthCheck.Timeout > 0 && s.config.HealthCheck.Timeout < defaultStatusPingTimeout {
		return s.config.HealthCheck.Timeout
	}
	return defaultStatusPingTimeout
}

func (s *api) pingForHealth() error {
	_, err, _ := s.pingGroup.Do("ping", func() (any, error) {
		select {
		case <-s.doneCh:
			return nil, context.Canceled
		default:
		}
		if ctxClient, ok := s.client.(pingWithContextClient); ok {
			ctx, cancel := context.WithTimeout(context.Background(), s.statusPingTimeout())
			done := make(chan struct{})
			go func() {
				select {
				case <-s.doneCh:
					cancel()
				case <-done:
				}
			}()
			_, err := ctxClient.PingWithContext(ctx)
			close(done)
			cancel()
			return nil, err
		}
		_, err := s.client.Ping()
		return nil, err
	})
	return err
}

func (s *api) checkHealth() error {
	if err := s.pingForHealth(); err != nil {
		logger.Log.Warn("status health check failed", "instance", s.instanceID, "error", err)
		return errPingFailed
	}

	// In finite mode, vBucket streams naturally finish one by one as they reach
	// their endSeqNo, so activeStreams < expected is normal progress, not unhealthy.
	if s.config != nil && s.config.IsDcpModeFinite() {
		return nil
	}

	if open, activeStreams, expected := s.activeStreamStatus(); open && activeStreams < expected {
		return fiber.NewError(
			fiber.StatusServiceUnavailable,
			fmt.Sprintf("only %d/%d dcp streams are active", activeStreams, expected),
		)
	}

	return nil
}

func (s *api) status(c *fiber.Ctx) error {
	if err := s.checkHealth(); err != nil {
		var fiberErr *fiber.Error
		if errors.As(err, &fiberErr) {
			return fiberErr
		}
		return c.Status(fiber.StatusServiceUnavailable).SendString("unhealthy")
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

func validateSetInfoRequest(req models.SetInfoRequest) error {
	if req.TotalMembers < 1 || req.TotalMembers > dcp.MaxTotalMembers ||
		req.MemberNumber < 1 || req.MemberNumber > req.TotalMembers {
		return errors.New("invalid memberNumber or totalMembers")
	}
	return nil
}

func (s *api) applyMembershipInfo(req models.SetInfoRequest) {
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
}

func (s *api) info(c *fiber.Ctx) error {
	var req models.SetInfoRequest
	if err := c.BodyParser(&req); err != nil {
		return c.Status(fiber.StatusBadRequest).SendString("invalid request body")
	}

	if err := validateSetInfoRequest(req); err != nil {
		return c.Status(fiber.StatusBadRequest).SendString(err.Error())
	}

	s.applyMembershipInfo(req)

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
	registry := prometheus.NewRegistry()

	inst := &api{
		config:           config,
		client:           client,
		stream:           stream,
		serviceDiscovery: serviceDiscovery,
		registry:         registry,
		registerer:       metric.WrapWithRegisterer(registry),
		bus:              bus,
		doneCh:           make(chan struct{}),
	}

	if err := inst.registerer.RegisterAll(collectors); err != nil {
		logger.Log.Error("some metric collectors cannot be registered", "error", err)
	}

	srv := acquireServerForInstance(inst, config)
	inst.server = srv
	inst.app = srv.app

	return inst
}
