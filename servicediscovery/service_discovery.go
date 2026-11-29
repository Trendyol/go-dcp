package servicediscovery

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/membership"
	"github.com/Trendyol/go-dcp/wrapper"
	"github.com/asaskevich/EventBus"
)

type ServiceDiscovery interface {
	Add(service *Service)
	Remove(name string)
	RemoveAll()
	AssignLeader(leaderService *Service)
	RemoveLeader()
	ReassignLeader() error
	StartHeartbeat()
	StopHeartbeat()
	StartMonitor()
	StopMonitor()
	GetAll() []string
	SetInfo(memberNumber int, totalMembers int)
	BeLeader()
	DontBeLeader()
}

type serviceDiscovery struct {
	bus               EventBus.Bus
	leaderService     *Service
	services          *wrapper.ConcurrentSwissMap[string, *Service]
	info              *membership.Model
	config            *config.Dcp
	heartbeatStopCh   chan struct{}
	monitorStopCh     chan struct{}
	heartbeatInterval time.Duration
	monitorInterval   time.Duration
	mu                sync.RWMutex
	amILeader         atomic.Bool
}

func (s *serviceDiscovery) Add(service *Service) {
	s.services.Store(service.Name, service)
}

func (s *serviceDiscovery) Remove(name string) {
	if service, ok := s.services.Load(name); ok {
		_ = service.Client.Close()

		s.services.Delete(name)
	}
}

func (s *serviceDiscovery) RemoveAll() {
	var needToBeRemove []string

	s.services.Range(func(name string, _ *Service) bool {
		needToBeRemove = append(needToBeRemove, name)

		return true
	})

	for _, name := range needToBeRemove {
		s.Remove(name)
	}
}

func (s *serviceDiscovery) BeLeader() {
	s.amILeader.Store(true)
}

func (s *serviceDiscovery) DontBeLeader() {
	s.amILeader.Store(false)
}

func (s *serviceDiscovery) AssignLeader(leaderService *Service) {
	s.mu.Lock()
	s.leaderService = leaderService
	s.mu.Unlock()
}

func (s *serviceDiscovery) getLeader() *Service {
	s.mu.RLock()
	leader := s.leaderService
	s.mu.RUnlock()
	return leader
}

func (s *serviceDiscovery) RemoveLeader() {
	s.mu.Lock()
	leader := s.leaderService
	s.leaderService = nil
	s.mu.Unlock()

	if leader == nil {
		return
	}

	_ = leader.Client.Close()
}

func (s *serviceDiscovery) ReassignLeader() error {
	leader := s.getLeader()
	if leader == nil {
		return fmt.Errorf("leader is not assigned")
	}

	err := leader.Client.Reconnect()

	if err == nil {
		err = leader.Client.Register()
	}

	return err
}

func (s *serviceDiscovery) checkLeaderAndServices() {
	if leader := s.getLeader(); leader != nil {
		if err := leader.Client.Ping(); err != nil {
			logger.Log.Error("leader is down, health check failed for leader")

			if err := s.ReassignLeader(); err != nil {
				s.mu.Lock()
				sameLeader := s.leaderService == leader
				if sameLeader {
					s.leaderService = nil
				}
				s.mu.Unlock()
				_ = leader.Client.Close()
			}
		}
	}

	var needToBeRemove []string

	s.services.Range(func(name string, service *Service) bool {
		if err := service.Client.Ping(); err != nil {
			needToBeRemove = append(needToBeRemove, name)
		}

		return true
	})

	for _, name := range needToBeRemove {
		s.Remove(name)
		logger.Log.Debug("client disconnected", "client", name)
	}
}

func (s *serviceDiscovery) StartHeartbeat() {
	s.mu.Lock()
	if s.heartbeatStopCh != nil {
		s.mu.Unlock()
		return
	}
	stopCh := make(chan struct{})
	s.heartbeatStopCh = stopCh
	interval := s.heartbeatInterval
	s.mu.Unlock()

	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-stopCh:
				return
			case <-ticker.C:
				s.checkLeaderAndServices()
			}
		}
	}()
}

func (s *serviceDiscovery) StopHeartbeat() {
	s.mu.Lock()
	stopCh := s.heartbeatStopCh
	s.heartbeatStopCh = nil
	s.mu.Unlock()

	if stopCh != nil {
		close(stopCh)
	}
}

func (s *serviceDiscovery) monitorStep() {
	if !s.amILeader.Load() {
		return
	}

	names := s.GetAll()
	totalMembers := len(names) + 1

	s.SetInfo(1, totalMembers)

	for index, name := range names {
		if service, ok := s.services.Load(name); ok {
			if err := service.Client.Rebalance(index+2, totalMembers); err != nil {
				logger.Log.Error("rebalance failed", "client", name, "error", err)
			}
		}
	}
}

func (s *serviceDiscovery) StartMonitor() {
	s.mu.Lock()
	if s.monitorStopCh != nil {
		s.mu.Unlock()
		return
	}
	stopCh := make(chan struct{})
	s.monitorStopCh = stopCh
	interval := s.monitorInterval
	delay := s.config.Dcp.Group.Membership.RebalanceDelay
	s.mu.Unlock()

	go func() {
		logger.Log.Info("service discovery will start", "delay", delay)
		delayTimer := time.NewTimer(delay)
		select {
		case <-stopCh:
			delayTimer.Stop()
			return
		case <-delayTimer.C:
		}

		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-stopCh:
				return
			case <-ticker.C:
				s.monitorStep()
			}
		}
	}()
}

func (s *serviceDiscovery) StopMonitor() {
	s.mu.Lock()
	stopCh := s.monitorStopCh
	s.monitorStopCh = nil
	s.mu.Unlock()

	if stopCh != nil {
		close(stopCh)
	}
}

func (s *serviceDiscovery) GetAll() []string {
	var services []Service

	s.services.Range(func(name string, service *Service) bool {
		services = append(services, *service)

		return true
	})

	ServiceBy(func(s1, s2 *Service) bool {
		return s1.ClusterJoinTime < s2.ClusterJoinTime
	}).Sort(services)

	names := make([]string, 0, len(services))

	for _, service := range services {
		names = append(names, service.Name)
	}

	return names
}

func (s *serviceDiscovery) SetInfo(memberNumber int, totalMembers int) {
	newInfo := &membership.Model{
		MemberNumber: memberNumber,
		TotalMembers: totalMembers,
	}

	s.mu.Lock()
	changed := newInfo.IsChanged(s.info)
	if changed {
		s.info = newInfo
	}
	s.mu.Unlock()

	if changed {
		logger.Log.Debug("new info arrived for member", "memberNumber", memberNumber, "totalMembers", totalMembers)

		s.bus.Publish(helpers.MembershipChangedBusEventName, newInfo)
	}
}

func NewServiceDiscovery(config *config.Dcp, bus EventBus.Bus) ServiceDiscovery {
	return &serviceDiscovery{
		services:          wrapper.CreateConcurrentSwissMap[string, *Service](0),
		bus:               bus,
		config:            config,
		heartbeatInterval: 5 * time.Second,
		monitorInterval:   5 * time.Second,
	}
}
