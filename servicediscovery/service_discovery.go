package servicediscovery

import (
	"errors"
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
	heartbeatDoneCh   chan struct{}
	monitorStopCh     chan struct{}
	monitorDoneCh     chan struct{}
	heartbeatInterval time.Duration
	monitorInterval   time.Duration
	mu                sync.RWMutex
	infoMu            sync.Mutex
	amILeader         atomic.Bool
}

func (s *serviceDiscovery) Add(service *Service) {
	if service == nil {
		return
	}

	var replaced *Service
	s.services.StoreIf(service.Name, func(prev *Service, found bool) (*Service, bool) {
		if found && prev != nil && prev != service {
			replaced = prev
		}
		return service, true
	})

	if replaced != nil && replaced.Client != nil {
		_ = replaced.Client.Close()
	}
}

func (s *serviceDiscovery) Remove(name string) {
	if service, ok := s.services.DeleteIf(name, func(*Service) bool { return true }); ok {
		if service != nil && service.Client != nil {
			_ = service.Client.Close()
		}
	}
}

func (s *serviceDiscovery) removeIfSame(name string, target *Service) {
	if service, ok := s.services.DeleteIf(name, func(cur *Service) bool { return cur == target }); ok {
		if service != nil && service.Client != nil {
			_ = service.Client.Close()
		}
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
	oldLeader := s.leaderService
	s.leaderService = leaderService
	s.mu.Unlock()

	if oldLeader != nil && oldLeader != leaderService && oldLeader.Client != nil {
		_ = oldLeader.Client.Close()
	}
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

	if leader.Client != nil {
		_ = leader.Client.Close()
	}
}

func (s *serviceDiscovery) reassignLeaderService(leader *Service) error {
	if leader == nil || leader.Client == nil {
		return errors.New("leader is not assigned")
	}

	err := leader.Client.Reconnect()
	if err == nil {
		err = leader.Client.Register()
	}

	return err
}

func (s *serviceDiscovery) ReassignLeader() error {
	return s.reassignLeaderService(s.getLeader())
}

func (s *serviceDiscovery) checkLeaderAndServices() {
	if leader := s.getLeader(); leader != nil && leader.Client != nil {
		if err := leader.Client.Ping(); err != nil {
			// Skip reconnect if leadership already changed while Ping was in flight.
			if s.getLeader() == leader {
				logger.Log.Error("leader is down, health check failed for leader")

				if err := s.reassignLeaderService(leader); err != nil {
					s.mu.Lock()
					if s.leaderService == leader {
						s.leaderService = nil
					}
					s.mu.Unlock()
					_ = leader.Client.Close()
				} else if s.getLeader() != leader {
					// Leadership changed while Reconnect/Register was in flight; close stale client.
					_ = leader.Client.Close()
				}
			}
		}
	}

	// Snapshot services before issuing network Ping RPCs so Range is never held across network I/O.
	type namedService struct {
		name    string
		service *Service
	}
	var snapshot []namedService
	s.services.Range(func(name string, service *Service) bool {
		snapshot = append(snapshot, namedService{name: name, service: service})
		return true
	})

	for _, item := range snapshot {
		if item.service == nil || item.service.Client == nil {
			s.removeIfSame(item.name, item.service)
			continue
		}
		if err := item.service.Client.Ping(); err != nil {
			s.removeIfSame(item.name, item.service)
			logger.Log.Debug("client disconnected", "client", item.name)
		}
	}
}

func (s *serviceDiscovery) StartHeartbeat() {
	s.mu.Lock()
	if s.heartbeatStopCh != nil {
		s.mu.Unlock()
		return
	}
	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	s.heartbeatStopCh = stopCh
	s.heartbeatDoneCh = doneCh
	interval := s.heartbeatInterval
	s.mu.Unlock()

	go func() {
		defer close(doneCh)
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
	doneCh := s.heartbeatDoneCh
	s.heartbeatStopCh = nil
	s.heartbeatDoneCh = nil
	s.mu.Unlock()

	if stopCh != nil {
		close(stopCh)
		<-doneCh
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
		if service, ok := s.services.Load(name); ok && service != nil && service.Client != nil {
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
	doneCh := make(chan struct{})
	s.monitorStopCh = stopCh
	s.monitorDoneCh = doneCh
	interval := s.monitorInterval
	delay := s.config.Dcp.Group.Membership.RebalanceDelay
	s.mu.Unlock()

	go func() {
		defer close(doneCh)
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
	doneCh := s.monitorDoneCh
	s.monitorStopCh = nil
	s.monitorDoneCh = nil
	s.mu.Unlock()

	if stopCh != nil {
		close(stopCh)
		<-doneCh
	}
}

func (s *serviceDiscovery) GetAll() []string {
	var services []Service

	s.services.Range(func(_ string, service *Service) bool {
		if service != nil {
			services = append(services, *service)
		}

		return true
	})

	ServiceBy(func(s1, s2 *Service) bool {
		if s1.ClusterJoinTime == s2.ClusterJoinTime {
			return s1.Name < s2.Name
		}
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

	s.infoMu.Lock()
	defer s.infoMu.Unlock()

	if newInfo.IsChanged(s.info) {
		s.info = newInfo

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
