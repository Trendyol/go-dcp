package servicediscovery

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/membership"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/wrapper"
	"github.com/asaskevich/EventBus"
	"github.com/google/uuid"
)

const (
	maxBroadcastConcurrency = 64
	barrierNotifyTimeout    = 2 * time.Second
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

// IdentityAware is optionally implemented by ServiceDiscovery to receive the
// local pod identity name for identity-based HRW vBucket assignment.
type IdentityAware interface {
	SetSelfIdentity(name string)
}

type topologyInfoSetter interface {
	setTopologyInfo(memberNumber int, totalMembers int, memberID string, memberIDs []string, epoch uint64, strategy string)
}

type clientTopologyInfoSetter interface {
	setFollowerTopologyInfo(src Client, newInfo *membership.Model)
}

type peerReleasedReporter interface {
	onPeerReleased(peerName string, epoch uint64)
}

type barrierReadyNotifier interface {
	onBarrierReady(epoch uint64)
}

type clientBarrierReadyNotifier interface {
	onClientBarrierReady(src Client, epoch uint64)
}

type clientSessionBarrierReadyNotifier interface {
	onClientSessionBarrierReady(src Client, isSessionActive func() bool, epoch uint64)
}

type clientSessionTopologyInfoSetter interface {
	setFollowerSessionTopologyInfo(src Client, isSessionActive func() bool, newInfo *membership.Model)
}

type topologyRebalanceClient interface {
	RebalanceTopology(memberNumber int, totalMembers int, memberIDs []string, epoch uint64, strategy string) error
}

type contextTopologyRebalanceClient interface {
	RebalanceTopologyContext(
		ctx context.Context,
		memberNumber int,
		totalMembers int,
		memberIDs []string,
		epoch uint64,
		strategy string,
	) error
}

type barrierNotifyClient interface {
	NotifyBarrierReady(epoch uint64) error
}

type contextBarrierNotifyClient interface {
	NotifyBarrierReadyContext(ctx context.Context, epoch uint64) error
}

type releaseReportClient interface {
	ReportReleased(epoch uint64) error
}

type contextReleaseReportClient interface {
	ReportReleasedContext(ctx context.Context, epoch uint64) error
}

type contextReconnector interface {
	ReconnectContext(ctx context.Context) error
}

type contextPinger interface {
	PingContext(ctx context.Context) error
}

type contextRegisterer interface {
	RegisterContext(ctx context.Context) error
}

type streamDisconnector interface {
	Disconnect() error
}

func resolveRebalanceStrategyAndSelf(myIdentity *models.Identity, req *sessionMessage) (string, string) {
	strategy := req.AssignmentStrategy
	if strategy == "" {
		// Backward compatibility: legacy leaders omit assignment_strategy and always run range.
		strategy = config.VBucketAssignmentRange
	}
	selfID := ""
	if myIdentity != nil {
		selfID = myIdentity.Name
	}
	return strategy, selfID
}

func applyIncomingRebalance(sd ServiceDiscovery, myIdentity *models.Identity, req *sessionMessage) {
	if sd == nil || req == nil {
		return
	}
	strategy, selfID := resolveRebalanceStrategyAndSelf(myIdentity, req)
	if setter, ok := sd.(topologyInfoSetter); ok {
		setter.setTopologyInfo(
			int(req.MemberNumber),
			int(req.TotalMembers),
			selfID,
			req.MemberIDs,
			req.Epoch,
			strategy,
		)
		return
	}
	sd.SetInfo(int(req.MemberNumber), int(req.TotalMembers))
}

func applyIncomingRebalanceFromClientSession(
	sd ServiceDiscovery,
	src Client,
	isSessionActive func() bool,
	myIdentity *models.Identity,
	req *sessionMessage,
) {
	if sd == nil || req == nil {
		return
	}
	strategy, selfID := resolveRebalanceStrategyAndSelf(myIdentity, req)
	if setter, ok := sd.(clientSessionTopologyInfoSetter); ok {
		newInfo, _ := buildTopologyModel(
			int(req.MemberNumber),
			int(req.TotalMembers),
			selfID,
			req.MemberIDs,
			req.Epoch,
			strategy,
		)
		setter.setFollowerSessionTopologyInfo(src, isSessionActive, newInfo)
		return
	}
	applyIncomingRebalanceFromClient(sd, src, myIdentity, req)
}

func applyIncomingRebalanceFromClient(sd ServiceDiscovery, src Client, myIdentity *models.Identity, req *sessionMessage) {
	if sd == nil || req == nil {
		return
	}
	strategy, selfID := resolveRebalanceStrategyAndSelf(myIdentity, req)
	if setter, ok := sd.(clientTopologyInfoSetter); ok {
		newInfo, _ := buildTopologyModel(
			int(req.MemberNumber),
			int(req.TotalMembers),
			selfID,
			req.MemberIDs,
			req.Epoch,
			strategy,
		)
		setter.setFollowerTopologyInfo(src, newInfo)
		return
	}
	applyIncomingRebalance(sd, myIdentity, req)
}

type serviceDiscovery struct {
	bus                  EventBus.Bus
	leaderService        *Service
	services             *wrapper.ConcurrentSwissMap[string, *Service]
	info                 *membership.Model
	config               *config.Dcp
	heartbeatStopCh      chan struct{}
	heartbeatDoneCh      chan struct{}
	monitorStopCh        chan struct{}
	monitorDoneCh        chan struct{}
	selfName             string
	instanceID           string
	heartbeatInterval    time.Duration
	monitorInterval      time.Duration
	mu                   sync.RWMutex
	regMu                sync.RWMutex
	infoMu               sync.Mutex
	barrierMu            sync.Mutex
	opCtxMu              sync.Mutex
	termCtx              context.Context
	termCancel           context.CancelFunc
	leaderOpCtx          context.Context
	leaderOpCancel       context.CancelFunc
	heartbeatCtx         context.Context
	heartbeatCancel      context.CancelFunc
	barrierCh            chan struct{}
	barrierMemberIDs     []string
	barrierMemberKeys    []string
	barrierExpectedPeers []string
	peerReleasedEpochs   map[string]uint64
	barrierEpoch         uint64
	publishedEpoch       uint64
	barrierReadyEpoch    uint64
	selfReleasedEpoch    uint64
	barrierDepartureAt   time.Time
	nowFn                func() time.Time
	lastLeaderHealthyAt  time.Time
	leaderRegistered     bool
	leaderFenced         bool
	leaderEverAssigned   bool
	barrierHasLegacy     bool
	barrierHasDeparture  bool
	regSeq               atomic.Uint64
	leaderTerm           atomic.Uint64
	leaderGraceUntil     atomic.Pointer[time.Time]
	amILeader            atomic.Bool
	forceFullRebalance   atomic.Bool
}

func (s *serviceDiscovery) currentTermCtx() context.Context {
	s.opCtxMu.Lock()
	if s.termCtx == nil {
		s.termCtx, s.termCancel = context.WithCancel(context.Background())
	}
	ctx := s.termCtx
	s.opCtxMu.Unlock()
	return ctx
}

func (s *serviceDiscovery) rotateTermCtx() {
	s.opCtxMu.Lock()
	prev := s.termCancel
	s.termCtx, s.termCancel = context.WithCancel(context.Background())
	s.opCtxMu.Unlock()
	if prev != nil {
		prev()
	}
}

func (s *serviceDiscovery) currentLeaderOpCtx() context.Context {
	s.opCtxMu.Lock()
	if s.leaderOpCtx == nil {
		s.leaderOpCtx, s.leaderOpCancel = context.WithCancel(context.Background())
	}
	ctx := s.leaderOpCtx
	s.opCtxMu.Unlock()
	return ctx
}

func (s *serviceDiscovery) rotateLeaderOpCtx() {
	s.opCtxMu.Lock()
	prev := s.leaderOpCancel
	s.leaderOpCtx, s.leaderOpCancel = context.WithCancel(context.Background())
	s.opCtxMu.Unlock()
	if prev != nil {
		prev()
	}
}

func (s *serviceDiscovery) currentHeartbeatCtx() context.Context {
	s.opCtxMu.Lock()
	ctx := s.heartbeatCtx
	s.opCtxMu.Unlock()
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

func combineContexts(primary, secondary context.Context) (context.Context, context.CancelFunc) {
	if primary == nil {
		primary = context.Background()
	}
	if secondary == nil || secondary == context.Background() || secondary == primary {
		return primary, func() {}
	}
	ctx, cancel := context.WithCancel(primary)
	stop := context.AfterFunc(secondary, cancel)
	return ctx, func() {
		stop()
		cancel()
	}
}

func pingClient(ctx context.Context, cli Client) error {
	if p, ok := cli.(contextPinger); ok {
		return p.PingContext(ctx)
	}
	return cli.Ping()
}

func registerClient(ctx context.Context, cli Client) error {
	if r, ok := cli.(contextRegisterer); ok {
		return r.RegisterContext(ctx)
	}
	return cli.Register()
}

func (s *serviceDiscovery) SetSelfIdentity(name string) {
	s.mu.Lock()
	s.selfName = name
	s.mu.Unlock()
}

func (s *serviceDiscovery) getSelfName() string {
	s.mu.RLock()
	name := s.selfName
	s.mu.RUnlock()
	return name
}

func (s *serviceDiscovery) Add(service *Service) {
	s.addFromSession(service, nil)
}

func (s *serviceDiscovery) addFromSession(service *Service, sameSessionPrev *Service) {
	if replaced := s.addFromSessionReturningReplaced(service, sameSessionPrev); replaced != nil && replaced.Client != nil {
		_ = replaced.Client.Close()
	}
}

func (s *serviceDiscovery) addFromSessionReturningReplaced(service *Service, sameSessionPrev *Service) *Service {
	if service == nil {
		return nil
	}
	if service.RegistrationSeq == 0 {
		service.RegistrationSeq = s.regSeq.Add(1)
	}

	var replaced *Service
	s.services.StoreIf(service.Name, func(prev *Service, found bool) (*Service, bool) {
		if found && prev != nil && prev != service && prev != sameSessionPrev {
			replaced = prev
		}
		return service, true
	})

	return replaced
}

func (s *serviceDiscovery) addFromSessionIfLeader(service *Service, sameSessionPrev *Service) (*Service, bool) {
	replaced, ok, _ := s.addFromSessionIfLeaderBounded(service, sameSessionPrev, 0)
	return replaced, ok
}

func (s *serviceDiscovery) addFromSessionIfLeaderBounded(
	service *Service,
	sameSessionPrev *Service,
	maxServices int,
) (*Service, bool, string) {
	s.regMu.RLock()
	defer s.regMu.RUnlock()
	if !s.amILeader.Load() {
		return nil, false, errNotLeaderMsg
	}
	if service != nil && maxServices > 0 {
		limit := min(maxServices, config.MaxTotalMembers-1)
		if _, exists := s.services.Load(service.Name); !exists && s.services.Count() >= limit {
			return nil, false, "maximum registered followers reached"
		}
	}
	return s.addFromSessionReturningReplaced(service, sameSessionPrev), true, ""
}

func (s *serviceDiscovery) Remove(name string) {
	if service, ok := s.services.DeleteIf(name, func(*Service) bool { return true }); ok {
		if service != nil && service.Client != nil {
			_ = service.Client.Close()
		}
	}
}

func (s *serviceDiscovery) removeIfSameWithoutClose(name string, target *Service) *Service {
	if service, ok := s.services.DeleteIf(name, func(cur *Service) bool { return cur == target }); ok {
		return service
	}
	return nil
}

func (s *serviceDiscovery) removeIfSame(name string, target *Service) {
	if service := s.removeIfSameWithoutClose(name, target); service != nil && service.Client != nil {
		_ = service.Client.Close()
	}
}

func (s *serviceDiscovery) RemoveAll() {
	var names []string

	s.services.Range(func(name string, _ *Service) bool {
		names = append(names, name)
		return true
	})

	var toClose []*Service
	for _, name := range names {
		if svc, ok := s.services.DeleteIf(name, func(*Service) bool { return true }); ok && svc != nil && svc.Client != nil {
			toClose = append(toClose, svc)
		}
	}
	if len(toClose) == 0 {
		return
	}

	sem := make(chan struct{}, min(len(toClose), maxBroadcastConcurrency))
	var wg sync.WaitGroup
	for _, svc := range toClose {
		sem <- struct{}{}
		wg.Add(1)
		go func(target *Service) {
			defer wg.Done()
			defer func() { <-sem }()
			_ = target.Client.Close()
		}(svc)
	}
	wg.Wait()
}

func (s *serviceDiscovery) now() time.Time {
	if s.nowFn != nil {
		return s.nowFn()
	}
	return time.Now()
}

func (s *serviceDiscovery) publishFence() {
	if s.bus != nil {
		s.bus.Publish(helpers.MembershipFenceBusEventName)
	}
}

func (s *serviceDiscovery) leaderFenceThreshold() time.Duration {
	threshold := s.monitorInterval
	if s.config != nil && s.config.Dcp.Group.Membership.RebalanceDelay > 0 {
		threshold += s.config.Dcp.Group.Membership.RebalanceDelay
	}
	return threshold
}

// MarkLeaderRegistered marks the assigned leader as healthy once initial Register
// completes, resetting the follower fence timer after leader failover.
func (s *serviceDiscovery) MarkLeaderRegistered(expected *Service) {
	now := s.now()
	s.mu.Lock()
	if s.leaderService == expected && !s.amILeader.Load() {
		s.leaderRegistered = true
		s.lastLeaderHealthyAt = now
		s.leaderFenced = false
	}
	s.mu.Unlock()
}

func (s *serviceDiscovery) recordLeaderPingSuccess(expected *Service) bool {
	now := s.now()
	s.mu.Lock()
	registered := s.leaderService == expected && !s.amILeader.Load() && s.leaderRegistered
	if registered {
		s.lastLeaderHealthyAt = now
		s.leaderFenced = false
	}
	s.mu.Unlock()
	return registered
}

func (s *serviceDiscovery) remainingFollowerFenceBudget() time.Duration {
	threshold := s.leaderFenceThreshold()
	if threshold <= 0 {
		return 0
	}
	now := s.now()
	s.mu.Lock()
	lastOK := s.lastLeaderHealthyAt
	fenced := s.leaderFenced
	s.mu.Unlock()
	if fenced || lastOK.IsZero() {
		return 0
	}
	rem := threshold - now.Sub(lastOK)
	if rem < 0 {
		return 0
	}
	return rem
}

func (s *serviceDiscovery) maybeFenceFollower(leaderName string) {
	now := s.now()
	threshold := s.leaderFenceThreshold()
	shouldFence := false
	s.mu.Lock()
	if !s.amILeader.Load() && s.leaderEverAssigned {
		if s.lastLeaderHealthyAt.IsZero() {
			s.lastLeaderHealthyAt = now
		}
		if threshold > 0 && now.Sub(s.lastLeaderHealthyAt) >= threshold && !s.leaderFenced {
			s.leaderFenced = true
			shouldFence = true
		}
	}
	s.mu.Unlock()
	if shouldFence {
		s.forceFullRebalance.Store(true)
		logger.Log.Warn("leader unreachable beyond fence threshold, fencing checkpoints",
			"leader", leaderName,
			"threshold", threshold,
		)
		s.publishFence()
	}
}

func (s *serviceDiscovery) notifyBarrierWaitersLocked() {
	if s.barrierCh != nil {
		close(s.barrierCh)
		s.barrierCh = make(chan struct{})
	}
}

func (s *serviceDiscovery) resetRoleBarrierState() {
	s.barrierMu.Lock()
	s.barrierExpectedPeers = nil
	s.peerReleasedEpochs = nil
	s.selfReleasedEpoch = 0
	s.barrierReadyEpoch = 0
	s.barrierHasLegacy = false
	s.notifyBarrierWaitersLocked()
	s.barrierMu.Unlock()
}

func (s *serviceDiscovery) promotionGracePeriod() time.Duration {
	if s.config != nil && s.config.Dcp.Group.Membership.RebalanceDelay > 0 {
		return min(s.config.Dcp.Group.Membership.RebalanceDelay, s.monitorInterval)
	}
	return 0
}

func (s *serviceDiscovery) resetFollowerSessionState(forceFull bool) {
	if forceFull {
		s.forceFullRebalance.Store(true)
	}
	s.infoMu.Lock()
	s.info = nil
	s.infoMu.Unlock()

	s.barrierMu.Lock()
	s.barrierEpoch = 0
	s.publishedEpoch = 0
	s.barrierReadyEpoch = 0
	s.barrierMemberKeys = nil
	s.notifyBarrierWaitersLocked()
	s.barrierMu.Unlock()
}

func (s *serviceDiscovery) resetFollowerSessionStateIfLeader(expectedLeader *Service, forceFull bool) bool {
	s.infoMu.Lock()
	defer s.infoMu.Unlock()
	if s.amILeader.Load() || s.getLeader() != expectedLeader {
		return false
	}
	if forceFull {
		s.forceFullRebalance.Store(true)
	}
	s.info = nil

	s.barrierMu.Lock()
	if s.amILeader.Load() || s.getLeader() != expectedLeader {
		s.barrierMu.Unlock()
		return false
	}
	s.barrierEpoch = 0
	s.publishedEpoch = 0
	s.barrierReadyEpoch = 0
	s.barrierMemberKeys = nil
	s.notifyBarrierWaitersLocked()
	s.barrierMu.Unlock()
	return true
}

func (s *serviceDiscovery) BeLeader() {
	s.regMu.Lock()
	s.leaderTerm.Add(1)
	s.amILeader.Store(true)
	s.rotateTermCtx()
	s.regMu.Unlock()
	s.mu.Lock()
	s.leaderEverAssigned = true
	s.leaderRegistered = false
	s.lastLeaderHealthyAt = time.Time{}
	s.leaderFenced = false
	s.mu.Unlock()
	s.rotateLeaderOpCtx()
	// Give existing followers a brief window to reconnect/register after failover
	// before StartMonitor publishes a partial/solo topology.
	if grace := s.promotionGracePeriod(); grace > 0 {
		deadline := time.Now().Add(grace)
		s.leaderGraceUntil.Store(&deadline)
	} else {
		s.leaderGraceUntil.Store(nil)
	}
	s.resetRoleBarrierState()
	s.RemoveLeader()
}

func (s *serviceDiscovery) DontBeLeader() {
	s.regMu.Lock()
	wasLeader := s.amILeader.Swap(false)
	s.leaderTerm.Add(1)
	if wasLeader {
		// Set forceFullRebalance under regMu so concurrent setLeaderTopologyInfo
		// (which holds regMu.RLock) cannot observe the old term and steal the flag.
		s.forceFullRebalance.Store(true)
	}
	s.rotateTermCtx()
	s.regMu.Unlock()
	s.leaderGraceUntil.Store(nil)
	if wasLeader {
		s.mu.Lock()
		s.leaderRegistered = false
		s.lastLeaderHealthyAt = s.now()
		s.leaderFenced = true
		s.mu.Unlock()
		s.publishFence()
	}
	s.barrierMu.Lock()
	s.barrierMemberKeys = nil
	s.barrierMu.Unlock()
	s.resetRoleBarrierState()
}

func (s *serviceDiscovery) AssignLeader(leaderService *Service) {
	now := s.now()
	s.mu.Lock()
	oldLeader := s.leaderService
	hadLeaderBefore := s.leaderEverAssigned
	s.leaderService = leaderService
	if oldLeader != leaderService {
		s.leaderRegistered = false
	}
	if leaderService != nil {
		s.leaderEverAssigned = true
		// Seed initial health timestamp only on the first leader assignment (never reset
		// across failover retries until Ping on a registered leader or Register succeeds).
		if s.lastLeaderHealthyAt.IsZero() && !hadLeaderBefore {
			s.lastLeaderHealthyAt = now
		}
	}
	s.mu.Unlock()

	if oldLeader != leaderService {
		s.rotateLeaderOpCtx()
	}
	if leaderService != nil && oldLeader != leaderService {
		s.resetFollowerSessionStateIfLeader(leaderService, oldLeader != nil || hadLeaderBefore)
	}
	if oldLeader != nil && oldLeader != leaderService && oldLeader.Client != nil {
		_ = oldLeader.Client.Close()
	}
}

func (s *serviceDiscovery) getLeaderState() (*Service, bool) {
	s.mu.RLock()
	leader := s.leaderService
	assigned := s.leaderEverAssigned
	s.mu.RUnlock()
	return leader, assigned
}

func (s *serviceDiscovery) isActiveLeaderClient(src Client) bool {
	if s.amILeader.Load() {
		return false
	}
	s.mu.RLock()
	leader := s.leaderService
	assigned := s.leaderEverAssigned
	s.mu.RUnlock()
	if leader != nil {
		return leader.Client == src
	}
	return !assigned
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
	s.leaderRegistered = false
	s.mu.Unlock()

	s.rotateLeaderOpCtx()

	if leader == nil {
		return
	}

	if leader.Client != nil {
		_ = leader.Client.Close()
	}
}

func (s *serviceDiscovery) reassignLeaderService(leader *Service) error {
	return s.reassignLeaderServiceCtx(context.Background(), leader)
}

func (s *serviceDiscovery) reassignLeaderServiceCtx(baseCtx context.Context, leader *Service) error {
	if leader == nil || leader.Client == nil {
		return errors.New("leader is not assigned")
	}
	if baseCtx != nil {
		if err := baseCtx.Err(); err != nil {
			return err
		}
	}
	if s.getLeader() != leader || s.amILeader.Load() {
		return errors.New("leader assignment changed")
	}

	opCtx, cancelOp := combineContexts(s.currentLeaderOpCtx(), baseCtx)
	defer cancelOp()

	var err error
	if reconnector, ok := leader.Client.(contextReconnector); ok {
		err = reconnector.ReconnectContext(opCtx)
	} else {
		err = leader.Client.Reconnect()
	}
	if err != nil {
		return err
	}
	if opCtx.Err() != nil {
		_ = leader.Client.Close()
		return opCtx.Err()
	}
	if s.getLeader() != leader || s.amILeader.Load() {
		_ = leader.Client.Close()
		return errors.New("leader assignment changed")
	}

	// Reset cached topology & barrier state BEFORE Register so a topology pushed
	// immediately by the leader after Register lands cleanly and triggers a forced
	// full rebalance (reloading peer-advanced checkpoints without saving stale offsets).
	if !s.resetFollowerSessionStateIfLeader(leader, true) {
		_ = leader.Client.Close()
		return errors.New("leader assignment changed")
	}

	if err := registerClient(opCtx, leader.Client); err != nil {
		// Never leave a live unregistered gRPC stream open: subsequent Ping()
		// calls would succeed while the leader has no record of this follower.
		if opCtx.Err() != nil || s.getLeader() != leader || s.amILeader.Load() {
			_ = leader.Client.Close()
		} else if disc, ok := leader.Client.(streamDisconnector); ok {
			_ = disc.Disconnect()
		} else {
			_ = leader.Client.Close()
		}
		return err
	}
	return nil
}

func (s *serviceDiscovery) ReassignLeader() error {
	return s.reassignLeaderService(s.getLeader())
}

func (s *serviceDiscovery) checkLeaderAndServices() {
	s.checkLeaderAndServicesCtx(s.currentHeartbeatCtx())
}

func (s *serviceDiscovery) checkLeaderAndServicesCtx(hbCtx context.Context) {
	if hbCtx == nil {
		hbCtx = context.Background()
	}
	if hbCtx.Err() != nil {
		return
	}
	s.checkLeaderHealthCtx(hbCtx)
	if hbCtx.Err() != nil {
		return
	}
	s.checkFollowerServicesCtx(hbCtx)
}

func (s *serviceDiscovery) checkLeaderHealthCtx(hbCtx context.Context) {
	if s.amILeader.Load() {
		if s.getLeader() != nil {
			s.RemoveLeader()
		}
		return
	}
	leader, everAssigned := s.getLeaderState()
	if leader == nil || leader.Client == nil {
		if everAssigned {
			s.maybeFenceFollower("")
		}
		return
	}
	pingCtx, cancelPing := combineContexts(s.currentLeaderOpCtx(), hbCtx)
	err := pingClient(pingCtx, leader.Client)
	cancelPing()
	if hbCtx.Err() != nil {
		return
	}
	if err == nil {
		if !s.recordLeaderPingSuccess(leader) {
			s.maybeFenceFollower(leader.Name)
		}
		return
	}
	// Skip reconnect if leadership already changed while Ping was in flight.
	if s.getLeader() != leader || s.amILeader.Load() {
		return
	}
	// Check fence immediately after Ping fails (before blocking on multi-attempt Reconnect).
	s.maybeFenceFollower(leader.Name)

	reconnCtx := hbCtx
	var cancelReconn context.CancelFunc
	if rem := s.remainingFollowerFenceBudget(); rem > 0 {
		reconnCtx, cancelReconn = context.WithTimeout(hbCtx, max(rem, 250*time.Millisecond))
	}
	logger.Log.Error("leader is down, health check failed for leader")
	reconnErr := s.reassignLeaderServiceCtx(reconnCtx, leader)
	if cancelReconn != nil {
		cancelReconn()
	}
	switch {
	case reconnErr != nil:
		if hbCtx.Err() != nil {
			return
		}
		s.maybeFenceFollower(leader.Name)
		// Retain s.leaderService while still following this leader so subsequent
		// heartbeat ticks keep retrying instead of permanently orphaning the follower.
		logger.Log.Warn("failed to reconnect to leader, will retry on next heartbeat", "leader", leader.Name, "error", reconnErr)
	case s.getLeader() != leader || s.amILeader.Load():
		// Leadership changed while Reconnect/Register was in flight; close stale client.
		_ = leader.Client.Close()
	default:
		s.MarkLeaderRegistered(leader)
	}
}

func (s *serviceDiscovery) checkFollowerServicesCtx(hbCtx context.Context) {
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
	if len(snapshot) == 0 {
		return
	}

	sem := make(chan struct{}, min(len(snapshot), maxBroadcastConcurrency))
	var wg sync.WaitGroup
	for _, item := range snapshot {
		if hbCtx.Err() != nil {
			break
		}
		if item.service == nil || item.service.Client == nil {
			s.removeIfSame(item.name, item.service)
			continue
		}
		select {
		case sem <- struct{}{}:
		case <-hbCtx.Done():
			wg.Wait()
			return
		}
		wg.Add(1)
		go func(cur namedService) {
			defer wg.Done()
			defer func() { <-sem }()
			if err := pingClient(hbCtx, cur.service.Client); err != nil {
				if hbCtx.Err() != nil {
					return
				}
				s.removeIfSame(cur.name, cur.service)
				logger.Log.Debug("client disconnected", "client", cur.name)
			}
		}(item)
	}
	wg.Wait()
}

func (s *serviceDiscovery) StartHeartbeat() {
	s.mu.Lock()
	if s.heartbeatStopCh != nil {
		s.mu.Unlock()
		return
	}
	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	hbCtx, hbCancel := context.WithCancel(context.Background())
	s.heartbeatStopCh = stopCh
	s.heartbeatDoneCh = doneCh
	interval := s.heartbeatInterval
	s.opCtxMu.Lock()
	s.heartbeatCtx = hbCtx
	s.heartbeatCancel = hbCancel
	s.opCtxMu.Unlock()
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
				s.checkLeaderAndServicesCtx(hbCtx)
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
	s.opCtxMu.Lock()
	hbCancel := s.heartbeatCancel
	s.heartbeatCancel = nil
	s.opCtxMu.Unlock()
	s.mu.Unlock()

	if hbCancel != nil {
		hbCancel()
	}
	s.rotateLeaderOpCtx()

	if stopCh != nil {
		close(stopCh)
		<-doneCh
	}
}

func (s *serviceDiscovery) snapshotSortedServices() []*Service {
	var svcs []*Service
	s.services.Range(func(_ string, service *Service) bool {
		if service != nil {
			svcs = append(svcs, service)
		}
		return true
	})

	sort.Slice(svcs, func(i, j int) bool {
		if svcs[i].ClusterJoinTime == svcs[j].ClusterJoinTime {
			return svcs[i].Name < svcs[j].Name
		}
		return svcs[i].ClusterJoinTime < svcs[j].ClusterJoinTime
	})

	return svcs
}

func (s *serviceDiscovery) negotiateStrategy(svcs []*Service) (string, bool) {
	strategy := config.VBucketAssignmentConsistent
	if s.config != nil {
		strategy = s.config.EffectiveAssignmentStrategy()
	}
	hasLegacy := false
	for _, svc := range svcs {
		if svc.AssignmentStrategy == "" {
			hasLegacy = true
		}
		if svc.AssignmentStrategy != config.VBucketAssignmentConsistent {
			strategy = config.VBucketAssignmentRange
		}
	}
	return strategy, hasLegacy
}

func (s *serviceDiscovery) maybeSatisfyLeaderBarrierLocked(epoch uint64) bool {
	if epoch == 0 || s.barrierEpoch != epoch || s.barrierReadyEpoch == epoch {
		return false
	}
	if s.barrierHasLegacy || s.barrierHasDeparture {
		return false
	}
	if s.selfReleasedEpoch != epoch {
		return false
	}
	for _, peer := range s.barrierExpectedPeers {
		if s.peerReleasedEpochs[peer] != epoch {
			return false
		}
	}
	s.barrierReadyEpoch = epoch
	s.notifyBarrierWaitersLocked()
	return true
}

func (s *serviceDiscovery) broadcastBarrierReady(epoch uint64) {
	s.broadcastBarrierReadyCtx(context.Background(), epoch)
}

func (s *serviceDiscovery) broadcastBarrierReadyCtx(ctx context.Context, epoch uint64) {
	svcs := s.snapshotSortedServices()
	if len(svcs) == 0 {
		return
	}
	baseCtx, cancelBase := combineContexts(s.currentTermCtx(), ctx)
	defer cancelBase()
	if baseCtx.Err() != nil {
		return
	}
	sem := make(chan struct{}, min(len(svcs), maxBroadcastConcurrency))
	var wg sync.WaitGroup
	for _, svc := range svcs {
		if svc == nil || svc.Client == nil {
			continue
		}
		select {
		case sem <- struct{}{}:
		case <-baseCtx.Done():
			wg.Wait()
			return
		}
		wg.Add(1)
		go func(target *Service) {
			defer wg.Done()
			defer func() { <-sem }()
			if cbc, ok := target.Client.(contextBarrierNotifyClient); ok {
				notifyCtx, cancel := context.WithTimeout(baseCtx, barrierNotifyTimeout)
				err := cbc.NotifyBarrierReadyContext(notifyCtx, epoch)
				cancel()
				if err != nil {
					logger.Log.Debug("failed to notify peer barrier ready", "client", target.Name, "epoch", epoch, "error", err)
				}
				return
			}
			if bc, ok := target.Client.(barrierNotifyClient); ok {
				if err := bc.NotifyBarrierReady(epoch); err != nil {
					logger.Log.Debug("failed to notify peer barrier ready", "client", target.Name, "epoch", epoch, "error", err)
				}
			}
		}(svc)
	}
	wg.Wait()
}

func (s *serviceDiscovery) updateLeaderTopology(
	term uint64,
	epoch uint64,
	memberIDs []string,
	expectedFollowers []string,
) (satisfied bool, applied bool) {
	return s.updateLeaderTopologyWithKeys(term, epoch, memberIDs, nil, expectedFollowers, false)
}

func (s *serviceDiscovery) updateLeaderTopologyWithKeys(
	term uint64,
	epoch uint64,
	memberIDs []string,
	memberKeys []string,
	expectedFollowers []string,
	hasLegacy bool,
) (satisfied bool, applied bool) {
	s.barrierMu.Lock()
	if !s.isLeaderTermCurrent(term) {
		s.barrierMu.Unlock()
		return false, false
	}
	if s.barrierEpoch != epoch {
		departed := membership.HasDepartedMember(s.barrierMemberIDs, memberIDs) ||
			(len(memberKeys) > 0 && membership.HasDepartedMember(s.barrierMemberKeys, memberKeys))
		if departed {
			s.barrierHasDeparture = true
			s.barrierDepartureAt = time.Now()
		} else if s.barrierHasDeparture {
			// Preserve an active departure safety window across rapid intermediate
			// re-registrations until RebalanceDelay has elapsed.
			var depWindow time.Duration
			if s.config != nil {
				depWindow = s.config.Dcp.Group.Membership.RebalanceDelay
			}
			if depWindow <= 0 || time.Since(s.barrierDepartureAt) >= depWindow {
				s.barrierHasDeparture = false
			}
		}
		s.barrierMemberIDs = slices.Clone(memberIDs)
		if len(memberKeys) > 0 {
			s.barrierMemberKeys = slices.Clone(memberKeys)
		}
		s.barrierEpoch = epoch
		s.barrierReadyEpoch = 0
		s.selfReleasedEpoch = 0
		clear(s.peerReleasedEpochs)
	}
	s.barrierExpectedPeers = expectedFollowers
	s.barrierHasLegacy = hasLegacy
	satisfied = s.maybeSatisfyLeaderBarrierLocked(epoch)
	s.barrierMu.Unlock()
	return satisfied, true
}

func (s *serviceDiscovery) onPeerReleased(peerName string, epoch uint64) {
	if peerName == "" || epoch == 0 {
		return
	}
	s.regMu.RLock()
	if !s.amILeader.Load() {
		s.regMu.RUnlock()
		return
	}
	term := s.leaderTerm.Load()
	termCtx := s.currentTermCtx()
	s.barrierMu.Lock()
	if !s.isLeaderTermCurrent(term) || s.barrierEpoch != epoch {
		s.barrierMu.Unlock()
		s.regMu.RUnlock()
		return
	}
	if s.peerReleasedEpochs == nil {
		s.peerReleasedEpochs = make(map[string]uint64)
	}
	s.peerReleasedEpochs[peerName] = epoch
	satisfied := s.maybeSatisfyLeaderBarrierLocked(epoch)
	s.barrierMu.Unlock()
	s.regMu.RUnlock()

	if satisfied {
		go s.broadcastBarrierReadyCtx(termCtx, epoch)
	}
}

func (s *serviceDiscovery) onBarrierReady(epoch uint64) {
	if epoch == 0 || s.amILeader.Load() {
		return
	}
	s.barrierMu.Lock()
	if !s.amILeader.Load() && (s.barrierEpoch == 0 || s.barrierEpoch == epoch) {
		s.barrierReadyEpoch = epoch
		s.notifyBarrierWaitersLocked()
	}
	s.barrierMu.Unlock()
}

func (s *serviceDiscovery) onClientSessionBarrierReady(src Client, isSessionActive func() bool, epoch uint64) {
	if epoch == 0 {
		return
	}
	s.barrierMu.Lock()
	if !s.isActiveLeaderClient(src) || (isSessionActive != nil && !isSessionActive()) {
		s.barrierMu.Unlock()
		return
	}
	if s.barrierEpoch == 0 || s.barrierEpoch == epoch {
		s.barrierReadyEpoch = epoch
		s.notifyBarrierWaitersLocked()
	}
	s.barrierMu.Unlock()
}

func (s *serviceDiscovery) onClientBarrierReady(src Client, epoch uint64) {
	s.onClientSessionBarrierReady(src, nil, epoch)
}

func (s *serviceDiscovery) MarkReleased(ctx context.Context, epoch uint64) error {
	if epoch == 0 {
		return nil
	}
	if s.amILeader.Load() {
		s.barrierMu.Lock()
		if !s.amILeader.Load() || s.barrierEpoch != epoch {
			s.barrierMu.Unlock()
			return nil
		}
		s.selfReleasedEpoch = epoch
		satisfied := s.maybeSatisfyLeaderBarrierLocked(epoch)
		s.barrierMu.Unlock()
		if satisfied {
			s.broadcastBarrierReadyCtx(ctx, epoch)
		}
		return nil
	}
	leader := s.getLeader()
	if leader == nil || leader.Client == nil {
		return nil
	}
	if crc, ok := leader.Client.(contextReleaseReportClient); ok {
		return crc.ReportReleasedContext(ctx, epoch)
	}
	if rc, ok := leader.Client.(releaseReportClient); ok {
		return rc.ReportReleased(epoch)
	}
	return nil
}

func (s *serviceDiscovery) WaitAllReleased(ctx context.Context, epoch uint64) bool {
	if epoch == 0 {
		return true
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		s.barrierMu.Lock()
		if s.barrierCh == nil {
			s.barrierCh = make(chan struct{})
		}
		if s.barrierReadyEpoch == epoch {
			s.barrierMu.Unlock()
			return true
		}
		if s.barrierEpoch != 0 && s.barrierEpoch != epoch && s.publishedEpoch == s.barrierEpoch {
			s.barrierMu.Unlock()
			return false
		}
		waitCh := s.barrierCh
		s.barrierMu.Unlock()

		select {
		case <-waitCh:
		case <-ctx.Done():
			return false
		}
	}
}

func (s *serviceDiscovery) isLeaderTermCurrent(term uint64) bool {
	return s.amILeader.Load() && s.leaderTerm.Load() == term
}

func (s *serviceDiscovery) buildLeaderTopologyKeys(selfName string, term uint64, svcs []*Service) ([]string, []string, []string) {
	totalMembers := len(svcs) + 1
	memberIDs := make([]string, 0, totalMembers)
	memberIDs = append(memberIDs, selfName)
	epochKeys := make([]string, 0, totalMembers)
	if s.instanceID != "" {
		epochKeys = append(epochKeys, fmt.Sprintf("%s@%s:term:%d", selfName, s.instanceID, term))
	} else {
		epochKeys = append(epochKeys, fmt.Sprintf("%s@term:%d", selfName, term))
	}
	expectedFollowers := make([]string, 0, len(svcs))
	for _, svc := range svcs {
		memberIDs = append(memberIDs, svc.Name)
		epochKeys = append(epochKeys, fmt.Sprintf("%s@%d#%d", svc.Name, svc.ClusterJoinTime, svc.RegistrationSeq))
		expectedFollowers = append(expectedFollowers, svc.Name)
	}
	slices.Sort(memberIDs)
	slices.Sort(epochKeys)
	return memberIDs, epochKeys, expectedFollowers
}

func (s *serviceDiscovery) startTopologyBroadcast(
	term uint64,
	svcs []*Service,
	totalMembers int,
	memberIDs []string,
	epoch uint64,
	effectiveStrategy string,
) *sync.WaitGroup {
	var wg sync.WaitGroup
	if len(svcs) == 0 {
		return &wg
	}

	termCtx := s.currentTermCtx()
	sem := make(chan struct{}, min(len(svcs), maxBroadcastConcurrency))
	for index, svc := range svcs {
		if !s.isLeaderTermCurrent(term) {
			break
		}
		if svc == nil || svc.Client == nil {
			continue
		}
		wg.Add(1)
		go func(memberNumber int, target *Service) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-termCtx.Done():
				return
			}
			if !s.isLeaderTermCurrent(term) {
				return
			}
			var err error
			if ctc, ok := target.Client.(contextTopologyRebalanceClient); ok && len(memberIDs) > 0 {
				err = ctc.RebalanceTopologyContext(termCtx, memberNumber, totalMembers, memberIDs, epoch, effectiveStrategy)
			} else if tc, ok := target.Client.(topologyRebalanceClient); ok && len(memberIDs) > 0 {
				err = tc.RebalanceTopology(memberNumber, totalMembers, memberIDs, epoch, effectiveStrategy)
			} else {
				err = target.Client.Rebalance(memberNumber, totalMembers)
			}
			if err != nil && termCtx.Err() == nil {
				logger.Log.Error("rebalance failed", "client", target.Name, "error", err)
			}
		}(index+2, svc)
	}
	return &wg
}

func (s *serviceDiscovery) monitorStep() {
	if !s.amILeader.Load() {
		return
	}
	term := s.leaderTerm.Load()

	svcs := s.snapshotSortedServices()
	if !s.isLeaderTermCurrent(term) {
		return
	}

	totalMembers := len(svcs) + 1
	selfName := s.getSelfName()

	if selfName == "" {
		broadcastWg := s.startTopologyBroadcast(term, svcs, totalMembers, nil, 0, "")
		if !s.setLeaderTopologyInfo(term, 1, totalMembers, "", nil, 0, "") {
			broadcastWg.Wait()
			return
		}
		broadcastWg.Wait()
		return
	}

	memberIDs, epochKeys, expectedFollowers := s.buildLeaderTopologyKeys(selfName, term, svcs)
	if !s.isLeaderTermCurrent(term) {
		return
	}
	memberKeys := make([]string, 0, len(svcs)+1)
	memberKeys = append(memberKeys, selfName)
	for _, svc := range svcs {
		memberKeys = append(memberKeys, fmt.Sprintf("%s@%d", svc.Name, svc.ClusterJoinTime))
	}
	slices.Sort(memberKeys)

	effectiveStrategy, hasLegacy := s.negotiateStrategy(svcs)
	epoch := membership.ComputeTopologyEpoch(effectiveStrategy, epochKeys)
	satisfied, applied := s.updateLeaderTopologyWithKeys(term, epoch, memberIDs, memberKeys, expectedFollowers, hasLegacy)
	if !applied || !s.isLeaderTermCurrent(term) {
		return
	}

	// Dispatch follower rebalance notifications concurrently before/alongside local
	// topology publication so a stalled follower never blocks healthy peers or delays
	// follower release behind the leader's rebalance timer.
	broadcastWg := s.startTopologyBroadcast(term, svcs, totalMembers, memberIDs, epoch, effectiveStrategy)
	if !s.setLeaderTopologyInfo(term, 1, totalMembers, selfName, memberIDs, epoch, effectiveStrategy) {
		broadcastWg.Wait()
		return
	}
	broadcastWg.Wait()

	if satisfied && s.isLeaderTermCurrent(term) {
		s.broadcastBarrierReady(epoch)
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
				if graceUntil := s.leaderGraceUntil.Load(); graceUntil != nil && time.Now().Before(*graceUntil) {
					continue
				}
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

	s.rotateTermCtx()

	if stopCh != nil {
		close(stopCh)
		<-doneCh
	}
}

func (s *serviceDiscovery) GetAll() []string {
	svcs := s.snapshotSortedServices()
	names := make([]string, 0, len(svcs))
	for _, svc := range svcs {
		names = append(names, svc.Name)
	}
	return names
}

func (s *serviceDiscovery) SetInfo(memberNumber int, totalMembers int) {
	s.setTopologyInfo(memberNumber, totalMembers, "", nil, 0, "")
}

func buildTopologyModel(
	memberNumber int,
	totalMembers int,
	memberID string,
	memberIDs []string,
	epoch uint64,
	strategy string,
) (*membership.Model, []string) {
	var sortedIDs []string
	if len(memberIDs) > 0 {
		sortedIDs = slices.Clone(memberIDs)
		slices.Sort(sortedIDs)
	}
	return &membership.Model{
		MemberNumber:       memberNumber,
		TotalMembers:       totalMembers,
		MemberID:           memberID,
		MemberIDs:          sortedIDs,
		Epoch:              epoch,
		AssignmentStrategy: strategy,
	}, sortedIDs
}

func (s *serviceDiscovery) stageFollowerBarrierLocked(sortedIDs []string, epoch uint64) {
	if epoch == 0 {
		s.barrierEpoch = 0
		s.publishedEpoch = 0
		s.barrierReadyEpoch = 0
		s.barrierMemberIDs = nil
		return
	}
	if s.barrierEpoch != epoch {
		s.barrierEpoch = epoch
		s.barrierMemberIDs = slices.Clone(sortedIDs)
		if s.barrierReadyEpoch != epoch {
			s.barrierReadyEpoch = 0
		}
	}
}

func (s *serviceDiscovery) publishModelIfChangedLocked(newInfo *membership.Model) {
	if s.forceFullRebalance.Swap(false) {
		newInfo.ForceFullRebalance = true
	}
	if newInfo.IsChanged(s.info) {
		s.info = newInfo

		logger.Log.Debug(
			"new info arrived for member",
			"memberNumber", newInfo.MemberNumber,
			"totalMembers", newInfo.TotalMembers,
			"strategy", newInfo.AssignmentStrategy,
			"epoch", newInfo.Epoch,
		)

		s.bus.Publish(helpers.MembershipChangedBusEventName, newInfo)
	}
}

func (s *serviceDiscovery) markEpochPublishedLocked(epoch uint64) {
	if epoch == 0 {
		s.notifyBarrierWaitersLocked()
		return
	}
	if s.barrierEpoch == epoch && s.publishedEpoch != epoch {
		s.publishedEpoch = epoch
		s.notifyBarrierWaitersLocked()
	}
}

func (s *serviceDiscovery) setLeaderTopologyInfo(
	term uint64,
	memberNumber int,
	totalMembers int,
	memberID string,
	memberIDs []string,
	epoch uint64,
	strategy string,
) bool {
	newInfo, _ := buildTopologyModel(memberNumber, totalMembers, memberID, memberIDs, epoch, strategy)

	s.regMu.RLock()
	s.infoMu.Lock()
	if !s.isLeaderTermCurrent(term) {
		s.infoMu.Unlock()
		s.regMu.RUnlock()
		return false
	}
	s.publishModelIfChangedLocked(newInfo)
	s.infoMu.Unlock()
	s.regMu.RUnlock()

	s.barrierMu.Lock()
	if s.isLeaderTermCurrent(term) {
		s.markEpochPublishedLocked(epoch)
	}
	s.barrierMu.Unlock()
	return true
}

func (s *serviceDiscovery) setFollowerTopologyInfo(src Client, newInfo *membership.Model) {
	s.setFollowerSessionTopologyInfo(src, nil, newInfo)
}

func (s *serviceDiscovery) setFollowerSessionTopologyInfo(src Client, isSessionActive func() bool, newInfo *membership.Model) {
	s.applyFollowerTopologyGuarded(newInfo, func() bool {
		return s.isActiveLeaderClient(src) && (isSessionActive == nil || isSessionActive())
	})
}

func ipMatches(expected, actual string) bool {
	if expected == "" {
		return true
	}
	if actual == "" {
		return false
	}
	expIP := net.ParseIP(expected)
	actIP := net.ParseIP(actual)
	if expIP != nil && actIP != nil {
		return expIP.Equal(actIP)
	}
	return expected == actual
}

func (s *serviceDiscovery) setFollowerTopologyInfoFromLeader(senderName, peerIP string, newInfo *membership.Model) bool {
	if senderName == "" {
		return false
	}
	return s.applyFollowerTopologyGuarded(newInfo, func() bool {
		if s.amILeader.Load() {
			return false
		}
		leader, _ := s.getLeaderState()
		if leader == nil {
			return false
		}
		return leader.Name == senderName && ipMatches(leader.IP, peerIP)
	})
}

func (s *serviceDiscovery) applyFollowerTopologyGuarded(newInfo *membership.Model, allowed func() bool) bool {
	if newInfo == nil {
		return false
	}
	model, sortedIDs := buildTopologyModel(
		newInfo.MemberNumber,
		newInfo.TotalMembers,
		newInfo.MemberID,
		newInfo.MemberIDs,
		newInfo.Epoch,
		newInfo.AssignmentStrategy,
	)
	epoch := model.Epoch

	s.infoMu.Lock()
	defer s.infoMu.Unlock()

	s.barrierMu.Lock()
	if !allowed() {
		s.barrierMu.Unlock()
		return false
	}
	s.stageFollowerBarrierLocked(sortedIDs, epoch)
	s.barrierMu.Unlock()

	if !allowed() {
		return false
	}
	s.publishModelIfChangedLocked(model)

	s.barrierMu.Lock()
	if allowed() {
		s.markEpochPublishedLocked(epoch)
	}
	s.barrierMu.Unlock()
	return true
}

func (s *serviceDiscovery) setTopologyInfo(
	memberNumber int,
	totalMembers int,
	memberID string,
	memberIDs []string,
	epoch uint64,
	strategy string,
) {
	newInfo, sortedIDs := buildTopologyModel(memberNumber, totalMembers, memberID, memberIDs, epoch, strategy)

	if !s.amILeader.Load() {
		s.barrierMu.Lock()
		s.stageFollowerBarrierLocked(sortedIDs, epoch)
		s.barrierMu.Unlock()
	}

	s.infoMu.Lock()
	s.publishModelIfChangedLocked(newInfo)
	s.infoMu.Unlock()

	s.barrierMu.Lock()
	s.markEpochPublishedLocked(epoch)
	s.barrierMu.Unlock()
}

func NewServiceDiscovery(config *config.Dcp, bus EventBus.Bus) ServiceDiscovery {
	return &serviceDiscovery{
		services:          wrapper.CreateConcurrentSwissMap[string, *Service](0),
		bus:               bus,
		config:            config,
		instanceID:        uuid.NewString(),
		heartbeatInterval: 5 * time.Second,
		monitorInterval:   5 * time.Second,
	}
}
