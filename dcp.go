package dcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"

	"github.com/Trendyol/go-dcp/api"
	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/membership"
	"github.com/Trendyol/go-dcp/metadata"
	"github.com/Trendyol/go-dcp/metric"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/servicediscovery"
	"github.com/Trendyol/go-dcp/storage"
	"github.com/Trendyol/go-dcp/stream"
	"github.com/Trendyol/go-dcp/tracing"
	"github.com/asaskevich/EventBus"
	"github.com/bytedance/sonic"
	"github.com/prometheus/client_golang/prometheus"
	"gopkg.in/yaml.v3"
)

var (
	newCouchbaseClient     = couchbase.NewClient
	newCouchbaseHTTPClient = couchbase.NewHTTPClient
	envVarPattern          = regexp.MustCompile(`\$\{([^}]+)\}`)
)

type Dcp interface {
	WaitUntilReady() chan struct{}
	Start()
	Close()
	Commit()
	GetClient() couchbase.Client
	GetConfig() *config.Dcp
	GetVersion() *couchbase.Version
	SetMetadata(metadata metadata.Metadata)
	SetMetricCollectors(collectors ...prometheus.Collector)
	SetEventHandler(handler models.EventHandler)
	SetSystemEventHandler(handler models.SystemEventHandler)
}

// StorageProvider is implemented by Dcp instances exposing internal connector state Storage.
type StorageProvider interface {
	GetStorage() storage.Storage
}

// StorageSetter is implemented by Dcp instances allowing custom Storage injection before Start.
// It returns true if the replacement was applied, or false if ignored after Start/Close.
type StorageSetter interface {
	SetStorage(s storage.Storage) bool
}

// GetStorage returns the internal connector state Storage attached to d, or nil if unavailable.
func GetStorage(d Dcp) storage.Storage {
	st, _ := storage.From(d)
	return st
}

// SetStorage overrides the Storage attached to d before Start (useful for unit tests).
// Returns true only when d supports storage injection and accepted the replacement.
func SetStorage(d Dcp, s storage.Storage) bool {
	setter, ok := d.(StorageSetter)
	if !ok {
		return false
	}
	return setter.SetStorage(s)
}

type permanentStreamStopper interface {
	StopPermanently(closeWithCancel bool)
}

type pendingMembershipChecker interface {
	HasPendingMembershipChange() bool
}

type pendingMembershipDetailChecker interface {
	PendingMembershipChange() (changed bool, forceFull bool)
}

type systemEventHandlerSetter interface {
	SetSystemEventHandler(handler models.SystemEventHandler)
}

type rebalanceCoordinatorSetter interface {
	SetRebalanceCoordinator(coord membership.RebalanceCoordinator)
}

type dcp struct {
	bus                  EventBus.Bus
	stream               stream.Stream
	api                  api.API
	leaderElection       stream.LeaderElection
	vBucketDiscovery     stream.VBucketDiscovery
	serviceDiscovery     servicediscovery.ServiceDiscovery
	metadata             metadata.Metadata
	storage              storage.Storage
	eventHandler         models.EventHandler
	systemEventHandler   models.SystemEventHandler
	client               couchbase.Client
	apiDoneCh            chan struct{}
	config               *config.Dcp
	version              *couchbase.Version
	bucketInfo           *couchbase.BucketInfo
	healthCheck          couchbase.HealthCheck
	consumer             models.Consumer
	batchConsumer        *models.BatchConsumer
	readyCh              chan struct{}
	cancelCh             chan os.Signal
	stopCh               chan struct{}
	closedCh             chan struct{}
	metricCollectors     []prometheus.Collector
	mu                   sync.RWMutex
	readyOnce            sync.Once
	closeOnce            sync.Once
	cleanupOnce          sync.Once
	closedOnce           sync.Once
	pendingForceFull     atomic.Bool
	started              bool
	opened               bool
	membershipSubscribed bool
	closing              bool
	closeWithCancel      bool
}

func (s *dcp) SetMetadata(metadata metadata.Metadata) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started || s.closing {
		logger.Log.Warn("ignoring SetMetadata call after Start/Close")
		return
	}
	s.metadata = metadata
}

// GetStorage returns the internal connector state Storage backed by this Dcp instance's
// existing Couchbase KV connection (reusing metaAgent or source agent with no extra connection).
func (s *dcp) GetStorage() storage.Storage {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	st := s.storage
	s.mu.RUnlock()
	return st
}

func sameStorageValue(a, b storage.Storage) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	ta, tb := reflect.TypeOf(a), reflect.TypeOf(b)
	if ta != tb || !ta.Comparable() {
		return false
	}
	return a == b
}

// SetStorage replaces the Storage backend before Start/Close (for custom backends or tests).
// Returns true if applied, or false if ignored after Start/Close.
func (s *dcp) SetStorage(st storage.Storage) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	if s.started || s.closing {
		s.mu.Unlock()
		logger.Log.Warn("ignoring SetStorage call after Start/Close")
		return false
	}
	prev := s.storage
	s.storage = st
	s.mu.Unlock()

	if closer, ok := prev.(storage.Closer); ok && !sameStorageValue(prev, st) {
		closer.Close()
	}
	return true
}

func (s *dcp) SetMetricCollectors(metricCollectors ...prometheus.Collector) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started || s.closing {
		logger.Log.Warn("ignoring SetMetricCollectors call after Start/Close")
		return
	}
	s.metricCollectors = append(s.metricCollectors, metricCollectors...)
}

func (s *dcp) SetEventHandler(eventHandler models.EventHandler) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started || s.closing {
		logger.Log.Warn("ignoring SetEventHandler call after Start/Close")
		return
	}
	if eventHandler == nil {
		eventHandler = models.DefaultEventHandler
	}
	if s.batchConsumer != nil {
		eventHandler = s.batchConsumer.WrapEventHandler(eventHandler)
	}
	s.eventHandler = eventHandler
}

func (s *dcp) SetSystemEventHandler(handler models.SystemEventHandler) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started || s.closing {
		logger.Log.Warn("ignoring SetSystemEventHandler call after Start/Close")
		return
	}
	if handler == nil {
		handler = models.DefaultSystemEventHandler
	}
	s.systemEventHandler = handler
}

type forceFullRebalanceMarker interface {
	MarkForceFullRebalance()
}

func (s *dcp) membershipFenceListener() {
	s.mu.RLock()
	st := s.stream
	subscribed := s.membershipSubscribed
	closing := s.closing
	s.mu.RUnlock()
	if closing {
		return
	}
	if !subscribed {
		s.pendingForceFull.Store(true)
	}
	if st != nil {
		if marker, ok := st.(forceFullRebalanceMarker); ok {
			marker.MarkForceFullRebalance()
		}
	}
}

func (s *dcp) membershipForceFullListener(model *membership.Model) {
	if model == nil || !model.ForceFullRebalance {
		return
	}
	s.membershipFenceListener()
}

func (s *dcp) membershipChangedListener(model *membership.Model) {
	s.mu.RLock()
	st := s.stream
	closing := s.closing
	s.mu.RUnlock()
	if st != nil && !closing {
		if model != nil && model.ForceFullRebalance {
			if marker, ok := st.(forceFullRebalanceMarker); ok {
				marker.MarkForceFullRebalance()
			}
		}
		st.Rebalance()
	}
}

func (s *dcp) initCollectionRegistry() (*couchbase.CollectionRegistry, map[uint32]string) {
	if mc, ok := s.client.(couchbase.ManifestClient); ok {
		manifest, err := mc.GetCollectionManifest()
		if err != nil {
			logger.Log.Error("error while getting collection manifest", "error", err)
			panic(err)
		}
		if manifest != nil {
			reg, err := couchbase.NewCollectionRegistry(s.config, manifest, nil)
			if err != nil {
				logger.Log.Error("error while initializing collection registry", "error", err)
				panic(err)
			}
			return reg, reg.ActiveCollectionIDsMap()
		}
	}

	var collectionIDs map[uint32]string
	if s.config.HasMultiScopes() && !s.config.IsAllScopes() {
		collectionIDs = make(map[uint32]string)
		for _, sf := range s.config.Scopes {
			if slices.Contains(sf.Collections, config.WildcardCollectionName) {
				err := fmt.Errorf("collection manifest unavailable; cannot expand wildcard collections for scope %q", sf.Name)
				logger.Log.Error("error while initializing collection registry", "scope", sf.Name, "error", err)
				panic(err)
			}
			ids, err := s.client.GetCollectionIDs(sf.Name, sf.Collections)
			if err != nil {
				logger.Log.Error("error while getting collection ids", "scope", sf.Name, "error", err)
				panic(err)
			}
			for id, name := range ids {
				collectionIDs[id] = name
			}
		}
	} else if !s.config.IsAllScopes() && !s.config.IsAllCollections() {
		var err error
		collectionIDs, err = s.client.GetCollectionIDs(s.config.ScopeName, s.config.CollectionNames)
		if err != nil {
			logger.Log.Error("error while getting collection ids", "error", err)
			panic(err)
		}
	}

	reg, err := couchbase.NewCollectionRegistry(s.config, nil, collectionIDs)
	if err != nil {
		logger.Log.Error("error while initializing collection registry", "error", err)
		panic(err)
	}
	return reg, collectionIDs
}

func (s *dcp) initMetadata(vBuckets int) {
	if s.metadata == nil {
		switch {
		case s.config.IsCouchbaseMetadata():
			s.metadata = couchbase.NewCBMetadata(s.client, s.config)
		case s.config.IsFileMetadata():
			s.metadata = metadata.NewFSMetadata(s.config, vBuckets)
		case s.config.IsNoopMetadata():
			s.metadata = metadata.NewNoopMetadata(s.config, vBuckets)
		default:
			err := errors.New("invalid metadata type")
			logger.Log.Error("error while dcp start", "error", err)
			panic(err)
		}
	}

	if s.config.Metadata.ReadOnly {
		s.metadata = metadata.NewReadMetadata(s.metadata)
	}

	logger.Log.Info("using metadata", "metadata", reflect.TypeOf(s.metadata))
}

func (s *dcp) startOptionalServices(st stream.Stream, vbd stream.VBucketDiscovery) {
	if s.config.LeaderElection.Enabled {
		s.serviceDiscovery = servicediscovery.NewServiceDiscovery(s.config, s.bus)
		if coord, ok := s.serviceDiscovery.(membership.RebalanceCoordinator); ok {
			if setter, ok := vbd.(rebalanceCoordinatorSetter); ok {
				setter.SetRebalanceCoordinator(coord)
			}
		}
		s.serviceDiscovery.StartHeartbeat()
		s.serviceDiscovery.StartMonitor()

		s.leaderElection = stream.NewLeaderElection(s.config, s.serviceDiscovery, s.bus)
		s.leaderElection.Start()
	}

	if !s.config.API.Disabled {
		s.metricCollectors = append(s.metricCollectors, metric.NewMetricCollector(s.client, st, vbd))
		if !s.config.Storage.Disabled {
			if mp, ok := s.GetStorage().(storage.MetricProvider); ok {
				s.metricCollectors = append(s.metricCollectors, metric.NewStorageCollector(mp))
			}
		}
		s.api = api.NewAPI(s.config, s.client, st, s.serviceDiscovery, s.metricCollectors, s.bus)
		apiInstance := s.api
		apiDone := make(chan struct{})
		s.apiDoneCh = apiDone

		go func() {
			defer close(apiDone)
			apiInstance.Listen()
		}()
	}
}

type streamAborter interface {
	Abort()
}

type discoveryWaitCanceler interface {
	CancelWait()
	HasAppliedAssignment() bool
}

func cancelOpenInFlight(st stream.Stream, vbd stream.VBucketDiscovery) {
	if aborter, ok := st.(streamAborter); ok {
		aborter.Abort()
	}
	if vbd == nil {
		return
	}
	if wc, ok := vbd.(discoveryWaitCanceler); ok {
		wc.CancelWait()
		// Only close membership early if Get() has not returned an assignment yet
		// (so GetInfo() unblocks). Once assigned, defer vbd.Close() / deregisterSelf()
		// until dcp.close() stops streams and flushes checkpoints.
		if !wc.HasAppliedAssignment() {
			vbd.Close()
		}
		return
	}
	vbd.Close()
}

// startOpenCancelGuard aborts in-flight stream opens and unblocks vBucketDiscovery waits
// if SIGTERM/Close arrives while st.Open() is still running, without prematurely
// deregistering active streams from Couchbase membership.
func (s *dcp) startOpenCancelGuard(st stream.Stream, vbd stream.VBucketDiscovery) func() {
	openDone := make(chan struct{})
	openGuardDone := make(chan struct{})
	var openDoneOnce sync.Once

	go func() {
		defer close(openGuardDone)
		select {
		case <-openDone:
		case sig := <-s.cancelCh:
			s.mu.Lock()
			s.closing = true
			s.closeWithCancel = true
			s.mu.Unlock()
			cancelOpenInFlight(st, vbd)
			select {
			case s.cancelCh <- sig:
			default:
			}
		}
	}()

	return func() {
		openDoneOnce.Do(func() { close(openDone) })
		<-openGuardDone
	}
}

func (s *dcp) closeClosedCh(ch chan struct{}) {
	s.closedOnce.Do(func() {
		if ch != nil {
			close(ch)
		}
	})
}

func (s *dcp) beginStart() (chan struct{}, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started {
		return nil, false
	}
	if s.closedCh == nil {
		s.closedCh = make(chan struct{})
	}
	closedCh := s.closedCh
	s.started = true
	if s.closing {
		return closedCh, false
	}
	return closedCh, true
}

func (s *dcp) Start() {
	closedCh, ok := s.beginStart()
	if !ok {
		if closedCh != nil {
			s.close()
			s.closeClosedCh(closedCh)
		}
		return
	}

	defer s.closeClosedCh(closedCh)
	defer s.close()

	signal.Notify(s.cancelCh, syscall.SIGTERM, syscall.SIGINT, syscall.SIGABRT)
	defer signal.Stop(s.cancelCh)

	vBuckets := s.client.GetNumVBuckets()
	s.initMetadata(vBuckets)

	vbd := stream.NewVBucketDiscovery(s.client, s.config, vBuckets, s.bus)
	s.mu.Lock()
	s.vBucketDiscovery = vbd
	closing := s.closing
	s.mu.Unlock()
	if closing {
		return
	}

	tc := tracing.NewTracerComponent()

	collectionRegistry, collectionIDs := s.initCollectionRegistry()
	if regAware, ok := s.client.(couchbase.CollectionRegistryAware); ok {
		regAware.SetCollectionRegistry(collectionRegistry)
	}

	st := stream.NewStream(
		s.client, s.metadata, s.config, s.version, s.bucketInfo, vbd,
		s.consumer, collectionIDs, s.stopCh, s.eventHandler, tc,
	)
	if regSetter, ok := st.(couchbase.CollectionRegistryAware); ok {
		regSetter.SetCollectionRegistry(collectionRegistry)
	}
	if sysSetter, ok := st.(systemEventHandlerSetter); ok {
		sysSetter.SetSystemEventHandler(s.systemEventHandler)
	}
	s.mu.Lock()
	s.stream = st
	closingBeforeOpen := s.closing
	s.mu.Unlock()
	if closingBeforeOpen {
		return
	}

	s.subscribeMembershipPreOpen()

	s.startOptionalServices(st, vbd)

	stopOpenGuard := s.startOpenCancelGuard(st, vbd)
	defer stopOpenGuard()

	st.Open()
	stopOpenGuard()

	s.mu.Lock()
	s.opened = true
	closingNow := s.closing
	s.mu.Unlock()
	if closingNow {
		return
	}

	if err := s.bus.SubscribeAsync(helpers.MembershipChangedBusEventName, s.membershipChangedListener, false); err != nil {
		logger.Log.Error("error while subscribe to membership changed event", "error", err)
		panic(err)
	}

	s.mu.Lock()
	s.membershipSubscribed = true
	s.mu.Unlock()

	// If a membership change (or ForceFullRebalance) arrived while st.Open() was loading checkpoints, trigger rebalance now.
	s.reconcilePendingMembershipAfterOpen(st, vbd)

	if !s.config.HealthCheck.Disabled {
		s.healthCheck = couchbase.NewHealthCheck(&s.config.HealthCheck, s.client)
		if setter, ok := s.healthCheck.(interface{ SetFailureHandler(func(error)) }); ok {
			setter.SetFailureHandler(s.onHealthCheckFailure)
		}
		s.healthCheck.Start()
	}

	s.markReadyAndWait()
}

func (s *dcp) reconcilePendingMembershipAfterOpen(st stream.Stream, vbd stream.VBucketDiscovery) {
	forceFull := s.pendingForceFull.Swap(false)
	pendingChanged := false
	if detail, ok := vbd.(pendingMembershipDetailChecker); ok {
		ch, ff := detail.PendingMembershipChange()
		pendingChanged = ch
		forceFull = forceFull || ff
	} else if checker, ok := vbd.(pendingMembershipChecker); ok {
		pendingChanged = checker.HasPendingMembershipChange()
	}
	if forceFull {
		if marker, ok := st.(forceFullRebalanceMarker); ok {
			marker.MarkForceFullRebalance()
		}
	}
	if pendingChanged || forceFull {
		st.Rebalance()
	}
}

func (s *dcp) onHealthCheckFailure(err error) {
	logger.Log.Error("health check failed, initiating graceful shutdown", "error", err)
	select {
	case s.cancelCh <- syscall.SIGTERM:
	default:
	}
}

func (s *dcp) closeReadyCh() {
	s.readyOnce.Do(func() {
		if s.readyCh != nil {
			close(s.readyCh)
		}
	})
}

func (s *dcp) markReadyAndWait() {
	logger.Log.Info("dcp stream started")

	s.closeReadyCh()

	select {
	case <-s.stopCh:
		logger.Log.Debug("stop channel triggered")
	case <-s.cancelCh:
		logger.Log.Debug("cancel channel triggered")
		s.mu.Lock()
		s.closeWithCancel = true
		s.mu.Unlock()
	}
}

func (s *dcp) GetClient() couchbase.Client {
	return s.client
}

func (s *dcp) WaitUntilReady() chan struct{} {
	return s.readyCh
}

func (s *dcp) Close() {
	s.mu.Lock()
	s.closing = true
	started := s.started
	opened := s.opened
	st := s.stream
	vbd := s.vBucketDiscovery
	if s.closedCh == nil {
		s.closedCh = make(chan struct{})
	}
	closedCh := s.closedCh
	s.mu.Unlock()

	if !started {
		s.close()
		s.closeClosedCh(closedCh)
		return
	}

	s.closeOnce.Do(func() {
		select {
		case s.cancelCh <- syscall.SIGTERM:
		default:
		}
		if !opened {
			cancelOpenInFlight(st, vbd)
		}
	})

	<-closedCh
}

func (s *dcp) subscribeMembershipPreOpen() {
	// Subscribe synchronously before optional services and st.Open() start so
	// ForceFullRebalance flags and fence signals are recorded in exact publication order
	// and cannot be missed during st.Open() or overtaken by a subsequent async event.
	if err := s.bus.Subscribe(helpers.MembershipChangedBusEventName, s.membershipForceFullListener); err != nil {
		logger.Log.Error("error while subscribe to force full rebalance event", "error", err)
		panic(err)
	}
	if err := s.bus.Subscribe(helpers.MembershipFenceBusEventName, s.membershipFenceListener); err != nil {
		logger.Log.Error("error while subscribe to membership fence event", "error", err)
		panic(err)
	}
}

func (s *dcp) unsubscribeMembershipListeners() {
	if s.bus == nil {
		return
	}
	if err := s.bus.Unsubscribe(helpers.MembershipFenceBusEventName, s.membershipFenceListener); err != nil {
		logger.Log.Debug("membership fence unsubscribe skipped", "error", err)
	}
	if err := s.bus.Unsubscribe(helpers.MembershipChangedBusEventName, s.membershipForceFullListener); err != nil {
		logger.Log.Debug("force rebalance unsubscribe skipped", "error", err)
	}
	if err := s.bus.Unsubscribe(helpers.MembershipChangedBusEventName, s.membershipChangedListener); err != nil {
		logger.Log.Debug("unsubscribe skipped", "error", err)
	}
}

func stopStreamOnClose(st stream.Stream, closeWithCancel bool) {
	if st == nil {
		return
	}
	if stopper, ok := st.(permanentStreamStopper); ok {
		stopper.StopPermanently(closeWithCancel)
		return
	}
	st.Close(closeWithCancel)
}

func (s *dcp) stopLeaderElectionServices() {
	if s.config == nil || !s.config.LeaderElection.Enabled {
		return
	}
	if s.leaderElection != nil {
		s.leaderElection.Stop()
	}
	if s.serviceDiscovery != nil {
		s.serviceDiscovery.StopMonitor()
		s.serviceDiscovery.RemoveAll()
		s.serviceDiscovery.RemoveLeader()
		s.serviceDiscovery.StopHeartbeat()
	}
}

func (s *dcp) close() {
	s.cleanupOnce.Do(func() {
		s.mu.Lock()
		s.closing = true
		closeWithCancel := s.closeWithCancel
		st := s.stream
		vbd := s.vBucketDiscovery
		collectors := slices.Clone(s.metricCollectors)
		s.mu.Unlock()

		s.closeReadyCh()
		for _, col := range collectors {
			if closer, ok := col.(interface{ Close() }); ok {
				closer.Close()
			}
		}

		if s.config != nil && !s.config.HealthCheck.Disabled && s.healthCheck != nil {
			s.healthCheck.Stop()
		}

		if aborter, ok := st.(streamAborter); ok {
			aborter.Abort()
		}

		if s.api != nil && (s.config == nil || !s.config.API.Disabled) {
			s.api.Shutdown()
			if s.apiDoneCh != nil {
				<-s.apiDoneCh
			}
		}

		s.unsubscribeMembershipListeners()

		// Close streams and flush checkpoints before closing membership or leader election
		// so peers that detect graceful deregistration resume from committed checkpoints.
		stopStreamOnClose(st, closeWithCancel)
		if s.batchConsumer != nil {
			s.batchConsumer.Stop()
		}

		s.stopLeaderElectionServices()

		if vbd != nil {
			vbd.Close()
		}

		// Wait for any in-flight async EventBus callbacks only after all publishers
		// (leaderElection, serviceDiscovery, vBucketDiscovery/membership) have stopped,
		// preventing concurrent WaitGroup Add/Wait reuse panics.
		if s.bus != nil {
			s.bus.WaitAsync()
		}

		if closer, ok := s.GetStorage().(storage.Closer); ok {
			closer.Close()
		}

		if s.client != nil {
			s.client.DcpClose()
			s.client.Close()
		}

		if s.api != nil && (s.config == nil || !s.config.API.Disabled) {
			s.api.UnregisterMetricCollectors()
		}

		s.mu.Lock()
		s.metricCollectors = []prometheus.Collector{}
		s.mu.Unlock()

		logger.Log.Info("dcp stream closed")
	})
}

func (s *dcp) Commit() {
	s.mu.RLock()
	st := s.stream
	s.mu.RUnlock()
	if st != nil {
		st.Save()
	}
}

func (s *dcp) GetConfig() *config.Dcp {
	if s.config == nil {
		return nil
	}
	return s.config.Clone()
}

func (s *dcp) GetVersion() *couchbase.Version {
	return s.version
}

func resolveDcpConnectOptions(cfg *config.Dcp, version *couchbase.Version, bucketInfo *couchbase.BucketInfo) couchbase.DcpConnectOptions {
	useExpiryOpcode := version.Higher(couchbase.SrvVer650) || version.Equal(couchbase.SrvVer650)
	useChangeStreams := !cfg.Dcp.Config.DisableChangeStreams &&
		bucketInfo.IsMagma() &&
		(version.Higher(couchbase.SrvVer720) || version.Equal(couchbase.SrvVer720))

	useOSOBackfill := false
	if cfg.Dcp.Config.EnableOSOBackfill {
		switch {
		case bucketInfo.IsEphemeral():
			logger.Log.Warn("oso backfill is not supported for ephemeral buckets, disabling")
		case version.Lower(couchbase.SrvVer710):
			logger.Log.Warn(
				"oso backfill requires couchbase server >= 7.1.0, disabling",
				"version", fmt.Sprintf("%d.%d.%d", version.Major, version.Minor, version.Patch),
			)
		default:
			useOSOBackfill = true
		}
	}

	return couchbase.DcpConnectOptions{
		UseExpiryOpcode:  useExpiryOpcode,
		UseChangeStreams: useChangeStreams,
		UseOSOBackfill:   useOSOBackfill,
	}
}

func newDcp(cfg *config.Dcp, consumer models.Consumer) (Dcp, error) {
	if cfg == nil {
		return nil, errors.New("config cannot be nil")
	}
	if consumer == nil {
		return nil, errors.New("consumer cannot be nil")
	}

	if err := cfg.ApplyDefaultsWithoutLoggingErr(); err != nil {
		return nil, err
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg.ApplyLogging()
	printConfiguration(*cfg)

	client := newCouchbaseClient(cfg)
	if err := client.Connect(); err != nil {
		return nil, err
	}

	succeeded := false
	defer func() {
		if !succeeded {
			client.Close()
		}
	}()

	httpClient := newCouchbaseHTTPClient(cfg, client)
	if err := httpClient.Connect(); err != nil {
		return nil, err
	}

	version, err := httpClient.GetVersion()
	if err != nil {
		return nil, err
	}

	bucketInfo, err := httpClient.GetBucketInfo()
	if err != nil {
		return nil, err
	}

	dcpOpts := resolveDcpConnectOptions(cfg, version, bucketInfo)
	if optClient, ok := client.(couchbase.DcpConnectOptionsClient); ok {
		if err := optClient.DcpConnectWithOptions(dcpOpts); err != nil {
			return nil, err
		}
	} else if err := client.DcpConnect(dcpOpts.UseExpiryOpcode, dcpOpts.UseChangeStreams); err != nil {
		return nil, err
	}

	succeeded = true
	return &dcp{
		client:             client,
		storage:            couchbase.NewCBStorage(client, cfg),
		consumer:           consumer,
		config:             cfg,
		version:            version,
		bucketInfo:         bucketInfo,
		cancelCh:           make(chan os.Signal, 1),
		stopCh:             make(chan struct{}, 1),
		readyCh:            make(chan struct{}),
		closedCh:           make(chan struct{}),
		metricCollectors:   []prometheus.Collector{},
		eventHandler:       models.DefaultEventHandler,
		systemEventHandler: models.DefaultSystemEventHandler,
		bus:                EventBus.New(),
	}, nil
}

type simplifiedConsumer struct {
	listener models.Listener
}

func NewSimpleConsumer(listener models.Listener) models.Consumer {
	return &simplifiedConsumer{listener: listener}
}

func (s *simplifiedConsumer) ConsumeEvent(ctx *models.ListenerContext) {
	s.listener(ctx)
}

func (s *simplifiedConsumer) TrackOffset(vbID uint16, offset *models.Offset) {}

// NewExtendedDcp creates a new Dcp client
//
// config: path to a configuration file or a configuration struct
// consumer must implement models.Consumer interface containing both ConsumeEvent and TrackOffset methods
func NewExtendedDcp(cfg any, consumer models.Consumer) (Dcp, error) {
	if consumer == nil {
		return nil, errors.New("consumer cannot be nil")
	}
	switch v := cfg.(type) {
	case *config.Dcp:
		if v == nil {
			return nil, errors.New("config cannot be nil")
		}
		return newDcp(v.Clone(), consumer)
	case config.Dcp:
		return newDcp(v.Clone(), consumer)
	case string:
		return newDcpWithPath(v, consumer)
	default:
		return nil, errors.New("invalid config")
	}
}

type typedConsumerAdapter struct {
	consumer models.TypedConsumer
}

func (a *typedConsumerAdapter) ConsumeEvent(_ *models.ListenerContext) {}
func (a *typedConsumerAdapter) TrackOffset(_ uint16, _ *models.Offset) {}
func (a *typedConsumerAdapter) UnwrapTypedConsumer() models.TypedConsumer {
	return a.consumer
}

// NewTypedDcp creates a new Dcp client backed by the zero-allocation TypedConsumer fast path.
//
// config: path to a configuration file or a configuration struct.
// consumer implements models.TypedConsumer (and optionally models.OffsetTracker
// and/or models.AcknowledgerAware for deferred Ack and manual Commit).
func NewTypedDcp(cfg any, consumer models.TypedConsumer) (Dcp, error) {
	if consumer == nil {
		return nil, errors.New("consumer cannot be nil")
	}
	return NewExtendedDcp(cfg, &typedConsumerAdapter{consumer: consumer})
}

// NewDcp creates a new Dcp client
//
// config: path to a configuration file or a configuration struct
// listener is a callback function that will be called when a mutation, deletion or expiration event occurs
func NewDcp(cfg any, listener models.Listener) (Dcp, error) {
	if listener == nil {
		return nil, errors.New("listener cannot be nil")
	}
	switch v := cfg.(type) {
	case *config.Dcp:
		if v == nil {
			return nil, errors.New("config cannot be nil")
		}
		return newDcp(v.Clone(), NewSimpleConsumer(listener))
	case config.Dcp:
		return newDcp(v.Clone(), NewSimpleConsumer(listener))
	case string:
		return newDcpWithPath(v, NewSimpleConsumer(listener))
	default:
		return nil, errors.New("invalid config")
	}
}

func newDcpWithPath(path string, consumer models.Consumer) (Dcp, error) {
	c, err := newDcpConfig(path)
	if err != nil {
		return nil, err
	}
	return newDcp(&c, consumer)
}

func isYAMLNullLiteral(val string) bool {
	switch val {
	case "~", "null", "Null", "NULL":
		return true
	default:
		return false
	}
}

func expandEnvInYAMLNode(node *yaml.Node) {
	if node == nil {
		return
	}

	if node.Kind == yaml.ScalarNode {
		replaced := false
		expanded := envVarPattern.ReplaceAllStringFunc(node.Value, func(match string) string {
			sub := envVarPattern.FindStringSubmatch(match)
			if len(sub) == 2 {
				if val, exists := os.LookupEnv(sub[1]); exists {
					replaced = true
					return val
				}
			}
			return match
		})
		if replaced {
			node.Value = expanded
			// Clear Tag for unquoted non-null simple scalars so typed YAML fields (int/bool/duration) decode,
			// while preserving null literals ("null", "~") and special/multiline strings as literal !!str.
			if node.Style == 0 && !isYAMLNullLiteral(expanded) && !strings.ContainsAny(expanded, "\n\r#") {
				node.Tag = ""
			} else {
				node.Tag = "!!str"
			}
		}
		return
	}

	for _, child := range node.Content {
		expandEnvInYAMLNode(child)
	}
}

func newDcpConfig(path string) (config.Dcp, error) {
	file, err := os.ReadFile(path)
	if err != nil {
		return config.Dcp{}, err
	}

	var root yaml.Node
	if err = yaml.Unmarshal(file, &root); err != nil {
		return config.Dcp{}, err
	}

	expandEnvInYAMLNode(&root)

	var c config.Dcp
	if root.Kind != 0 {
		if err = root.Decode(&c); err != nil {
			return config.Dcp{}, err
		}
	}

	return c, nil
}

func validateConfigInputBeforeLogger(cfg any) (*config.Dcp, error) {
	dcpCfg, err := resolveDcpConfigInput(cfg)
	if err != nil {
		return nil, err
	}
	if err := dcpCfg.ApplyDefaultsWithoutLoggingErr(); err != nil {
		return nil, err
	}
	if err := dcpCfg.Validate(); err != nil {
		return nil, err
	}
	return dcpCfg, nil
}

// NewDcpWithLogger creates a new Dcp client configured to log through the standard library *slog.Logger.
func NewDcpWithLogger(cfg any, listener models.Listener, log *slog.Logger) (Dcp, error) {
	if listener == nil {
		return nil, errors.New("listener cannot be nil")
	}
	dcpCfg, err := validateConfigInputBeforeLogger(cfg)
	if err != nil {
		return nil, err
	}
	logger.Set(log)
	return newDcp(dcpCfg, NewSimpleConsumer(listener))
}

// NewTypedDcpWithLogger creates a new zero-allocation TypedConsumer Dcp client configured to log
// through the standard library *slog.Logger.
func NewTypedDcpWithLogger(cfg any, consumer models.TypedConsumer, log *slog.Logger) (Dcp, error) {
	if consumer == nil {
		return nil, errors.New("consumer cannot be nil")
	}
	dcpCfg, err := validateConfigInputBeforeLogger(cfg)
	if err != nil {
		return nil, err
	}
	logger.Set(log)
	return NewTypedDcp(dcpCfg, consumer)
}

// NewBatchDcp creates a Dcp client wrapped with a micro-batch models.BatchConsumer
// that automatically flushes buffered events before rebalances and stream stops
// (including when a custom EventHandler is subsequently registered via SetEventHandler).
func NewBatchDcp(cfg any, batchCfg models.BatchConfig, handler models.BatchHandler) (Dcp, error) {
	if handler == nil {
		return nil, models.ErrNilBatchHandler
	}
	if batchCfg.Workers < 0 || batchCfg.Workers > config.MaxBatchWorkers {
		return nil, fmt.Errorf("batch workers must be between 0 and %d", config.MaxBatchWorkers)
	}
	if batchCfg.Workers == 0 {
		resolved, err := resolveDcpConfigInput(cfg)
		if err != nil {
			return nil, err
		}
		batchCfg.Workers = resolved.EffectiveBatchWorkers()
		cfg = resolved
	}
	bc := models.NewBatchConsumer(batchCfg, handler)
	client, err := NewTypedDcp(cfg, bc)
	if err != nil {
		return nil, err
	}
	if inst, ok := client.(*dcp); ok {
		inst.batchConsumer = bc
		inst.eventHandler = bc.WrapEventHandler(inst.eventHandler)
	}
	return client, nil
}

// NewBatchDcpWithLogger creates a micro-batch Dcp client configured to log through
// the standard library *slog.Logger.
func NewBatchDcpWithLogger(
	cfg any,
	batchCfg models.BatchConfig,
	handler models.BatchHandler,
	log *slog.Logger,
) (Dcp, error) {
	if handler == nil {
		return nil, models.ErrNilBatchHandler
	}
	dcpCfg, err := validateConfigInputBeforeLogger(cfg)
	if err != nil {
		return nil, err
	}
	logger.Set(log)
	return NewBatchDcp(dcpCfg, batchCfg, handler)
}

func resolveDcpConfigInput(cfg any) (*config.Dcp, error) {
	switch v := cfg.(type) {
	case *config.Dcp:
		if v == nil {
			return nil, errors.New("invalid config")
		}
		return v.Clone(), nil
	case config.Dcp:
		return v.Clone(), nil
	case string:
		parsed, err := newDcpConfig(v)
		if err != nil {
			return nil, err
		}
		return &parsed, nil
	default:
		return nil, errors.New("invalid config")
	}
}

func resetNeedsCouchbaseClient(cfg *config.Dcp, req models.CheckpointResetRequest) (needKV, needDCP bool) {
	if cfg.IsCouchbaseMetadata() {
		needKV = true
	}
	mode := strings.ToLower(strings.TrimSpace(req.Mode))
	switch mode {
	case models.CheckpointResetModeLatest:
		return true, true
	case models.CheckpointResetModeEarliest:
		if cfg.Checkpoint.AutoReset == config.CheckpointAutoResetLatest ||
			cfg.Checkpoint.AutoReset == config.CheckpointAutoResetOffsets {
			return true, true
		}
		if len(req.VBuckets) == 0 {
			return true, false
		}
	case models.CheckpointResetModeClear:
		if len(req.VBuckets) == 0 {
			return true, false
		}
	case models.CheckpointResetModeOffsets:
		if req.AllVBuckets {
			needKV = true
		}
		needsEmptyUUID := cfg.Checkpoint.AutoReset == config.CheckpointAutoResetLatest ||
			cfg.Checkpoint.AutoReset == config.CheckpointAutoResetOffsets
		for _, off := range req.Offsets {
			if off.VbUUID == 0 && (off.SeqNo > 0 || needsEmptyUUID) {
				return true, true
			}
		}
	}
	return needKV, needDCP
}

func initOfflineResetMetadata(dcpCfg *config.Dcp, client couchbase.Client, vBuckets int) (metadata.Metadata, error) {
	switch {
	case dcpCfg.IsCouchbaseMetadata():
		return couchbase.NewCBMetadata(client, dcpCfg), nil
	case dcpCfg.IsFileMetadata():
		return metadata.NewFSMetadata(dcpCfg, vBuckets), nil
	case dcpCfg.IsNoopMetadata():
		return metadata.NewNoopMetadata(dcpCfg, vBuckets), nil
	default:
		return nil, errors.New("invalid metadata type")
	}
}

func attachOfflineResetRegistry(client couchbase.Client, dcpCfg *config.Dcp) {
	mc, ok := client.(couchbase.ManifestClient)
	if !ok {
		return
	}
	manifest, mErr := mc.GetCollectionManifest()
	if mErr != nil || manifest == nil {
		return
	}
	reg, rErr := couchbase.NewCollectionRegistry(dcpCfg, manifest, nil)
	if rErr != nil {
		return
	}
	if regAware, ok := client.(couchbase.CollectionRegistryAware); ok {
		regAware.SetCollectionRegistry(reg)
	}
}

// ResetCheckpoints clears or resets persisted checkpoints offline using the
// provided configuration (YAML path, config.Dcp, or *config.Dcp). For file/noop
// metadata with explicit vBuckets (or explicit vbUUIDs), no Couchbase connection
// is opened.
func ResetCheckpoints(
	ctx context.Context,
	cfg any,
	req models.CheckpointResetRequest,
) (*models.CheckpointResetResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dcpCfg, err := resolveDcpConfigInput(cfg)
	if err != nil {
		return nil, err
	}
	if err := dcpCfg.ApplyDefaultsWithoutLoggingErr(); err != nil {
		return nil, err
	}
	if err := dcpCfg.Validate(); err != nil {
		return nil, err
	}
	if dcpCfg.Metadata.ReadOnly {
		return nil, stream.ErrReadOnlyMetadata
	}
	if err := stream.ValidateCheckpointResetRequest(req, 0); err != nil {
		return nil, err
	}

	needKV, needDCP := resetNeedsCouchbaseClient(dcpCfg, req)
	var client couchbase.Client
	vBuckets := 0
	if needKV || needDCP {
		client = newCouchbaseClient(dcpCfg)
		if err := client.Connect(); err != nil {
			return nil, err
		}
		defer client.Close()
		if needDCP {
			if err := client.DcpConnect(false, false); err != nil {
				return nil, err
			}
			defer client.DcpClose()
			attachOfflineResetRegistry(client, dcpCfg)
		}
		vBuckets = client.GetNumVBuckets()
	}

	meta, err := initOfflineResetMetadata(dcpCfg, client, vBuckets)
	if err != nil {
		return nil, err
	}

	return stream.ResetCheckpoints(ctx, client, meta, dcpCfg, req)
}

func sanitizeHostURL(host string) string {
	return config.SanitizeURLCredentials(host)
}

func cloneAndSanitizeHosts(hosts []string) []string {
	if hosts == nil {
		return nil
	}
	sanitized := make([]string, len(hosts))
	for i, h := range hosts {
		sanitized[i] = sanitizeHostURL(h)
	}
	return sanitized
}

func isSensitiveConfigKey(key string) bool {
	return config.IsSensitiveKey(key)
}

const redactedSecretMask = "*****"

func cloneAndRedactMap(src map[string]string) map[string]string {
	if src == nil {
		return nil
	}
	cloned := make(map[string]string, len(src))
	for k, v := range src {
		switch {
		case isSensitiveConfigKey(k):
			cloned[k] = redactedSecretMask
		case strings.EqualFold(k, config.CouchbaseMetadataHostsConfig):
			cloned[k] = config.SanitizeHostListString(v)
		case strings.Contains(v, "://") && strings.ContainsAny(v, "@?#"):
			cloned[k] = sanitizeHostURL(v)
		default:
			cloned[k] = v
		}
	}
	return cloned
}

func printConfiguration(cfg config.Dcp) {
	cfg.Password = redactedSecretMask
	if cfg.API.AuthToken != "" {
		cfg.API.AuthToken = redactedSecretMask
	}
	cfg.Hosts = cloneAndSanitizeHosts(cfg.Hosts)
	cfg.Metadata.Config = cloneAndRedactMap(cfg.Metadata.Config)
	cfg.Dcp.Group.Membership.Config = cloneAndRedactMap(cfg.Dcp.Group.Membership.Config)
	cfg.LeaderElection.Config = cloneAndRedactMap(cfg.LeaderElection.Config)

	configJSON, err := sonic.Marshal(cfg)
	if err != nil {
		logger.Log.Error("error while marshal configuration for logging", "error", err)
		return
	}

	dst := &bytes.Buffer{}
	if err := json.Compact(dst, configJSON); err != nil {
		logger.Log.Error("error while print configuration", "error", err)
		return
	}

	logger.Log.Info("using config", "config", dst.String())
}
