package dcp

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/membership"
	"github.com/Trendyol/go-dcp/metadata"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/stream"
	"github.com/Trendyol/go-dcp/wrapper"
	"github.com/asaskevich/EventBus"
	"github.com/couchbase/gocbcore/v10"
	"github.com/prometheus/client_golang/prometheus"
)

func TestNewDcpConfigWithEnvVariables(t *testing.T) {
	t.Setenv("DCP_USERNAME", "envUser")
	t.Setenv("DCP_PASSWORD", "p#1: [val]\ndebug: true")
	t.Setenv("DCP_BUCKET_NAME", "envBucket")
	t.Setenv("DCP_API_PORT", "9090")
	t.Setenv("DCP_SECURE", "true")
	t.Setenv("DCP_EMPTY_SCOPE", "")

	configContent := `
hosts: ["localhost:8091"]
username: ${DCP_USERNAME}
password: ${DCP_PASSWORD}
bucketName: ${DCP_BUCKET_NAME}
scopeName: ${DCP_EMPTY_SCOPE}
rootCAPath: ${UNSET_VAR_STAY}
secureConnection: ${DCP_SECURE}
api:
  port: ${DCP_API_PORT}
metric:
  labels:
    env: ${DCP_ENV}
`
	t.Setenv("DCP_ENV", "staging")
	tmpFile := filepath.Join(t.TempDir(), "dcpConfig.yaml")
	if err := os.WriteFile(tmpFile, []byte(configContent), 0o600); err != nil {
		t.Fatal(err)
	}

	dcpConfig, err := newDcpConfig(tmpFile)
	if err != nil {
		t.Fatal(err)
	}

	if dcpConfig.Username != "envUser" ||
		dcpConfig.Password != "p#1: [val]\ndebug: true" ||
		dcpConfig.Debug ||
		dcpConfig.BucketName != "envBucket" ||
		dcpConfig.ScopeName != "" ||
		dcpConfig.RootCAPath != "${UNSET_VAR_STAY}" ||
		!dcpConfig.SecureConnection ||
		dcpConfig.API.Port != 9090 ||
		dcpConfig.Metric.Labels["env"] != "staging" {
		t.Fatalf("unexpected parsed config: %+v", dcpConfig)
	}

	if _, err := newDcpConfig(filepath.Join(t.TempDir(), "missing.yaml")); err == nil {
		t.Fatal("expected error for missing file")
	}

	badYAML := filepath.Join(t.TempDir(), "bad.yaml")
	if err := os.WriteFile(badYAML, []byte(":\t[invalid"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := newDcpConfig(badYAML); err == nil {
		t.Fatal("expected error for invalid YAML")
	}
}

func TestConstructorsInvalidInputsAndSimpleConsumer(t *testing.T) {
	if _, err := NewDcp(12345, func(*models.ListenerContext) {}); err == nil {
		t.Fatal("expected error for invalid config type in NewDcp")
	}
	if _, err := NewExtendedDcp(12345, NewSimpleConsumer(func(*models.ListenerContext) {})); err == nil {
		t.Fatal("expected error for invalid config type in NewExtendedDcp")
	}
	if _, err := NewDcp(filepath.Join(t.TempDir(), "missing.yaml"), func(*models.ListenerContext) {}); err == nil {
		t.Fatal("expected error for missing config path in NewDcp")
	}
	if _, err := NewExtendedDcp(filepath.Join(t.TempDir(), "missing.yaml"), NewSimpleConsumer(func(*models.ListenerContext) {})); err == nil {
		t.Fatal("expected error for missing config path in NewExtendedDcp")
	}

	t.Cleanup(func() { logger.InitDefaultLogger(logger.INFO) })
	var buf bytes.Buffer
	if _, err := NewDcpWithLogger(12345, func(*models.ListenerContext) {}, slog.New(slog.NewJSONHandler(&buf, nil))); err == nil {
		t.Fatal("expected error from NewDcpWithLogger on invalid config")
	}
	if logger.IsCustom() {
		t.Fatal("NewDcpWithLogger must not mutate global logger when config validation fails")
	}

	var called bool
	sc := NewSimpleConsumer(func(*models.ListenerContext) { called = true })
	sc.ConsumeEvent(&models.ListenerContext{})
	sc.TrackOffset(0, &models.Offset{})
	if !called {
		t.Fatal("expected simple consumer to call listener")
	}

	if _, err := NewTypedDcp(&config.Dcp{}, nil); err == nil {
		t.Fatal("expected error for nil typed consumer in NewTypedDcp")
	}
	tc := &noopTypedConsumer{}
	if _, err := NewTypedDcp(12345, tc); err == nil {
		t.Fatal("expected error for invalid config type in NewTypedDcp")
	}
	adapter := &typedConsumerAdapter{consumer: tc}
	adapter.ConsumeEvent(&models.ListenerContext{})
	adapter.TrackOffset(0, &models.Offset{})
	if adapter.UnwrapTypedConsumer() != tc {
		t.Fatal("expected typedConsumerAdapter to unwrap original TypedConsumer")
	}
}

type noopTypedConsumer struct{}

func (*noopTypedConsumer) OnMutation(*models.MutationEvent) bool     { return true }
func (*noopTypedConsumer) OnDeletion(*models.DeletionEvent) bool     { return true }
func (*noopTypedConsumer) OnExpiration(*models.ExpirationEvent) bool { return true }

func TestPrintConfigurationMasksPassword(t *testing.T) {
	t.Cleanup(func() { logger.InitDefaultLogger(logger.INFO) })
	var buf bytes.Buffer
	logger.Set(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo})))

	cfg := config.Dcp{
		Hosts:    []string{"http://admin:hostsecret@cb-1:8091"},
		Username: "u",
		Password: "super-secret-password",
		Metadata: config.Metadata{
			Config: map[string]string{
				config.CouchbaseMetadataPasswordConfig: "meta-secret-password",
				config.CouchbaseMetadataHostsConfig:    "http://metauser:metahostpass@cb-meta:8091",
				"apiToken":                             "tok-secret",
				"bucket":                               "meta-bucket",
			},
		},
	}
	printConfiguration(cfg)

	out := buf.String()
	for _, secret := range []string{"super-secret-password", "meta-secret-password", "tok-secret", "hostsecret", "metahostpass"} {
		if strings.Contains(out, secret) {
			t.Fatalf("secret %q leaked in config log: %s", secret, out)
		}
	}
	if !strings.Contains(out, "*****") {
		t.Fatalf("expected redaction markers in config log: %s", out)
	}
	if cfg.Password != "super-secret-password" ||
		cfg.Metadata.Config[config.CouchbaseMetadataPasswordConfig] != "meta-secret-password" ||
		cfg.Hosts[0] != "http://admin:hostsecret@cb-1:8091" {
		t.Fatal("printConfiguration mutated caller's config or metadata map")
	}
}

type fakeDcpClient struct {
	couchbase.Client
	numVBuckets   int
	connectErr    error
	collectionErr error
	dcpClosed     atomic.Bool
	closed        atomic.Bool
	openCount     atomic.Int32
	pingCount     atomic.Int32
}

func (f *fakeDcpClient) Connect() error      { return f.connectErr }
func (f *fakeDcpClient) GetNumVBuckets() int { return f.numVBuckets }

func (f *fakeDcpClient) GetCollectionIDs(string, []string) (map[uint32]string, error) {
	if f.collectionErr != nil {
		return nil, f.collectionErr
	}
	return map[uint32]string{0: "_default"}, nil
}

func (f *fakeDcpClient) GetDcpAgentConfigSnapshot() (*gocbcore.ConfigSnapshot, error) {
	return nil, nil
}

func (f *fakeDcpClient) GetVBucketSeqNos(bool) (*wrapper.ConcurrentSwissMap[uint16, uint64], error) {
	m := wrapper.CreateConcurrentSwissMap[uint16, uint64](uint64(f.numVBuckets))
	for i := range uint16(f.numVBuckets) {
		m.Store(i, 10)
	}
	return m, nil
}

func (f *fakeDcpClient) OpenStream(uint16, map[uint32]string, *models.Offset, couchbase.Observer) error {
	f.openCount.Add(1)
	return nil
}

func (f *fakeDcpClient) CloseStream(uint16) error { return nil }

func (f *fakeDcpClient) Ping() (*models.PingResult, error) {
	f.pingCount.Add(1)
	return &models.PingResult{}, nil
}

func (f *fakeDcpClient) GetAgentQueues() []*models.AgentQueue { return nil }
func (f *fakeDcpClient) DcpClose()                            { f.dcpClosed.Store(true) }
func (f *fakeDcpClient) Close()                               { f.closed.Store(true) }

func newUnitDcp(cfg *config.Dcp, client couchbase.Client) *dcp {
	return &dcp{
		client:           client,
		consumer:         NewSimpleConsumer(func(*models.ListenerContext) {}),
		config:           cfg,
		version:          couchbase.SrvVer720,
		bucketInfo:       &couchbase.BucketInfo{},
		cancelCh:         make(chan os.Signal, 1),
		stopCh:           make(chan struct{}, 1),
		readyCh:          make(chan struct{}),
		closedCh:         make(chan struct{}),
		metricCollectors: []prometheus.Collector{},
		eventHandler:     models.DefaultEventHandler,
		bus:              EventBus.New(),
	}
}

func TestDcp_StartCommitRebalanceAndClose(t *testing.T) {
	origReg := prometheus.DefaultRegisterer
	origGath := prometheus.DefaultGatherer
	reg := prometheus.NewRegistry()
	prometheus.DefaultRegisterer = reg
	prometheus.DefaultGatherer = reg
	t.Cleanup(func() {
		prometheus.DefaultRegisterer = origReg
		prometheus.DefaultGatherer = origGath
	})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	cfg := &config.Dcp{
		Metadata:           config.Metadata{Type: config.MetadataTypeNoop, ReadOnly: true},
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
		HealthCheck:        config.HealthCheck{Disabled: false, Interval: 20 * time.Millisecond},
		API:                config.API{Disabled: false, Port: port},
		Metric:             config.Metric{Path: "/metrics"},
		Checkpoint:         config.Checkpoint{Type: "auto", Interval: time.Hour, AutoReset: "earliest"},
	}
	cfg.Dcp.Group.Name = "unit-dcp-group"
	cfg.Dcp.Group.Membership.Type = membership.StaticMembershipType
	cfg.Dcp.Group.Membership.MemberNumber = 1
	cfg.Dcp.Group.Membership.TotalMembers = 1
	cfg.Dcp.Group.Membership.RebalanceDelay = 20 * time.Millisecond

	fc := &fakeDcpClient{numVBuckets: 2}
	d := newUnitDcp(cfg, fc)
	d.SetEventHandler(&models.EmptyEventHandler{})
	d.SetMetricCollectors(prometheus.NewCounter(prometheus.CounterOpts{Name: "custom_dcp_c", Help: "h"}))

	gotCfg := d.GetConfig()
	if d.GetClient() != fc || gotCfg == nil || gotCfg == cfg || gotCfg.Dcp.Group.Name != cfg.Dcp.Group.Name || !d.GetVersion().Equal(couchbase.SrvVer720) {
		t.Fatal("unexpected getters or uncloned GetConfig")
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		d.Start()
	}()

	select {
	case <-d.WaitUntilReady():
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for dcp ready")
	}

	// Give API listener a brief moment to bind before closing.
	time.Sleep(50 * time.Millisecond)

	d.Commit()
	d.membershipChangedListener(&membership.Model{MemberNumber: 1, TotalMembers: 1})
	time.Sleep(50 * time.Millisecond)

	d.Close()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("dcp did not exit after Close")
	}

	if !fc.dcpClosed.Load() || !fc.closed.Load() {
		t.Fatal("expected DcpClose and Close to be called")
	}
}

func TestDcpExportsMetricsWithoutAPI(t *testing.T) {
	registry := prometheus.NewRegistry()
	registry.MustRegister(prometheus.NewGauge(prometheus.GaugeOpts{Name: "application_metric"}))
	cfg := &config.Dcp{
		API:                config.API{Disabled: true},
		Metric:             config.Metric{Registerer: registry},
		Metadata:           config.Metadata{Type: config.MetadataTypeNoop, ReadOnly: true},
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
		HealthCheck:        config.HealthCheck{Disabled: true},
		Checkpoint:         config.Checkpoint{Type: "auto", Interval: time.Hour, AutoReset: "earliest"},
	}
	cfg.Dcp.Group.Name = "embedded-metrics"
	cfg.Dcp.Group.Membership.Type = membership.StaticMembershipType
	cfg.Dcp.Group.Membership.MemberNumber = 1
	cfg.Dcp.Group.Membership.TotalMembers = 1
	d := newUnitDcp(cfg, &fakeDcpClient{numVBuckets: 2})
	d.SetMetricCollectors(prometheus.NewCounter(prometheus.CounterOpts{Name: "connector_metric"}))
	go d.Start()
	t.Cleanup(d.Close)
	select {
	case <-d.WaitUntilReady():
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for DCP to start")
	}
	if d.api != nil {
		t.Fatal("unexpected HTTP API in embedded metrics mode")
	}

	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	names := make(map[string]bool, len(families))
	for _, family := range families {
		names[family.GetName()] = true
	}
	for _, name := range []string{"application_metric", "connector_metric", "cbgo_active_stream_current"} {
		if !names[name] {
			t.Errorf("missing metric %q", name)
		}
	}

	d.Close()
	families, err = registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	if len(families) != 1 || families[0].GetName() != "application_metric" {
		t.Fatalf("expected only the application's metrics after close, got %v", families)
	}
}

type fakeHTTPClient struct {
	connectErr    error
	version       *couchbase.Version
	versionErr    error
	bucketInfo    *couchbase.BucketInfo
	bucketInfoErr error
}

func (f *fakeHTTPClient) Connect() error                          { return f.connectErr }
func (f *fakeHTTPClient) GetVersion() (*couchbase.Version, error) { return f.version, f.versionErr }
func (f *fakeHTTPClient) GetBucketInfo() (*couchbase.BucketInfo, error) {
	return f.bucketInfo, f.bucketInfoErr
}

type fakeConnectClient struct {
	fakeDcpClient
	connectErr          error
	dcpConnectErr       error
	gotExpiryOpcode     bool
	gotUseChangeStreams bool
}

func (f *fakeConnectClient) Connect() error { return f.connectErr }

func (f *fakeConnectClient) DcpConnect(useExpiryOpcode bool, useChangeStreams bool) error {
	f.gotExpiryOpcode = useExpiryOpcode
	f.gotUseChangeStreams = useChangeStreams
	return f.dcpConnectErr
}

func TestNewDcp_FeatureNegotiation(t *testing.T) {
	origClient := newCouchbaseClient
	origHTTP := newCouchbaseHTTPClient
	t.Cleanup(func() {
		newCouchbaseClient = origClient
		newCouchbaseHTTPClient = origHTTP
	})

	var fc *fakeConnectClient
	var fhc *fakeHTTPClient
	newCouchbaseClient = func(*config.Dcp) couchbase.Client { return fc }
	newCouchbaseHTTPClient = func(*config.Dcp, couchbase.Client) couchbase.HTTPClient { return fhc }

	fc = &fakeConnectClient{}
	fhc = &fakeHTTPClient{
		version:    couchbase.SrvVer720,
		bucketInfo: &couchbase.BucketInfo{StorageBackend: "magma"},
	}
	d, err := NewDcp(&config.Dcp{}, func(*models.ListenerContext) {})
	if err != nil || d == nil || !fc.gotExpiryOpcode || !fc.gotUseChangeStreams {
		t.Fatalf("expected both flags enabled, err=%v exp=%v cs=%v", err, fc.gotExpiryOpcode, fc.gotUseChangeStreams)
	}

	fc = &fakeConnectClient{}
	fhc = &fakeHTTPClient{
		version:    &couchbase.Version{Major: 6, Minor: 0},
		bucketInfo: &couchbase.BucketInfo{StorageBackend: "couchstore"},
	}
	if _, err := NewDcp(config.Dcp{}, func(*models.ListenerContext) {}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if fc.gotExpiryOpcode || fc.gotUseChangeStreams {
		t.Fatalf("expected both flags false for 6.0 couchstore, got exp=%v cs=%v", fc.gotExpiryOpcode, fc.gotUseChangeStreams)
	}

	cfgPath := filepath.Join(t.TempDir(), "ok.yaml")
	if err := os.WriteFile(cfgPath, []byte("bucketName: test\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	consumer := NewSimpleConsumer(func(*models.ListenerContext) {})
	if _, err := NewExtendedDcp(&config.Dcp{}, consumer); err != nil {
		t.Fatal(err)
	}
	if _, err := NewExtendedDcp(config.Dcp{}, consumer); err != nil {
		t.Fatal(err)
	}
	if _, err := NewExtendedDcp(cfgPath, consumer); err != nil {
		t.Fatal(err)
	}
}

func TestNewDcp_ConnectionErrors(t *testing.T) {
	origClient := newCouchbaseClient
	origHTTP := newCouchbaseHTTPClient
	t.Cleanup(func() {
		newCouchbaseClient = origClient
		newCouchbaseHTTPClient = origHTTP
	})

	var fc *fakeConnectClient
	var fhc *fakeHTTPClient
	newCouchbaseClient = func(*config.Dcp) couchbase.Client { return fc }
	newCouchbaseHTTPClient = func(*config.Dcp, couchbase.Client) couchbase.HTTPClient { return fhc }

	errCases := []struct {
		name  string
		setup func()
	}{
		{"client Connect", func() { fc = &fakeConnectClient{connectErr: errors.New("c")} }},
		{"http Connect", func() { fc = &fakeConnectClient{}; fhc = &fakeHTTPClient{connectErr: errors.New("hc")} }},
		{"http GetVersion", func() { fc = &fakeConnectClient{}; fhc = &fakeHTTPClient{versionErr: errors.New("v")} }},
		{"http GetBucketInfo", func() {
			fc = &fakeConnectClient{}
			fhc = &fakeHTTPClient{version: couchbase.SrvVer720, bucketInfoErr: errors.New("bi")}
		}},
		{"client DcpConnect", func() {
			fc = &fakeConnectClient{dcpConnectErr: errors.New("dc")}
			fhc = &fakeHTTPClient{version: couchbase.SrvVer650, bucketInfo: &couchbase.BucketInfo{}}
		}},
	}
	for _, tc := range errCases {
		t.Run(tc.name, func(t *testing.T) {
			tc.setup()
			if _, err := NewDcp(&config.Dcp{}, func(*models.ListenerContext) {}); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
			if tc.name != "client Connect" && !fc.closed.Load() {
				t.Fatalf("expected client.Close() to run on %s error to prevent connection leak", tc.name)
			}
		})
	}

	// DisableChangeStreams respected even on Magma 7.2+.
	fc = &fakeConnectClient{}
	fhc = &fakeHTTPClient{
		version:    couchbase.SrvVer720,
		bucketInfo: &couchbase.BucketInfo{StorageBackend: "magma"},
	}
	disableCfg := &config.Dcp{Dcp: config.ExternalDcp{Config: config.ExternalDcpConfig{DisableChangeStreams: true}}}
	if _, err := NewDcp(disableCfg, func(*models.ListenerContext) {}); err != nil {
		t.Fatal(err)
	}
	if fc.gotUseChangeStreams {
		t.Fatal("expected DisableChangeStreams to disable useChangeStreams")
	}

	// Nil config/listener/consumer rejected cleanly.
	if _, err := NewDcp((*config.Dcp)(nil), func(*models.ListenerContext) {}); err == nil {
		t.Fatal("expected error for nil *config.Dcp")
	}
	if _, err := NewDcp(&config.Dcp{}, nil); err == nil {
		t.Fatal("expected error for nil listener")
	}
	if _, err := NewExtendedDcp(&config.Dcp{}, nil); err == nil {
		t.Fatal("expected error for nil consumer")
	}
}

type fakeOptionsConnectClient struct {
	fakeConnectClient
	gotOpts couchbase.DcpConnectOptions
	usedOpt bool
}

func (f *fakeOptionsConnectClient) DcpConnectWithOptions(opts couchbase.DcpConnectOptions) error {
	f.gotOpts = opts
	f.usedOpt = true
	return f.dcpConnectErr
}

func TestResolveDcpConnectOptions_OSOBackfill(t *testing.T) {
	enableCfg := &config.Dcp{Dcp: config.ExternalDcp{Config: config.ExternalDcpConfig{EnableOSOBackfill: true}}}
	defaultCfg := &config.Dcp{}

	couchstore := &couchbase.BucketInfo{StorageBackend: "couchstore"}
	magma := &couchbase.BucketInfo{StorageBackend: "magma"}
	ephemeral := &couchbase.BucketInfo{BucketType: "ephemeral"}

	cases := []struct {
		name       string
		cfg        *config.Dcp
		version    *couchbase.Version
		bucketInfo *couchbase.BucketInfo
		wantOSO    bool
	}{
		{"disabled by default on 7.2", defaultCfg, couchbase.SrvVer720, couchstore, false},
		{"enabled on 7.1.0 couchstore", enableCfg, couchbase.SrvVer710, couchstore, true},
		{"enabled on 7.6.5 magma", enableCfg, &couchbase.Version{Major: 7, Minor: 6, Patch: 5}, magma, true},
		{"disabled on 7.0.4 (< 7.1.0)", enableCfg, &couchbase.Version{Major: 7, Minor: 0, Patch: 4}, couchstore, false},
		{"disabled on 6.6.0", enableCfg, &couchbase.Version{Major: 6, Minor: 6}, couchstore, false},
		{"disabled on ephemeral bucket", enableCfg, couchbase.SrvVer720, ephemeral, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := resolveDcpConnectOptions(tc.cfg, tc.version, tc.bucketInfo)
			if opts.UseOSOBackfill != tc.wantOSO {
				t.Fatalf("UseOSOBackfill = %v, want %v", opts.UseOSOBackfill, tc.wantOSO)
			}
		})
	}

	// Verify NewDcp routes DcpConnectOptions through DcpConnectOptionsClient when implemented.
	origClient := newCouchbaseClient
	origHTTP := newCouchbaseHTTPClient
	t.Cleanup(func() {
		newCouchbaseClient = origClient
		newCouchbaseHTTPClient = origHTTP
	})

	fc := &fakeOptionsConnectClient{}
	fhc := &fakeHTTPClient{
		version:    couchbase.SrvVer710,
		bucketInfo: &couchbase.BucketInfo{StorageBackend: "couchstore"},
	}
	newCouchbaseClient = func(*config.Dcp) couchbase.Client { return fc }
	newCouchbaseHTTPClient = func(*config.Dcp, couchbase.Client) couchbase.HTTPClient { return fhc }

	if _, err := NewDcp(enableCfg, func(*models.ListenerContext) {}); err != nil {
		t.Fatalf("NewDcp failed: %v", err)
	}
	if !fc.usedOpt || !fc.gotOpts.UseOSOBackfill || !fc.gotOpts.UseExpiryOpcode {
		t.Fatalf("unexpected DcpConnectWithOptions call: used=%v opts=%+v", fc.usedOpt, fc.gotOpts)
	}
}

func TestDcp_CloseIdempotentMultiWaiterAndPreStartCleanup(t *testing.T) {
	// Close before Start closes Couchbase connections directly without deadlocking.
	fc0 := &fakeDcpClient{numVBuckets: 1}
	d0 := newUnitDcp(&config.Dcp{}, fc0)
	d0.Close()
	d0.Close()
	if !fc0.closed.Load() || !fc0.dcpClosed.Load() {
		t.Fatal("expected Close before Start to close Couchbase clients")
	}

	// Multiple WaitUntilReady waiters + Close during pending rebalance + double Close.
	cfg := &config.Dcp{
		Metadata:           config.Metadata{Type: config.MetadataTypeNoop},
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
		HealthCheck:        config.HealthCheck{Disabled: true},
		API:                config.API{Disabled: true},
		Checkpoint:         config.Checkpoint{Type: "manual", AutoReset: "earliest"},
	}
	cfg.Dcp.Group.Membership.Type = membership.StaticMembershipType
	cfg.Dcp.Group.Membership.MemberNumber = 1
	cfg.Dcp.Group.Membership.TotalMembers = 1
	cfg.Dcp.Group.Membership.RebalanceDelay = 50 * time.Millisecond

	fc := &fakeDcpClient{numVBuckets: 1}
	d := newUnitDcp(cfg, fc)
	go d.Start()

	// Two independent waiters must BOTH unblock on WaitUntilReady().
	for i := range 2 {
		select {
		case <-d.WaitUntilReady():
		case <-time.After(2 * time.Second):
			t.Fatalf("waiter %d timed out on WaitUntilReady()", i)
		}
	}

	// Trigger rebalance and immediately Close twice; must complete cleanly with zero deadlock.
	d.membershipChangedListener(&membership.Model{MemberNumber: 1, TotalMembers: 1})
	d.Close()
	d.Close()
	if !fc.closed.Load() || !fc.dcpClosed.Load() {
		t.Fatal("expected Close to complete shutdown before returning")
	}
}

func TestDcp_DynamicMembershipStartupNoSpuriousRebalanceAndCancelUnblocks(t *testing.T) {
	// C2 repro: initial dynamic membership event must NOT cause a spurious rebalance during startup.
	cfg := &config.Dcp{
		Metadata:           config.Metadata{Type: config.MetadataTypeNoop},
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
		HealthCheck:        config.HealthCheck{Disabled: true},
		API:                config.API{Disabled: true},
		Checkpoint:         config.Checkpoint{Type: "manual", AutoReset: "earliest"},
	}
	cfg.Dcp.Group.Membership.Type = membership.DynamicMembershipType
	cfg.Dcp.Group.Membership.RebalanceDelay = 50 * time.Millisecond

	fc := &fakeDcpClient{numVBuckets: 2}
	d := newUnitDcp(cfg, fc)
	go d.Start()

	time.Sleep(25 * time.Millisecond)
	d.bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{MemberNumber: 1, TotalMembers: 1})

	select {
	case <-d.WaitUntilReady():
	case <-time.After(2 * time.Second):
		d.Close()
		t.Fatal("timed out waiting for dynamic membership startup")
	}
	// Each of the 2 vBuckets should have been opened exactly once (no spurious startup rebalance).
	if opens := fc.openCount.Load(); opens != 2 {
		d.Close()
		t.Fatalf("expected 2 initial stream opens without spurious rebalance, got %d", opens)
	}
	d.Close()

	// H3 repro: Close() while Start() is blocked waiting for initial dynamic membership must not deadlock.
	fc2 := &fakeDcpClient{numVBuckets: 2}
	d2 := newUnitDcp(cfg, fc2)
	go d2.Start()
	time.Sleep(25 * time.Millisecond)

	closeDone := make(chan struct{})
	go func() {
		defer close(closeDone)
		d2.Close()
	}()
	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("dcp.Close() deadlocked while Start() was waiting for initial membership")
	}
}

func TestNewDcpConfig_NullLiteralPreservedAsString(t *testing.T) {
	t.Setenv("DCP_NULL_PASS", "null")
	tmpFile := filepath.Join(t.TempDir(), "nullpass.yaml")
	if err := os.WriteFile(tmpFile, []byte("password: ${DCP_NULL_PASS}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := newDcpConfig(tmpFile)
	if err != nil {
		t.Fatal(err)
	}
	if c.Password != "null" {
		t.Fatalf("expected literal password 'null', got %q", c.Password)
	}
}

func TestDcp_StartVariantsAndPanics(t *testing.T) {
	t.Run("file metadata and stop via stopCh", func(t *testing.T) {
		cfg := &config.Dcp{
			Metadata: config.Metadata{
				Type: config.MetadataTypeFile,
				Config: map[string]string{
					config.FileMetadataFileNameConfig: filepath.Join(t.TempDir(), "meta.json"),
				},
			},
			RollbackMitigation: config.RollbackMitigation{Disabled: true},
			HealthCheck:        config.HealthCheck{Disabled: true},
			API:                config.API{Disabled: true},
			Checkpoint:         config.Checkpoint{Type: "manual", AutoReset: "earliest"},
		}
		cfg.Dcp.Group.Membership.Type = membership.StaticMembershipType
		cfg.Dcp.Group.Membership.MemberNumber = 1
		cfg.Dcp.Group.Membership.TotalMembers = 1

		d := newUnitDcp(cfg, &fakeDcpClient{numVBuckets: 1})
		done := make(chan struct{})
		go func() {
			defer close(done)
			d.Start()
		}()
		<-d.WaitUntilReady()
		d.stopCh <- struct{}{}
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("dcp did not stop via stopCh")
		}
	})

	t.Run("custom metadata and GetCollectionIDs error panics", func(t *testing.T) {
		cfg := &config.Dcp{
			Metadata: config.Metadata{Type: config.MetadataTypeNoop},
		}
		cfg.Dcp.Group.Membership.Type = membership.StaticMembershipType
		cfg.Dcp.Group.Membership.MemberNumber = 1
		cfg.Dcp.Group.Membership.TotalMembers = 1

		d := newUnitDcp(cfg, &fakeDcpClient{numVBuckets: 1, collectionErr: errors.New("col err")})
		d.SetMetadata(metadata.NewNoopMetadata(cfg, 1))
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected panic on GetCollectionIDs error")
			}
		}()
		d.Start()
	})

	t.Run("invalid metadata type panics", func(t *testing.T) {
		cfg := &config.Dcp{Metadata: config.Metadata{Type: "invalid"}}
		d := newUnitDcp(cfg, &fakeDcpClient{numVBuckets: 1})
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected panic on invalid metadata type")
			}
		}()
		d.Start()
	})
}

type orderRecordingStream struct {
	stream.Stream
	mu    *sync.Mutex
	order *[]string
}

func (o *orderRecordingStream) Close(_ bool)           { o.record("stream.Close") }
func (o *orderRecordingStream) StopPermanently(_ bool) { o.record("stream.StopPermanently") }
func (o *orderRecordingStream) record(step string) {
	o.mu.Lock()
	*o.order = append(*o.order, step)
	o.mu.Unlock()
}

type orderRecordingVBD struct {
	stream.VBucketDiscovery
	mu    *sync.Mutex
	order *[]string
}

func (o *orderRecordingVBD) Close() {
	o.mu.Lock()
	*o.order = append(*o.order, "vbd.Close")
	o.mu.Unlock()
}

func TestDcp_GracefulCloseStopsStreamBeforeClosingMembership(t *testing.T) {
	var mu sync.Mutex
	var order []string

	cfg := &config.Dcp{
		Metadata:           config.Metadata{Type: config.MetadataTypeNoop},
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
		HealthCheck:        config.HealthCheck{Disabled: true},
		API:                config.API{Disabled: true},
	}
	fc := &fakeDcpClient{numVBuckets: 1}
	d := newUnitDcp(cfg, fc)
	d.started = true
	d.opened = true
	d.stream = &orderRecordingStream{mu: &mu, order: &order}
	d.vBucketDiscovery = &orderRecordingVBD{mu: &mu, order: &order}

	d.close()

	mu.Lock()
	defer mu.Unlock()
	if len(order) != 2 || order[0] != "stream.StopPermanently" || order[1] != "vbd.Close" {
		t.Fatalf("expected stream stop/checkpoint flush before membership Close, got %v", order)
	}
	if !fc.dcpClosed.Load() || !fc.closed.Load() {
		t.Fatal("expected client DcpClose and Close after membership Close")
	}
}

func TestDcp_MultipleInstancesShareMetricsPort(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	makeCfg := func(bucket, group, connector string) *config.Dcp {
		cfg := &config.Dcp{
			BucketName:         bucket,
			Metadata:           config.Metadata{Type: config.MetadataTypeNoop, ReadOnly: true},
			RollbackMitigation: config.RollbackMitigation{Disabled: true},
			HealthCheck:        config.HealthCheck{Disabled: false, Interval: time.Hour},
			API:                config.API{Disabled: false, Port: port},
			Metric: config.Metric{
				Path:   "/metrics",
				Labels: map[string]string{"connector": connector},
			},
			Checkpoint: config.Checkpoint{Type: "manual", AutoReset: "earliest"},
		}
		cfg.Dcp.Group.Name = group
		cfg.Dcp.Group.Membership.Type = membership.StaticMembershipType
		cfg.Dcp.Group.Membership.MemberNumber = 1
		cfg.Dcp.Group.Membership.TotalMembers = 1
		cfg.Dcp.Group.Membership.RebalanceDelay = 10 * time.Millisecond
		return cfg
	}

	c1 := prometheus.NewCounter(prometheus.CounterOpts{Name: "app_processed_total", Help: "processed"})
	c1.Add(10)
	c2 := prometheus.NewCounter(prometheus.CounterOpts{Name: "app_processed_total", Help: "processed"})
	c2.Add(20)

	d1 := newUnitDcp(makeCfg("orders", "orders-sync", "es"), &fakeDcpClient{numVBuckets: 2})
	d1.SetMetricCollectors(c1)
	d2 := newUnitDcp(makeCfg("users", "users-sync", "redis"), &fakeDcpClient{numVBuckets: 3})
	d2.SetMetricCollectors(c2)

	done1 := make(chan struct{})
	done2 := make(chan struct{})
	go func() { defer close(done1); d1.Start() }()
	go func() { defer close(done2); d2.Start() }()

	for name, d := range map[string]*dcp{"d1": d1, "d2": d2} {
		select {
		case <-d.WaitUntilReady():
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for %s ready", name)
		}
	}

	scrape := func() string {
		t.Helper()
		httpClient := &http.Client{Timeout: time.Second}
		url := fmt.Sprintf("http://127.0.0.1:%d/metrics", port)
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			resp, reqErr := httpClient.Get(url)
			if reqErr == nil {
				body, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode == http.StatusOK {
					return string(body)
				}
			}
			time.Sleep(15 * time.Millisecond)
		}
		t.Fatalf("failed to scrape %s", url)
		return ""
	}

	body := scrape()
	for _, want := range []string{
		`cbgo_active_stream_current{bucket="orders",connector="es",group="orders-sync"} 2`,
		`cbgo_active_stream_current{bucket="users",connector="redis",group="users-sync"} 3`,
		`app_processed_total{bucket="orders",connector="es",group="orders-sync"} 10`,
		`app_processed_total{bucket="users",connector="redis",group="users-sync"} 20`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("expected shared /metrics to contain %q, got:\n%s", want, body)
		}
	}

	// Closing d1 must complete promptly while d2 continues serving its metrics on the shared port.
	d1.Close()
	select {
	case <-done1:
	case <-time.After(3 * time.Second):
		t.Fatal("d1 did not exit after Close while d2 was running")
	}

	body = scrape()
	if strings.Contains(body, `group="orders-sync"`) {
		t.Fatalf("expected closed d1 metrics to be removed, got:\n%s", body)
	}
	if !strings.Contains(body, `app_processed_total{bucket="users",connector="redis",group="users-sync"} 20`) {
		t.Fatalf("expected d2 metrics to keep serving after d1 closed, got:\n%s", body)
	}

	d2.Close()
	select {
	case <-done2:
	case <-time.After(3 * time.Second):
		t.Fatal("d2 did not exit after Close")
	}
}

func TestNewDcpWithLoggerAndTypedDcpWithLogger(t *testing.T) {
	t.Cleanup(func() {
		logger.InitDefaultLogger(logger.INFO)
	})

	var buf bytes.Buffer
	sl := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	if _, err := NewDcpWithLogger(12345, func(*models.ListenerContext) {}, sl); err == nil {
		t.Fatal("expected invalid config error")
	}
	if logger.IsCustom() {
		t.Fatal("invalid config must not install global custom logger")
	}

	if _, err := NewTypedDcpWithLogger(&config.Dcp{}, nil, sl); err == nil {
		t.Fatal("expected nil consumer error")
	}
	if logger.IsCustom() {
		t.Fatal("nil consumer must not install global custom logger")
	}

	// Valid config installs logger before connect error occurs.
	origNewClient := newCouchbaseClient
	t.Cleanup(func() { newCouchbaseClient = origNewClient })
	newCouchbaseClient = func(*config.Dcp) couchbase.Client {
		return &fakeDcpClient{connectErr: errors.New("dial fail")}
	}
	validCfg := &config.Dcp{
		Metadata: config.Metadata{Type: config.MetadataTypeNoop},
		Dcp:      config.ExternalDcp{Group: config.DCPGroup{Name: "g", Membership: config.DCPGroupMembership{Type: membership.StaticMembershipType}}},
	}
	if _, err := NewDcpWithLogger(validCfg, func(*models.ListenerContext) {}, sl); err == nil {
		t.Fatal("expected dial error")
	}
	if !logger.IsCustom() {
		t.Fatal("expected slog logger to be installed once config validation succeeds")
	}

	logger.Log.Debug("slog-bridge-check", "source", "test")
	if !strings.Contains(buf.String(), "slog-bridge-check") {
		t.Fatalf("expected slog output, got %q", buf.String())
	}
}

func TestDcp_ConcurrentMembershipPublishDuringCloseNoWaitGroupPanic(t *testing.T) {
	cfg := &config.Dcp{
		Metadata:           config.Metadata{Type: config.MetadataTypeNoop, ReadOnly: true},
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
		HealthCheck:        config.HealthCheck{Disabled: true},
		API:                config.API{Disabled: true},
		Checkpoint:         config.Checkpoint{Type: "auto", Interval: time.Hour, AutoReset: "earliest"},
	}
	cfg.Dcp.Group.Name = "unit-dcp-close-race"
	cfg.Dcp.Group.Membership.Type = membership.StaticMembershipType
	cfg.Dcp.Group.Membership.MemberNumber = 1
	cfg.Dcp.Group.Membership.TotalMembers = 1
	cfg.Dcp.Group.Membership.RebalanceDelay = 10 * time.Millisecond

	d := newUnitDcp(cfg, &fakeDcpClient{numVBuckets: 2})
	done := make(chan struct{})
	go func() {
		defer close(done)
		d.Start()
	}()

	select {
	case <-d.WaitUntilReady():
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for dcp ready")
	}

	// Publish membership updates concurrently with Close to verify bus.WaitAsync()
	// ordering does not panic with sync.WaitGroup reuse or block Publish.
	stopPub := make(chan struct{})
	var pubWg sync.WaitGroup
	pubWg.Add(1)
	go func() {
		defer pubWg.Done()
		for i := uint64(1); ; i++ {
			select {
			case <-stopPub:
				return
			default:
				d.bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{
					MemberNumber: 1,
					TotalMembers: 1,
					Epoch:        i,
				})
				time.Sleep(time.Millisecond)
			}
		}
	}()

	time.Sleep(15 * time.Millisecond)
	close(stopPub)
	pubWg.Wait()
	d.Close()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("dcp.Start did not exit after Close")
	}
}

type blockingOpenDcpClient struct {
	fakeDcpClient
	openEntered chan struct{}
	enterOnce   sync.Once
}

func (b *blockingOpenDcpClient) OpenStreamWithContext(
	ctx context.Context,
	_ uint16,
	_ map[uint32]string,
	_ *models.Offset,
	_ couchbase.Observer,
) error {
	b.enterOnce.Do(func() {
		close(b.openEntered)
	})
	<-ctx.Done()
	return ctx.Err()
}

func TestDcp_SetEventHandlerNilAndCloseDuringOpenAbortsCleanly(t *testing.T) {
	cfg := &config.Dcp{
		Metadata:           config.Metadata{Type: config.MetadataTypeNoop, ReadOnly: true},
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
		HealthCheck:        config.HealthCheck{Disabled: true},
		API:                config.API{Disabled: true},
		Checkpoint:         config.Checkpoint{Type: "auto", Interval: time.Hour, AutoReset: "earliest"},
	}
	cfg.Dcp.Group.Name = "unit-dcp-open-cancel"
	cfg.Dcp.Group.Membership.Type = membership.StaticMembershipType
	cfg.Dcp.Group.Membership.MemberNumber = 1
	cfg.Dcp.Group.Membership.TotalMembers = 1

	fc := &blockingOpenDcpClient{
		fakeDcpClient: fakeDcpClient{numVBuckets: 2},
		openEntered:   make(chan struct{}),
	}
	d := newUnitDcp(cfg, fc)
	// SetEventHandler(nil) must default safely instead of double-panicking in Start/close.
	d.SetEventHandler(nil)

	done := make(chan struct{})
	go func() {
		defer close(done)
		d.Start()
	}()

	select {
	case <-fc.openEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for st.Open() to enter OpenStreamWithContext")
	}

	// Close() during st.Open() must immediately cancel OpenStreamWithContext via st.Abort()
	// without panicking or hanging for the 60s open timeout.
	d.Close()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("dcp.Start hung after Close() during st.Open()")
	}
}

type manifestDcpClient struct {
	fakeDcpClient
	manifest    *gocbcore.Manifest
	manifestErr error
}

func (m *manifestDcpClient) GetCollectionManifest() (*gocbcore.Manifest, error) {
	return m.manifest, m.manifestErr
}

func TestDcp_SystemEventHandlerConsumersManifestAndSanitizeBranches(t *testing.T) {
	// 1. SetSystemEventHandler (nil & non-nil), simplifiedConsumer.TrackOffset, typedConsumerAdapter stubs.
	d := newUnitDcp(&config.Dcp{}, &fakeDcpClient{numVBuckets: 1})
	d.SetSystemEventHandler(nil)
	if d.systemEventHandler != models.DefaultSystemEventHandler {
		t.Fatal("expected SetSystemEventHandler(nil) to default to DefaultSystemEventHandler")
	}
	customSys := &models.EmptySystemEventHandler{}
	d.SetSystemEventHandler(customSys)
	if d.systemEventHandler != customSys {
		t.Fatal("expected custom systemEventHandler installed")
	}

	sc := NewSimpleConsumer(func(*models.ListenerContext) {})
	sc.TrackOffset(0, &models.Offset{})

	tca := &typedConsumerAdapter{}
	tca.ConsumeEvent(&models.ListenerContext{})
	tca.TrackOffset(0, &models.Offset{})

	// 2. initCollectionRegistry with ManifestClient (success + error panic).
	mc := &manifestDcpClient{
		fakeDcpClient: fakeDcpClient{numVBuckets: 1},
		manifest: &gocbcore.Manifest{
			UID: 3,
			Scopes: []gocbcore.ManifestScope{
				{UID: 0, Name: "_default", Collections: []gocbcore.ManifestCollection{{UID: 0, Name: "_default"}}},
			},
		},
	}
	cfg := &config.Dcp{ScopeName: "_default", CollectionNames: []string{"_default"}}
	dMan := newUnitDcp(cfg, mc)
	reg, colIDs := dMan.initCollectionRegistry()
	if reg == nil || colIDs[0] != "_default" {
		t.Fatalf("unexpected manifest registry init: reg=%v colIDs=%v", reg, colIDs)
	}

	mcErr := &manifestDcpClient{manifestErr: errors.New("manifest fail")}
	dManErr := newUnitDcp(cfg, mcErr)
	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected panic on GetCollectionManifest error")
			}
		}()
		dManErr.initCollectionRegistry()
	}()

	// 3. cancelOpenInFlight with nil VBD and non-discoveryWaitCanceler VBD.
	cancelOpenInFlight(nil, nil)
	var mu sync.Mutex
	var order []string
	cancelOpenInFlight(nil, &orderRecordingVBD{mu: &mu, order: &order})
	if len(order) != 1 || order[0] != "vbd.Close" {
		t.Fatalf("expected fallback vbd.Close in cancelOpenInFlight, got %v", order)
	}

	// 4. sanitizeHostURL credentials masking and invalid URL handling.
	if got := sanitizeHostURL("couchbase://admin:s3cr3t@cb1.local:11210/bucket"); strings.Contains(got, "s3cr3t") || !strings.Contains(got, "cb1.local") {
		t.Fatalf("sanitizeHostURL leaked password or broke host: %q", got)
	}
	if got := sanitizeHostURL("http://[::1:bad"); got == "" {
		t.Fatal("expected non-empty fallback for malformed URL")
	}

	// 5. Empty optional env vars decode cleanly to nil/zero defaults on typed YAML fields.
	t.Setenv("DCP_OPT_PORT", "")
	t.Setenv("DCP_OPT_SECURE", "")
	t.Setenv("DCP_OPT_END", "")
	t.Setenv("DCP_OPT_BUF", "")
	t.Setenv("DCP_OPT_PASS", "null")
	tmpYAML := filepath.Join(t.TempDir(), "opt.yml")
	yamlData := []byte(`hosts:
  - 127.0.0.1:8091
username: user
password: ${DCP_OPT_PASS}
bucketName: default
secureConnection: ${DCP_OPT_SECURE}
api:
  port: ${DCP_OPT_PORT}
dcp:
  bufferSize: ${DCP_OPT_BUF}
  endTime: ${DCP_OPT_END}
`)
	if err := os.WriteFile(tmpYAML, yamlData, 0o600); err != nil {
		t.Fatal(err)
	}
	parsedCfg, err := newDcpConfig(tmpYAML)
	if err != nil {
		t.Fatalf("newDcpConfig with empty optional env vars failed: %v", err)
	}
	parsedCfg.ApplyDefaults()
	if err := parsedCfg.Validate(); err != nil {
		t.Fatalf("Validate after empty optional env vars failed: %v", err)
	}
	if parsedCfg.Password != "null" || parsedCfg.Dcp.EndTime != nil || parsedCfg.SecureConnection {
		t.Fatalf("unexpected decoded config: pass=%q end=%v secure=%v", parsedCfg.Password, parsedCfg.Dcp.EndTime, parsedCfg.SecureConnection)
	}

	// 6. Repeated Start() calls after Close() never panic on double close(closedCh).
	dDouble := newUnitDcp(&config.Dcp{
		Metadata:           config.Metadata{Type: config.MetadataTypeNoop},
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
		HealthCheck:        config.HealthCheck{Disabled: true},
		API:                config.API{Disabled: true},
		Checkpoint:         config.Checkpoint{Type: "manual", AutoReset: "earliest"},
	}, &fakeDcpClient{numVBuckets: 1})
	dDouble.Close()
	dDouble.Start()
	dDouble.Start()

	// 7. membershipChangedListener forwards ForceFullRebalance before Rebalance.
	forcedStream := &forceFullTrackingStream{}
	dForce := &dcp{stream: forcedStream}
	dForce.membershipChangedListener(&membership.Model{ForceFullRebalance: true})
	if !forcedStream.markedBeforeRebalance || forcedStream.rebalanceCalls != 1 {
		t.Fatalf("expected MarkForceFullRebalance before Rebalance, got marked=%v calls=%d",
			forcedStream.markedBeforeRebalance, forcedStream.rebalanceCalls)
	}
}

type forceFullTrackingStream struct {
	stream.Stream
	marked                bool
	markedBeforeRebalance bool
	rebalanceCalls        int
}

func (f *forceFullTrackingStream) MarkForceFullRebalance() {
	f.marked = true
}

func (f *forceFullTrackingStream) Rebalance() {
	if f.marked {
		f.markedBeforeRebalance = true
	}
	f.rebalanceCalls++
}

func TestDcp_PreStartCloseRaceDoesNotLeakClient(t *testing.T) {
	// Exercise the interleaving where Close() observes started=false, Start() sets
	// started=true and sees closing=true, and a second Close() runs defer Close().
	for range 50 {
		fc := &fakeDcpClient{numVBuckets: 1}
		d := newUnitDcp(&config.Dcp{
			Metadata:           config.Metadata{Type: config.MetadataTypeNoop},
			RollbackMitigation: config.RollbackMitigation{Disabled: true},
			HealthCheck:        config.HealthCheck{Disabled: true},
			API:                config.API{Disabled: true},
			Checkpoint:         config.Checkpoint{Type: "manual", AutoReset: "earliest"},
			Dcp: config.ExternalDcp{Group: config.DCPGroup{
				Membership: config.DCPGroupMembership{Type: "static", MemberNumber: 1, TotalMembers: 1},
			}},
		}, fc)

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			d.Close()
		}()
		go func() {
			defer wg.Done()
			defer d.Close()
			d.Start()
		}()
		wg.Wait()

		if !fc.closed.Load() || !fc.dcpClosed.Load() {
			t.Fatalf("expected client closed and dcpClosed, got closed=%v dcpClosed=%v", fc.closed.Load(), fc.dcpClosed.Load())
		}
	}

	// Deterministic check of Close() after setting closing=true before Start():
	// Start() must run cleanup before closing closedCh so defer Close() cannot skip cleanup.
	fc := &fakeDcpClient{numVBuckets: 1}
	d := newUnitDcp(&config.Dcp{
		Metadata:           config.Metadata{Type: config.MetadataTypeNoop},
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
		HealthCheck:        config.HealthCheck{Disabled: true},
		API:                config.API{Disabled: true},
		Checkpoint:         config.Checkpoint{Type: "manual", AutoReset: "earliest"},
	}, fc)
	d.mu.Lock()
	d.closing = true
	d.mu.Unlock()
	d.Start()
	d.Close()
	if !fc.closed.Load() || !fc.dcpClosed.Load() {
		t.Fatalf("expected deterministic Close/Start race to close client, got closed=%v dcpClosed=%v", fc.closed.Load(), fc.dcpClosed.Load())
	}
}

func TestDcp_ForceFullRebalanceSyncOrderingAndInvalidConfigPreservesLogger(t *testing.T) {
	// 1. Synchronous force-full listener marks stream immediately during Publish even if
	// a subsequent non-forced event triggers Rebalance first.
	bus := EventBus.New()
	forcedStream := &forceFullTrackingStream{}
	d := &dcp{
		bus:    bus,
		stream: forcedStream,
		opened: true,
	}
	if err := bus.Subscribe(helpers.MembershipChangedBusEventName, d.membershipForceFullListener); err != nil {
		t.Fatal(err)
	}
	bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{ForceFullRebalance: true})
	// Simulate second non-forced async event executing Rebalance before the first async goroutine runs.
	d.membershipChangedListener(&membership.Model{ForceFullRebalance: false})
	if !forcedStream.markedBeforeRebalance || forcedStream.rebalanceCalls != 1 {
		t.Fatalf("expected sync MarkForceFullRebalance before subsequent non-forced Rebalance, got marked=%v calls=%d",
			forcedStream.markedBeforeRebalance, forcedStream.rebalanceCalls)
	}

	// 2. When not yet opened, ForceFullRebalance sets pendingForceFull so post-Open triggers rebalance.
	dPreOpen := &dcp{stream: &forceFullTrackingStream{}, opened: false}
	dPreOpen.membershipForceFullListener(&membership.Model{ForceFullRebalance: true})
	if !dPreOpen.pendingForceFull.Load() {
		t.Fatal("expected pendingForceFull to be set when ForceFullRebalance fires during st.Open()")
	}

	// 3. Invalid config in NewDcp must not overwrite explicit process-wide logger level.
	t.Cleanup(func() { logger.InitDefaultLogger(logger.INFO) })
	logger.InitDefaultLogger(logger.ERROR)
	badCfg := &config.Dcp{
		Logging: config.Logging{Level: logger.DEBUG},
		API:     config.API{Port: 99999},
	}
	if _, err := NewDcp(badCfg, func(*models.ListenerContext) {}); err == nil {
		t.Fatal("expected validation error for invalid api.port")
	}
	if logger.IsCustom() {
		t.Fatal("expected default logger")
	}
	// Verify InitDefaultLoggerIfUnset(INFO) does not override ERROR, and that badCfg did not apply DEBUG
	// by keeping ApplyDefaultsWithoutLogging() decoupled from ApplyLogging().
	if badCfg.Logging.Level != logger.DEBUG {
		t.Fatalf("unexpected Logging.Level mutation: %q", badCfg.Logging.Level)
	}
}

func TestNewBatchDcpAndOfflineResetCheckpoints(t *testing.T) {
	// 1. NewBatchDcp rejects nil handler without connecting.
	if _, err := NewBatchDcp(&config.Dcp{}, models.BatchConfig{}, nil); !errors.Is(err, models.ErrNilBatchHandler) {
		t.Fatalf("expected ErrNilBatchHandler, got %v", err)
	}

	// 2. SetEventHandler preserves BatchConsumer flush hooks ahead of custom handler.
	var order []string
	bc := models.NewBatchConsumer(models.BatchConfig{MaxEvents: 10}, func(_ *models.Batch) error {
		order = append(order, "flush")
		return nil
	})
	inst := &dcp{batchConsumer: bc, eventHandler: bc.WrapEventHandler(models.DefaultEventHandler)}
	inst.SetEventHandler(&hookOrderEventHandler{onRebal: func() { order = append(order, "custom") }})
	bc.OnMutation(&models.MutationEvent{Offset: models.EventOffset{SeqNo: 1}})
	inst.eventHandler.BeforeRebalanceStart()
	if len(order) != 2 || order[0] != "flush" || order[1] != "custom" {
		t.Fatalf("expected [flush custom] order on BeforeRebalanceStart, got %v", order)
	}

	// 3. Offline dcp.ResetCheckpoints updates file metadata without opening a Couchbase connection
	//    and preserves untouched vBuckets.
	cpFile := filepath.Join(t.TempDir(), "offline-cp.json")
	cfg := &config.Dcp{
		Metadata: config.Metadata{
			Type:   config.MetadataTypeFile,
			Config: map[string]string{config.FileMetadataFileNameConfig: cpFile},
		},
		Checkpoint: config.Checkpoint{AutoReset: config.CheckpointAutoResetEarliest},
	}
	res, err := ResetCheckpoints(context.Background(), cfg, models.CheckpointResetRequest{
		Mode: models.CheckpointResetModeOffsets,
		Offsets: map[uint16]models.CheckpointResetOffset{
			0: {SeqNo: 100, VbUUID: 555},
			1: {SeqNo: 200, VbUUID: 666},
		},
	})
	if err != nil || res.ResetCount != 2 {
		t.Fatalf("seed offline ResetCheckpoints failed: res=%+v err=%v", res, err)
	}
	res, err = ResetCheckpoints(context.Background(), cfg, models.CheckpointResetRequest{
		Mode:     models.CheckpointResetModeEarliest,
		VBuckets: []uint16{0},
	})
	if err != nil || res.ResetCount != 1 {
		t.Fatalf("partial offline ResetCheckpoints failed: res=%+v err=%v", res, err)
	}
	raw, err := os.ReadFile(cpFile)
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	if !strings.Contains(text, `"seqno": 200`) || !strings.Contains(text, `"seqno": 0`) {
		t.Fatalf("expected vb 0 reset to 0 and vb 1 preserved at 200, got %s", text)
	}
}

type hookOrderEventHandler struct {
	models.EmptyEventHandler
	onRebal func()
}

func (h *hookOrderEventHandler) BeforeRebalanceStart() { h.onRebal() }

type resetOrderClient struct {
	fakeDcpClient
	connected    bool
	dcpConnected bool
	dcpClosed    bool
	closed       bool
	numVBuckets  int
}

func (c *resetOrderClient) Connect() error {
	c.connected = true
	return nil
}

func (c *resetOrderClient) DcpConnect(_, _ bool) error {
	c.dcpConnected = true
	return nil
}

func (c *resetOrderClient) DcpClose() {
	c.dcpClosed = true
}

func (c *resetOrderClient) Close() {
	c.closed = true
}

func (c *resetOrderClient) GetNumVBuckets() int {
	if !c.dcpConnected {
		panic("GetNumVBuckets called before DcpConnect")
	}
	return c.numVBuckets
}

func (c *resetOrderClient) GetVBucketSeqNosWithContext(_ context.Context, _ bool) (*wrapper.ConcurrentSwissMap[uint16, uint64], error) {
	m := wrapper.CreateConcurrentSwissMap[uint16, uint64](uint64(c.numVBuckets))
	for i := range c.numVBuckets {
		m.Store(uint16(i), uint64(10+i))
	}
	return m, nil
}

func (c *resetOrderClient) GetFailOverLogsWithContext(_ context.Context, _ uint16) ([]gocbcore.FailoverEntry, error) {
	return []gocbcore.FailoverEntry{{VbUUID: 42, SeqNo: 0}}, nil
}

func TestOfflineResetCheckpoints_ConnectsAndClosesDCPBeforeNumVBuckets(t *testing.T) {
	origFactory := newCouchbaseClient
	cli := &resetOrderClient{numVBuckets: 2}
	newCouchbaseClient = func(_ *config.Dcp) couchbase.Client { return cli }
	defer func() { newCouchbaseClient = origFactory }()

	cpFile := filepath.Join(t.TempDir(), "reset-latest.json")
	cfg := &config.Dcp{
		Hosts:      []string{"127.0.0.1:8091"},
		Username:   "user",
		Password:   "pass",
		BucketName: "bucket",
		Metadata: config.Metadata{
			Type:   config.MetadataTypeFile,
			Config: map[string]string{config.FileMetadataFileNameConfig: cpFile},
		},
	}
	res, err := ResetCheckpoints(context.Background(), cfg, models.CheckpointResetRequest{
		Mode: models.CheckpointResetModeLatest,
	})
	if err != nil || res.ResetCount != 2 {
		t.Fatalf("ResetCheckpoints(latest) = (%+v, %v), want count=2", res, err)
	}
	if !cli.dcpConnected || !cli.dcpClosed || !cli.closed {
		t.Fatalf("expected dcpConnected/dcpClosed/closed all true, got (%v, %v, %v)", cli.dcpConnected, cli.dcpClosed, cli.closed)
	}
}

func TestDcp_Iteration4Hardening(t *testing.T) {
	t.Run("WaitUntilReady unblocks on early Close before Start", func(t *testing.T) {
		cfg := &config.Dcp{
			Metadata:           config.Metadata{Type: config.MetadataTypeNoop},
			RollbackMitigation: config.RollbackMitigation{Disabled: true},
			HealthCheck:        config.HealthCheck{Disabled: true},
			API:                config.API{Disabled: true},
		}
		d := newUnitDcp(cfg, &fakeDcpClient{numVBuckets: 2})
		d.Close()
		select {
		case <-d.WaitUntilReady():
		case <-time.After(time.Second):
			t.Fatal("WaitUntilReady deadlocked after early Close")
		}
	})

	t.Run("sanitizeHostURL and cloneAndRedactMap scrub slash/question passwords and query tokens", func(t *testing.T) {
		got := sanitizeHostURL("couchbases://admin:p/a?s=1@db.example.com:11207/bucket?password=rawval&token=tokval999&ok=1")
		if strings.Contains(got, "p/a") || strings.Contains(got, "rawval") || strings.Contains(got, "tokval999") {
			t.Fatalf("credentials leaked in sanitizeHostURL: %q", got)
		}
		gotEmail := sanitizeHostURL("couchbases://admin:psecret@cb.local/b?user=alice@corp.com&token=qsecret99")
		if strings.Contains(gotEmail, "psecret") || strings.Contains(gotEmail, "qsecret99") {
			t.Fatalf("query token leaked when query contains @: %q", gotEmail)
		}
		gotSlashEmail := sanitizeHostURL("couchbases://cb.local:11207/b?next=alice@corp.com/cb&token=qsecret99")
		if strings.Contains(gotSlashEmail, "qsecret99") || !strings.HasPrefix(gotSlashEmail, "couchbases://cb.local:11207/b?") {
			t.Fatalf("query token leaked or host mangled: %q", gotSlashEmail)
		}
		gotAuthSlashEmail := sanitizeHostURL("couchbases://admin:psecret@cb.local/b?user=alice@corp.com/team&token=qsecret99")
		if strings.Contains(gotAuthSlashEmail, "psecret") || strings.Contains(gotAuthSlashEmail, "qsecret99") {
			t.Fatalf("credentials leaked with @.../ in query: %q", gotAuthSlashEmail)
		}
		gotNoMangle := sanitizeHostURL("couchbases://cb.local:11207/b?user=alice@corp.com")
		if gotNoMangle != "couchbases://cb.local:11207/b?user=alice@corp.com" {
			t.Fatalf("unexpectedly mangled URL without userinfo: %q", gotNoMangle)
		}
		exactCases := []struct {
			raw  string
			want string
		}{
			// Valid URLs with query @ and sensitive query tokens (must neither leak nor mangle).
			{
				raw:  "couchbases://cb.local:11207?user=alice@corp.com&token=qsecret",
				want: "couchbases://cb.local:11207?user=alice@corp.com&token=*****",
			},
			{
				raw:  "couchbases://cb.local:11207?user=alice@corp.com/sub&token=qsecret",
				want: "couchbases://cb.local:11207?user=alice@corp.com/sub&token=*****",
			},
			{
				raw:  "cb.local:11207?user=alice@corp.com&token=qsecret",
				want: "cb.local:11207?user=alice@corp.com&token=*****",
			},
			{
				raw:  "couchbases://cb.local:11207/b?alice@corp.com&token=qsecret",
				want: "couchbases://cb.local:11207/b?alice@corp.com&token=*****",
			},
			{
				raw:  "couchbases://admin:psecret@cb.local:11207/b?alice@corp.com&token=qsecret",
				want: "couchbases://*****@cb.local:11207/b?alice@corp.com&token=*****",
			},
			{
				raw:  "couchbases://cb.local:11207/b?user=alice@corp.com&token=qsecret&next=https://x.local/p?a=1",
				want: "couchbases://cb.local:11207/b?user=alice@corp.com&token=*****&next=https://x.local/p?a=1",
			},
			{
				raw:  "couchbases://admin:psecret@cb.local:11207/b?user=alice@corp.com&token=qsecret&q=why?",
				want: "couchbases://*****@cb.local:11207/b?user=alice@corp.com&token=*****&q=why?",
			},
			{
				raw:  "couchbases://cb.local:11207/b?user=alice@corp.com&token=qsecret#frag?x=1",
				want: "couchbases://cb.local:11207/b?user=alice@corp.com&token=*****#frag?x=1",
			},
			{
				raw:  "couchbases://node1:11207,node2/b?user=alice@corp.com&token=qsecret",
				want: "couchbases://node1:11207,node2/b?user=alice@corp.com&token=*****",
			},
			{
				raw:  "couchbases://[2001:db8::1]:11207,[2001:db8::2]:11207/b?user=alice@corp.com&token=qsecret",
				want: "couchbases://[2001:db8::1]:11207,[2001:db8::2]:11207/b?user=alice@corp.com&token=*****",
			},
			{
				raw:  "couchbases://node1:11207,node2:11207?user=alice@corp.com&token=qsecret",
				want: "couchbases://node1:11207,node2:11207?user=alice@corp.com&token=*****",
			},
			{
				raw:  "couchbases://cb.local:/b?user=alice@corp.com&token=qsecret",
				want: "couchbases://cb.local:/b?user=alice@corp.com&token=*****",
			},
			{
				raw:  "//cb.local:11207/b?user=alice@corp.com&token=qsecret",
				want: "//cb.local:11207/b?user=alice@corp.com&token=*****",
			},
			{
				raw:  "file:///path/to/file?user=alice@corp.com&token=qsecret",
				want: "file:///path/to/file?user=alice@corp.com&token=*****",
			},
			{
				raw:  "couchbases://cb.local:11207?user=alice@&token=qsecret",
				want: "couchbases://cb.local:11207?user=alice@&token=*****",
			},
			{
				raw:  "couchbases://cb.local:11207?user=alice@/sub&token=qsecret",
				want: "couchbases://cb.local:11207?user=alice@/sub&token=*****",
			},
			// Preserved valid URLs without secrets.
			{
				raw:  "couchbases://cb.local:11207?user=alice@corp.com",
				want: "couchbases://cb.local:11207?user=alice@corp.com",
			},
			{
				raw:  "cb.local:11207?user=alice@corp.com",
				want: "cb.local:11207?user=alice@corp.com",
			},
			{
				raw:  "https://registry.local/v2?image=app@sha256:deadbeef",
				want: "https://registry.local/v2?image=app@sha256:deadbeef",
			},
			{
				raw:  "couchbases://cb.local:11207/b?user=alice@[2001:db8::1]",
				want: "couchbases://cb.local:11207/b?user=alice@[2001:db8::1]",
			},
			{
				raw:  "couchbases://[2001:db8::1]:11207/b?user=alice@corp.com",
				want: "couchbases://[2001:db8::1]:11207/b?user=alice@corp.com",
			},
			{
				raw:  "https://docs.example.com/page#alice@corp.com",
				want: "https://docs.example.com/page#alice@corp.com",
			},
			{
				raw:  "couchbases://cb.local:11207/b?alice@corp.com&x=1",
				want: "couchbases://cb.local:11207/b?alice@corp.com&x=1",
			},
			// Passwords with unencoded '/', '?', '@', '#', invalid host prefixes, and path '=' / '&'.
			{
				raw:  "https://admin:psecret@host.local/v1/k=v",
				want: "https://*****@host.local/v1/k=v",
			},
			{
				raw:  "ldap://admin:psecret@ldap.local/dc=example,dc=com",
				want: "ldap://*****@ldap.local/dc=example,dc=com",
			},
			{
				raw:  "couchbases://admin:psecret@cb.local:11207/a&b?token=qsecret",
				want: "couchbases://*****@cb.local:11207/a&b?token=*****",
			},
			{
				raw:  "couchbases://admin:1234?psecret@cb.local:11207/b",
				want: "couchbases://*****@cb.local:11207/b",
			},
			{
				raw:  "couchbases://admin:1234/xyz?psecret@cb.local:11207/b",
				want: "couchbases://*****@cb.local:11207/b",
			},
			{
				raw:  "couchbases://admin:1234?a=1&psecret@cb.local:11207/b",
				want: "couchbases://*****@cb.local:11207/b",
			},
			{
				raw:  "couchbases://admin:1234/x?a=1&psecret@cb.local/b",
				want: "couchbases://*****@cb.local/b",
			},
			{
				raw:  "couchbases://admin:1234/psecret?a=1@cb.local:11207/a&b",
				want: "couchbases://*****@cb.local:11207/a&b",
			},
			{
				raw:  "couchbases://[::1]:1234?a=1&psecret@cb.local/b",
				want: "couchbases://*****@cb.local/b",
			},
			{
				raw:  "couchbases://admin:psecret]?x@cb.local:11207/b",
				want: "couchbases://*****@cb.local:11207/b",
			},
			{
				raw:  "couchbases://psecret?x@cb.local:11207/b",
				want: "couchbases://*****@cb.local:11207/b",
			},
			{
				raw:  "couchbases://psecret?a=1@cb.local/b",
				want: "couchbases://*****@cb.local/b",
			},
			{
				raw:  "couchbases://?psecret@cb.local",
				want: "couchbases://*****@cb.local",
			},
			{
				raw:  "couchbases://admin:psecret?a=1@cb.local/v1/k=v",
				want: "couchbases://*****@cb.local/v1/k=v",
			},
			{
				raw:  "couchbases://admin:1234/x?a=1&psecret@cb.local:11207/v1/k=v",
				want: "couchbases://*****@cb.local:11207/v1/k=v",
			},
			{
				raw:  "couchbases://[admin:psecret]?a=1@cb.local/b",
				want: "couchbases://*****@cb.local/b",
			},
			{
				raw:  "couchbases://admin:psecret@?a=1@cb.local/b",
				want: "couchbases://*****@cb.local/b",
			},
			{
				raw:  "couchbases://admin:psecret@/x?a=1@cb.local/b",
				want: "couchbases://*****@cb.local/b",
			},
			{
				raw:  "couchbases://admin:psecret@k=v?a=1@cb.local/b",
				want: "couchbases://*****@cb.local/b",
			},
			{
				raw:  "couchbases://admin:psecret@a&b?x=1@cb.local/b",
				want: "couchbases://*****@cb.local/b",
			},
			{
				raw:  "couchbases://admin:psecret@?a=1@[2001:db8::1]/x&y",
				want: "couchbases://*****@[2001:db8::1]/x&y",
			},
			{
				raw:  "couchbases://admin:psecret@pass:word?a=1@cb.local/b",
				want: "couchbases://*****@cb.local/b",
			},
			{
				raw:  "couchbases://admin:psecret@pass:word/x?a=1@cb.local:11207/a&b",
				want: "couchbases://*****@cb.local:11207/a&b",
			},
			{
				raw:  "couchbases://admin:psecret@[bad:ipv6]?a=1@cb.local/b",
				want: "couchbases://*****@cb.local/b",
			},
			{
				raw:  "couchbases://:1234/psecret?a=1@cb.local/b",
				want: "couchbases://*****@cb.local/b",
			},
			{
				raw:  "couchbases://admin:psecret:1234/x?a=1@cb.local/b",
				want: "couchbases://*****@cb.local/b",
			},
			{
				raw:  "couchbases://p]secret?a=1@cb.local/b",
				want: "couchbases://*****@cb.local/b",
			},
			{
				raw:  "couchbases://a[psecret]?a=1@cb.local/b",
				want: "couchbases://*****@cb.local/b",
			},
			{
				raw:  "couchbases://a=psecret?b=1@cb.local/b",
				want: "couchbases://*****@cb.local/b",
			},
			{
				raw:  "couchbases://a&psecret?b=1@cb.local/b",
				want: "couchbases://*****@cb.local/b",
			},
			{
				raw:  "couchbases://p#secret?a=1@cb.local/b",
				want: "couchbases://*****@cb.local/b",
			},
			{
				raw:  "couchbases://[::1%admin:psecret]?a=1@cb.local/b",
				want: "couchbases://*****@cb.local/b",
			},
			{
				raw:  "couchbases://admin:01234/psecret?a=1@cb.local/b",
				want: "couchbases://*****@cb.local/b",
			},
			{
				raw:  "couchbases://admin:1234/x#y?a=1&psecret@cb.local/b",
				want: "couchbases://*****@cb.local/b",
			},
			{
				raw:  "couchbases://admin:1234#psecret@cb.local",
				want: "couchbases://*****@cb.local",
			},
			// Schemeless URLs containing "://".
			{
				raw:  "admin:psecret@cb.local:11207/b?next=https://other.local",
				want: "*****@cb.local:11207/b?next=https://other.local",
			},
			{
				raw:  "cb.local:11207/b?token=qsecret&next=https://other.local",
				want: "cb.local:11207/b?token=*****&next=https://other.local",
			},
			{
				raw:  "admin:p://secret@cb.local:11207/b",
				want: "*****@cb.local:11207/b",
			},
			// Raw embedded URLs, percent-encoded keys, secondary '?', fragments, semicolons.
			{
				raw:  "https://cb.local:8091/proxy?target=https://admin:embeddedsecret@internal.local/api",
				want: "https://cb.local:8091/proxy?target=https://*****@internal.local/api",
			},
			{
				raw:  "https://cb.local:8091/proxy?target=https://admin:embeddedsecret@internal.local:8091/api&ok=1",
				want: "https://cb.local:8091/proxy?target=https://*****@internal.local:8091/api&ok=1",
			},
			{
				raw:  "https://cb.local:8091/proxy?target=https://internal.local/api?token=innersecret&ok=1",
				want: "https://cb.local:8091/proxy?target=https://internal.local/api?token=*****&ok=1",
			},
			{
				raw:  "couchbases://cb.local:11207/b?%74oken=qsecret&api%5Fkey=ksecret",
				want: "couchbases://cb.local:11207/b?%74oken=*****&api%5Fkey=*****",
			},
			{
				raw:  "couchbases://cb.local:11207/b?a=1?token=qsecret",
				want: "couchbases://cb.local:11207/b?a=1?token=*****",
			},
			{
				raw:  "couchbases://cb.local:11207/b?a=1;token=qsecret",
				want: "couchbases://cb.local:11207/b?a=1;token=*****",
			},
			{
				raw:  "https://cb.local:8091/cb?token=qsecret#section",
				want: "https://cb.local:8091/cb?token=*****#section",
			},
			{
				raw:  "https://cb.local:8091/cb?ok=1#token=fsecret",
				want: "https://cb.local:8091/cb?ok=1#token=*****",
			},
			// Malformed / truncated authorities before query.
			{
				raw:  "couchbases://admin:psecret@",
				want: "couchbases://*****@",
			},
			{
				raw:  "couchbases://admin:psecret@/path",
				want: "couchbases://*****@/path",
			},
			{
				raw:  "couchbases://admin:psecret@?a=1",
				want: "couchbases://*****@?a=1",
			},
			{
				raw:  "couchbases://admin:psecret@#frag",
				want: "couchbases://*****@#frag",
			},
			{
				raw:  "couchbases://admin:psecret@host=bad",
				want: "couchbases://*****@host=bad",
			},
			{
				raw:  "couchbases://admin:psecret@cb.local&x=1",
				want: "couchbases://*****@cb.local&x=1",
			},
			{
				raw:  "https://admin:psecret@cb.local\\a=b",
				want: "https://*****@cb.local\\a=b",
			},
			{
				raw:  "https://admin:psecret@cb.local;jsessionid=xyz/p",
				want: "https://*****@cb.local;jsessionid=xyz/p",
			},
			{
				raw:  "couchbases://admin:1234?psecret@",
				want: "couchbases://*****@",
			},
			{
				raw:  "couchbases://bad:port?user=alice@corp.com&token=qsecret#sec",
				want: "couchbases://*****@corp.com&token=*****#sec",
			},
		}
		for _, tc := range exactCases {
			if san := sanitizeHostURL(tc.raw); san != tc.want {
				t.Fatalf("sanitizeHostURL(%q) = %q, want %q", tc.raw, san, tc.want)
			}
		}
		for _, encRaw := range []string{
			"https://cb.local:8091/proxy?target=https%3A%2F%2Fadmin%3Aembeddedsecret%40internal.local%2Fapi",
			"https://cb.local:8091/proxy?target=https%3A%2F%2Finternal.local%2Fapi%3Ftoken%3Dinnersecret",
		} {
			san := sanitizeHostURL(encRaw)
			if strings.Contains(san, "embeddedsecret") || strings.Contains(san, "innersecret") || !strings.HasPrefix(san, "https://cb.local:8091/proxy?target=") {
				t.Fatalf("sanitizeHostURL(%q) leaked encoded embedded secret: %q", encRaw, san)
			}
		}
		commaHosts := cloneAndRedactMap(map[string]string{
			config.CouchbaseMetadataHostsConfig: "couchbases://admin:a,b@node1:11207,couchbases://admin:c,d@node2:11207",
			"fragURL":                           "https://cb.local:8091/cb#token=fsecret",
		})
		if commaHosts[config.CouchbaseMetadataHostsConfig] != "couchbases://*****@node1:11207,couchbases://*****@node2:11207" {
			t.Fatalf("unexpected comma-password hosts redaction: %q", commaHosts[config.CouchbaseMetadataHostsConfig])
		}
		if commaHosts["fragURL"] != "https://cb.local:8091/cb#token=*****" {
			t.Fatalf("unexpected fragment URL redaction: %q", commaHosts["fragURL"])
		}
		cfgQ := config.Dcp{Hosts: []string{"couchbases://u:upass@cb.local/b?token=cfgsecret"}}
		if strings.Contains(cfgQ.String(), "upass") || strings.Contains(cfgQ.String(), "cfgsecret") {
			t.Fatalf("Dcp.String() leaked query token: %s", cfgQ.String())
		}
		if !strings.Contains(got, "*****@db.example.com:11207/bucket") || !strings.Contains(got, "ok=1") {
			t.Fatalf("unexpected sanitized URL: %q", got)
		}
		red := cloneAndRedactMap(map[string]string{
			"passphrase": "p1",
			"privateKey": "k1",
			"pwd":        "p2",
			"endpoint":   "https://u:sec@host.local:8091",
			"plain":      "ok",
		})
		if red["passphrase"] != "*****" || red["privateKey"] != "*****" || red["pwd"] != "*****" || strings.Contains(red["endpoint"], "sec") || red["plain"] != "ok" {
			t.Fatalf("unexpected redacted map: %+v", red)
		}
		cfg := config.Dcp{
			BucketName: "b",
			Username:   "u",
			Password:   "supersecret",
			Hosts:      []string{"couchbase://u:hpass@node1"},
			API:        config.API{AuthToken: "apisekret"},
		}
		if strings.Contains(cfg.String(), "supersecret") || strings.Contains(cfg.String(), "hpass") || strings.Contains(cfg.String(), "apisekret") {
			t.Fatalf("Dcp.String() leaked secret: %s", cfg.String())
		}
		if strings.Contains(cfg.LogValue().String(), "supersecret") || strings.Contains(cfg.LogValue().String(), "hpass") {
			t.Fatalf("Dcp.LogValue() leaked secret: %s", cfg.LogValue().String())
		}
		cm := config.CouchbaseMetadata{Bucket: "m", Username: "u", Password: "msecret", Hosts: []string{"http://u:mp@n1"}}
		if strings.Contains(cm.String(), "msecret") || strings.Contains(cm.String(), "mp@") {
			t.Fatalf("CouchbaseMetadata.String() leaked secret: %s", cm.String())
		}
	})

	t.Run("Setters ignored after Start and GetConfig deep clones", func(t *testing.T) {
		cfg := &config.Dcp{
			BucketName: "orig",
			Hosts:      []string{"127.0.0.1"},
			Scopes:     []config.ScopeFilter{{Name: "s1", Collections: []string{"c1"}}},
		}
		d := newUnitDcp(cfg.Clone(), &fakeDcpClient{numVBuckets: 2})
		got := d.GetConfig()
		got.Hosts[0] = "mutated"
		got.Scopes[0].Collections[0] = "mutated"
		if d.config.Hosts[0] != "127.0.0.1" || d.config.Scopes[0].Collections[0] != "c1" {
			t.Fatal("GetConfig did not deep clone slices")
		}
		d.started = true
		origEH := d.eventHandler
		d.SetEventHandler(&models.EmptyEventHandler{})
		if d.eventHandler != origEH {
			t.Fatal("SetEventHandler should be ignored after Start")
		}
	})

	t.Run("ResetCheckpoints honors canceled ctx and invalid env var returns error without panic", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := ResetCheckpoints(ctx, &config.Dcp{}, models.CheckpointResetRequest{Mode: models.CheckpointResetModeClear}); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		t.Setenv("GO_DCP__DCP_GROUP_MEMBERSHIP_TOTALMEMBERS", "not-a-number")
		if _, err := NewDcp(&config.Dcp{Metadata: config.Metadata{Type: config.MetadataTypeNoop}}, func(*models.ListenerContext) {}); err == nil {
			t.Fatal("expected error on non-integer env var without panic")
		}
		if _, err := ResetCheckpoints(context.Background(), &config.Dcp{Metadata: config.Metadata{Type: config.MetadataTypeNoop}}, models.CheckpointResetRequest{Mode: models.CheckpointResetModeClear, VBuckets: []uint16{0}}); err == nil {
			t.Fatal("expected ResetCheckpoints error on non-integer env var without panic")
		}
	})

	t.Run("initCollectionRegistry fails loudly on wildcard multi-scope when manifest nil", func(t *testing.T) {
		cfg := &config.Dcp{
			Scopes: []config.ScopeFilter{{Name: "orders", Collections: []string{"*"}}},
		}
		d := newUnitDcp(cfg, &fakeDcpClient{numVBuckets: 2})
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected panic when manifest unavailable for wildcard multi-scope")
			}
		}()
		d.initCollectionRegistry()
	})
}
