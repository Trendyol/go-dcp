package dcp

import (
	"bytes"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/membership"
	"github.com/Trendyol/go-dcp/metadata"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/wrapper"
	"github.com/asaskevich/EventBus"
	"github.com/couchbase/gocbcore/v10"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/rs/zerolog"
)

func TestNewDcpConfigWithEnvVariables(t *testing.T) {
	t.Setenv("DCP_USERNAME", "envUser")
	t.Setenv("DCP_PASSWORD", "envPass")
	t.Setenv("DCP_BUCKET_NAME", "envBucket")

	configContent := `
hosts: ["localhost:8091"]
username: ${DCP_USERNAME}
password: ${DCP_PASSWORD}
bucketName: ${DCP_BUCKET_NAME}
scopeName: ${UNSET_VAR_STAY}
`
	tmpFile := filepath.Join(t.TempDir(), "dcpConfig.yaml")
	if err := os.WriteFile(tmpFile, []byte(configContent), 0o600); err != nil {
		t.Fatal(err)
	}

	dcpConfig, err := newDcpConfig(tmpFile)
	if err != nil {
		t.Fatal(err)
	}

	if dcpConfig.Username != "envUser" || dcpConfig.Password != "envPass" ||
		dcpConfig.BucketName != "envBucket" || dcpConfig.ScopeName != "${UNSET_VAR_STAY}" {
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
	if _, err := NewDcpWithLogger(12345, func(*models.ListenerContext) {}, zerolog.New(&buf)); err == nil {
		t.Fatal("expected error from NewDcpWithLogger on invalid config")
	}
	if !logger.IsCustom() {
		t.Fatal("expected custom logger to be installed by NewDcpWithLogger")
	}

	var called bool
	sc := NewSimpleConsumer(func(*models.ListenerContext) { called = true })
	sc.ConsumeEvent(&models.ListenerContext{})
	sc.TrackOffset(0, &models.Offset{})
	if !called {
		t.Fatal("expected simple consumer to call listener")
	}
}

func TestPrintConfigurationMasksPassword(t *testing.T) {
	t.Cleanup(func() { logger.InitDefaultLogger(logger.INFO) })
	var buf bytes.Buffer
	logger.Set(zerolog.New(&buf).Level(zerolog.InfoLevel))

	cfg := config.Dcp{Username: "u", Password: "super-secret-password"}
	printConfiguration(cfg)

	out := buf.String()
	if strings.Contains(out, "super-secret-password") || !strings.Contains(out, "*****") {
		t.Fatalf("password was not masked properly: %s", out)
	}
	if cfg.Password != "super-secret-password" {
		t.Fatal("printConfiguration mutated caller's config")
	}
}

type fakeDcpClient struct {
	couchbase.Client
	numVBuckets   int
	collectionErr error
	dcpClosed     atomic.Bool
	closed        atomic.Bool
	openCount     atomic.Int32
	pingCount     atomic.Int32
}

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
		apiShutdown:      make(chan struct{}, 1),
		cancelCh:         make(chan os.Signal, 1),
		stopCh:           make(chan struct{}, 1),
		readyCh:          make(chan struct{}, 1),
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

	if d.GetClient() != fc || d.GetConfig() != cfg || !d.GetVersion().Equal(couchbase.SrvVer720) {
		t.Fatal("unexpected getters")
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
		})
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
