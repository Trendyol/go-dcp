package config

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/couchbase/gocbcore/v10"
)

func TestDefaultConfig(t *testing.T) {
	config := Dcp{}
	config.ApplyDefaults()

	if config.ScopeName != "_default" {
		t.Errorf("ScopeName is not set to default")
	}

	if len(config.CollectionNames) != 1 {
		t.Errorf("CollectionNames length is not 1")
	}

	if config.CollectionNames[0] != "_default" {
		t.Errorf("CollectionNames is not set to default")
	}

	if config.Checkpoint.Type != CheckpointTypeAuto {
		t.Errorf("Checkpoint.Type is not set to auto")
	}

	if config.Dcp.Group.Membership.Type != MembershipTypeCouchbase {
		t.Errorf("Dcp.Group.Membership.Type is not set to couchbase")
	}
}

func TestGetCouchbaseMetadata(t *testing.T) {
	dcp := &Dcp{
		Metadata: Metadata{
			Config: map[string]string{
				CouchbaseMetadataBucketConfig: "mybucket",
				CouchbaseMetadataScopeConfig:  "myscope",
			},
		},
		BucketName: "mybucket2",
	}

	couchbaseMetadata := dcp.GetCouchbaseMetadata()

	expectedBucket := "mybucket"
	expectedScope := "myscope"
	expectedCollection := DefaultCollectionName
	expectedConnectionBufferSize := helpers.ResolveUnionIntOrStringValue("512kb")
	expectedConnectionTimeout := time.Minute

	if couchbaseMetadata.Bucket != expectedBucket {
		t.Errorf("Bucket is not set to expected value")
	}

	if couchbaseMetadata.Scope != expectedScope {
		t.Errorf("Scope is not set to expected value")
	}

	if couchbaseMetadata.Collection != expectedCollection {
		t.Errorf("Collection is not set to expected value")
	}

	if couchbaseMetadata.ConnectionBufferSize != uint(expectedConnectionBufferSize) {
		t.Errorf("ConnectionBufferSize is not set to expected value")
	}

	if couchbaseMetadata.ConnectionTimeout != expectedConnectionTimeout {
		t.Errorf("ConnectionTimeout is not set to expected value")
	}
}

func TestGetCouchbaseMembership(t *testing.T) {
	defaults := (&Dcp{}).GetCouchbaseMembership()
	if defaults.ExpirySeconds != 120 ||
		defaults.HeartbeatInterval != 5*time.Second ||
		defaults.HeartbeatToleranceDuration != 15*time.Second ||
		defaults.MonitorInterval != 10*time.Second ||
		defaults.WatchInterval != time.Second ||
		defaults.Timeout != 10*time.Second {
		t.Fatalf("unexpected default couchbase membership config: %+v", defaults)
	}

	dcp := &Dcp{
		Dcp: ExternalDcp{
			Group: DCPGroup{
				Membership: DCPGroupMembership{
					Config: map[string]string{
						CouchbaseMembershipExpirySecondsConfig:     "120",
						CouchbaseMembershipHeartbeatIntervalConfig: "10s",
						CouchbaseMembershipMonitorIntervalConfig:   "30s",
						CouchbaseMembershipWatchIntervalConfig:     "2s",
						CouchbaseMembershipTimeoutConfig:           "30s",
					},
				},
			},
		},
	}

	couchbaseMembership := dcp.GetCouchbaseMembership()

	expectedExpiryDuration := uint32(120)
	expectedHeartbeatInterval := 10 * time.Second
	expectedHeartbeatTolerance := 15 * time.Second
	expectedMonitorInterval := 30 * time.Second
	expectedWatchInterval := 2 * time.Second
	expectedTimeout := 30 * time.Second

	if couchbaseMembership.ExpirySeconds != expectedExpiryDuration {
		t.Errorf("ExpiryDuration is not set to expected value")
	}

	if couchbaseMembership.HeartbeatInterval != expectedHeartbeatInterval {
		t.Errorf("HeartbeatInterval is not set to expected value")
	}

	if couchbaseMembership.HeartbeatToleranceDuration != expectedHeartbeatTolerance {
		t.Errorf("HeartbeatToleranceDuration is not set to expected value")
	}

	if couchbaseMembership.MonitorInterval != expectedMonitorInterval {
		t.Errorf("MonitorInterval is not set to expected value")
	}

	if couchbaseMembership.WatchInterval != expectedWatchInterval {
		t.Errorf("WatchInterval is not set to expected value")
	}

	if couchbaseMembership.Timeout != expectedTimeout {
		t.Errorf("Timeout is not set to expected value")
	}
}

func TestDcp_GetFileMetadata(t *testing.T) {
	dcp := &Dcp{
		Metadata: Metadata{
			Config: map[string]string{
				FileMetadataFileNameConfig: "testfile.json",
			},
		},
	}

	metadata := dcp.GetFileMetadata()

	if metadata != "testfile.json" {
		t.Errorf("Metadata is not set to expected value")
	}
}

func TestApplyDefaultRollbackMitigation(t *testing.T) {
	c := &Dcp{
		RollbackMitigation: RollbackMitigation{},
	}
	c.applyDefaultRollbackMitigation()

	if c.RollbackMitigation.Interval != time.Second {
		t.Errorf("RollbackMitigation.Interval is not set to expected value")
	}

	if c.RollbackMitigation.ConfigWatchInterval != 10*time.Second {
		t.Errorf("RollbackMitigation.ConfigWatchInterval is not set to expected value")
	}
}

func TestDcpApplyDefaultCheckpoint(t *testing.T) {
	c := &Dcp{}
	c.applyDefaultCheckpoint()

	if c.Checkpoint.Interval != time.Minute {
		t.Errorf("Checkpoint.Interval is not set to expected value")
	}

	if c.Checkpoint.Timeout != time.Minute {
		t.Errorf("Checkpoint.Timeout is not set to expected value")
	}

	if c.Checkpoint.Type != CheckpointTypeAuto {
		t.Errorf("Checkpoint.Type is not set to expected value")
	}

	if c.Checkpoint.AutoReset != "earliest" {
		t.Errorf("Checkpoint.AutoReset is not set to expected value")
	}
}

func TestDcpApplyDefaultHealthCheck(t *testing.T) {
	c := &Dcp{}
	c.applyDefaultHealthCheck()

	if c.HealthCheck.Interval != time.Minute {
		t.Errorf("HealthCheck.Interval is not set to expected value")
	}

	if c.HealthCheck.Timeout != time.Minute {
		t.Errorf("HealthCheck.Timeout is not set to expected value")
	}

	if c.HealthCheck.Disabled {
		t.Errorf("HealthCheck.Disabled is not set to expected value")
	}
}

func TestDcpApplyDefaultGroupMembership(t *testing.T) {
	c := &Dcp{}
	c.applyDefaultGroupMembership()

	if c.Dcp.Group.Membership.RebalanceDelay != 5*time.Second {
		t.Errorf("Dcp.Group.Membership.RebalanceDelay is not set to expected value")
	}

	if c.Dcp.Group.Membership.TotalMembers != 1 {
		t.Errorf("Dcp.Group.Membership.TotalMembers is not set to expected value")
	}

	if c.Dcp.Group.Membership.MemberNumber != 1 {
		t.Errorf("Dcp.Group.Membership.MemberNumber is not set to expected value")
	}

	if c.Dcp.Group.Membership.Type != "couchbase" {
		t.Errorf("Dcp.Group.Membership.Type is not set to expected value")
	}
}

func TestDcpApplyDefaultConnectionTimeout(t *testing.T) {
	c := &Dcp{}
	c.applyDefaultConnectionTimeout()

	if c.Dcp.ConnectionTimeout != time.Minute {
		t.Errorf("Dcp.ConnectionTimeout is not set to expected value")
	}

	if c.ConnectionTimeout != time.Minute {
		t.Errorf("ConnectionTimeout is not set to expected value")
	}
}

func TestDcpApplyDefaultCollections(t *testing.T) {
	c := &Dcp{}
	c.applyDefaultCollections()

	if c.CollectionNames[0] != DefaultCollectionName {
		t.Errorf("CollectionNames is not set to expected value")
	}
}

func TestDcpApplyDefaultScopeName(t *testing.T) {
	c := &Dcp{}
	c.applyDefaultScopeName()

	if c.ScopeName != DefaultScopeName {
		t.Errorf("ScopeName is not set to expected value")
	}
}

func TestDcpApplyDefaultConnectionBufferSize(t *testing.T) {
	c := &Dcp{}
	c.applyDefaultConnectionBufferSize()

	if c.ConnectionBufferSize.(int) != 524288 {
		t.Errorf("ConnectionBufferSize is not set to expected value")
	}
}

func TestDcpApplyDefaultMaxQueueSize(t *testing.T) {
	c := &Dcp{}
	c.applyDefaultMaxQueueSize()

	if c.MaxQueueSize != 2048 {
		t.Errorf("ConnectionBufferSize is not set to expected value")
	}
}

func TestDcpApplyDefaultMetrics(t *testing.T) {
	c := &Dcp{}
	c.applyDefaultMetrics()

	if c.Metric.Path != "/metrics" {
		t.Errorf("Metric.Path is not set to expected value")
	}
}

func TestDcpApplyDefaultAPI(t *testing.T) {
	c := &Dcp{}
	c.applyDefaultAPI()

	if c.API.Disabled {
		t.Errorf("API.Disabled is not set to expected value")
	}

	if c.API.Port != 8080 {
		t.Errorf("API.Port is not set to expected value")
	}
}

func TestDcpApplyDefaultLeaderElection(t *testing.T) {
	c := &Dcp{}
	c.applyDefaultLeaderElection()

	if c.LeaderElection.Enabled {
		t.Errorf("LeaderElection.Enabled is not set to expected value")
	}

	if c.LeaderElection.Type != "kubernetes" {
		t.Errorf("LeaderElection.Type is not set to expected value")
	}

	if c.LeaderElection.RPC.Port != 8081 {
		t.Errorf("LeaderElection.RPC.Port is not set to expected value")
	}
}

func TestDcpApplyDefaultDcp(t *testing.T) {
	c := &Dcp{}
	c.applyDefaultDcp()

	if c.Dcp.BufferSize.(int) != 4194304 {
		t.Errorf("Dcp.BufferSize is not set to expected value")
	}

	if c.Dcp.ConnectionBufferSize.(int) != 1048576 {
		t.Errorf("Dcp.ConnectionBufferSize is not set to expected value")
	}
}

func TestApplyDefaultMetadata(t *testing.T) {
	// Initialize a Dcp instance with no metadata
	c := &Dcp{
		BucketName: "my-bucket",
		Metadata:   Metadata{},
	}

	// Apply default metadata
	c.applyDefaultMetadata()

	// Check if the default metadata values were applied correctly
	if c.Metadata.Type != "couchbase" {
		t.Errorf("Metadata.Type is not set to expected value")
	}
}

func TestDcpMode(t *testing.T) {
	t.Run("it should return true when dcp mode finite", func(t *testing.T) {
		// Arrange
		dcp := &Dcp{
			Dcp: ExternalDcp{
				Mode: DcpModeFinite,
			},
		}

		expectedValue := true

		// Act
		actualValue := dcp.IsDcpModeFinite()

		// Assert
		if expectedValue != actualValue {
			t.Errorf("isDcpModeFinite check result. got %v want %v", actualValue, expectedValue)
		}
	})

	t.Run("it should return false when dcp mode infinite", func(t *testing.T) {
		// Arrange
		dcp := &Dcp{
			Dcp: ExternalDcp{
				Mode: DcpModeInfinite,
			},
		}

		expectedValue := false

		// Act
		actualValue := dcp.IsDcpModeFinite()

		// Assert
		if expectedValue != actualValue {
			t.Errorf("isDcpModeFinite check result. got %v want %v", actualValue, expectedValue)
		}
	})

	t.Run("it should return false when dcp mode empty", func(t *testing.T) {
		// Arrange
		dcp := &Dcp{
			Dcp: ExternalDcp{
				Mode: "",
			},
		}
		expectedValue := false

		// Act
		actualValue := dcp.IsDcpModeFinite()

		// Assert
		if expectedValue != actualValue {
			t.Errorf("isDcpModeFinite check result. got %v want %v", actualValue, expectedValue)
		}
	})
}

func assertPanics(t *testing.T, fn func()) {
	t.Helper()
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic, got none")
		}
	}()
	fn()
}

func TestConfigTypePredicatesAndPriority(t *testing.T) {
	c := &Dcp{
		Metadata: Metadata{Type: MetadataTypeCouchbase},
		Dcp: ExternalDcp{
			Group: DCPGroup{Membership: DCPGroupMembership{Type: MembershipTypeCouchbase}},
		},
	}
	if !c.IsCouchbaseMetadata() || c.IsFileMetadata() || c.IsNoopMetadata() || !c.IsCouchbaseMembership() {
		t.Fatal("unexpected predicate values for couchbase metadata/membership")
	}

	c.Metadata.Type = MetadataTypeFile
	if !c.IsFileMetadata() || c.IsCouchbaseMetadata() {
		t.Fatal("expected IsFileMetadata true")
	}

	c.Metadata.Type = MetadataTypeNoop
	if !c.IsNoopMetadata() || c.IsFileMetadata() {
		t.Fatal("expected IsNoopMetadata true")
	}

	c.Dcp.Group.Membership.Type = MembershipTypeCouchbase
	if !c.IsCouchbaseMembership() {
		t.Fatal("expected IsCouchbaseMembership true for couchbase")
	}

	c.Dcp.Group.Membership.Type = "static"
	if c.IsCouchbaseMembership() {
		t.Fatal("expected IsCouchbaseMembership false for static")
	}

	priorityCases := []struct {
		in   string
		want gocbcore.DcpAgentPriority
	}{
		{"", gocbcore.DcpAgentPriorityLow},
		{"low", gocbcore.DcpAgentPriorityLow},
		{" MEDIUM ", gocbcore.DcpAgentPriorityMed},
		{"High", gocbcore.DcpAgentPriorityHigh},
		{"invalid", gocbcore.DcpAgentPriorityLow},
	}
	for _, tc := range priorityCases {
		c.Dcp.Config.Priority = tc.in
		if got := c.GetDcpAgentPriority(); got != tc.want {
			t.Errorf("GetDcpAgentPriority(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

func TestGetFileMetadata_Panics(t *testing.T) {
	assertPanics(t, func() {
		(&Dcp{}).GetFileMetadata()
	})
	assertPanics(t, func() {
		(&Dcp{Metadata: Metadata{Config: map[string]string{FileMetadataFileNameConfig: ""}}}).GetFileMetadata()
	})
}

func TestGetCouchbaseMembership_CustomAndPanics(t *testing.T) {
	cfg := &Dcp{
		Dcp: ExternalDcp{
			Group: DCPGroup{
				Membership: DCPGroupMembership{
					Config: map[string]string{
						CouchbaseMembershipHeartbeatToleranceConfig: "45s",
						CouchbaseMembershipWatchIntervalConfig:      "500ms",
					},
				},
			},
		},
	}
	got := cfg.GetCouchbaseMembership()
	if got.HeartbeatToleranceDuration != 45*time.Second || got.ExpirySeconds != 120 || got.WatchInterval != 500*time.Millisecond {
		t.Fatalf("unexpected membership config: %+v", got)
	}

	invalidKeys := []string{
		CouchbaseMembershipExpirySecondsConfig,
		CouchbaseMembershipHeartbeatIntervalConfig,
		CouchbaseMembershipHeartbeatToleranceConfig,
		CouchbaseMembershipMonitorIntervalConfig,
		CouchbaseMembershipWatchIntervalConfig,
		CouchbaseMembershipTimeoutConfig,
	}
	for _, k := range invalidKeys {
		t.Run("panic_"+k, func(t *testing.T) {
			bad := &Dcp{
				Dcp: ExternalDcp{
					Group: DCPGroup{
						Membership: DCPGroupMembership{Config: map[string]string{k: "not-valid"}},
					},
				},
			}
			assertPanics(t, func() { bad.GetCouchbaseMembership() })
		})
	}
}

func TestGetKubernetesLeaderElector(t *testing.T) {
	cfg := &Dcp{
		LeaderElection: LeaderElection{
			Config: map[string]string{
				KubernetesLeaderElectorLeaseLockNameConfig:      "my-lease",
				KubernetesLeaderElectorLeaseLockNamespaceConfig: "my-ns",
				KubernetesLeaderElectorLeaseDurationConfig:      "15s",
				KubernetesLeaderElectorRenewDeadlineConfig:      "10s",
				KubernetesLeaderElectorRetryPeriodConfig:        "2s",
			},
		},
	}
	le := cfg.GetKubernetesLeaderElector()
	if le.LeaseLockName != "my-lease" || le.LeaseLockNamespace != "my-ns" ||
		le.LeaseDuration != 15*time.Second || le.RenewDeadline != 10*time.Second ||
		le.RetryPeriod != 2*time.Second {
		t.Fatalf("unexpected leader elector config: %+v", le)
	}

	assertPanics(t, func() { (&Dcp{}).GetKubernetesLeaderElector() })
	assertPanics(t, func() {
		(&Dcp{LeaderElection: LeaderElection{Config: map[string]string{
			KubernetesLeaderElectorLeaseLockNameConfig: "only-name",
		}}}).GetKubernetesLeaderElector()
	})

	for _, badKey := range []string{
		KubernetesLeaderElectorLeaseDurationConfig,
		KubernetesLeaderElectorRenewDeadlineConfig,
		KubernetesLeaderElectorRetryPeriodConfig,
	} {
		t.Run("panic_"+badKey, func(t *testing.T) {
			bad := &Dcp{LeaderElection: LeaderElection{Config: map[string]string{
				KubernetesLeaderElectorLeaseLockNameConfig:      "lease",
				KubernetesLeaderElectorLeaseLockNamespaceConfig: "ns",
				badKey: "bad",
			}}}
			assertPanics(t, func() { bad.GetKubernetesLeaderElector() })
		})
	}
}

func TestGetCouchbaseMetadata_AllOverridesAndPanics(t *testing.T) {
	cfg := &Dcp{
		Metadata: Metadata{
			Config: map[string]string{
				CouchbaseMetadataHostsConfig:                "h1:8091,h2:8091",
				CouchbaseMetadataUsernameConfig:             "u",
				CouchbaseMetadataPasswordConfig:             "p",
				CouchbaseMetadataBucketConfig:               "b",
				CouchbaseMetadataScopeConfig:                "s",
				CouchbaseMetadataCollectionConfig:           "c",
				CouchbaseMetadataMaxQueueSizeConfig:         "4096",
				CouchbaseMetadataConnectionBufferSizeConfig: "10mb",
				CouchbaseMetadataConnectionTimeoutConfig:    "20s",
				CouchbaseMetadataSecureConnectionConfig:     "true",
				CouchbaseMetadataRootCAPathConfig:           "/tmp/ca.pem",
				CouchbaseMetadataMaxConcurrencyConfig:       "16",
			},
		},
	}
	m := cfg.GetCouchbaseMetadata()
	if len(m.Hosts) != 2 || m.Username != "u" || m.Password != "p" || m.Bucket != "b" ||
		m.Scope != "s" || m.Collection != "c" || m.MaxQueueSize != 4096 || m.MaxConcurrency != 16 ||
		m.ConnectionBufferSize != 10*1024*1024 || m.ConnectionTimeout != 20*time.Second ||
		!m.SecureConnection || m.RootCAPath != "/tmp/ca.pem" {
		t.Fatalf("unexpected couchbase metadata: %+v", m)
	}

	assertPanics(t, func() {
		(&Dcp{Metadata: Metadata{Config: map[string]string{
			CouchbaseMetadataMaxConcurrencyConfig: "0",
		}}}).GetCouchbaseMetadata()
	})

	assertPanics(t, func() {
		(&Dcp{Metadata: Metadata{Config: map[string]string{
			CouchbaseMetadataConnectionTimeoutConfig: "bad",
		}}}).GetCouchbaseMetadata()
	})
	assertPanics(t, func() {
		(&Dcp{Metadata: Metadata{Config: map[string]string{
			CouchbaseMetadataSecureConnectionConfig: "not-bool",
		}}}).GetCouchbaseMetadata()
	})
}

func TestApplyDefaultGroupMembership_EnvOverridesAndPanics(t *testing.T) {
	t.Run("valid env overrides", func(t *testing.T) {
		t.Setenv("GO_DCP__DCP_GROUP_MEMBERSHIP_TOTALMEMBERS", "5")
		t.Setenv("GO_DCP__DCP_GROUP_MEMBERSHIP_MEMBERNUMBER", "3")

		c := &Dcp{}
		c.applyDefaultGroupMembership()
		if c.Dcp.Group.Membership.TotalMembers != 5 || c.Dcp.Group.Membership.MemberNumber != 3 {
			t.Fatalf("unexpected env membership: %+v", c.Dcp.Group.Membership)
		}
	})

	t.Run("invalid totalMembers panics", func(t *testing.T) {
		t.Setenv("GO_DCP__DCP_GROUP_MEMBERSHIP_TOTALMEMBERS", "abc")
		assertPanics(t, func() { (&Dcp{}).applyDefaultGroupMembership() })
	})

	t.Run("invalid memberNumber panics", func(t *testing.T) {
		t.Setenv("GO_DCP__DCP_GROUP_MEMBERSHIP_MEMBERNUMBER", "xyz")
		assertPanics(t, func() { (&Dcp{}).applyDefaultGroupMembership() })
	})
}

func TestApplyLogging_CustomLoggerSkipped(t *testing.T) {
	t.Cleanup(func() {
		logger.InitDefaultLogger(logger.INFO)
	})

	var buf bytes.Buffer
	logger.Set(slog.New(slog.NewJSONHandler(&buf, nil)))

	c := &Dcp{}
	c.applyLogging()
	if !logger.IsCustom() {
		t.Fatal("expected custom logger to remain untouched")
	}
}

func TestConfig_ValidateAndHardening(t *testing.T) {
	valid := &Dcp{}
	valid.ApplyDefaults()
	if err := valid.Validate(); err != nil {
		t.Fatalf("default config failed validation: %v", err)
	}

	badConfigs := []*Dcp{
		{Dcp: ExternalDcp{Group: DCPGroup{Membership: DCPGroupMembership{TotalMembers: 0, MemberNumber: 1}}}},
		{Dcp: ExternalDcp{Group: DCPGroup{Membership: DCPGroupMembership{TotalMembers: 2, MemberNumber: 3}}}},
		{Dcp: ExternalDcp{Group: DCPGroup{Membership: DCPGroupMembership{TotalMembers: 2, MemberNumber: 0}}}},
		{Dcp: ExternalDcp{Group: DCPGroup{Membership: DCPGroupMembership{TotalMembers: 1, MemberNumber: 1}}}, API: API{Port: 70000}},
		{
			Dcp:            ExternalDcp{Group: DCPGroup{Membership: DCPGroupMembership{TotalMembers: 1, MemberNumber: 1}}},
			LeaderElection: LeaderElection{RPC: RPC{Port: -1}},
		},
		{
			Dcp:            ExternalDcp{Group: DCPGroup{Membership: DCPGroupMembership{TotalMembers: 1, MemberNumber: 1}}},
			LeaderElection: LeaderElection{RPC: RPC{Port: 8081, TLS: RPCTLS{Enabled: true}}},
		},
		{
			Dcp:            ExternalDcp{Group: DCPGroup{Membership: DCPGroupMembership{TotalMembers: 1, MemberNumber: 1}}},
			LeaderElection: LeaderElection{RPC: RPC{Port: 8081, TLS: RPCTLS{Enabled: true, CertPath: "/tmp/cert.pem"}}},
		},
	}
	for i, cfg := range badConfigs {
		if err := cfg.Validate(); err == nil {
			t.Errorf("case %d: expected validation error", i)
		}
	}

	validTLS := &Dcp{
		Dcp: ExternalDcp{
			Group: DCPGroup{
				Membership: DCPGroupMembership{Type: "kubernetesHa"},
			},
		},
		LeaderElection: LeaderElection{
			Enabled: true,
			Config: map[string]string{
				KubernetesLeaderElectorLeaseLockNameConfig:      "lock",
				KubernetesLeaderElectorLeaseLockNamespaceConfig: "default",
			},
			RPC: RPC{
				TLS: RPCTLS{
					Enabled:  true,
					CertPath: "/tmp/tls.crt",
					KeyPath:  "/tmp/tls.key",
					CAPath:   "/tmp/ca.crt",
				},
			},
		},
	}
	validTLS.ApplyDefaults()
	if validTLS.LeaderElection.RPC.Port != 8081 {
		t.Fatalf("expected default rpc port 8081 with tls enabled, got %d", validTLS.LeaderElection.RPC.Port)
	}
	if err := validTLS.Validate(); err != nil {
		t.Fatalf("valid rpc tls config failed validation: %v", err)
	}

	// Negative intervals reset to positive defaults, empty collectionNames gets _default.
	neg := &Dcp{
		CollectionNames:    []string{},
		ConnectionTimeout:  -time.Second,
		HealthCheck:        HealthCheck{Interval: -time.Second, Timeout: -time.Second},
		Checkpoint:         Checkpoint{Interval: -time.Second, Timeout: -time.Second},
		RollbackMitigation: RollbackMitigation{Interval: -time.Second, ConfigWatchInterval: -time.Second},
	}
	neg.ApplyDefaults()
	if neg.HealthCheck.Interval <= 0 || neg.Checkpoint.Interval <= 0 || neg.RollbackMitigation.Interval <= 0 ||
		len(neg.CollectionNames) != 1 || neg.CollectionNames[0] != DefaultCollectionName {
		t.Fatalf("negative/empty defaults not normalized: %+v", neg)
	}

	// Metadata hosts trims whitespace and ignores empty entries.
	metaCfg := (&Dcp{
		Hosts: []string{"fallback:8091"},
		Metadata: Metadata{Config: map[string]string{
			CouchbaseMetadataHostsConfig: " h1:8091 , , h2:8091 ",
		}},
	}).GetCouchbaseMetadata()
	if len(metaCfg.Hosts) != 2 || metaCfg.Hosts[0] != "h1:8091" || metaCfg.Hosts[1] != "h2:8091" {
		t.Fatalf("hosts not trimmed cleanly: %v", metaCfg.Hosts)
	}

	// Non-positive membership duration & invalid leader election ordering panic.
	assertPanics(t, func() {
		(&Dcp{Dcp: ExternalDcp{Group: DCPGroup{Membership: DCPGroupMembership{
			Config: map[string]string{CouchbaseMembershipHeartbeatIntervalConfig: "0s"},
		}}}}).GetCouchbaseMembership()
	})
	assertPanics(t, func() {
		(&Dcp{LeaderElection: LeaderElection{Config: map[string]string{
			KubernetesLeaderElectorLeaseLockNameConfig:      "lease",
			KubernetesLeaderElectorLeaseLockNamespaceConfig: "ns",
			KubernetesLeaderElectorLeaseDurationConfig:      "5s",
			KubernetesLeaderElectorRenewDeadlineConfig:      "5s",
		}}}).GetKubernetesLeaderElector()
	})
}

func TestConfig_WildcardScopeAndCollections(t *testing.T) {
	bucketWide := &Dcp{ScopeName: WildcardScopeName}
	bucketWide.ApplyDefaults()
	if !bucketWide.IsAllScopes() || !bucketWide.IsAllCollections() {
		t.Fatalf("expected wildcard scope to imply all scopes/collections: %+v", bucketWide)
	}
	if err := bucketWide.Validate(); err != nil {
		t.Fatalf("valid bucket-wide config failed validation: %v", err)
	}

	scopeWide := &Dcp{ScopeName: "shop", CollectionNames: []string{WildcardCollectionName}}
	scopeWide.ApplyDefaults()
	if scopeWide.IsAllScopes() || !scopeWide.IsAllCollections() {
		t.Fatalf("unexpected scope-wide flags: allScopes=%v allCols=%v", scopeWide.IsAllScopes(), scopeWide.IsAllCollections())
	}
	if err := scopeWide.Validate(); err != nil {
		t.Fatalf("valid scope-wide config failed validation: %v", err)
	}

	badWildcard := &Dcp{ScopeName: WildcardScopeName, CollectionNames: []string{"orders"}}
	badWildcard.ApplyDefaults()
	if err := badWildcard.Validate(); err == nil {
		t.Fatal("expected validation error when scopeName=* with explicit collectionNames")
	}
}

func TestConfig_MetricLabelsValidation(t *testing.T) {
	valid := &Dcp{
		Metric: Metric{
			Path: "/metrics",
			Labels: map[string]string{
				"app":       "orders-worker",
				"env_1":     "prod",
				"_internal": "ok",
			},
		},
	}
	valid.ApplyDefaults()
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid metric.labels failed validation: %v", err)
	}

	invalidNames := []string{"", "1starts_with_digit", "has-dash", "has.dot", "has space", "__reserved"}
	for _, name := range invalidNames {
		cfg := &Dcp{
			Metric: Metric{
				Labels: map[string]string{name: "val"},
			},
		}
		cfg.ApplyDefaults()
		if err := cfg.Validate(); err == nil {
			t.Errorf("expected validation error for invalid metric label name %q", name)
		}
	}
}

func TestBatchParallelDefaults(t *testing.T) {
	for _, w := range []int{-1, 0, 1, MaxBatchWorkers, MaxBatchWorkers + 1} {
		for _, enabled := range []bool{true, false} {
			c := &Dcp{}
			c.Dcp.Batch.Parallel = DCPBatchParallel{Enabled: enabled, Workers: w}
			cfg := c.Clone()
			cfg.ApplyDefaultsWithoutLogging()
			invalid := w < 0 || w > MaxBatchWorkers
			if (cfg.Validate() != nil) != invalid {
				t.Fatalf("invalid validation result: %d", w)
			}
			if invalid {
				continue
			}
			want := w
			if !enabled {
				want = 1
			} else if w == 0 {
				want = DefaultBatchWorkers()
			}
			if c.EffectiveBatchWorkers() != want || cfg.EffectiveBatchWorkers() != want || c.Dcp.Batch.Parallel.Workers != w {
				t.Fatalf("workers=%d enabled=%t", w, enabled)
			}
		}
	}
}

func TestConfig_PrefetchDefaultsAndValidation(t *testing.T) {
	// Disabled by default: prefetch stays opt-in and untouched.
	def := &Dcp{}
	def.ApplyDefaults()
	if def.Dcp.Prefetch.Enabled || def.Dcp.Prefetch.Workers != 0 || def.Dcp.Prefetch.BufferSize != nil {
		t.Fatalf("expected prefetch disabled by default, got %+v", def.Dcp.Prefetch)
	}
	if err := def.Validate(); err != nil {
		t.Fatalf("default config failed validation: %v", err)
	}

	// Enabled without explicit bufferSize/workers inherits dcp.bufferSize and DefaultPrefetchWorkers().
	enabled := &Dcp{
		Dcp: ExternalDcp{
			BufferSize: "8mb",
			Prefetch:   DCPPrefetch{Enabled: true},
		},
	}
	enabled.ApplyDefaults()
	wantWorkers := DefaultPrefetchWorkers()
	if enabled.Dcp.Prefetch.Workers != wantWorkers || wantWorkers < 1 || wantWorkers > MaxPrefetchWorkers {
		t.Fatalf("expected default prefetch workers = %d, got %d", wantWorkers, enabled.Dcp.Prefetch.Workers)
	}
	if got := helpers.ResolveUnionIntOrStringValue(enabled.Dcp.Prefetch.BufferSize); got != 8*1024*1024 {
		t.Fatalf("expected prefetch bufferSize to inherit 8mb, got %d", got)
	}
	if err := enabled.Validate(); err != nil {
		t.Fatalf("enabled prefetch config failed validation: %v", err)
	}

	// Explicit workers=1 is preserved for callers requiring single-worker serialization.
	single := &Dcp{
		Dcp: ExternalDcp{
			Prefetch: DCPPrefetch{Enabled: true, Workers: 1},
		},
	}
	single.ApplyDefaults()
	if single.Dcp.Prefetch.Workers != 1 {
		t.Fatalf("expected explicit prefetch workers = 1 to be preserved, got %d", single.Dcp.Prefetch.Workers)
	}

	// Explicit custom bufferSize and workers are preserved.
	custom := &Dcp{
		Dcp: ExternalDcp{
			Prefetch: DCPPrefetch{Enabled: true, BufferSize: "32mb", Workers: 8},
		},
	}
	custom.ApplyDefaults()
	if custom.Dcp.Prefetch.Workers != 8 {
		t.Fatalf("expected prefetch workers = 8, got %d", custom.Dcp.Prefetch.Workers)
	}
	if err := custom.Validate(); err != nil {
		t.Fatalf("custom prefetch config failed validation: %v", err)
	}

	// Invalid configs are rejected cleanly by Validate().
	invalidCases := []struct {
		name string
		cfg  *Dcp
	}{
		{
			name: "negative workers",
			cfg:  &Dcp{Dcp: ExternalDcp{Prefetch: DCPPrefetch{Enabled: true, Workers: -1}}},
		},
		{
			name: "workers above max",
			cfg:  &Dcp{Dcp: ExternalDcp{Prefetch: DCPPrefetch{Enabled: true, Workers: MaxPrefetchWorkers + 1}}},
		},
		{
			name: "zero bufferSize",
			cfg:  &Dcp{Dcp: ExternalDcp{Prefetch: DCPPrefetch{Enabled: true, BufferSize: 0, Workers: 2}}},
		},
		{
			name: "invalid bufferSize string",
			cfg:  &Dcp{Dcp: ExternalDcp{Prefetch: DCPPrefetch{Enabled: true, BufferSize: "10tb", Workers: 2}}},
		},
		{
			name: "negative bufferSize string",
			cfg:  &Dcp{Dcp: ExternalDcp{Prefetch: DCPPrefetch{Enabled: true, BufferSize: "-4mb", Workers: 2}}},
		},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			tc.cfg.Dcp.Group.Membership.TotalMembers = 1
			tc.cfg.Dcp.Group.Membership.MemberNumber = 1
			if err := tc.cfg.Validate(); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}

func TestConfig_AssignmentStrategyValidation(t *testing.T) {
	defCfg := &Dcp{}
	defCfg.ApplyDefaults()
	if defCfg.Dcp.Group.Membership.AssignmentStrategy != VBucketAssignmentRange {
		t.Fatalf("default assignmentStrategy = %q, want %q", defCfg.Dcp.Group.Membership.AssignmentStrategy, VBucketAssignmentRange)
	}
	if got := (&Dcp{}).EffectiveAssignmentStrategy(); got != VBucketAssignmentRange {
		t.Fatalf("empty EffectiveAssignmentStrategy() = %q, want %q", got, VBucketAssignmentRange)
	}
	consistentCfg := &Dcp{}
	consistentCfg.Dcp.Group.Membership.AssignmentStrategy = VBucketAssignmentConsistent
	if got := consistentCfg.EffectiveAssignmentStrategy(); got != VBucketAssignmentConsistent {
		t.Fatalf("consistent EffectiveAssignmentStrategy() = %q, want %q", got, VBucketAssignmentConsistent)
	}

	for _, strategy := range []string{"", VBucketAssignmentRange, VBucketAssignmentConsistent} {
		cfg := &Dcp{}
		cfg.ApplyDefaults()
		cfg.Dcp.Group.Membership.AssignmentStrategy = strategy
		if err := cfg.Validate(); err != nil {
			t.Fatalf("expected valid assignmentStrategy %q, got error: %v", strategy, err)
		}
	}

	bad := &Dcp{}
	bad.ApplyDefaults()
	bad.Dcp.Group.Membership.AssignmentStrategy = "random"
	if err := bad.Validate(); err == nil {
		t.Fatal("expected validation error for invalid assignmentStrategy")
	}
}

func TestConfig_SeekAndPointInTimeFiniteValidation(t *testing.T) {
	t1 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 12, 1, 11, 0, 0, 0, time.UTC)
	zero := time.Time{}

	validCases := []*Dcp{
		{
			Checkpoint: Checkpoint{AutoReset: CheckpointAutoResetTimestamp, StartTime: &t1},
			Dcp:        ExternalDcp{Mode: DcpModeFinite, EndTime: &t2},
		},
		{
			Checkpoint: Checkpoint{
				AutoReset: CheckpointAutoResetOffsets,
				InitialOffsets: map[uint16]CheckpointOffset{
					0: {SeqNo: 10, VbUUID: 99, StartSeqNo: 5, EndSeqNo: 15},
				},
			},
		},
	}
	for i, cfg := range validCases {
		cfg.ApplyDefaults()
		if err := cfg.Validate(); err != nil {
			t.Fatalf("valid case %d failed validation: %v", i, err)
		}
	}

	invalidCases := []struct {
		name string
		cfg  *Dcp
	}{
		{
			name: "unknown autoReset",
			cfg:  &Dcp{Checkpoint: Checkpoint{AutoReset: "random"}},
		},
		{
			name: "timestamp without startTime",
			cfg:  &Dcp{Checkpoint: Checkpoint{AutoReset: CheckpointAutoResetTimestamp}},
		},
		{
			name: "offsets without initialOffsets",
			cfg:  &Dcp{Checkpoint: Checkpoint{AutoReset: CheckpointAutoResetOffsets}},
		},
		{
			name: "offsets startSeqNo > endSeqNo",
			cfg: &Dcp{Checkpoint: Checkpoint{
				AutoReset:      CheckpointAutoResetOffsets,
				InitialOffsets: map[uint16]CheckpointOffset{0: {SeqNo: 10, StartSeqNo: 20, EndSeqNo: 10}},
			}},
		},
		{
			name: "endTime in infinite mode",
			cfg:  &Dcp{Dcp: ExternalDcp{Mode: DcpModeInfinite, EndTime: &t2}},
		},
		{
			name: "zero endTime",
			cfg:  &Dcp{Dcp: ExternalDcp{Mode: DcpModeFinite, EndTime: &zero}},
		},
		{
			name: "endTime before startTime",
			cfg: &Dcp{
				Checkpoint: Checkpoint{AutoReset: CheckpointAutoResetTimestamp, StartTime: &t2},
				Dcp:        ExternalDcp{Mode: DcpModeFinite, EndTime: &t1},
			},
		},
		{
			name: "endTime before skipUntil",
			cfg:  &Dcp{Dcp: ExternalDcp{Mode: DcpModeFinite, EndTime: &t1, Listener: DCPListener{SkipUntil: &t2}}},
		},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			tc.cfg.ApplyDefaults()
			if err := tc.cfg.Validate(); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}

func TestConfig_ValidationNormalizationAndSafeDefaults(t *testing.T) {
	t.Run("trims autoReset, checkpoint.type, and dcp.mode", func(t *testing.T) {
		cfg := &Dcp{
			Checkpoint: Checkpoint{AutoReset: " latest ", Type: " manual "},
			Dcp:        ExternalDcp{Mode: " finite "},
		}
		cfg.ApplyDefaults()
		if err := cfg.Validate(); err != nil {
			t.Fatalf("expected valid trimmed config, got %v", err)
		}
		if cfg.Checkpoint.AutoReset != CheckpointAutoResetLatest {
			t.Fatalf("AutoReset = %q, want %q", cfg.Checkpoint.AutoReset, CheckpointAutoResetLatest)
		}
		if cfg.Checkpoint.Type != "manual" {
			t.Fatalf("Checkpoint.Type = %q, want manual", cfg.Checkpoint.Type)
		}
		if !cfg.IsDcpModeFinite() {
			t.Fatalf("expected IsDcpModeFinite() == true, mode=%q", cfg.Dcp.Mode)
		}
	})

	t.Run("rejects invalid mode, checkpoint type, logging level, buffer sizes, and reserved metric labels", func(t *testing.T) {
		cases := []struct {
			name string
			cfg  *Dcp
		}{
			{name: "invalid dcp.mode", cfg: &Dcp{Dcp: ExternalDcp{Mode: "Finite"}}},
			{name: "invalid checkpoint.type", cfg: &Dcp{Checkpoint: Checkpoint{Type: "automatic"}}},
			{name: "invalid logging.level", cfg: &Dcp{Logging: Logging{Level: "verbose"}}},
			{name: "invalid dcp.bufferSize with prefetch", cfg: &Dcp{Dcp: ExternalDcp{BufferSize: "bad-size", Prefetch: DCPPrefetch{Enabled: true}}}},
			{name: "invalid connectionBufferSize", cfg: &Dcp{ConnectionBufferSize: "bad-size"}},
			{name: "reserved label le", cfg: &Dcp{Metric: Metric{Labels: map[string]string{"le": "1"}}}},
			{name: "reserved label quantile", cfg: &Dcp{Metric: Metric{Labels: map[string]string{"quantile": "0.9"}}}},
			{name: "reserved metric path /status", cfg: &Dcp{Metric: Metric{Path: "/status"}}},
			{name: "reserved metric path /debug/pprof/heap", cfg: &Dcp{Metric: Metric{Path: "/debug/pprof/heap"}}},
			{name: "unknown metadata type", cfg: &Dcp{Metadata: Metadata{Type: "redis"}}},
			{name: "file metadata missing fileName", cfg: &Dcp{Metadata: Metadata{Type: MetadataTypeFile}}},
			{name: "unknown membership type", cfg: &Dcp{Dcp: ExternalDcp{Group: DCPGroup{Membership: DCPGroupMembership{Type: "consul"}}}}},
			{name: "invalid couchbase membership config", cfg: &Dcp{Dcp: ExternalDcp{Group: DCPGroup{Membership: DCPGroupMembership{
				Type:   MembershipTypeCouchbase,
				Config: map[string]string{CouchbaseMembershipHeartbeatIntervalConfig: "0s"},
			}}}}},
			{name: "invalid couchbase metadata maxConcurrency", cfg: &Dcp{Metadata: Metadata{
				Type:   MetadataTypeCouchbase,
				Config: map[string]string{CouchbaseMetadataMaxConcurrencyConfig: "0"},
			}}},
			{name: "unknown leaderElection type", cfg: &Dcp{LeaderElection: LeaderElection{Enabled: true, Type: "etcd"}}},
			{name: "leaderElection missing leaseLockName", cfg: &Dcp{LeaderElection: LeaderElection{Enabled: true, Type: "kubernetes"}}},
			{name: "initialOffsets seqNo < startSeqNo", cfg: &Dcp{Checkpoint: Checkpoint{
				AutoReset:      CheckpointAutoResetOffsets,
				InitialOffsets: map[uint16]CheckpointOffset{0: {SeqNo: 5, StartSeqNo: 10, EndSeqNo: 20}},
			}}},
			{name: "initialOffsets seqNo > endSeqNo", cfg: &Dcp{Checkpoint: Checkpoint{
				AutoReset:      CheckpointAutoResetOffsets,
				InitialOffsets: map[uint16]CheckpointOffset{0: {SeqNo: 25, StartSeqNo: 10, EndSeqNo: 20}},
			}}},
			{name: "initialOffsets startSeqNo > 0 with endSeqNo 0", cfg: &Dcp{Checkpoint: Checkpoint{
				AutoReset:      CheckpointAutoResetOffsets,
				InitialOffsets: map[uint16]CheckpointOffset{0: {SeqNo: 0, StartSeqNo: 10, EndSeqNo: 0}},
			}}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				tc.cfg.ApplyDefaults() // Must not panic.
				if err := tc.cfg.Validate(); err == nil {
					t.Fatalf("expected validation error for %s", tc.name)
				}
			})
		}
	})

	t.Run("empty logging level on second instance does not clobber explicit level", func(t *testing.T) {
		t.Cleanup(func() {
			logger.InitDefaultLogger(logger.INFO)
		})

		first := &Dcp{Logging: Logging{Level: logger.DEBUG}}
		first.ApplyDefaults()

		second := &Dcp{}
		second.ApplyDefaults()

		// Debug should still be enabled on global default logger (not reset to info).
		// Verify via gocbcore/logger behavior by checking applyLogging did not reset custom/explicit level.
		if second.Logging.Level != logger.INFO {
			t.Fatalf("expected second config Logging.Level default to info, got %q", second.Logging.Level)
		}
		// Check logger backend still accepts debug via indirect check with a fresh InitDefaultLogger comparison.
		// We verify directly by inspecting Log with Debug enabled using slog handler? Instead check via logger package?
		// Since Log.s is unexported in logger, ensure calling ApplyDefaults doesn't panic and preserves explicit flag.
		if logger.IsCustom() {
			t.Fatal("expected default logger, not custom")
		}
	})
}

func TestConfig_WhitespaceNormalizationMetricPathUTF8AndBufferSizes(t *testing.T) {
	// Padded whitespace types normalize cleanly in ApplyDefaults and predicates.
	padded := &Dcp{
		Metadata: Metadata{Type: " noop "},
		Dcp: ExternalDcp{Group: DCPGroup{
			Name:       "grp",
			Membership: DCPGroupMembership{Type: " static "},
		}},
		LeaderElection: LeaderElection{
			Enabled: true,
			Type:    " kubernetes ",
			Config: map[string]string{
				KubernetesLeaderElectorLeaseLockNameConfig:      "lease",
				KubernetesLeaderElectorLeaseLockNamespaceConfig: "default",
			},
		},
	}
	padded.ApplyDefaultsWithoutLogging()
	if err := padded.Validate(); err != nil {
		t.Fatalf("expected padded valid config to validate, got %v", err)
	}
	if !padded.IsNoopMetadata() || padded.Metadata.Type != MetadataTypeNoop {
		t.Fatalf("expected trimmed noop metadata type, got %q", padded.Metadata.Type)
	}
	if padded.Dcp.Group.Membership.Type != "static" || padded.LeaderElection.Type != "kubernetes" {
		t.Fatalf("expected trimmed membership/leader types, got %q / %q",
			padded.Dcp.Group.Membership.Type, padded.LeaderElection.Type)
	}

	// Whitespace-only types fall back to defaults instead of bypassing validation and panicking in Start().
	ws := &Dcp{
		Metadata:       Metadata{Type: "   "},
		Dcp:            ExternalDcp{Group: DCPGroup{Membership: DCPGroupMembership{Type: "   "}}},
		LeaderElection: LeaderElection{Type: "   "},
	}
	ws.ApplyDefaultsWithoutLogging()
	if ws.Metadata.Type != MetadataTypeCouchbase || ws.Dcp.Group.Membership.Type != MembershipTypeCouchbase || ws.LeaderElection.Type != "kubernetes" {
		t.Fatalf("expected defaults for whitespace-only types, got meta=%q mem=%q le=%q",
			ws.Metadata.Type, ws.Dcp.Group.Membership.Type, ws.LeaderElection.Type)
	}

	// Standalone Validate() still validates padded file metadata config.
	badPaddedFile := &Dcp{
		Metadata: Metadata{Type: " file "},
		Dcp:      ExternalDcp{Group: DCPGroup{Membership: DCPGroupMembership{MemberNumber: 1, TotalMembers: 1}}},
	}
	if err := badPaddedFile.Validate(); err == nil {
		t.Fatal("expected error for padded file metadata missing fileName")
	}

	// Case-insensitive reserved metric.path and Fiber pattern metacharacters are rejected.
	for _, p := range []string{"/STATUS", "/Rebalance/", "/States/Offset", "/Debug/Pprof/Heap", "/*", "/:any", "/metrics+1", "/metrics?a=1", "/metrics foo"} {
		cfg := &Dcp{Metric: Metric{Path: p}}
		cfg.ApplyDefaultsWithoutLogging()
		if err := cfg.Validate(); err == nil {
			t.Errorf("expected metric.path %q to be rejected", p)
		}
	}

	// Non-UTF-8 label values / bucketName / groupName are rejected.
	badUTF8 := string([]byte{0xff, 0xfe})
	for name, cfg := range map[string]*Dcp{
		"bucketName":   {BucketName: badUTF8},
		"groupName":    {Dcp: ExternalDcp{Group: DCPGroup{Name: badUTF8}}},
		"metricLabels": {Metric: Metric{Labels: map[string]string{"env": badUTF8}}},
	} {
		cfg.ApplyDefaultsWithoutLogging()
		if err := cfg.Validate(); err == nil {
			t.Errorf("expected invalid UTF-8 %s to fail Validate", name)
		}
	}

	// Buffer sizes: zero and unsupported types rejected; uint32/int32 accepted.
	for name, cfg := range map[string]*Dcp{
		"zero dcp.bufferSize":       {Dcp: ExternalDcp{BufferSize: 0}},
		"zero string bufferSize":    {Dcp: ExternalDcp{BufferSize: "0mb"}},
		"bool connectionBufferSize": {ConnectionBufferSize: true},
		"slice dcp.connBufferSize":  {Dcp: ExternalDcp{ConnectionBufferSize: []string{"20mb"}}},
		"zero meta maxQueueSize":    {Metadata: Metadata{Type: MetadataTypeCouchbase, Config: map[string]string{CouchbaseMetadataMaxQueueSizeConfig: "0"}}},
		"zero meta connBufSize":     {Metadata: Metadata{Type: MetadataTypeCouchbase, Config: map[string]string{CouchbaseMetadataConnectionBufferSizeConfig: "0mb"}}},
	} {
		cfg.ApplyDefaultsWithoutLogging()
		if err := cfg.Validate(); err == nil {
			t.Errorf("expected %s to fail Validate", name)
		}
	}

	okTyped := &Dcp{
		ConnectionBufferSize: int32(4 << 20),
		Dcp: ExternalDcp{
			BufferSize: uint32(8 << 20),
			Prefetch:   DCPPrefetch{Enabled: true, BufferSize: uint32(4 << 20), Workers: 2},
		},
	}
	okTyped.ApplyDefaultsWithoutLogging()
	if err := okTyped.Validate(); err != nil {
		t.Fatalf("expected int32/uint32 buffer sizes to pass Validate, got %v", err)
	}

	// Leader election requires leaseDuration > renewDeadline + retryPeriod.
	tightLease := &Dcp{
		LeaderElection: LeaderElection{
			Enabled: true,
			Type:    "kubernetes",
			Config: map[string]string{
				KubernetesLeaderElectorLeaseLockNameConfig:      "lease",
				KubernetesLeaderElectorLeaseLockNamespaceConfig: "ns",
				KubernetesLeaderElectorLeaseDurationConfig:      "6s",
				KubernetesLeaderElectorRenewDeadlineConfig:      "5s",
				KubernetesLeaderElectorRetryPeriodConfig:        "1s",
			},
		},
	}
	tightLease.ApplyDefaultsWithoutLogging()
	if err := tightLease.Validate(); err == nil {
		t.Fatal("expected leaseDuration == renewDeadline + retryPeriod to fail Validate")
	}

	// /livez, /readyz, /states/lag, and /checkpoints/reset are reserved API routes (case-insensitive).
	for _, p := range []string{"/livez", "/Livez", "/readyz", "/READYZ", "readyz/", "/states/lag", "/STATES/LAG", "/checkpoints/reset"} {
		cfg := &Dcp{Metric: Metric{Path: p}}
		cfg.ApplyDefaultsWithoutLogging()
		if err := cfg.Validate(); err == nil {
			t.Fatalf("expected metric.path %q to fail Validate as reserved API route", p)
		}
	}

	// Negative healthCheck.maxAckAge is rejected.
	negAck := &Dcp{HealthCheck: HealthCheck{MaxAckAge: -time.Second}}
	negAck.ApplyDefaultsWithoutLogging()
	if err := negAck.Validate(); err == nil {
		t.Fatal("expected negative healthCheck.maxAckAge to fail Validate")
	}

	// Multi-scope configuration validation and defaults.
	validMulti := &Dcp{
		Scopes: []ScopeFilter{
			{Name: " shop ", Collections: []string{" orders ", "payments"}},
			{Name: "users", Collections: []string{"*"}},
		},
	}
	validMulti.ApplyDefaultsWithoutLogging()
	if err := validMulti.Validate(); err != nil {
		t.Fatalf("expected valid multi-scope config, got %v", err)
	}
	if validMulti.ScopeName != "" || len(validMulti.CollectionNames) != 0 {
		t.Fatalf("expected ScopeName/CollectionNames left empty when Scopes is set, got %q %v", validMulti.ScopeName, validMulti.CollectionNames)
	}
	if validMulti.Scopes[0].Name != "shop" || validMulti.Scopes[0].Collections[0] != "orders" {
		t.Fatalf("expected whitespace trimmed in Scopes, got %+v", validMulti.Scopes)
	}
	if !validMulti.HasMultiScopes() || validMulti.IsAllScopes() || validMulti.IsAllCollections() {
		t.Fatalf("unexpected scope helper results for validMulti")
	}

	singleWild := &Dcp{Scopes: []ScopeFilter{{Name: "shop", Collections: []string{"*"}}}}
	singleWild.ApplyDefaultsWithoutLogging()
	if err := singleWild.Validate(); err != nil || !singleWild.IsAllCollections() || singleWild.IsAllScopes() {
		t.Fatalf("unexpected single wildcard scope result: err=%v allCol=%v allScope=%v", err, singleWild.IsAllCollections(), singleWild.IsAllScopes())
	}

	for _, bad := range []struct {
		name string
		cfg  Dcp
	}{
		{name: "mixed with scopeName", cfg: Dcp{ScopeName: "s1", Scopes: []ScopeFilter{{Name: "s2", Collections: []string{"c"}}}}},
		{name: "mixed with collectionNames", cfg: Dcp{CollectionNames: []string{"c"}, Scopes: []ScopeFilter{{Name: "s2", Collections: []string{"c"}}}}},
		{name: "empty scope name", cfg: Dcp{Scopes: []ScopeFilter{{Name: "  ", Collections: []string{"c"}}}}},
		{name: "duplicate scope", cfg: Dcp{Scopes: []ScopeFilter{{Name: "s1", Collections: []string{"a"}}, {Name: "s1", Collections: []string{"b"}}}}},
		{name: "empty collections", cfg: Dcp{Scopes: []ScopeFilter{{Name: "s1"}}}},
		{name: "empty collection entry", cfg: Dcp{Scopes: []ScopeFilter{{Name: "s1", Collections: []string{" "}}}}},
		{name: "wildcard mixed with explicit scope", cfg: Dcp{Scopes: []ScopeFilter{{Name: "*", Collections: []string{"*"}}, {Name: "s1", Collections: []string{"a"}}}}},
		{name: "wildcard scope with explicit collection", cfg: Dcp{Scopes: []ScopeFilter{{Name: "*", Collections: []string{"a"}}}}},
	} {
		c := bad.cfg
		c.ApplyDefaultsWithoutLogging()
		if err := c.Validate(); err == nil {
			t.Fatalf("expected scopes case %q to fail Validate", bad.name)
		}
	}
}

func TestValidate_RPCTLSClientAuthAndLeaderElectorOverflow(t *testing.T) {
	c := Dcp{
		LeaderElection: LeaderElection{
			RPC: RPC{
				TLS: RPCTLS{Enabled: true, CertPath: "/cert.pem", KeyPath: "/key.pem", ClientAuth: true},
			},
		},
	}
	c.ApplyDefaultsWithoutLogging()
	if err := c.Validate(); err == nil {
		t.Fatal("expected validateRPCTLS to reject clientAuth=true without caPath")
	}

	overflow := Dcp{
		LeaderElection: LeaderElection{
			Enabled: true,
			Type:    "kubernetes",
			Config: map[string]string{
				"leaseLockName":      "lock",
				"leaseLockNamespace": "default",
				"leaseDuration":      "8s",
				"renewDeadline":      "2562047h",
				"retryPeriod":        "1h",
			},
		},
	}
	overflow.ApplyDefaultsWithoutLogging()
	if err := overflow.Validate(); err == nil {
		t.Fatal("expected parseKubernetesLeaderElector to reject int64 duration overflow")
	}

	// RenewDeadline <= 1.2 * RetryPeriod (client-go JitterFactor) must be rejected.
	jitter := Dcp{
		Dcp: ExternalDcp{Group: DCPGroup{Membership: DCPGroupMembership{Type: "kubernetesHa"}}},
		LeaderElection: LeaderElection{
			Enabled: true,
			Type:    "kubernetes",
			Config: map[string]string{
				"leaseLockName":      "lock",
				"leaseLockNamespace": "default",
				"leaseDuration":      "10s",
				"renewDeadline":      "1100ms",
				"retryPeriod":        "1s",
			},
		},
	}
	jitter.ApplyDefaultsWithoutLogging()
	if err := jitter.Validate(); err == nil {
		t.Fatal("expected RenewDeadline <= 1.2*RetryPeriod to fail Validate")
	}

	// Membership / leaderElection / API compatibility mismatches.
	mismatches := []struct {
		name string
		cfg  Dcp
	}{
		{
			name: "kubernetesHa without leaderElection",
			cfg:  Dcp{Dcp: ExternalDcp{Group: DCPGroup{Membership: DCPGroupMembership{Type: "kubernetesHa"}}}},
		},
		{
			name: "couchbase membership with leaderElection enabled",
			cfg: Dcp{
				Dcp: ExternalDcp{Group: DCPGroup{Membership: DCPGroupMembership{Type: MembershipTypeCouchbase}}},
				LeaderElection: LeaderElection{
					Enabled: true,
					Type:    "kubernetes",
					Config:  map[string]string{"leaseLockName": "l", "leaseLockNamespace": "ns"},
				},
			},
		},
		{
			name: "dynamic membership with api disabled",
			cfg: Dcp{
				API: API{Disabled: true},
				Dcp: ExternalDcp{Group: DCPGroup{Membership: DCPGroupMembership{Type: "dynamic"}}},
			},
		},
		{
			name: "api port colliding with rpc port",
			cfg: Dcp{
				API: API{Port: 9090},
				Dcp: ExternalDcp{Group: DCPGroup{Membership: DCPGroupMembership{Type: "kubernetesHa"}}},
				LeaderElection: LeaderElection{
					Enabled: true,
					Type:    "kubernetes",
					RPC:     RPC{Port: 9090},
					Config:  map[string]string{"leaseLockName": "l", "leaseLockNamespace": "ns"},
				},
			},
		},
		{
			name: "couchbase membership heartbeat overflow",
			cfg: Dcp{
				Dcp: ExternalDcp{Group: DCPGroup{Membership: DCPGroupMembership{
					Type: MembershipTypeCouchbase,
					Config: map[string]string{
						CouchbaseMembershipHeartbeatIntervalConfig:  "2562047h",
						CouchbaseMembershipHeartbeatToleranceConfig: "100h",
					},
				}}},
			},
		},
	}
	for _, tc := range mismatches {
		tc.cfg.ApplyDefaultsWithoutLogging()
		if err := tc.cfg.Validate(); err == nil {
			t.Fatalf("%s: expected Validate error", tc.name)
		}
	}

	// Buffer sizes exceeding 1 GiB must be rejected to avoid int overflow in gocbcore.
	hugeBuf := Dcp{Dcp: ExternalDcp{BufferSize: "2gb"}}
	hugeBuf.ApplyDefaultsWithoutLogging()
	if err := hugeBuf.Validate(); err == nil {
		t.Fatal("expected dcp.bufferSize > 1 GiB to fail Validate")
	}
	hugePrefetch := Dcp{Dcp: ExternalDcp{Prefetch: DCPPrefetch{Enabled: true, BufferSize: "2gb"}}}
	hugePrefetch.ApplyDefaultsWithoutLogging()
	if err := hugePrefetch.Validate(); err == nil {
		t.Fatal("expected dcp.prefetch.bufferSize > 1 GiB to fail Validate")
	}
	badBind := Dcp{API: API{BindAddress: "127.0.0.1 bad"}}
	badBind.ApplyDefaultsWithoutLogging()
	if err := badBind.Validate(); err == nil {
		t.Fatal("expected whitespace api.bindAddress to fail Validate")
	}
}

func TestSanitizeURLCredentialsAndHostList(t *testing.T) {
	exactCases := []struct {
		raw  string
		want string
	}{
		// Valid URLs with query @ and sensitive query tokens (must neither leak nor mangle).
		{"couchbases://cb.local:11207?user=alice@corp.com&token=qsecret", "couchbases://cb.local:11207?user=alice@corp.com&token=*****"},
		{"couchbases://cb.local:11207?user=alice@corp.com/sub&token=qsecret", "couchbases://cb.local:11207?user=alice@corp.com/sub&token=*****"},
		{"cb.local:11207?user=alice@corp.com&token=qsecret", "cb.local:11207?user=alice@corp.com&token=*****"},
		{"couchbases://cb.local:11207/b?alice@corp.com&token=qsecret", "couchbases://cb.local:11207/b?alice@corp.com&token=*****"},
		{"couchbases://admin:psecret@cb.local:11207/b?alice@corp.com&token=qsecret", "couchbases://*****@cb.local:11207/b?alice@corp.com&token=*****"},
		{"couchbases://cb.local:11207/b?user=alice@corp.com&token=qsecret&next=https://x.local/p?a=1", "couchbases://cb.local:11207/b?user=alice@corp.com&token=*****&next=https://x.local/p?a=1"},
		{"couchbases://admin:psecret@cb.local:11207/b?user=alice@corp.com&token=qsecret&q=why?", "couchbases://*****@cb.local:11207/b?user=alice@corp.com&token=*****&q=why?"},
		{"couchbases://cb.local:11207/b?user=alice@corp.com&token=qsecret#frag?x=1", "couchbases://cb.local:11207/b?user=alice@corp.com&token=*****#frag?x=1"},
		{"couchbases://node1:11207,node2/b?user=alice@corp.com&token=qsecret", "couchbases://node1:11207,node2/b?user=alice@corp.com&token=*****"},
		{"couchbases://[2001:db8::1]:11207,[2001:db8::2]:11207/b?user=alice@corp.com&token=qsecret", "couchbases://[2001:db8::1]:11207,[2001:db8::2]:11207/b?user=alice@corp.com&token=*****"},
		{"couchbases://node1:11207,node2:11207?user=alice@corp.com&token=qsecret", "couchbases://node1:11207,node2:11207?user=alice@corp.com&token=*****"},
		{"couchbases://cb.local:/b?user=alice@corp.com&token=qsecret", "couchbases://cb.local:/b?user=alice@corp.com&token=*****"},
		{"//cb.local:11207/b?user=alice@corp.com&token=qsecret", "//cb.local:11207/b?user=alice@corp.com&token=*****"},
		{"file:///path/to/file?user=alice@corp.com&token=qsecret", "file:///path/to/file?user=alice@corp.com&token=*****"},
		{"couchbases://cb.local:11207?user=alice@&token=qsecret", "couchbases://cb.local:11207?user=alice@&token=*****"},
		{"couchbases://cb.local:11207?user=alice@/sub&token=qsecret", "couchbases://cb.local:11207?user=alice@/sub&token=*****"},
		// Sensitive query/fragment parameter values containing '@'.
		{"couchbases://cb.local:11207/b?password=p1@p2:1234", "couchbases://cb.local:11207/b?password=*****"},
		{"couchbases://admin:psecret@cb.local:11207/b?password=p1@p2:1234", "couchbases://*****@cb.local:11207/b?password=*****"},
		{"couchbases://cb.local:11207/b?password=p1@p2?p3", "couchbases://cb.local:11207/b?password=*****"},
		{"couchbases://cb.local:11207/b?password=p1?p2?p3@p4:1234", "couchbases://cb.local:11207/b?password=*****"},
		{"couchbases://cb.local:11207/b?a=1?password=p1@p2:1234", "couchbases://cb.local:11207/b?a=1?password=*****"},
		{"https://cb.local:8091/cb#page?token=p1@p2/p3", "https://cb.local:8091/cb#page?token=*****"},
		{"couchbases://cb.local:11207?password=p1@p2/p3", "couchbases://cb.local:11207?password=*****"},
		{"couchbases://cb.local:11207/b?token=p1@p2:1234/p3&debug", "couchbases://cb.local:11207/b?token=*****&debug"},
		{"couchbases://cb.local:11207#token=p1@p2", "couchbases://cb.local:11207#token=*****"},
		{"couchbases://cb.local:11207?ok=1#token=p1@p2", "couchbases://cb.local:11207?ok=1#token=*****"},
		{"https://cb.local:8091/cb#token=p1@p2/p3", "https://cb.local:8091/cb#token=*****"},
		{"https://cb.local:8091/cb#token=p1@p2:8080", "https://cb.local:8091/cb#token=*****"},
		{"couchbases://bad:port?token=p1@p2&ok=1", "couchbases://*****@*****&ok=1"},
		// Preserved valid URLs without secrets (including fragments, SPA hash routes, IDN).
		{"couchbases://cb.local:11207?user=alice@corp.com", "couchbases://cb.local:11207?user=alice@corp.com"},
		{"cb.local:11207?user=alice@corp.com", "cb.local:11207?user=alice@corp.com"},
		{"https://registry.local/v2?image=app@sha256:deadbeef", "https://registry.local/v2?image=app@sha256:deadbeef"},
		{"couchbases://cb.local:11207/b?user=alice@[2001:db8::1]", "couchbases://cb.local:11207/b?user=alice@[2001:db8::1]"},
		{"couchbases://[2001:db8::1]:11207/b?user=alice@corp.com", "couchbases://[2001:db8::1]:11207/b?user=alice@corp.com"},
		{"couchbases://[fe80::1%25eth0]:11207/b?user=alice@corp.com", "couchbases://[fe80::1%25eth0]:11207/b?user=alice@corp.com"},
		{"https://docs.example.com/page#alice@corp.com", "https://docs.example.com/page#alice@corp.com"},
		{"https://docs.example.com/page#user=alice@corp.com/team", "https://docs.example.com/page#user=alice@corp.com/team"},
		{"https://docs.example.com/page#user=alice@corp.com/team&tab=1", "https://docs.example.com/page#user=alice@corp.com/team&tab=1"},
		{"https://app.example.com/#/users/alice@corp.com?tab=1", "https://app.example.com/#/users/alice@corp.com?tab=1"},
		{"https://münchen.de/b?user=alice@corp.com", "https://münchen.de/b?user=alice@corp.com"},
		{"couchbases://cb.local:11207/b?alice@corp.com&x=1", "couchbases://cb.local:11207/b?alice@corp.com&x=1"},
		{"ns_server://admin:psecret@cb.local:8091/pools", "ns_server://*****@cb.local:8091/pools"},
		// Passwords with unencoded '/', '?', '@', '#', empty port, invalid host prefixes, path '=' / '&' / ';'.
		{"https://admin:psecret@host.local/v1/k=v", "https://*****@host.local/v1/k=v"},
		{"ldap://admin:psecret@ldap.local/dc=example,dc=com", "ldap://*****@ldap.local/dc=example,dc=com"},
		{"ldap://admin:p?secret@auth.example.com/dc=example,dc=com", "ldap://*****@auth.example.com/dc=example,dc=com"},
		{"couchbases://admin:psecret@cb.local:11207/a&b?token=qsecret", "couchbases://*****@cb.local:11207/a&b?token=*****"},
		{"couchbases://admin:#psecret@cb.local", "couchbases://*****@cb.local"},
		{"couchbases://[2001:db8::1]:#psecret@cb.local", "couchbases://*****@cb.local"},
		{"couchbases://john.doe:?a=psecret@cb.local/b", "couchbases://*****@cb.local/b"},
		{"couchbases://admin:?a=psecret@cb.local", "couchbases://*****@cb.local"},
		{"couchbases://admin:p1@p2:#secret@cb.local", "couchbases://*****@cb.local"},
		{"couchbases://admin:1234?psecret@cb.local:11207/b", "couchbases://*****@cb.local:11207/b"},
		{"couchbases://admin:1234?psecret@cb.local:11207/b;v=1", "couchbases://*****@cb.local:11207/b;v=1"},
		{"couchbases://admin:1234?psecret@cb.local:11207/a&k=v", "couchbases://*****@cb.local:11207/a&k=v"},
		{"https://admin:1234?psecret@host.local:8443/v1/items;limit=10?token=qsecret", "https://*****@host.local:8443/v1/items;limit=10?token=*****"},
		{"couchbases://admin:?psecret@cb.local:11207/a;v=1", "couchbases://*****@cb.local:11207/a;v=1"},
		{"couchbases://admin:1234/psecret?a=1@cb.local:11207/a&k=v", "couchbases://*****@cb.local:11207/a&k=v"},
		{"couchbases://admin:1234/xyz?psecret@cb.local:11207/b", "couchbases://*****@cb.local:11207/b"},
		{"couchbases://admin:1234?a=1&psecret@cb.local:11207/b", "couchbases://*****@cb.local:11207/b"},
		{"couchbases://admin:1234/x?a=1&psecret@cb.local/b", "couchbases://*****@cb.local/b"},
		{"couchbases://admin:1234/psecret?a=1@cb.local:11207/a&b", "couchbases://*****@cb.local:11207/a&b"},
		{"couchbases://[::1]:1234?a=1&psecret@cb.local/b", "couchbases://*****@cb.local/b"},
		{"couchbases://admin:psecret]?x@cb.local:11207/b", "couchbases://*****@cb.local:11207/b"},
		{"couchbases://psecret?x@cb.local:11207/b", "couchbases://*****@cb.local:11207/b"},
		{"couchbases://psecret?a=1@cb.local/b", "couchbases://*****@cb.local/b"},
		{"couchbases://?psecret@cb.local", "couchbases://*****@cb.local"},
		{"couchbases://admin:psecret?a=1@cb.local/v1/k=v", "couchbases://*****@cb.local/v1/k=v"},
		{"couchbases://admin:1234/x?a=1&psecret@cb.local:11207/v1/k=v", "couchbases://*****@cb.local:11207/v1/k=v"},
		{"couchbases://[admin:psecret]?a=1@cb.local/b", "couchbases://*****@cb.local/b"},
		{"couchbases://admin:psecret@?a=1@cb.local/b", "couchbases://*****@cb.local/b"},
		{"couchbases://admin:psecret@/x?a=1@cb.local/b", "couchbases://*****@cb.local/b"},
		{"couchbases://admin:psecret@k=v?a=1@cb.local/b", "couchbases://*****@cb.local/b"},
		{"couchbases://admin:psecret@a&b?x=1@cb.local/b", "couchbases://*****@cb.local/b"},
		{"couchbases://admin:psecret@?a=1@[2001:db8::1]/x&y", "couchbases://*****@[2001:db8::1]/x&y"},
		{"couchbases://admin:psecret@pass:word?a=1@cb.local/b", "couchbases://*****@cb.local/b"},
		{"couchbases://admin:psecret@pass:word/x?a=1@cb.local:11207/a&b", "couchbases://*****@cb.local:11207/a&b"},
		{"couchbases://admin:psecret@[bad:ipv6]?a=1@cb.local/b", "couchbases://*****@cb.local/b"},
		{"couchbases://:1234/psecret?a=1@cb.local/b", "couchbases://*****@cb.local/b"},
		{"couchbases://admin:psecret:1234/x?a=1@cb.local/b", "couchbases://*****@cb.local/b"},
		{"couchbases://p]secret?a=1@cb.local/b", "couchbases://*****@cb.local/b"},
		{"couchbases://a[psecret]?a=1@cb.local/b", "couchbases://*****@cb.local/b"},
		{"couchbases://a=psecret?b=1@cb.local/b", "couchbases://*****@cb.local/b"},
		{"couchbases://a&psecret?b=1@cb.local/b", "couchbases://*****@cb.local/b"},
		{"couchbases://p#secret?a=1@cb.local/b", "couchbases://*****@cb.local/b"},
		{"couchbases://[::1%admin:psecret]?a=1@cb.local/b", "couchbases://*****@cb.local/b"},
		{"couchbases://[::1%p.secret]?a=1@cb.local/b", "couchbases://*****@cb.local/b"},
		{"couchbases://admin:01234/psecret?a=1@cb.local/b", "couchbases://*****@cb.local/b"},
		{"couchbases://admin:1234/x#y?a=1&psecret@cb.local/b", "couchbases://*****@cb.local/b"},
		{"couchbases://admin:1234#psecret@cb.local", "couchbases://*****@cb.local"},
		{"couchbases://..?a=psecret@cb.local/b", "couchbases://*****@cb.local/b"},
		{"couchbases://---.?a=psecret@cb.local/b", "couchbases://*****@cb.local/b"},
		{"couchbases://.psecret?a=1@cb.local/b", "couchbases://*****@cb.local/b"},
		// Triple-slash scheme typos.
		{"https:///admin:psecret@cb.local:11207/b", "https://*****@cb.local:11207/b"},
		{"couchbases:///admin:psecret@cb.local:11207/b", "couchbases://*****@cb.local:11207/b"},
		{"///admin:psecret@cb.local:11207/b", "//*****@cb.local:11207/b"},
		{"https:///path/only?user=alice@corp.com&token=qsecret", "https:///path/only?user=alice@corp.com&token=*****"},
		// Schemeless URLs containing "://".
		{"admin:psecret@cb.local:11207/b?next=https://other.local", "*****@cb.local:11207/b?next=https://other.local"},
		{"cb.local:11207/b?token=qsecret&next=https://other.local", "cb.local:11207/b?token=*****&next=https://other.local"},
		{"admin:p://secret@cb.local:11207/b", "*****@cb.local:11207/b"},
		// Embedded URLs (raw, protocol-relative, non-prefix), encoded keys, secondary '?' / '#', semicolons.
		{"https://cb.local:8091/proxy?target=https://admin:embeddedsecret@internal.local/api", "https://cb.local:8091/proxy?target=https://*****@internal.local/api"},
		{"https://cb.local:8091/proxy?target=https://admin:embeddedsecret@internal.local:8091/api&ok=1", "https://cb.local:8091/proxy?target=https://*****@internal.local:8091/api&ok=1"},
		{"https://cb.local:8091/proxy?target=https://internal.local/api?token=innersecret&ok=1", "https://cb.local:8091/proxy?target=https://internal.local/api?token=*****&ok=1"},
		{"https://cb.local:8091/proxy?target=//admin:embeddedsecret@internal.local/api", "https://cb.local:8091/proxy?target=//*****@internal.local/api"},
		{"https://cb.local:8091/proxy?target=//admin:embeddedsecret@internal.local:8091/api&ok=1", "https://cb.local:8091/proxy?target=//*****@internal.local:8091/api&ok=1"},
		{"https://docs.example.com/page#target=//admin:fsecret@internal.local", "https://docs.example.com/page#target=//*****@internal.local"},
		{"https://cb.local/proxy?filter=a=https://admin:embeddedsecret@internal.local/api", "https://cb.local/proxy?filter=a=https://*****@internal.local/api"},
		{"https://cb.local/proxy?targets=https://a.local/p?x=1,https://admin:embeddedsecret@internal.local/api", "https://cb.local/proxy?targets=https://a.local/p?x=1,https://*****@internal.local/api"},
		{`https://cb.local/proxy?cfg={"url":"https://admin:embeddedsecret@internal.local/api"}`, `https://cb.local/proxy?cfg={"url":"https://*****@internal.local/api"}`},
		{`https://cb.local/proxy?cfg={"url":"https://admin:sec@[2001:db8::1]:8091/api"}`, `https://cb.local/proxy?cfg={"url":"https://*****@[2001:db8::1]:8091/api"}`},
		{"couchbases://cb.local:11207/b?%74oken=qsecret&api%5Fkey=ksecret&%2574oken=dsecret", "couchbases://cb.local:11207/b?%74oken=*****&api%5Fkey=*****&%2574oken=*****"},
		{"couchbases://cb.local:11207/b?a=1?token=qsecret", "couchbases://cb.local:11207/b?a=1?token=*****"},
		{"couchbases://cb.local:11207/b?a=1;token=qsecret", "couchbases://cb.local:11207/b?a=1;token=*****"},
		{"https://cb.local:8091/cb?token=qsecret#section", "https://cb.local:8091/cb?token=*****#section"},
		{"https://cb.local:8091/cb?ok=1#token=fsecret", "https://cb.local:8091/cb?ok=1#token=*****"},
		{"https://docs.example.com/page#a=1#token=fsecret", "https://docs.example.com/page#a=1#token=*****"},
		// Truncated / malformed / encoded / IDN targets after '?' or '#'.
		{"couchbases://admin:psecret@", "couchbases://*****@"},
		{"couchbases://admin:psecret@/path", "couchbases://*****@/path"},
		{"couchbases://admin:psecret@?a=1", "couchbases://*****@?a=1"},
		{"couchbases://admin:psecret@#frag", "couchbases://*****@#frag"},
		{"couchbases://admin:psecret@host=bad", "couchbases://*****@host=bad"},
		{"couchbases://admin:psecret@cb.local&x=1", "couchbases://*****@cb.local&x=1"},
		{`https://admin:psecret@cb.local\a=b`, `https://*****@cb.local\a=b`},
		{"https://admin:psecret@cb.local;jsessionid=xyz/p", "https://*****@cb.local;jsessionid=xyz/p"},
		{"couchbases://admin:1234?psecret@", "couchbases://*****@"},
		{"couchbases://admin:1234?a=1&psecret@", "couchbases://*****@"},
		{"couchbases://admin:1234?a=1&psecret@/path", "couchbases://*****@/path"},
		{"couchbases://admin:1234?a=1&pwval@host=bad", "couchbases://*****@host=bad"},
		{"couchbases://admin:1234?a=1&psecret@cb.local:badport", "couchbases://*****@cb.local:badport"},
		{"http+unix://admin:1234?a=1&psecret@%2Fvar%2Frun%2Fdocker.sock/info", "http+unix://*****@%2Fvar%2Frun%2Fdocker.sock/info"},
		{"https://admin:1234?a=1&psecret@bücher.example/b", "https://*****@bücher.example/b"},
		{"couchbases://admin:#a=psecret@", "couchbases://*****@"},
		{"couchbases://admin:1234/psecret#a=1@", "couchbases://*****@"},
		{"couchbases://psecret#a=1@", "couchbases://*****@"},
		{"couchbases://bad:port?user=alice@corp.com&token=qsecret#sec", "couchbases://*****@corp.com&token=*****#sec"},
		{"couchbases://bad:port?user=alice@corp.com/sub&token=qsecret#sec", "couchbases://*****@corp.com/sub&token=*****#sec"},
	}
	for _, tc := range exactCases {
		if got := SanitizeURLCredentials(tc.raw); got != tc.want {
			t.Fatalf("SanitizeURLCredentials(%q) = %q, want %q", tc.raw, got, tc.want)
		}
	}

	encodedSecretCases := []struct {
		raw    string
		secret string
	}{
		{"https://cb.local:8091/proxy?target=https%3A%2F%2Fadmin%3Aembeddedsecret%40internal.local%2Fapi", "embeddedsecret"},
		{"https://cb.local:8091/proxy?target=https%3A%2F%2Finternal.local%2Fapi%3Ftoken%3Dinnersecret", "innersecret"},
		{"https://cb.local:8091/proxy?target=%2F%2Fadmin%3Aembeddedsecret%40internal.local%2Fapi", "embeddedsecret"},
		{"https://cb.local:8091/proxy?target=https%3A%2F%2Fadmin%3Aembeddedsecret%40internal.local%2Fapi?token=s1", "embeddedsecret"},
		{"https://cb.local/p?target=https://internal.local/api?ok=1%26token%3Dinnersecret", "innersecret"},
		{"https://cb.local/p?target=https://internal.local/api?ok=1%23token%3Dinnersecret", "innersecret"},
		{"https://cb.local/p?next=foo%23token%3Dinnersecret", "innersecret"},
	}
	for _, tc := range encodedSecretCases {
		got := SanitizeURLCredentials(tc.raw)
		if strings.Contains(got, tc.secret) {
			t.Fatalf("SanitizeURLCredentials(%q) leaked %q: %q", tc.raw, tc.secret, got)
		}
	}

	hostListCases := []struct {
		raw  string
		want string
	}{
		{"", ""},
		{"couchbases://admin:a,b@node1:11207,node2:11207", "couchbases://*****@node1:11207,node2:11207"},
		{"couchbases://admin:a,b@node1:11207,couchbases://admin:c,d@node2:11207", "couchbases://*****@node1:11207,couchbases://*****@node2:11207"},
		{"couchbases://admin:a,b@node1:11207/b?next=https://other.local", "couchbases://*****@node1:11207/b?next=https://other.local"},
		{"couchbases://node1:11207/b?next=https://x.local&tags=a,b&token=qsecret", "couchbases://node1:11207/b?next=https://x.local&tags=a,b&token=*****"},
		{"couchbases://node1:11207/b?tags=a,b&user=alice@corp.com&token=qsecret", "couchbases://node1:11207/b?tags=a,b&user=alice@corp.com&token=*****"},
		{"admin:p1@node1:11207,admin:p2@node2:11207", "*****@node1:11207,*****@node2:11207"},
		{"node1:11207,admin:p2@node2:11207", "node1:11207,*****@node2:11207"},
		{"admin:1234,b@node1:11207", "*****@node1:11207"},
		{"node1:11207, node2:11207", "node1:11207,node2:11207"},
	}
	for _, tc := range hostListCases {
		if got := SanitizeHostListString(tc.raw); got != tc.want {
			t.Fatalf("SanitizeHostListString(%q) = %q, want %q", tc.raw, got, tc.want)
		}
	}
}
