package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/couchbase/gocbcore/v10"
)

const (
	DefaultScopeName                                = "_default"
	DefaultCollectionName                           = "_default"
	WildcardScopeName                               = "*"
	WildcardCollectionName                          = "*"
	FileMetadataFileNameConfig                      = "fileName"
	MetadataTypeCouchbase                           = "couchbase"
	MetadataTypeFile                                = "file"
	MetadataTypeNoop                                = "noop"
	MembershipTypeCouchbase                         = "couchbase"
	CouchbaseMetadataHostsConfig                    = "hosts"
	CouchbaseMetadataUsernameConfig                 = "username"
	CouchbaseMetadataPasswordConfig                 = "password"
	CouchbaseMetadataBucketConfig                   = "bucket"
	CouchbaseMetadataScopeConfig                    = "scope"
	CouchbaseMetadataCollectionConfig               = "collection"
	CouchbaseMetadataMaxQueueSizeConfig             = "maxQueueSize"
	CouchbaseMetadataConnectionBufferSizeConfig     = "connectionBufferSize"
	CouchbaseMetadataConnectionTimeoutConfig        = "connectionTimeout"
	CouchbaseMetadataSecureConnectionConfig         = "secureConnection"
	CouchbaseMetadataRootCAPathConfig               = "rootCAPath"
	CouchbaseMetadataMaxConcurrencyConfig           = "maxConcurrency"
	CheckpointTypeAuto                              = "auto"
	CheckpointAutoResetEarliest                     = "earliest"
	CheckpointAutoResetLatest                       = "latest"
	CheckpointAutoResetTimestamp                    = "timestamp"
	CheckpointAutoResetOffsets                      = "offsets"
	CouchbaseMembershipExpirySecondsConfig          = "expirySeconds"
	CouchbaseMembershipHeartbeatIntervalConfig      = "heartbeatInterval"
	CouchbaseMembershipHeartbeatToleranceConfig     = "heartbeatToleranceDuration"
	CouchbaseMembershipMonitorIntervalConfig        = "monitorInterval"
	CouchbaseMembershipWatchIntervalConfig          = "watchInterval"
	CouchbaseMembershipTimeoutConfig                = "timeout"
	KubernetesLeaderElectorLeaseLockNameConfig      = "leaseLockName"
	KubernetesLeaderElectorLeaseLockNamespaceConfig = "leaseLockNamespace"
	KubernetesLeaderElectorLeaseDurationConfig      = "leaseDuration"
	KubernetesLeaderElectorRenewDeadlineConfig      = "renewDeadline"
	KubernetesLeaderElectorRetryPeriodConfig        = "retryPeriod"
	DcpPriorityLow                                  = "low"
	DcpPriorityMedium                               = "medium"
	DcpPriorityHigh                                 = "high"
	VBucketAssignmentRange                          = "range"
	VBucketAssignmentConsistent                     = "consistent"
)

type DcpMode string

const (
	DcpModeInfinite DcpMode = "infinite"
	DcpModeFinite   DcpMode = "finite"
)

type DCPGroupMembership struct {
	Config             map[string]string `yaml:"config"`
	Type               string            `yaml:"type"`
	AssignmentStrategy string            `yaml:"assignmentStrategy"`
	MemberNumber       int               `yaml:"memberNumber"`
	TotalMembers       int               `yaml:"totalMembers"`
	RebalanceDelay     time.Duration     `yaml:"rebalanceDelay"`
}

type DCPGroup struct {
	Name       string             `yaml:"name"`
	Membership DCPGroupMembership `yaml:"membership"`
}

type DCPListener struct {
	SkipUntil *time.Time `yaml:"skipUntil"`
}

type ExternalDcpConfig struct {
	Priority             string `yaml:"priority"`
	DisableChangeStreams bool   `yaml:"disableChangeStreams"`
	IncludeXattrs        bool   `yaml:"includeXattrs"`
	DisableCompression   bool   `yaml:"disableCompression"`
	EnableOSOBackfill    bool   `yaml:"enableOSOBackfill"`
	NoValue              bool   `yaml:"noValue"`
}

type DCPPrefetch struct {
	BufferSize any  `yaml:"bufferSize"`
	Workers    int  `yaml:"workers"`
	Enabled    bool `yaml:"enabled"`
}

type ExternalDcp struct {
	BufferSize           any               `yaml:"bufferSize"`
	ConnectionBufferSize any               `yaml:"connectionBufferSize"`
	Prefetch             DCPPrefetch       `yaml:"prefetch"`
	Listener             DCPListener       `yaml:"listener"`
	Config               ExternalDcpConfig `yaml:"config"`
	Mode                 DcpMode           `yaml:"mode"`
	EndTime              *time.Time        `yaml:"endTime"`
	Group                DCPGroup          `yaml:"group"`
	MaxQueueSize         int               `yaml:"maxQueueSize"`
	ConnectionTimeout    time.Duration     `yaml:"connectionTimeout"`
}

type API struct {
	Disabled bool `yaml:"disabled"`
	Port     int  `yaml:"port"`
}

type Metric struct {
	Path   string            `yaml:"path"`
	Labels map[string]string `yaml:"labels"`
}

type LeaderElection struct {
	Config  map[string]string `yaml:"config"`
	Type    string            `yaml:"type"`
	RPC     RPC               `yaml:"rpc"`
	Enabled bool              `yaml:"enabled"`
}

type RPCTLS struct {
	CertPath           string `yaml:"certPath"`
	KeyPath            string `yaml:"keyPath"`
	CAPath             string `yaml:"caPath"`
	ServerName         string `yaml:"serverName"`
	Enabled            bool   `yaml:"enabled"`
	ClientAuth         bool   `yaml:"clientAuth"`
	InsecureSkipVerify bool   `yaml:"insecureSkipVerify"`
}

type RPC struct {
	TLS  RPCTLS `yaml:"tls"`
	Port int    `yaml:"port"`
}

type CheckpointOffset struct {
	VbUUID     uint64 `yaml:"vbUUID"`
	SeqNo      uint64 `yaml:"seqNo"`
	StartSeqNo uint64 `yaml:"startSeqNo"`
	EndSeqNo   uint64 `yaml:"endSeqNo"`
}

type Checkpoint struct {
	Type                        string                      `yaml:"type"`
	AutoReset                   string                      `yaml:"autoReset"`
	StartTime                   *time.Time                  `yaml:"startTime"`
	InitialOffsets              map[uint16]CheckpointOffset `yaml:"initialOffsets"`
	Interval                    time.Duration               `yaml:"interval"`
	Timeout                     time.Duration               `yaml:"timeout"`
	RollbackToZeroWhenCorrupted bool                        `yaml:"rollbackToZeroWhenCorrupted"`
}

type HealthCheck struct {
	Disabled bool          `yaml:"disabled"`
	Interval time.Duration `yaml:"interval"`
	Timeout  time.Duration `yaml:"timeout"`
}

type RollbackMitigation struct {
	Disabled            bool          `yaml:"disabled"`
	Interval            time.Duration `yaml:"interval"`
	ConfigWatchInterval time.Duration `yaml:"configWatchInterval"`
}

type Metadata struct {
	Config   map[string]string `yaml:"config"`
	Type     string            `yaml:"type"`
	ReadOnly bool              `yaml:"readOnly"`
}

type Logging struct {
	Level string `yaml:"level"`
}

type Dcp struct {
	ConnectionBufferSize      any                `yaml:"connectionBufferSize"`
	Metric                    Metric             `yaml:"metric"`
	BucketName                string             `yaml:"bucketName"`
	RootCAPath                string             `yaml:"rootCAPath"`
	Username                  string             `yaml:"username"`
	Logging                   Logging            `yaml:"logging"`
	ScopeName                 string             `yaml:"scopeName"`
	Password                  string             `yaml:"password"`
	Metadata                  Metadata           `yaml:"metadata"`
	Hosts                     []string           `yaml:"hosts"`
	CollectionNames           []string           `yaml:"collectionNames"`
	Checkpoint                Checkpoint         `yaml:"checkpoint"`
	LeaderElection            LeaderElection     `yaml:"leaderElection"`
	Dcp                       ExternalDcp        `yaml:"dcp"`
	HealthCheck               HealthCheck        `yaml:"healthCheck"`
	RollbackMitigation        RollbackMitigation `yaml:"rollbackMitigation"`
	API                       API                `yaml:"api"`
	MaxQueueSize              int                `yaml:"maxQueueSize"`
	ConnectionTimeout         time.Duration      `yaml:"connectionTimeout"`
	MaxIdemponentCallAttempts int                `yaml:"maxIdemponentCallAttempts"`
	SecureConnection          bool               `yaml:"secureConnection"`
	Debug                     bool               `yaml:"debug"`
}

func (c *Dcp) IsCouchbaseMetadata() bool {
	return c.Metadata.Type == MetadataTypeCouchbase
}

func (c *Dcp) IsDcpModeFinite() bool {
	return c.Dcp.Mode == DcpModeFinite
}

func (c *Dcp) IsFileMetadata() bool {
	return c.Metadata.Type == MetadataTypeFile
}

func (c *Dcp) IsNoopMetadata() bool {
	return c.Metadata.Type == MetadataTypeNoop
}

func (c *Dcp) IsCouchbaseMembership() bool {
	return c.Dcp.Group.Membership.Type == MembershipTypeCouchbase
}

func (c *Dcp) IsAllScopes() bool {
	return c.ScopeName == WildcardScopeName
}

func (c *Dcp) IsAllCollections() bool {
	if c.IsAllScopes() {
		return true
	}
	for _, name := range c.CollectionNames {
		if name == WildcardCollectionName {
			return true
		}
	}
	return false
}

const (
	MaxTotalMembers    = 4096
	MaxPrefetchWorkers = 1024
)

func (c *Dcp) Validate() error {
	if c.Dcp.Group.Membership.TotalMembers < 1 || c.Dcp.Group.Membership.TotalMembers > MaxTotalMembers {
		return fmt.Errorf("totalMembers must be between 1 and %d, got %d", MaxTotalMembers, c.Dcp.Group.Membership.TotalMembers)
	}
	if c.Dcp.Group.Membership.MemberNumber < 1 ||
		c.Dcp.Group.Membership.MemberNumber > c.Dcp.Group.Membership.TotalMembers {
		return fmt.Errorf(
			"memberNumber (%d) must be between 1 and totalMembers (%d)",
			c.Dcp.Group.Membership.MemberNumber,
			c.Dcp.Group.Membership.TotalMembers,
		)
	}
	if c.API.Port < 0 || c.API.Port > 65535 {
		return fmt.Errorf("api.port must be between 0 and 65535, got %d", c.API.Port)
	}
	if c.LeaderElection.RPC.Port < 0 || c.LeaderElection.RPC.Port > 65535 {
		return fmt.Errorf("leaderElection.rpc.port must be between 0 and 65535, got %d", c.LeaderElection.RPC.Port)
	}
	if err := c.validateRPCTLS(); err != nil {
		return err
	}
	if err := c.validateMembershipAssignment(); err != nil {
		return err
	}
	if err := c.validateSeekAndTimeWindow(); err != nil {
		return err
	}
	if err := c.validateModeAndCheckpoint(); err != nil {
		return err
	}
	if err := c.validateBufferSizes(); err != nil {
		return err
	}
	if err := c.validatePrefetch(); err != nil {
		return err
	}
	return c.validateLoggingScopesAndLabels()
}

func (c *Dcp) validateLoggingScopesAndLabels() error {
	if strings.TrimSpace(c.Logging.Level) != "" {
		if _, err := logger.ParseLevel(c.Logging.Level); err != nil {
			return fmt.Errorf("invalid logging.level %q: %w", c.Logging.Level, err)
		}
	}
	if c.IsAllScopes() && len(c.CollectionNames) > 0 {
		for _, name := range c.CollectionNames {
			if name != WildcardCollectionName {
				return fmt.Errorf("collectionNames cannot specify explicit collection %q when scopeName is %q", name, WildcardScopeName)
			}
		}
	}
	for name := range c.Metric.Labels {
		if !isValidMetricLabelName(name) {
			return fmt.Errorf("metric.labels contains invalid prometheus label name %q", name)
		}
	}
	return nil
}

func (c *Dcp) validateRPCTLS() error {
	tlsCfg := c.LeaderElection.RPC.TLS
	if !tlsCfg.Enabled {
		return nil
	}
	if strings.TrimSpace(tlsCfg.CertPath) == "" || strings.TrimSpace(tlsCfg.KeyPath) == "" {
		return errors.New("leaderElection.rpc.tls.certPath and leaderElection.rpc.tls.keyPath are required when tls is enabled")
	}
	return nil
}

func (c *Dcp) EffectiveAssignmentStrategy() string {
	if strings.TrimSpace(c.Dcp.Group.Membership.AssignmentStrategy) == VBucketAssignmentRange {
		return VBucketAssignmentRange
	}
	return VBucketAssignmentConsistent
}

func (c *Dcp) validateMembershipAssignment() error {
	switch strings.TrimSpace(c.Dcp.Group.Membership.AssignmentStrategy) {
	case "", VBucketAssignmentRange, VBucketAssignmentConsistent:
		return nil
	default:
		return fmt.Errorf(
			"invalid dcp.group.membership.assignmentStrategy %q: must be %q or %q",
			c.Dcp.Group.Membership.AssignmentStrategy,
			VBucketAssignmentRange,
			VBucketAssignmentConsistent,
		)
	}
}

func (c *Dcp) validateSeekAndTimeWindow() error {
	autoReset := strings.TrimSpace(c.Checkpoint.AutoReset)
	switch autoReset {
	case "", CheckpointAutoResetEarliest, CheckpointAutoResetLatest:
	case CheckpointAutoResetTimestamp:
		if c.Checkpoint.StartTime == nil || c.Checkpoint.StartTime.IsZero() {
			return errors.New("checkpoint.startTime is required when checkpoint.autoReset is \"timestamp\"")
		}
	case CheckpointAutoResetOffsets:
		if len(c.Checkpoint.InitialOffsets) == 0 {
			return errors.New("checkpoint.initialOffsets is required when checkpoint.autoReset is \"offsets\"")
		}
		for vbID, off := range c.Checkpoint.InitialOffsets {
			if off.EndSeqNo > 0 && off.StartSeqNo > off.EndSeqNo {
				return fmt.Errorf("checkpoint.initialOffsets[%d] has startSeqNo %d > endSeqNo %d", vbID, off.StartSeqNo, off.EndSeqNo)
			}
		}
	default:
		return fmt.Errorf(
			"invalid checkpoint.autoReset %q: must be %q, %q, %q, or %q",
			c.Checkpoint.AutoReset,
			CheckpointAutoResetEarliest,
			CheckpointAutoResetLatest,
			CheckpointAutoResetTimestamp,
			CheckpointAutoResetOffsets,
		)
	}

	if c.Dcp.EndTime != nil {
		if c.Dcp.EndTime.IsZero() {
			return errors.New("dcp.endTime cannot be zero")
		}
		if !c.IsDcpModeFinite() {
			return errors.New("dcp.endTime requires dcp.mode to be \"finite\"")
		}
		if c.Checkpoint.StartTime != nil && c.Dcp.EndTime.Before(*c.Checkpoint.StartTime) {
			return errors.New("dcp.endTime cannot be before checkpoint.startTime")
		}
		if c.Dcp.Listener.SkipUntil != nil && c.Dcp.EndTime.Before(*c.Dcp.Listener.SkipUntil) {
			return errors.New("dcp.endTime cannot be before dcp.listener.skipUntil")
		}
	}

	return nil
}

func (c *Dcp) validatePrefetch() error {
	if c.Dcp.Prefetch.Workers < 0 || c.Dcp.Prefetch.Workers > MaxPrefetchWorkers {
		return fmt.Errorf("dcp.prefetch.workers must be between 0 and %d, got %d", MaxPrefetchWorkers, c.Dcp.Prefetch.Workers)
	}
	if !c.Dcp.Prefetch.Enabled || c.Dcp.Prefetch.BufferSize == nil {
		return nil
	}
	size, err := helpers.ParseUnionIntOrStringValue(c.Dcp.Prefetch.BufferSize)
	if err != nil {
		return fmt.Errorf("invalid dcp.prefetch.bufferSize: %w", err)
	}
	if size <= 0 {
		return fmt.Errorf("dcp.prefetch.bufferSize must be greater than 0, got %d", size)
	}
	return nil
}

func (c *Dcp) validateModeAndCheckpoint() error {
	switch DcpMode(strings.TrimSpace(string(c.Dcp.Mode))) {
	case "", DcpModeInfinite, DcpModeFinite:
	default:
		return fmt.Errorf("invalid dcp.mode %q: must be %q or %q", c.Dcp.Mode, DcpModeInfinite, DcpModeFinite)
	}

	switch strings.TrimSpace(c.Checkpoint.Type) {
	case "", "auto", "manual":
	default:
		return fmt.Errorf("invalid checkpoint.type %q: must be \"auto\" or \"manual\"", c.Checkpoint.Type)
	}

	return nil
}

func (c *Dcp) validateBufferSizes() error {
	for _, field := range []struct {
		val  any
		name string
	}{
		{val: c.ConnectionBufferSize, name: "connectionBufferSize"},
		{val: c.Dcp.BufferSize, name: "dcp.bufferSize"},
		{val: c.Dcp.ConnectionBufferSize, name: "dcp.connectionBufferSize"},
	} {
		if field.val == nil {
			continue
		}
		if _, err := helpers.ParseUnionIntOrStringValue(field.val); err != nil {
			return fmt.Errorf("invalid %s: %w", field.name, err)
		}
	}
	return nil
}

func isValidMetricLabelName(name string) bool {
	if name == "" || strings.HasPrefix(name, "__") || name == "le" || name == "quantile" {
		return false
	}
	for i := range len(name) {
		ch := name[i]
		isLetter := (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '_'
		isDigit := ch >= '0' && ch <= '9'
		if i == 0 && !isLetter {
			return false
		}
		if !isLetter && !isDigit {
			return false
		}
	}
	return true
}

func (c *Dcp) GetDcpAgentPriority() gocbcore.DcpAgentPriority {
	switch strings.ToLower(strings.TrimSpace(c.Dcp.Config.Priority)) {
	case "", DcpPriorityLow:
		return gocbcore.DcpAgentPriorityLow
	case DcpPriorityMedium:
		return gocbcore.DcpAgentPriorityMed
	case DcpPriorityHigh:
		return gocbcore.DcpAgentPriorityHigh
	default:
		logger.Log.Warn("invalid dcp config priority, falling back", "priority", c.Dcp.Config.Priority, "fallback", DcpPriorityLow)
		return gocbcore.DcpAgentPriorityLow
	}
}

func (c *Dcp) GetFileMetadata() string {
	var fileName string

	if _, ok := c.Metadata.Config[FileMetadataFileNameConfig]; ok {
		fileName = c.Metadata.Config[FileMetadataFileNameConfig]
	} else {
		err := errors.New("file metadata file name is not set")
		logger.Log.Error("error while get metadata file name", "error", err)
		panic(err)
	}

	if fileName == "" {
		err := errors.New("file metadata file name is empty")
		logger.Log.Error("error while get metadata file name", "error", err)
		panic(err)
	}

	return fileName
}

type CouchbaseMembership struct {
	ExpirySeconds              uint32        `yaml:"expirySeconds"`
	HeartbeatInterval          time.Duration `yaml:"heartbeatInterval"`
	HeartbeatToleranceDuration time.Duration `yaml:"heartbeatToleranceDuration"`
	MonitorInterval            time.Duration `yaml:"monitorInterval"`
	WatchInterval              time.Duration `yaml:"watchInterval"`
	Timeout                    time.Duration `yaml:"timeout"`
}

func parsePositiveDuration(raw, errMsg string) time.Duration {
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		if err == nil {
			err = fmt.Errorf("duration must be positive: %s", raw)
		}
		logger.Log.Error(errMsg, "error", err)
		panic(err)
	}
	return d
}

func (c *Dcp) GetCouchbaseMembership() *CouchbaseMembership {
	couchbaseMembership := CouchbaseMembership{
		ExpirySeconds:              120,
		HeartbeatInterval:          5 * time.Second,
		HeartbeatToleranceDuration: 15 * time.Second,
		MonitorInterval:            10 * time.Second,
		WatchInterval:              time.Second,
		Timeout:                    10 * time.Second,
	}

	if expirySeconds, ok := c.Dcp.Group.Membership.Config[CouchbaseMembershipExpirySecondsConfig]; ok {
		parsedExpirySeconds, err := strconv.ParseUint(expirySeconds, 10, 32)
		if err != nil {
			logger.Log.Error("error while parse membership expiry seconds", "error", err)
			panic(err)
		}

		couchbaseMembership.ExpirySeconds = uint32(parsedExpirySeconds)
	}

	if heartbeatInterval, ok := c.Dcp.Group.Membership.Config[CouchbaseMembershipHeartbeatIntervalConfig]; ok {
		couchbaseMembership.HeartbeatInterval = parsePositiveDuration(heartbeatInterval, "error while parse membership heartbeat interval")
	}

	if heartbeatToleranceDuration, ok := c.Dcp.Group.Membership.Config[CouchbaseMembershipHeartbeatToleranceConfig]; ok {
		couchbaseMembership.HeartbeatToleranceDuration = parsePositiveDuration(
			heartbeatToleranceDuration,
			"error while parse membership heartbeat tolerance duration",
		)
	}

	if monitorInterval, ok := c.Dcp.Group.Membership.Config[CouchbaseMembershipMonitorIntervalConfig]; ok {
		couchbaseMembership.MonitorInterval = parsePositiveDuration(monitorInterval, "error while parse membership monitor interval")
	}

	if watchInterval, ok := c.Dcp.Group.Membership.Config[CouchbaseMembershipWatchIntervalConfig]; ok {
		couchbaseMembership.WatchInterval = parsePositiveDuration(watchInterval, "error while parse membership watch interval")
	}

	if timeout, ok := c.Dcp.Group.Membership.Config[CouchbaseMembershipTimeoutConfig]; ok {
		couchbaseMembership.Timeout = parsePositiveDuration(timeout, "error while parse membership timeout")
	}

	return &couchbaseMembership
}

type KubernetesLeaderElector struct {
	LeaseLockName      string        `yaml:"leaseLockName"`
	LeaseLockNamespace string        `yaml:"leaseLockNamespace"`
	LeaseDuration      time.Duration `yaml:"leaseDuration"`
	RenewDeadline      time.Duration `yaml:"renewDeadline"`
	RetryPeriod        time.Duration `yaml:"retryPeriod"`
}

func (c *Dcp) GetKubernetesLeaderElector() *KubernetesLeaderElector {
	kubernetesLeaderElector := KubernetesLeaderElector{
		LeaseDuration: 8 * time.Second,
		RenewDeadline: 5 * time.Second,
		RetryPeriod:   1 * time.Second,
	}

	leaseLockName, ok := c.LeaderElection.Config[KubernetesLeaderElectorLeaseLockNameConfig]
	if ok && strings.TrimSpace(leaseLockName) != "" {
		kubernetesLeaderElector.LeaseLockName = leaseLockName
	} else {
		err := errors.New("leaseLockName is not defined")
		logger.Log.Error("error while creating leader elector", "error", err)
		panic(err)
	}

	leaseLockNamespace, ok := c.LeaderElection.Config[KubernetesLeaderElectorLeaseLockNamespaceConfig]
	if ok && strings.TrimSpace(leaseLockNamespace) != "" {
		kubernetesLeaderElector.LeaseLockNamespace = leaseLockNamespace
	} else {
		err := errors.New("leaseLockNamespace is not defined")
		logger.Log.Error("error while creating leader elector", "error", err)
		panic(err)
	}

	if leaseDuration, ok := c.LeaderElection.Config[KubernetesLeaderElectorLeaseDurationConfig]; ok {
		kubernetesLeaderElector.LeaseDuration = parsePositiveDuration(leaseDuration, "error while parse leader election lease duration")
	}

	if renewDeadline, ok := c.LeaderElection.Config[KubernetesLeaderElectorRenewDeadlineConfig]; ok {
		kubernetesLeaderElector.RenewDeadline = parsePositiveDuration(renewDeadline, "error while parse leader election renew deadline")
	}

	if retryPeriod, ok := c.LeaderElection.Config[KubernetesLeaderElectorRetryPeriodConfig]; ok {
		kubernetesLeaderElector.RetryPeriod = parsePositiveDuration(retryPeriod, "error while parse leader election retry period")
	}

	if kubernetesLeaderElector.LeaseDuration <= kubernetesLeaderElector.RenewDeadline ||
		kubernetesLeaderElector.RenewDeadline <= kubernetesLeaderElector.RetryPeriod {
		err := errors.New("leader election requires leaseDuration > renewDeadline > retryPeriod")
		logger.Log.Error("invalid leader election durations", "error", err)
		panic(err)
	}

	return &kubernetesLeaderElector
}

type CouchbaseMetadata struct {
	Username             string        `yaml:"username"`
	Password             string        `yaml:"password"`
	Bucket               string        `yaml:"bucket"`
	Scope                string        `yaml:"scope"`
	Collection           string        `yaml:"collection"`
	RootCAPath           string        `yaml:"rootCAPath"`
	Hosts                []string      `yaml:"hosts"`
	MaxQueueSize         int           `yaml:"maxQueueSize"`
	MaxConcurrency       int           `yaml:"maxConcurrency"`
	ConnectionBufferSize uint          `yaml:"connectionBufferSize"`
	ConnectionTimeout    time.Duration `yaml:"connectionTimeout"`
	SecureConnection     bool          `yaml:"secureConnection"`
}

func parseMetadataHosts(raw string) []string {
	parts := strings.Split(raw, ",")
	cleaned := make([]string, 0, len(parts))
	for _, part := range parts {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			cleaned = append(cleaned, trimmed)
		}
	}
	return cleaned
}

func (c *Dcp) applyCouchbaseMetadataStrings(m *CouchbaseMetadata) {
	if hosts, ok := c.Metadata.Config[CouchbaseMetadataHostsConfig]; ok {
		if cleaned := parseMetadataHosts(hosts); len(cleaned) > 0 {
			m.Hosts = cleaned
		}
	}
	if username, ok := c.Metadata.Config[CouchbaseMetadataUsernameConfig]; ok {
		m.Username = username
	}
	if password, ok := c.Metadata.Config[CouchbaseMetadataPasswordConfig]; ok {
		m.Password = password
	}
	if bucket, ok := c.Metadata.Config[CouchbaseMetadataBucketConfig]; ok {
		m.Bucket = bucket
	}
	if scope, ok := c.Metadata.Config[CouchbaseMetadataScopeConfig]; ok {
		m.Scope = scope
	}
	if collection, ok := c.Metadata.Config[CouchbaseMetadataCollectionConfig]; ok {
		m.Collection = collection
	}
	if rootCAPath, ok := c.Metadata.Config[CouchbaseMetadataRootCAPathConfig]; ok {
		m.RootCAPath = rootCAPath
	}
}

func (c *Dcp) GetCouchbaseMetadata() *CouchbaseMetadata {
	couchbaseMetadata := CouchbaseMetadata{
		Hosts:                c.Hosts,
		Username:             c.Username,
		Password:             c.Password,
		Bucket:               c.BucketName,
		Scope:                DefaultScopeName,
		Collection:           DefaultCollectionName,
		MaxQueueSize:         2048,
		MaxConcurrency:       64,
		ConnectionBufferSize: 5242880, // 5 MB
		ConnectionTimeout:    time.Minute,
		SecureConnection:     c.SecureConnection,
		RootCAPath:           c.RootCAPath,
	}

	c.applyCouchbaseMetadataStrings(&couchbaseMetadata)

	if maxQueueSize, ok := c.Metadata.Config[CouchbaseMetadataMaxQueueSizeConfig]; ok {
		couchbaseMetadata.MaxQueueSize = helpers.ResolveUnionIntOrStringValue(maxQueueSize)
	}

	if maxConc, ok := c.Metadata.Config[CouchbaseMetadataMaxConcurrencyConfig]; ok {
		v, err := strconv.Atoi(strings.TrimSpace(maxConc))
		if err != nil || v <= 0 {
			if err == nil {
				err = fmt.Errorf("metadata maxConcurrency must be positive: %s", maxConc)
			}
			logger.Log.Error("error while parse metadata maxConcurrency", "error", err)
			panic(err)
		}
		couchbaseMetadata.MaxConcurrency = v
	}

	if connectionBufferSize, ok := c.Metadata.Config[CouchbaseMetadataConnectionBufferSizeConfig]; ok {
		couchbaseMetadata.ConnectionBufferSize = uint(helpers.ResolveUnionIntOrStringValue(connectionBufferSize))
	}

	if connectionTimeout, ok := c.Metadata.Config[CouchbaseMetadataConnectionTimeoutConfig]; ok {
		couchbaseMetadata.ConnectionTimeout = parsePositiveDuration(connectionTimeout, "error while parse metadata connection timeout")
	}

	if secureConnection, ok := c.Metadata.Config[CouchbaseMetadataSecureConnectionConfig]; ok {
		v, err := strconv.ParseBool(secureConnection)
		if err != nil {
			logger.Log.Error("error while parse metadata secure connection", "error", err)
			panic(err)
		}
		couchbaseMetadata.SecureConnection = v
	}

	return &couchbaseMetadata
}

func (c *Dcp) ApplyDefaults() {
	c.applyDefaultRollbackMitigation()
	c.applyDefaultCheckpoint()
	c.applyDefaultHealthCheck()
	c.applyDefaultGroupMembership()
	c.applyDefaultConnectionTimeout()
	c.applyDefaultCollections()
	c.applyDefaultScopeName()
	c.applyDefaultConnectionBufferSize()
	c.applyDefaultMaxQueueSize()
	c.applyDefaultMetrics()
	c.applyDefaultAPI()
	c.applyDefaultLeaderElection()
	c.applyDefaultDcp()
	c.applyDefaultMetadata()
	c.applyLogging()
}

func (c *Dcp) applyDefaultRollbackMitigation() {
	if c.RollbackMitigation.Interval <= 0 {
		c.RollbackMitigation.Interval = time.Second
	}

	if c.RollbackMitigation.ConfigWatchInterval <= 0 {
		c.RollbackMitigation.ConfigWatchInterval = 10 * time.Second
	}
}

func (c *Dcp) applyDefaultCheckpoint() {
	if c.Checkpoint.Interval <= 0 {
		c.Checkpoint.Interval = time.Minute
	}

	if c.Checkpoint.Timeout <= 0 {
		c.Checkpoint.Timeout = time.Minute
	}

	c.Checkpoint.Type = strings.TrimSpace(c.Checkpoint.Type)
	if c.Checkpoint.Type == "" {
		c.Checkpoint.Type = "auto"
	}

	c.Checkpoint.AutoReset = strings.TrimSpace(c.Checkpoint.AutoReset)
	if c.Checkpoint.AutoReset == "" {
		c.Checkpoint.AutoReset = "earliest"
	}
}

func (c *Dcp) applyDefaultHealthCheck() {
	if c.HealthCheck.Interval <= 0 {
		c.HealthCheck.Interval = time.Minute
	}

	if c.HealthCheck.Timeout <= 0 {
		c.HealthCheck.Timeout = time.Minute
	}
}

func (c *Dcp) applyDefaultGroupMembership() {
	if c.Dcp.Group.Membership.RebalanceDelay <= 0 {
		c.Dcp.Group.Membership.RebalanceDelay = 5 * time.Second
	}

	if c.Dcp.Group.Membership.TotalMembers == 0 {
		c.Dcp.Group.Membership.TotalMembers = 1
	}

	if c.Dcp.Group.Membership.MemberNumber == 0 {
		c.Dcp.Group.Membership.MemberNumber = 1
	}

	if c.Dcp.Group.Membership.Type == "" {
		c.Dcp.Group.Membership.Type = MembershipTypeCouchbase
	}

	if strings.TrimSpace(c.Dcp.Group.Membership.AssignmentStrategy) == "" {
		c.Dcp.Group.Membership.AssignmentStrategy = VBucketAssignmentConsistent
	}

	if totalMembersFromEnvVariable := os.Getenv("GO_DCP__DCP_GROUP_MEMBERSHIP_TOTALMEMBERS"); totalMembersFromEnvVariable != "" {
		t, err := strconv.Atoi(totalMembersFromEnvVariable)
		if err != nil {
			err := errors.New("a non-integer environment variable was entered for 'totalMembers'")
			logger.Log.Error("error while membership configuration", "error", err)
			panic(err)
		}
		c.Dcp.Group.Membership.TotalMembers = t
	}

	if memberNumberFromEnvVariable := os.Getenv("GO_DCP__DCP_GROUP_MEMBERSHIP_MEMBERNUMBER"); memberNumberFromEnvVariable != "" {
		t, err := strconv.Atoi(memberNumberFromEnvVariable)
		if err != nil {
			err := errors.New("a non-integer environment variable was entered for 'memberNumber'")
			logger.Log.Error("error while membership configuration", "error", err)
			panic(err)
		}
		c.Dcp.Group.Membership.MemberNumber = t
	}
}

func (c *Dcp) applyDefaultConnectionTimeout() {
	if c.Dcp.ConnectionTimeout <= 0 {
		c.Dcp.ConnectionTimeout = time.Minute
	}

	if c.ConnectionTimeout <= 0 {
		c.ConnectionTimeout = time.Minute
	}
}

func (c *Dcp) applyDefaultCollections() {
	if len(c.CollectionNames) == 0 {
		if c.IsAllScopes() {
			c.CollectionNames = []string{WildcardCollectionName}
		} else {
			c.CollectionNames = []string{DefaultCollectionName}
		}
	}
}

func (c *Dcp) applyDefaultScopeName() {
	if c.ScopeName == "" {
		c.ScopeName = DefaultScopeName
	}
}

func (c *Dcp) applyDefaultConnectionBufferSize() {
	if c.ConnectionBufferSize == nil {
		c.ConnectionBufferSize = helpers.ResolveUnionIntOrStringValue("20mb")
	}
}

func (c *Dcp) applyDefaultMaxQueueSize() {
	if c.MaxQueueSize <= 0 {
		c.MaxQueueSize = 2048
	}
}

func (c *Dcp) applyDefaultMetrics() {
	if c.Metric.Path == "" {
		c.Metric.Path = "/metrics"
	}
}

func (c *Dcp) applyDefaultAPI() {
	if c.API.Port == 0 {
		c.API.Port = 8080
	}
}

func (c *Dcp) applyDefaultLeaderElection() {
	if c.LeaderElection.Type == "" {
		c.LeaderElection.Type = "kubernetes"
	}

	if c.LeaderElection.RPC.Port == 0 {
		c.LeaderElection.RPC.Port = 8081
	}
}

func (c *Dcp) applyDefaultDcp() {
	c.Dcp.Mode = DcpMode(strings.TrimSpace(string(c.Dcp.Mode)))

	if c.Dcp.BufferSize == nil {
		c.Dcp.BufferSize = helpers.ResolveUnionIntOrStringValue("16mb")
	}

	if c.Dcp.ConnectionBufferSize == nil {
		c.Dcp.ConnectionBufferSize = helpers.ResolveUnionIntOrStringValue("20mb")
	}

	if c.Dcp.MaxQueueSize <= 0 {
		c.Dcp.MaxQueueSize = 2048
	}

	if c.Dcp.Prefetch.Enabled {
		if c.Dcp.Prefetch.BufferSize == nil {
			if parsed, err := helpers.ParseUnionIntOrStringValue(c.Dcp.BufferSize); err == nil {
				c.Dcp.Prefetch.BufferSize = parsed
			} else {
				c.Dcp.Prefetch.BufferSize = c.Dcp.BufferSize
			}
		}
		if c.Dcp.Prefetch.Workers == 0 {
			c.Dcp.Prefetch.Workers = 1
		}
	}
}

func (c *Dcp) applyDefaultMetadata() {
	if c.Metadata.Type == "" {
		c.Metadata.Type = MetadataTypeCouchbase
	}
}

func (c *Dcp) applyLogging() {
	if logger.IsCustom() {
		return
	}

	loggingLevel := strings.TrimSpace(c.Logging.Level)
	if loggingLevel == "" {
		c.Logging.Level = logger.INFO
		logger.InitDefaultLoggerIfUnset(logger.INFO)
		return
	}

	c.Logging.Level = loggingLevel
	if _, err := logger.ParseLevel(loggingLevel); err != nil {
		return
	}

	logger.InitDefaultLoggerIfNotCustom(c.Logging.Level)
}
