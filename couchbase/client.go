package couchbase

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/wrapper"
	"github.com/couchbase/gocbcore/v10"
	"github.com/couchbase/gocbcore/v10/connstr"
	"github.com/couchbase/gocbcore/v10/memd"
	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/singleflight"
)

const (
	dcpFlagIgnorePurgedTombstones = 0x80
	maxRollbackAttempts           = 5
	failoverLogRetryBaseDelay     = 50 * time.Millisecond
	failoverLogRetryMaxDelay      = 500 * time.Millisecond
	vbSeqNosTotalTimeout          = 60 * time.Second
	vbSeqNosAttemptTimeout        = 10 * time.Second
	vbSeqNosRetryBaseDelay        = 100 * time.Millisecond
	vbSeqNosRetryMaxDelay         = 2 * time.Second
	defaultVBSeqNosConcurrency    = 32
)

var (
	resolveConnStr             = connstr.Resolve
	errNoKVServers             = errors.New("no kv servers available in cluster config snapshot")
	errIncompleteVBucketSeqNos = errors.New("incomplete vbucket seqnos snapshot")
)

type Client interface {
	Ping() (*models.PingResult, error)
	GetAgent() *gocbcore.Agent
	GetMetaAgent() *gocbcore.Agent
	Connect() error
	Close()
	DcpConnect(useExpiryOpcode bool, useChangeStreams bool) error
	DcpClose()
	GetVBucketSeqNos(awareCollection bool) (*wrapper.ConcurrentSwissMap[uint16, uint64], error)
	GetNumVBuckets() int
	GetFailOverLogs(vbID uint16) ([]gocbcore.FailoverEntry, error)
	OpenStream(vbID uint16, collectionIDs map[uint32]string, offset *models.Offset, observer Observer) error
	CloseStream(vbID uint16) error
	GetCollectionIDs(scopeName string, collectionNames []string) (map[uint32]string, error)
	GetAgentConfigSnapshot() (*gocbcore.ConfigSnapshot, error)
	GetDcpAgentConfigSnapshot() (*gocbcore.ConfigSnapshot, error)
	GetAgentQueues() []*models.AgentQueue
}

type ManifestClient interface {
	GetCollectionManifest() (*gocbcore.Manifest, error)
}

type FilteredStreamClient interface {
	OpenStreamWithFilter(vbID uint16, filter StreamFilter, offset *models.Offset, observer Observer) error
}

type FailoverLogContextClient interface {
	GetFailOverLogsWithContext(ctx context.Context, vbID uint16) ([]gocbcore.FailoverEntry, error)
}

type VBucketSeqNosContextClient interface {
	GetVBucketSeqNosWithContext(ctx context.Context, awareCollection bool) (*wrapper.ConcurrentSwissMap[uint16, uint64], error)
}

type ContextStreamClient interface {
	OpenStreamWithContext(
		ctx context.Context,
		vbID uint16,
		collectionIDs map[uint32]string,
		offset *models.Offset,
		observer Observer,
	) error
}

type ContextFilteredStreamClient interface {
	OpenStreamWithFilterContext(
		ctx context.Context,
		vbID uint16,
		filter StreamFilter,
		offset *models.Offset,
		observer Observer,
	) error
}

type ContextCloseStreamClient interface {
	CloseStreamWithContext(ctx context.Context, vbID uint16) error
}

type CollectionRegistryAware interface {
	SetCollectionRegistry(registry *CollectionRegistry)
}

type DcpConnectOptions struct {
	UseExpiryOpcode  bool
	UseChangeStreams bool
	UseOSOBackfill   bool
}

type DcpConnectOptionsClient interface {
	DcpConnectWithOptions(opts DcpConnectOptions) error
}

type ClientMetric struct {
	StreamRollbacks int64
}

type ClientMetricProvider interface {
	GetMetric() *ClientMetric
}

type openStreamAttemptFunc func(
	ctx context.Context,
	vbID uint16,
	vbUUID gocbcore.VbUUID,
	seqNo gocbcore.SeqNo,
	latestSeqNo gocbcore.SeqNo,
	snapStart gocbcore.SeqNo,
	snapEnd gocbcore.SeqNo,
	observer Observer,
	openStreamOptions gocbcore.OpenStreamOptions,
	rolledBack bool,
) error

type client struct {
	agent                 *gocbcore.Agent
	metaAgent             *gocbcore.Agent
	dcpAgent              *gocbcore.DCPAgent
	config                *config.Dcp
	collectionRegistry    *CollectionRegistry
	vbSeqNosAttemptFn     func(ctx context.Context, awareCollection bool) (*wrapper.ConcurrentSwissMap[uint16, uint64], error)
	failoverLogsOnceFn    func(ctx context.Context, vbID uint16) ([]gocbcore.FailoverEntry, error)
	openStreamAttemptFn   openStreamAttemptFunc
	vbSeqNosRetryDelay    time.Duration
	failoverLogRetryDelay time.Duration
	agentMu               sync.RWMutex
	registryMu            sync.RWMutex
	connectEpoch          uint64
	dcpConnectEpoch       uint64
	rollbackSeqNoGroup    singleflight.Group
	streamRollbacks       atomic.Int64
}

func (s *client) GetMetric() *ClientMetric {
	return &ClientMetric{
		StreamRollbacks: s.streamRollbacks.Load(),
	}
}

func (s *client) SetCollectionRegistry(registry *CollectionRegistry) {
	s.registryMu.Lock()
	s.collectionRegistry = registry
	s.registryMu.Unlock()
}

func (s *client) getCollectionRegistry() *CollectionRegistry {
	s.registryMu.RLock()
	reg := s.collectionRegistry
	s.registryMu.RUnlock()
	return reg
}

func getServiceEndpoint(result *gocbcore.PingResult, serviceType gocbcore.ServiceType) string {
	if result == nil {
		return ""
	}
	if serviceResults, ok := result.Services[serviceType]; ok {
		for _, serviceResult := range serviceResults {
			if serviceResult.Error == nil &&
				serviceResult.State == gocbcore.PingStateOK {
				return serviceResult.Endpoint
			}
		}
	}

	return ""
}

func printLatenciesOfServiceEndpoints(result *gocbcore.PingResult) {
	if result == nil {
		return
	}

	for serviceType, service := range result.Services {
		for _, serviceResult := range service {
			if serviceResult.Error == nil {
				logger.Log.Debug(
					"ping result",
					"serviceType", serviceType,
					"endpoint", serviceResult.Endpoint,
					"latencyMs", serviceResult.Latency.Milliseconds(),
					"state", serviceResult.State,
				)
			} else {
				logger.Log.Warn(
					"ping result failed",
					"serviceType", serviceType,
					"endpoint", serviceResult.Endpoint,
					"latencyMs", serviceResult.Latency.Milliseconds(),
					"state", serviceResult.State,
					"error", serviceResult.Error,
				)
			}
		}
	}
}

func (s *client) Ping() (*models.PingResult, error) {
	return s.pingWithContext(context.Background())
}

func (s *client) PingWithContext(ctx context.Context) (*models.PingResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	return s.pingWithContext(ctx)
}

// PingKVWithContext checks KV (MemdService) connectivity only, used by HTTP
// readiness/status probes so transient management API (:8091) hiccups do not
// mark healthy DCP consumers unhealthy.
func (s *client) PingKVWithContext(ctx context.Context) (*models.PingResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	return s.pingServicesWithContext(ctx, gocbcore.MemdService)
}

func (s *client) pingWithContext(parentCtx context.Context) (*models.PingResult, error) {
	return s.pingServicesWithContext(parentCtx, gocbcore.MemdService, gocbcore.MgmtService)
}

func buildPingResult(result *gocbcore.PingResult, serviceTypes []gocbcore.ServiceType, err error) (models.PingResult, error) {
	var pr models.PingResult
	if err != nil {
		return pr, err
	}
	for _, svc := range serviceTypes {
		switch svc {
		case gocbcore.MemdService:
			pr.MemdEndpoint = getServiceEndpoint(result, gocbcore.MemdService)
			if pr.MemdEndpoint == "" {
				err = errors.New("some services are not healthy")
			}
		case gocbcore.MgmtService:
			pr.MgmtEndpoint = getServiceEndpoint(result, gocbcore.MgmtService)
			if pr.MgmtEndpoint == "" {
				err = errors.New("some services are not healthy")
			}
		default:
		}
	}
	return pr, err
}

func (s *client) pingServicesWithContext(parentCtx context.Context, serviceTypes ...gocbcore.ServiceType) (*models.PingResult, error) {
	agent := s.GetAgent()
	if agent == nil {
		return nil, errNilAgent
	}

	timeout := s.config.HealthCheck.Timeout
	if timeout <= 0 {
		timeout = time.Minute
	}

	ctx, cancel := context.WithTimeout(parentCtx, timeout)
	defer cancel()

	type pingOutcome struct {
		result *models.PingResult
		err    error
	}

	opm := NewAsyncOp(ctx)
	outcomeCh := make(chan pingOutcome, 1)
	deadline, _ := ctx.Deadline()

	_, err := agent.Ping(gocbcore.PingOptions{
		KVDeadline:   deadline,
		MgmtDeadline: deadline,
		ServiceTypes: serviceTypes,
	}, func(result *gocbcore.PingResult, err error) {
		printLatenciesOfServiceEndpoints(result)

		pr, checkErr := buildPingResult(result, serviceTypes, err)
		outcomeCh <- pingOutcome{result: &pr, err: checkErr}
		opm.Resolve()
	})

	// Do not invoke pingOp.Cancel(): gocbcore's pingOp.Cancel iterates pop.subops
	// without acquiring pop.lock while pingKV concurrently appends subops. The
	// Ping itself is already bounded by KVDeadline/MgmtDeadline and agent.Close().
	err = opm.Wait(nil, err)
	if err != nil {
		return nil, err
	}

	outcome := <-outcomeCh
	return outcome.result, outcome.err
}

func (s *client) GetAgent() *gocbcore.Agent {
	s.agentMu.RLock()
	agent := s.agent
	s.agentMu.RUnlock()
	return agent
}

func (s *client) GetMetaAgent() *gocbcore.Agent {
	s.agentMu.RLock()
	metaAgent := s.metaAgent
	s.agentMu.RUnlock()
	return metaAgent
}

func (s *client) getDcpAgent() *gocbcore.DCPAgent {
	s.agentMu.RLock()
	dcpAgent := s.dcpAgent
	s.agentMu.RUnlock()
	return dcpAgent
}

func createTLSRootCaProviderErr(rootCAPath string) (func() *x509.CertPool, error) {
	cert, err := os.ReadFile(os.ExpandEnv(rootCAPath))
	if err != nil {
		logger.Log.Error("error while reading cert file", "error", err)
		return nil, err
	}

	certPool := x509.NewCertPool()
	if !certPool.AppendCertsFromPEM(cert) {
		err = errors.New("failed to append root CA certificate from PEM")
		logger.Log.Error("error while parsing cert file", "error", err)
		return nil, err
	}

	return func() *x509.CertPool {
		return certPool
	}, nil
}

func CreateTLSRootCaProvider(rootCAPath string) func() *x509.CertPool {
	provider, err := createTLSRootCaProviderErr(rootCAPath)
	if err != nil {
		panic(err)
	}
	return provider
}

func createSecurityConfigErr(
	username, password string,
	secureConnection bool,
	rootCAPath string,
	noTLSSeedNode bool,
) (gocbcore.SecurityConfig, error) {
	securityConfig := gocbcore.SecurityConfig{
		Auth: gocbcore.PasswordAuthProvider{
			Username: username,
			Password: password,
		},
	}

	if secureConnection {
		securityConfig.UseTLS = true
		securityConfig.NoTLSSeedNode = noTLSSeedNode
		if rootCAPath != "" {
			provider, err := createTLSRootCaProviderErr(rootCAPath)
			if err != nil {
				return gocbcore.SecurityConfig{}, err
			}
			securityConfig.TLSRootCAProvider = provider
		}
	}

	return securityConfig, nil
}

func CreateSecurityConfig(username string, password string, secureConnection bool, rootCAPath string) gocbcore.SecurityConfig {
	cfg, err := createSecurityConfigErr(username, password, secureConnection, rootCAPath, false)
	if err != nil {
		panic(err)
	}
	return cfg
}

func CreateAgent(httpAddresses []string, bucketName string,
	username string, password string, secureConnection bool, rootCAPath string,
	maxQueueSize int, poolSize int, connectionBufferSize uint, connectionTimeout time.Duration,
) (*gocbcore.Agent, error) {
	seedCfg, useTLS, noTLSSeedNode, err := resolveSeedConfigWithTLSErr(httpAddresses, secureConnection)
	if err != nil {
		return nil, err
	}
	securityCfg, err := createSecurityConfigErr(username, password, useTLS, rootCAPath, noTLSSeedNode)
	if err != nil {
		return nil, err
	}
	agent, err := gocbcore.CreateAgent(
		&gocbcore.AgentConfig{
			BucketName:     bucketName,
			SeedConfig:     seedCfg,
			SecurityConfig: securityCfg,
			CompressionConfig: gocbcore.CompressionConfig{
				Enabled: true,
			},
			IoConfig: gocbcore.IoConfig{
				UseCollections: true,
			},
			KVConfig: gocbcore.KVConfig{
				PoolSize:             poolSize,
				ConnectionBufferSize: connectionBufferSize,
				MaxQueueSize:         maxQueueSize,
			},
			DefaultRetryStrategy: gocbcore.NewBestEffortRetryStrategy(nil),
		},
	)
	if err != nil {
		return nil, err
	}

	ch := make(chan error, 1)

	_, err = agent.WaitUntilReady(
		time.Now().Add(connectionTimeout),
		gocbcore.WaitUntilReadyOptions{
			RetryStrategy: gocbcore.NewBestEffortRetryStrategy(nil),
		},
		func(_ *gocbcore.WaitUntilReadyResult, err error) {
			ch <- err
		},
	)
	if err != nil {
		_ = agent.Close()
		return nil, err
	}

	if err = <-ch; err != nil {
		_ = agent.Close()
		return nil, err
	}

	return agent, nil
}

func (s *client) connect(bucketName string,
	maxQueueSize int, poolSize int, connectionBufferSize uint, connectionTimeout time.Duration,
) (*gocbcore.Agent, error) {
	return CreateAgent(
		s.config.Hosts, bucketName, s.config.Username, s.config.Password,
		s.config.SecureConnection, s.config.RootCAPath,
		maxQueueSize, poolSize, connectionBufferSize, connectionTimeout,
	)
}

func resolveHostsAsHTTP(hosts []string) []string {
	return resolveHostsAsHTTPWithTLS(hosts, false)
}

func sanitizeHostForLog(host string) string {
	schemePrefix := ""
	rest := host
	if schemeIdx := strings.Index(host, "://"); schemeIdx != -1 {
		schemePrefix = host[:schemeIdx+3]
		rest = host[schemeIdx+3:]
	}

	authorityEnd := len(rest)
	if slashIdx := strings.IndexAny(rest, "/?"); slashIdx != -1 {
		authorityEnd = slashIdx
	}

	authority := rest[:authorityEnd]
	atIdx := strings.LastIndex(authority, "@")
	if atIdx == -1 {
		return host
	}

	return schemePrefix + "*****@" + authority[atIdx+1:] + rest[authorityEnd:]
}

func sanitizeHostsForLog(hosts []string) []string {
	if hosts == nil {
		return nil
	}
	sanitized := make([]string, len(hosts))
	for i, h := range hosts {
		sanitized[i] = sanitizeHostForLog(h)
	}
	return sanitized
}

func splitSchemelessHosts(raw string) []string {
	parts := strings.FieldsFunc(raw, func(r rune) bool {
		return r == ',' || r == ';'
	})
	if len(parts) == 0 {
		return []string{raw}
	}
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	if len(out) == 0 {
		return []string{raw}
	}
	return out
}

func isTLSPortHost(entry string) (int, bool) {
	_, portStr, err := net.SplitHostPort(entry)
	if err != nil {
		return 0, false
	}
	port, pErr := strconv.Atoi(portStr)
	if pErr != nil {
		return 0, false
	}
	return port, port == connstr.DefaultSslHttpPort || port == connstr.DefaultSslMemdPort
}

func hostsRequireTLS(hosts []string) bool {
	for _, h := range hosts {
		trimmed := strings.TrimSpace(h)
		lower := strings.ToLower(trimmed)
		if strings.HasPrefix(lower, "couchbases://") ||
			strings.HasPrefix(lower, "https://") ||
			strings.HasPrefix(lower, "ns_server://") {
			return true
		}
		if !strings.Contains(trimmed, "://") {
			for _, part := range splitSchemelessHosts(trimmed) {
				if _, isTLS := isTLSPortHost(part); isTLS {
					return true
				}
			}
		}
	}
	return false
}

func normalizeSchemelessHost(trimmed string) (string, bool) {
	parts := splitSchemelessHosts(trimmed)
	hasSSLHttp := false
	hasSSLMemd := false
	for _, part := range parts {
		if port, isTLS := isTLSPortHost(part); isTLS {
			switch port {
			case connstr.DefaultSslHttpPort:
				hasSSLHttp = true
			case connstr.DefaultSslMemdPort:
				hasSSLMemd = true
			}
		}
	}
	if hasSSLHttp && !hasSSLMemd {
		return "http://" + trimmed, true
	}
	if hasSSLMemd && !hasSSLHttp {
		return "couchbases://" + trimmed, true
	}
	return trimmed, hasSSLHttp || hasSSLMemd
}

func normalizeHostForSeed(host string, secureConnection bool) (string, bool) {
	trimmed := strings.TrimSpace(host)
	lower := strings.ToLower(trimmed)
	switch {
	case strings.HasPrefix(lower, "https://"):
		// Rewrite https:// to http:// for connstr.Parse while signaling TLS so
		// explicit management ports (e.g. :18091) land in HttpHosts and bare hosts
		// upgrade to DefaultSslHttpPort (18091) instead of MemdHosts.
		return "http://" + trimmed[len("https://"):], true
	case secureConnection && strings.HasPrefix(lower, "couchbase://"):
		if parsed, err := connstr.Parse(trimmed); err == nil && !hasAnyExplicitPort(parsed.Addresses) {
			return "couchbases://" + trimmed[len("couchbase://"):], true
		}
	case secureConnection && strings.HasPrefix(lower, "http://"):
		if parsed, err := connstr.Parse(trimmed); err == nil && !hasAnyExplicitPort(parsed.Addresses) {
			return "couchbases://" + trimmed[len("http://"):], true
		}
	case !strings.Contains(trimmed, "://"):
		return normalizeSchemelessHost(trimmed)
	}
	return trimmed, false
}

func hasAnyExplicitPort(addrs []connstr.Address) bool {
	for _, addr := range addrs {
		if addr.Port != -1 {
			return true
		}
	}
	return false
}

type seedHostPort struct {
	host string
	port int
}

func collectExplicitPorts(addrs []connstr.Address) map[seedHostPort]struct{} {
	explicitPorts := make(map[seedHostPort]struct{}, len(addrs))
	for _, addr := range addrs {
		clean := strings.TrimSuffix(strings.TrimPrefix(addr.Host, "["), "]")
		if addr.Port != -1 {
			explicitPorts[seedHostPort{host: clean, port: addr.Port}] = struct{}{}
		}
	}
	return explicitPorts
}

func appendResolvedSeedAddrs(
	seedCfg *gocbcore.SeedConfig,
	out connstr.ResolvedConnSpec,
	explicitPorts map[seedHostPort]struct{},
	effectiveTLS bool,
) {
	for _, specHost := range out.MemdHosts {
		cleanHost := strings.TrimSuffix(strings.TrimPrefix(specHost.Host, "["), "]")
		port := specHost.Port
		_, isExplicit := explicitPorts[seedHostPort{host: cleanHost, port: port}]
		if effectiveTLS && !out.UseSsl && port == connstr.DefaultMemdPort && !isExplicit {
			port = connstr.DefaultSslMemdPort
		}
		seedCfg.MemdAddrs = append(seedCfg.MemdAddrs, net.JoinHostPort(cleanHost, strconv.Itoa(port)))
	}

	for _, specHost := range out.HttpHosts {
		cleanHost := strings.TrimSuffix(strings.TrimPrefix(specHost.Host, "["), "]")
		port := specHost.Port
		_, isExplicit := explicitPorts[seedHostPort{host: cleanHost, port: port}]
		if effectiveTLS && !out.UseSsl && port == connstr.DefaultHttpPort && !isExplicit {
			port = connstr.DefaultSslHttpPort
		}
		seedCfg.HTTPAddrs = append(seedCfg.HTTPAddrs, net.JoinHostPort(cleanHost, strconv.Itoa(port)))
	}

	if out.NSServerHost != nil {
		cleanHost := strings.TrimSuffix(strings.TrimPrefix(out.NSServerHost.Host, "["), "]")
		seedCfg.HTTPAddrs = append(seedCfg.HTTPAddrs, net.JoinHostPort(cleanHost, strconv.Itoa(out.NSServerHost.Port)))
	}
}

func resolveSeedConfigWithTLSErr(hosts []string, secureConnection bool) (gocbcore.SeedConfig, bool, bool, error) {
	seedCfg := gocbcore.SeedConfig{
		HTTPAddrs: make([]string, 0, len(hosts)),
	}
	effectiveTLS := secureConnection || hostsRequireTLS(hosts)
	noTLSSeedNode := false
	for _, rawHost := range hosts {
		host, hostWantsTLS := normalizeHostForSeed(rawHost, effectiveTLS)
		if hostWantsTLS {
			effectiveTLS = true
		}
		parsedConnStr, err := connstr.Parse(host)
		if err != nil {
			wrappedErr := fmt.Errorf("%s: %w", sanitizeHostForLog(rawHost), err)
			logger.Log.Error("error while parsing connection string", "error", wrappedErr)
			return gocbcore.SeedConfig{}, false, false, wrappedErr
		}

		out, err := resolveConnStr(parsedConnStr)
		if err != nil {
			wrappedErr := fmt.Errorf("%s: %w", sanitizeHostForLog(parsedConnStr.String()), err)
			logger.Log.Error("error while resolving connection string", "error", wrappedErr)
			return gocbcore.SeedConfig{}, false, false, wrappedErr
		}
		if out.UseSsl {
			effectiveTLS = true
		}
		if out.NSServerHost != nil {
			noTLSSeedNode = true
		}

		if out.SrvRecord != nil && seedCfg.SRVRecord == nil {
			seedCfg.SRVRecord = &gocbcore.SRVRecord{
				Proto:  out.SrvRecord.Proto,
				Scheme: out.SrvRecord.Scheme,
				Host:   out.SrvRecord.Host,
			}
		}

		explicitPortByHost := collectExplicitPorts(parsedConnStr.Addresses)
		appendResolvedSeedAddrs(&seedCfg, out, explicitPortByHost, effectiveTLS)
	}

	return seedCfg, effectiveTLS, noTLSSeedNode, nil
}

func resolveSeedConfigWithTLS(hosts []string, secureConnection bool) (gocbcore.SeedConfig, bool) {
	seedCfg, useTLS, _, err := resolveSeedConfigWithTLSErr(hosts, secureConnection)
	if err != nil {
		panic(err)
	}
	return seedCfg, useTLS
}

func resolveSeedConfig(hosts []string, secureConnection bool) gocbcore.SeedConfig {
	seedCfg, _ := resolveSeedConfigWithTLS(hosts, secureConnection)
	return seedCfg
}

func resolveHostsAsHTTPWithTLS(hosts []string, secureConnection bool) []string {
	return resolveSeedConfig(hosts, secureConnection).HTTPAddrs
}

func (s *client) isDcpAndMetadataSameHost() bool {
	dcpHosts := append([]string{}, s.config.Hosts...)
	metadataHosts := append([]string{}, s.config.GetCouchbaseMetadata().Hosts...)
	sort.Strings(dcpHosts)
	sort.Strings(metadataHosts)

	return strings.Join(dcpHosts, ",") == strings.Join(metadataHosts, ",")
}

func (s *client) canReuseSourceAgentForMetadata(metaCfg *config.CouchbaseMetadata) bool {
	return s.isDcpAndMetadataSameHost() &&
		metaCfg.Bucket == s.config.BucketName &&
		metaCfg.Username == s.config.Username &&
		metaCfg.Password == s.config.Password &&
		metaCfg.SecureConnection == s.config.SecureConnection &&
		metaCfg.RootCAPath == s.config.RootCAPath
}

func (s *client) Connect() error {
	s.agentMu.Lock()
	s.connectEpoch++
	myEpoch := s.connectEpoch
	s.agentMu.Unlock()

	connectionBufferSize := uint(helpers.ResolveUnionIntOrStringValue(s.config.ConnectionBufferSize))
	connectionTimeout := s.config.ConnectionTimeout

	if s.config.IsCouchbaseMetadata() {
		couchbaseMetadataConfig := s.config.GetCouchbaseMetadata()
		if s.canReuseSourceAgentForMetadata(couchbaseMetadataConfig) {
			if couchbaseMetadataConfig.ConnectionBufferSize > connectionBufferSize {
				connectionBufferSize = couchbaseMetadataConfig.ConnectionBufferSize
			}

			if couchbaseMetadataConfig.ConnectionTimeout > connectionTimeout {
				connectionTimeout = couchbaseMetadataConfig.ConnectionTimeout
			}
		}
	}

	agent, err := s.connect(s.config.BucketName, s.config.MaxQueueSize, 0, connectionBufferSize, connectionTimeout)
	if err != nil {
		logger.Log.Error("error while connect to source bucket", "error", err)
		return err
	}
	installed := false
	defer func() {
		if !installed {
			_ = agent.Close()
		}
	}()

	var metaAgent *gocbcore.Agent
	if s.config.IsCouchbaseMembership() || s.config.IsCouchbaseMetadata() {
		couchbaseMetadataConfig := s.config.GetCouchbaseMetadata()
		var metaErr error
		metaAgent, metaErr = s.createMetadataAgent(agent, couchbaseMetadataConfig)
		if metaErr != nil {
			logger.Log.Error("error while connect to metadata bucket", "error", metaErr)
			return metaErr
		}
	}

	s.agentMu.Lock()
	if s.connectEpoch != myEpoch {
		installed = true
		s.agentMu.Unlock()
		closeReplacedAgents(agent, metaAgent)
		return gocbcore.ErrShutdown
	}
	oldAgent, oldMetaAgent := s.agent, s.metaAgent
	s.agent = agent
	s.metaAgent = metaAgent
	installed = true
	s.agentMu.Unlock()

	closeReplacedAgents(oldAgent, oldMetaAgent)

	if s.config.IsCouchbaseMembership() || s.config.IsCouchbaseMetadata() {
		couchbaseMetadataConfig := s.config.GetCouchbaseMetadata()
		logger.Log.Info("connected",
			"hosts", sanitizeHostsForLog(s.config.Hosts),
			"bucket", s.config.BucketName,
			"metadataBucket", couchbaseMetadataConfig.Bucket,
		)
		return nil
	}

	logger.Log.Info("connected", "hosts", sanitizeHostsForLog(s.config.Hosts), "bucket", s.config.BucketName)
	return nil
}

func closeReplacedAgents(agent, metaAgent *gocbcore.Agent) {
	if metaAgent != nil {
		_ = metaAgent.Close()
	}
	if agent != nil && metaAgent != agent {
		_ = agent.Close()
	}
}

func (s *client) createMetadataAgent(
	sourceAgent *gocbcore.Agent,
	couchbaseMetadataConfig *config.CouchbaseMetadata,
) (*gocbcore.Agent, error) {
	if s.canReuseSourceAgentForMetadata(couchbaseMetadataConfig) {
		return sourceAgent, nil
	}

	return CreateAgent(
		couchbaseMetadataConfig.Hosts,
		couchbaseMetadataConfig.Bucket,
		couchbaseMetadataConfig.Username,
		couchbaseMetadataConfig.Password,
		couchbaseMetadataConfig.SecureConnection,
		couchbaseMetadataConfig.RootCAPath,
		couchbaseMetadataConfig.MaxQueueSize,
		0,
		couchbaseMetadataConfig.ConnectionBufferSize,
		couchbaseMetadataConfig.ConnectionTimeout)
}

func (s *client) Close() {
	s.agentMu.Lock()
	s.connectEpoch++
	agent, metaAgent := s.agent, s.metaAgent
	s.agent = nil
	s.metaAgent = nil
	s.agentMu.Unlock()

	if agent == nil && metaAgent == nil {
		return
	}

	closeReplacedAgents(agent, metaAgent)

	logger.Log.Info("connections closed", "hosts", sanitizeHostsForLog(s.config.Hosts))
}

func resolveDcpOpenFlags(useExpiryOpcode bool, includeXattrs bool, noValue bool) memd.DcpOpenFlag {
	openFlags := memd.DcpOpenFlagProducer
	if useExpiryOpcode {
		// Couchbase Server 6.5+ requires INCLUDE_DELETE_TIMES alongside enable_expiry_opcode
		// to emit DCP_EXPIRATION instead of downgrading expirations to DCP_DELETION.
		openFlags |= memd.DcpOpenFlagIncludeDeleteTimes
	}
	if includeXattrs {
		openFlags |= memd.DcpOpenFlagIncludeXattrs
	}
	if noValue {
		openFlags |= memd.DcpOpenFlagNoValue
	}
	return openFlags
}

func (s *client) DcpConnect(useExpiryOpcode bool, useChangeStreams bool) error {
	return s.DcpConnectWithOptions(DcpConnectOptions{
		UseExpiryOpcode:  useExpiryOpcode,
		UseChangeStreams: useChangeStreams,
	})
}

func (s *client) DcpConnectWithOptions(opts DcpConnectOptions) error {
	s.agentMu.Lock()
	s.dcpConnectEpoch++
	myEpoch := s.dcpConnectEpoch
	s.agentMu.Unlock()

	seedCfg, useTLS, noTLSSeedNode, err := resolveSeedConfigWithTLSErr(s.config.Hosts, s.config.SecureConnection)
	if err != nil {
		return err
	}
	securityCfg, err := createSecurityConfigErr(s.config.Username, s.config.Password, useTLS, s.config.RootCAPath, noTLSSeedNode)
	if err != nil {
		return err
	}
	agentConfig := &gocbcore.DCPAgentConfig{
		BucketName:     s.config.BucketName,
		SeedConfig:     seedCfg,
		SecurityConfig: securityCfg,
		// Keep DisableDecompression=false: gocbcore only force-decompresses GetClusterConfig
		// and NotMyVBucket when DisableDecompression=true, which leaves GetErrorMap, XERROR,
		// GetAllVBSeqnos, and failover-log responses compressed under FeatureSnappyEverywhere.
		CompressionConfig: gocbcore.CompressionConfig{
			Enabled: !s.config.Dcp.Config.DisableCompression,
		},
		DCPConfig: gocbcore.DCPConfig{
			BufferSize:       helpers.ResolveUnionIntOrStringValue(s.config.Dcp.BufferSize),
			UseExpiryOpcode:  opts.UseExpiryOpcode,
			UseChangeStreams: opts.UseChangeStreams,
			UseOSOBackfill:   opts.UseOSOBackfill,
			AgentPriority:    s.config.GetDcpAgentPriority(),
		},
		IoConfig: gocbcore.IoConfig{
			UseCollections: true,
		},
		KVConfig: gocbcore.KVConfig{
			ConnectionBufferSize: uint(helpers.ResolveUnionIntOrStringValue(s.config.Dcp.ConnectionBufferSize)),
			MaxQueueSize:         s.config.Dcp.MaxQueueSize,
		},
	}

	dcpClient, err := gocbcore.CreateDcpAgent(
		agentConfig,
		fmt.Sprintf("%s_%s", s.config.Dcp.Group.Name, uuid.New().String()),
		resolveDcpOpenFlags(opts.UseExpiryOpcode, s.config.Dcp.Config.IncludeXattrs, s.config.Dcp.Config.NoValue),
	)
	if err != nil {
		logger.Log.Error("error while connect to dcp", "error", err)
		return err
	}

	ch := make(chan error, 1)

	_, err = dcpClient.WaitUntilReady(
		time.Now().Add(s.config.Dcp.ConnectionTimeout),
		gocbcore.WaitUntilReadyOptions{
			RetryStrategy: gocbcore.NewBestEffortRetryStrategy(nil),
		},
		func(_ *gocbcore.WaitUntilReadyResult, err error) {
			ch <- err
		},
	)
	if err != nil {
		_ = dcpClient.Close()
		logger.Log.Error("error while wait until ready to dcp", "error", err)
		return err
	}

	if err = <-ch; err != nil {
		_ = dcpClient.Close()
		logger.Log.Error("error while wait until ready to dcp on callback", "error", err)
		return err
	}

	s.agentMu.Lock()
	if s.dcpConnectEpoch != myEpoch {
		s.agentMu.Unlock()
		_ = dcpClient.Close()
		return gocbcore.ErrShutdown
	}
	oldDcpAgent := s.dcpAgent
	s.dcpAgent = dcpClient
	s.agentMu.Unlock()
	if oldDcpAgent != nil {
		_ = oldDcpAgent.Close()
	}
	logger.Log.Info("connected as dcp", "hosts", sanitizeHostsForLog(s.config.Hosts), "bucket", s.config.BucketName)

	return nil
}

func (s *client) GetAgentQueues() []*models.AgentQueue {
	var configSnapshots []*gocbcore.ConfigSnapshot
	var dcp *gocbcore.ConfigSnapshot

	agentConfigSnapshot, err := s.GetAgentConfigSnapshot()
	if err == nil && agentConfigSnapshot != nil {
		configSnapshots = append(configSnapshots, agentConfigSnapshot)
	}
	dcpAgentConfigSnapshot, err := s.GetDcpAgentConfigSnapshot()
	if err == nil && dcpAgentConfigSnapshot != nil {
		dcp = dcpAgentConfigSnapshot
		configSnapshots = append(configSnapshots, dcp)
	}

	clientQueue := make([]*models.AgentQueue, 0, len(configSnapshots))

	for i := range configSnapshots {
		configSnapshot := configSnapshots[i]
		isDcp := configSnapshot == dcp
		clientQueue = append(clientQueue, extractPipelineQueues(configSnapshot, isDcp)...)
	}

	return clientQueue
}

// extractPipelineQueues safely reads immutable pipeline metadata (address and maxItems).
// memdOpQueue.items.len is protected by an unexported sync.Mutex inside gocbcore and
// cannot be read lock-free via reflection without introducing a data race.
func extractPipelineQueues(configSnapshot *gocbcore.ConfigSnapshot, isDcp bool) []*models.AgentQueue {
	if configSnapshot == nil {
		return nil
	}
	snapshot := reflect.ValueOf(configSnapshot)
	if snapshot.Kind() != reflect.Pointer || snapshot.IsNil() {
		return nil
	}
	state := snapshot.Elem().FieldByName("state")
	if !state.IsValid() || state.Kind() != reflect.Pointer || state.IsNil() {
		return nil
	}
	pipelines := state.Elem().FieldByName("pipelines")
	if !pipelines.IsValid() || pipelines.Kind() != reflect.Slice {
		return nil
	}

	result := make([]*models.AgentQueue, 0, pipelines.Len())
	for i := range pipelines.Len() {
		p := pipelines.Index(i)
		if p.Kind() != reflect.Pointer || p.IsNil() {
			continue
		}
		pipeline := p.Elem()
		addrField := pipeline.FieldByName("address")
		maxField := pipeline.FieldByName("maxItems")
		if !addrField.IsValid() || addrField.Kind() != reflect.String ||
			!maxField.IsValid() || !maxField.CanInt() {
			continue
		}

		result = append(result, &models.AgentQueue{
			Address: addrField.String(),
			IsDcp:   isDcp,
			Current: 0,
			Max:     int(maxField.Int()),
		})
	}
	return result
}

func (s *client) DcpClose() {
	s.agentMu.Lock()
	s.dcpConnectEpoch++
	dcpAgent := s.dcpAgent
	s.dcpAgent = nil
	s.agentMu.Unlock()

	if dcpAgent == nil {
		return
	}

	_ = dcpAgent.Close()
	logger.Log.Info("dcp connection closed", "hosts", sanitizeHostsForLog(s.config.Hosts))
}

func (s *client) resolveSeqNoCollectionIDs(ctx context.Context, dcpAgent *gocbcore.DCPAgent, awareCollection bool) ([]uint32, bool, error) {
	hasSupport := dcpAgent != nil && dcpAgent.HasCollectionsSupport()
	return s.resolveSeqNoCollectionIDsWithContext(ctx, hasSupport, awareCollection)
}

func (s *client) resolveSeqNoCollectionIDsWithContext(
	ctx context.Context,
	hasCollectionsSupport, awareCollection bool,
) ([]uint32, bool, error) {
	if !awareCollection || !hasCollectionsSupport {
		return nil, false, nil
	}

	if reg := s.getCollectionRegistry(); reg != nil {
		filter, activeIDs := reg.ActiveFilterWithCollectionIDs()
		switch filter.Mode {
		case StreamFilterModeCollections:
			return filter.CollectionIDs, true, nil
		case StreamFilterModeScope:
			if filter.ScopeDeleted {
				return nil, true, nil
			}
			// Scope-wide streams cover all active collections in the target scope;
			// fall back to bucket-wide seqNos if the scope currently has no collections.
			return activeIDs, len(activeIDs) > 0, nil
		case StreamFilterModeBucket:
			// Bucket-wide streams measure bucket-level seqNos directly.
			return nil, false, nil
		}
	}

	if s.config.HasMultiScopes() && !s.config.IsAllScopes() {
		return s.resolveMultiScopeSeqNoCollectionIDs(ctx)
	}

	if !s.config.IsAllScopes() && !s.config.IsAllCollections() && len(s.config.CollectionNames) > 0 {
		cIds, cidErr := s.getCollectionIDsWithContext(ctx, s.config.ScopeName, s.config.CollectionNames)
		if cidErr != nil {
			return nil, false, cidErr
		}
		collectionIDs := make([]uint32, 0, len(cIds))
		for collectionID := range cIds {
			collectionIDs = append(collectionIDs, collectionID)
		}
		return collectionIDs, len(collectionIDs) > 0, nil
	}

	return nil, false, nil
}

func (s *client) resolveMultiScopeSeqNoCollectionIDs(ctx context.Context) ([]uint32, bool, error) {
	for _, sf := range s.config.Scopes {
		if slices.Contains(sf.Collections, config.WildcardCollectionName) {
			return nil, false, nil
		}
	}
	collectionIDs := make([]uint32, 0)
	for _, sf := range s.config.Scopes {
		cIds, cidErr := s.getCollectionIDsWithContext(ctx, sf.Name, sf.Collections)
		if cidErr != nil {
			return nil, false, cidErr
		}
		for collectionID := range cIds {
			collectionIDs = append(collectionIDs, collectionID)
		}
	}
	slices.Sort(collectionIDs)
	return collectionIDs, len(collectionIDs) > 0, nil
}

func isNonRetryableVBSeqNosErr(err error) bool {
	return errors.Is(err, errNilAgent) ||
		errors.Is(err, gocbcore.ErrShutdown) ||
		errors.Is(err, gocbcore.ErrInvalidArgument) ||
		errors.Is(err, gocbcore.ErrCollectionsUnsupported)
}

func isManifestMissingErr(err error) bool {
	return errors.Is(err, gocbcore.ErrCollectionNotFound) || errors.Is(err, gocbcore.ErrScopeNotFound)
}

func (s *client) fetchNodeVBucketSeqNos(
	ctx context.Context,
	dcpAgent *gocbcore.DCPAgent,
	nodeIdx int,
	opts gocbcore.GetVbucketSeqnoOptions,
	seqNos *wrapper.ConcurrentSwissMap[uint16, uint64],
	seenVBs []atomic.Bool,
) error {
	if dcpAgent == nil {
		return errNilAgent
	}
	opm := NewAsyncOp(ctx)
	errCh := make(chan error, 1)

	op, opErr := dcpAgent.GetVbucketSeqnos(
		nodeIdx, memd.VbucketStateActive, opts,
		func(entries []gocbcore.VbSeqNoEntry, cbErr error) {
			if cbErr == nil {
				for _, entry := range entries {
					if seenVBs != nil && int(entry.VbID) < len(seenVBs) {
						seenVBs[entry.VbID].Store(true)
					}
					entrySeq := uint64(entry.SeqNo)
					seqNos.StoreIf(entry.VbID, func(prev uint64, found bool) (uint64, bool) {
						if !found || entrySeq > prev {
							return entrySeq, true
						}
						return prev, false
					})
				}
			}
			errCh <- cbErr
			opm.Resolve()
		},
	)
	if waitErr := opm.Wait(op, opErr); waitErr != nil {
		return waitErr
	}
	return <-errCh
}

func (s *client) getVBucketSeqNosOnce(
	ctx context.Context,
	awareCollection bool,
) (*wrapper.ConcurrentSwissMap[uint16, uint64], error) {
	dcpAgent := s.getDcpAgent()
	if dcpAgent == nil {
		return nil, errNilAgent
	}
	snapshot, err := dcpAgent.ConfigSnapshot()
	if err != nil {
		return nil, err
	}

	numNodes, err := snapshot.NumServers()
	if err != nil {
		return nil, err
	}
	if numNodes <= 0 {
		return nil, errNoKVServers
	}

	vBuckets, err := snapshot.NumVbuckets()
	if err != nil {
		return nil, err
	}

	collectionIDs, hasCollectionSupport, err := s.resolveSeqNoCollectionIDs(ctx, dcpAgent, awareCollection)
	if err != nil {
		return nil, err
	}

	seqNos := wrapper.CreateConcurrentSwissMap[uint16, uint64](uint64(vBuckets))
	if hasCollectionSupport && len(collectionIDs) == 0 {
		return seqNos, nil
	}

	attemptCtx, cancel := context.WithTimeout(ctx, vbSeqNosAttemptTimeout)
	defer cancel()

	collectionIDSize := max(len(collectionIDs), 1)
	seenByCollection := allocateSeenByCollection(hasCollectionSupport, collectionIDSize, vBuckets)
	eg, egCtx := errgroup.WithContext(attemptCtx)
	eg.SetLimit(defaultVBSeqNosConcurrency)

	for i := 1; i <= numNodes; i++ {
		for j := range collectionIDSize {
			nodeIdx := i
			var seenSlice []atomic.Bool
			if seenByCollection != nil {
				seenSlice = seenByCollection[j]
			}
			opts := gocbcore.GetVbucketSeqnoOptions{}
			if hasCollectionSupport {
				opts.FilterOptions = &gocbcore.GetVbucketSeqnoFilterOptions{
					CollectionID: collectionIDs[j],
				}
			}
			eg.Go(func() error {
				return s.fetchNodeVBucketSeqNos(egCtx, dcpAgent, nodeIdx, opts, seqNos, seenSlice)
			})
		}
	}

	if err = eg.Wait(); err != nil {
		return nil, err
	}
	if vBuckets > 0 && seqNos.Count() < vBuckets {
		return nil, fmt.Errorf("%w: got %d of %d", errIncompleteVBucketSeqNos, seqNos.Count(), vBuckets)
	}
	if err = verifySeenByCollection(seenByCollection, collectionIDs, vBuckets); err != nil {
		return nil, err
	}

	return seqNos, nil
}

func allocateSeenByCollection(hasCollectionSupport bool, collectionIDSize, vBuckets int) [][]atomic.Bool {
	if !hasCollectionSupport || collectionIDSize <= 1 || vBuckets <= 0 {
		return nil
	}
	backing := make([]atomic.Bool, collectionIDSize*vBuckets)
	seenByCollection := make([][]atomic.Bool, collectionIDSize)
	for j := range collectionIDSize {
		seenByCollection[j] = backing[j*vBuckets : (j+1)*vBuckets]
	}
	return seenByCollection
}

func verifySeenByCollection(seenByCollection [][]atomic.Bool, collectionIDs []uint32, vBuckets int) error {
	for j, seenSlice := range seenByCollection {
		count := 0
		for vb := range seenSlice {
			if seenSlice[vb].Load() {
				count++
			}
		}
		if count < vBuckets {
			return fmt.Errorf("%w: collection %d got %d of %d", errIncompleteVBucketSeqNos, collectionIDs[j], count, vBuckets)
		}
	}
	return nil
}

func (s *client) GetVBucketSeqNosWithContext(
	ctx context.Context,
	awareCollection bool,
) (*wrapper.ConcurrentSwissMap[uint16, uint64], error) {
	if ctx == nil {
		ctx = context.Background()
	}

	// DCPAgent.GetVbucketSeqnos uses failFastRetryStrategy internally and targets
	// server indices from a point-in-time ConfigSnapshot. Retry transient socket
	// or topology-transition errors with a fresh ConfigSnapshot until ctx expires.
	delay := s.vbSeqNosRetryDelay
	fixedDelay := delay > 0
	if !fixedDelay {
		delay = vbSeqNosRetryBaseDelay
	}

	manifestSynced := false
	for {
		var (
			seqNos *wrapper.ConcurrentSwissMap[uint16, uint64]
			err    error
		)
		if s.vbSeqNosAttemptFn != nil {
			seqNos, err = s.vbSeqNosAttemptFn(ctx, awareCollection)
		} else {
			seqNos, err = s.getVBucketSeqNosOnce(ctx, awareCollection)
		}
		if err == nil {
			return seqNos, nil
		}
		if awareCollection && isManifestMissingErr(err) {
			reg := s.getCollectionRegistry()
			if !manifestSynced && reg != nil && s.getDcpAgent() != nil {
				manifestSynced = true
				if manifest, mErr := s.getCollectionManifestWithContext(ctx); mErr == nil {
					reg.SyncManifest(manifest)
					continue
				}
			}
			return nil, err
		}
		if ctx.Err() != nil || isNonRetryableVBSeqNosErr(err) {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, err
		}

		logger.Log.Warn("retrying get vBucket seqNos after transient error", "error", err, "retryIn", delay)

		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
		if !fixedDelay && delay < vbSeqNosRetryMaxDelay {
			delay = min(delay*2, vbSeqNosRetryMaxDelay)
		}
	}
}

func (s *client) GetVBucketSeqNos(awareCollection bool) (*wrapper.ConcurrentSwissMap[uint16, uint64], error) {
	ctx, cancel := context.WithTimeout(context.Background(), vbSeqNosTotalTimeout)
	defer cancel()

	return s.GetVBucketSeqNosWithContext(ctx, awareCollection)
}

func (s *client) GetNumVBuckets() int {
	snapshot, err := s.GetDcpAgentConfigSnapshot()
	if err != nil {
		if kvSnapshot, kvErr := s.GetAgentConfigSnapshot(); kvErr == nil {
			snapshot = kvSnapshot
			err = nil
		}
	}
	if err != nil {
		logger.Log.Error("error while get config snapshot", "error", err)
		panic(err)
	}

	vBuckets, err := snapshot.NumVbuckets()
	if err != nil {
		logger.Log.Error("error while get number of vBucket", "error", err)
		panic(err)
	}

	return vBuckets
}

func (s *client) GetAgentConfigSnapshot() (*gocbcore.ConfigSnapshot, error) {
	agent := s.GetAgent()
	if agent == nil {
		return nil, errNilAgent
	}
	return agent.ConfigSnapshot()
}

func (s *client) GetDcpAgentConfigSnapshot() (*gocbcore.ConfigSnapshot, error) {
	dcpAgent := s.getDcpAgent()
	if dcpAgent == nil {
		return nil, errNilAgent
	}
	return dcpAgent.ConfigSnapshot()
}

func isNonRetryableFailoverLogErr(err error) bool {
	return errors.Is(err, errNilAgent) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, gocbcore.ErrShutdown) ||
		errors.Is(err, gocbcore.ErrInvalidArgument)
}

func (s *client) getFailOverLogsOnce(ctx context.Context, vbID uint16) ([]gocbcore.FailoverEntry, error) {
	dcpAgent := s.getDcpAgent()
	if dcpAgent == nil {
		return nil, errNilAgent
	}

	type failoverOutcome struct {
		entries []gocbcore.FailoverEntry
		err     error
	}

	opm := NewAsyncOp(ctx)
	outcomeCh := make(chan failoverOutcome, 1)

	op, err := dcpAgent.GetFailoverLog(
		vbID,
		func(entries []gocbcore.FailoverEntry, err error) {
			outcomeCh <- failoverOutcome{entries: entries, err: err}
			opm.Resolve()
		})

	err = opm.Wait(op, err)
	if err != nil {
		return nil, err
	}

	outcome := <-outcomeCh
	return outcome.entries, outcome.err
}

func (s *client) GetFailOverLogsWithContext(ctx context.Context, vbID uint16) ([]gocbcore.FailoverEntry, error) {
	if s.failoverLogsOnceFn == nil && s.getDcpAgent() == nil {
		return nil, errNilAgent
	}
	if ctx == nil {
		ctx = context.Background()
	}

	// gocbcore.DCPAgent.GetFailoverLog uses failFastRetryStrategy internally, so
	// transient socket/topology errors during failover or rebalance fail immediately.
	// Retry with bounded exponential backoff until ctx expires or is canceled.
	delay := s.failoverLogRetryDelay
	fixedDelay := delay > 0
	if !fixedDelay {
		delay = failoverLogRetryBaseDelay
	}
	for {
		var (
			entries []gocbcore.FailoverEntry
			err     error
		)
		if s.failoverLogsOnceFn != nil {
			entries, err = s.failoverLogsOnceFn(ctx, vbID)
		} else {
			entries, err = s.getFailOverLogsOnce(ctx, vbID)
		}
		if err == nil || isNonRetryableFailoverLogErr(err) || ctx.Err() != nil {
			return entries, err
		}

		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
		if !fixedDelay && delay < failoverLogRetryMaxDelay {
			delay = min(delay*2, failoverLogRetryMaxDelay)
		}
	}
}

func (s *client) GetFailOverLogs(vbID uint16) ([]gocbcore.FailoverEntry, error) {
	if s.failoverLogsOnceFn == nil && s.getDcpAgent() == nil {
		return nil, errNilAgent
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second*60)
	defer cancel()

	return s.GetFailOverLogsWithContext(ctx, vbID)
}

// SelectVbUUIDForSeqNo selects the VbUUID from a Couchbase failover log (newest-first,
// index 0 is most recent) that owns seqNo, i.e., the newest entry with entry.SeqNo <= seqNo.
// Returns 0 if failOverLogs is empty, or the oldest entry's VbUUID if the log is truncated.
// Note: active DCP stream and checkpoint offsets use failOverLogs[0].VbUUID (the latest
// entry) per Couchbase Server FailoverTable::needsRollback semantics so partial snapshots
// crossing a failover boundary do not trigger spurious rollbacks.
func SelectVbUUIDForSeqNo(failOverLogs []gocbcore.FailoverEntry, seqNo gocbcore.SeqNo) gocbcore.VbUUID {
	if len(failOverLogs) == 0 {
		return 0
	}
	for _, entry := range failOverLogs {
		if seqNo >= entry.SeqNo {
			return entry.VbUUID
		}
	}
	return failOverLogs[len(failOverLogs)-1].VbUUID
}

// selectRollbackVbUUID selects the newest entry in a Couchbase failover log (newest-first,
// index 0 is most recent) with entry.SeqNo <= rollbackSeqNo, matching Couchbase DCP rollback
// semantics (pruning entries above rollbackSeqNo and picking index 0).
// Returns (0, 0) if failOverLogs is empty or truncated past rollbackSeqNo.
func selectRollbackVbUUID(failOverLogs []gocbcore.FailoverEntry, rollbackSeqNo gocbcore.SeqNo) (gocbcore.VbUUID, gocbcore.SeqNo) {
	for _, entry := range failOverLogs {
		if rollbackSeqNo >= entry.SeqNo {
			return entry.VbUUID, rollbackSeqNo
		}
	}
	return 0, 0
}

type StreamOpenResult struct {
	VbID        uint16
	VbUUID      gocbcore.VbUUID
	SeqNo       gocbcore.SeqNo
	LatestSeqNo gocbcore.SeqNo
	RolledBack  bool
	FailoverLog []gocbcore.FailoverEntry
}

type StreamOpenAware interface {
	OnStreamOpen(result StreamOpenResult)
}

type FailoverLogAware interface {
	SetFailoverLog(entries []gocbcore.FailoverEntry)
}

type failoverAncestorRetirer interface {
	retireFailoverAncestors(ancestors []gocbcore.FailoverEntry)
}

func (s *client) bestEffortCloseStream(vbID uint16) {
	cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 2*time.Second)
	_ = s.CloseStreamWithContext(cleanupCtx, vbID)
	cleanupCancel()
}

func (s *client) openStreamAttempt(
	parentCtx context.Context,
	vbID uint16,
	vbUUID gocbcore.VbUUID,
	seqNo gocbcore.SeqNo,
	latestSeqNo gocbcore.SeqNo,
	snapStart gocbcore.SeqNo,
	snapEnd gocbcore.SeqNo,
	observer Observer,
	openStreamOptions gocbcore.OpenStreamOptions,
	rolledBack bool,
) error {
	dcpAgent := s.getDcpAgent()
	if dcpAgent == nil {
		return errNilAgent
	}
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	ctx, cancel := context.WithTimeout(parentCtx, time.Minute)
	defer cancel()

	if openStreamOptions.RetryStrategy == nil {
		// Retry transient topology/socket/tmpfail errors while opening a stream.
		// CmdDcpStreamReq is non-idempotent in gocbcore, so socket close on an
		// already-open stream still fires End() cleanly instead of replaying stale seqNos.
		openStreamOptions.RetryStrategy = gocbcore.NewBestEffortRetryStrategy(nil)
	}

	opm := NewAsyncOp(ctx)
	ch := make(chan error, 1)
	var needsStreamCleanup atomic.Bool

	var streamObs gocbcore.StreamObserver = observer
	var attemptGen uint64
	binder, hasBinder := observer.(streamAttemptBinder)
	if hasBinder {
		streamObs, attemptGen = binder.bindStreamAttempt()
	}

	op, err := dcpAgent.OpenStream(
		vbID,
		dcpFlagIgnorePurgedTombstones,
		vbUUID,
		seqNo,
		latestSeqNo,
		snapStart,
		snapEnd,
		streamObs,
		openStreamOptions,
		func(entries []gocbcore.FailoverEntry, cbErr error) {
			if cbErr == nil {
				if len(entries) == 0 {
					needsStreamCleanup.Store(true)
					cbErr = fmt.Errorf("empty failover logs returned on open stream for vbID %d", vbID)
				} else {
					openRes := StreamOpenResult{
						VbID:        vbID,
						VbUUID:      entries[0].VbUUID,
						SeqNo:       seqNo,
						LatestSeqNo: latestSeqNo,
						RolledBack:  rolledBack,
						FailoverLog: entries,
					}
					if hasBinder {
						if !binder.applyStreamOpenForAttempt(attemptGen, entries, openRes) {
							needsStreamCleanup.Store(true)
							cbErr = context.Canceled
						}
					} else {
						if retirer, ok := observer.(failoverAncestorRetirer); ok && len(entries) > 1 {
							retirer.retireFailoverAncestors(entries[1:])
						}
						observer.SetVbUUID(entries[0].VbUUID)
						if flAware, ok := observer.(FailoverLogAware); ok {
							flAware.SetFailoverLog(entries)
						}
						if openAware, ok := observer.(StreamOpenAware); ok {
							openAware.OnStreamOpen(openRes)
						}
					}
				}
			}

			ch <- cbErr
			opm.Resolve()
		},
	)
	if waitErr := opm.Wait(nil, err); waitErr != nil {
		s.cleanupAbortedOpenAttempt(op, binder, hasBinder, attemptGen, vbID,
			op != nil && (errors.Is(waitErr, context.DeadlineExceeded) || errors.Is(waitErr, context.Canceled)))
		return waitErr
	}
	cbErr := <-ch
	if needsStreamCleanup.Load() {
		s.cleanupAbortedOpenAttempt(op, binder, hasBinder, attemptGen, vbID, true)
	}
	return cbErr
}

func (s *client) cleanupAbortedOpenAttempt(
	op gocbcore.PendingOp,
	binder streamAttemptBinder,
	hasBinder bool,
	attemptGen uint64,
	vbID uint16,
	closeServerStream bool,
) {
	// Invalidate attemptGen BEFORE op.Cancel() so any synthetic End emitted by
	// gocbcore on an already-accepted stream is fenced instead of spawning a
	// duplicate reopen goroutine while openStreamAttempt returns an error.
	stillActive := true
	if hasBinder {
		stillActive = binder.invalidateStreamAttempt(attemptGen)
	}
	if op != nil {
		op.Cancel()
	}
	if closeServerStream && stillActive {
		// gocbcore's op.Cancel() removes the pending open locally without sending
		// CmdDcpCloseStream; issue a bounded best-effort CloseStream only when this
		// attempt was not already superseded by a newer open attempt on vbID.
		s.bestEffortCloseStream(vbID)
	}
}

func (s *client) buildOpenStreamOptions(collectionIDs map[uint32]string) (gocbcore.OpenStreamOptions, error) {
	dcpAgent := s.getDcpAgent()
	if dcpAgent == nil || !dcpAgent.HasCollectionsSupport() {
		return gocbcore.OpenStreamOptions{}, nil
	}

	ids := make([]uint32, 0, len(collectionIDs))
	for id := range collectionIDs {
		ids = append(ids, id)
	}
	return s.buildOpenStreamOptionsFromFilter(StreamFilter{
		Mode:          StreamFilterModeCollections,
		CollectionIDs: ids,
	})
}

func (s *client) buildOpenStreamOptionsFromFilter(filter StreamFilter) (gocbcore.OpenStreamOptions, error) {
	dcpAgent := s.getDcpAgent()
	hasCollections := dcpAgent != nil && dcpAgent.HasCollectionsSupport()
	return buildOpenStreamOptionsForFilter(filter, hasCollections)
}

func buildOpenStreamOptionsForFilter(filter StreamFilter, hasCollections bool) (gocbcore.OpenStreamOptions, error) {
	openStreamOptions := gocbcore.OpenStreamOptions{}
	if !hasCollections {
		return openStreamOptions, nil
	}

	openStreamOptions.ManifestOptions = &gocbcore.OpenStreamManifestOptions{ManifestUID: 0}
	switch filter.Mode {
	case StreamFilterModeBucket:
		// Nil FilterOptions streams every scope and collection in the bucket.
	case StreamFilterModeScope:
		if filter.ScopeDeleted {
			return gocbcore.OpenStreamOptions{}, gocbcore.ErrDCPStreamFilterEmpty
		}
		openStreamOptions.FilterOptions = &gocbcore.OpenStreamFilterOptions{ScopeID: filter.ScopeID}
	case StreamFilterModeCollections:
		if len(filter.CollectionIDs) == 0 {
			return gocbcore.OpenStreamOptions{}, gocbcore.ErrDCPStreamFilterEmpty
		}
		openStreamOptions.FilterOptions = &gocbcore.OpenStreamFilterOptions{CollectionIDs: filter.CollectionIDs}
	}
	return openStreamOptions, nil
}

func (s *client) invokeOpenStreamAttempt(
	ctx context.Context,
	vbID uint16,
	vbUUID gocbcore.VbUUID,
	seqNo gocbcore.SeqNo,
	latestSeqNo gocbcore.SeqNo,
	snapStart gocbcore.SeqNo,
	snapEnd gocbcore.SeqNo,
	observer Observer,
	openStreamOptions gocbcore.OpenStreamOptions,
	rolledBack bool,
) error {
	if s.openStreamAttemptFn != nil {
		return s.openStreamAttemptFn(
			ctx, vbID, vbUUID, seqNo, latestSeqNo, snapStart, snapEnd, observer, openStreamOptions, rolledBack,
		)
	}
	return s.openStreamAttempt(
		ctx, vbID, vbUUID, seqNo, latestSeqNo, snapStart, snapEnd, observer, openStreamOptions, rolledBack,
	)
}

func (s *client) openStreamWithRollback(
	ctx context.Context,
	vbID uint16,
	failedSeqNo gocbcore.SeqNo,
	rollbackSeqNo gocbcore.SeqNo,
	latestSeqNo gocbcore.SeqNo,
	observer Observer,
	openStreamOptions gocbcore.OpenStreamOptions,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	currentRollbackSeqNo := rollbackSeqNo

	for attempt := range maxRollbackAttempts {
		logger.Log.Info(
			"open stream with rollback",
			"vbID", vbID,
			"failedSeqNo", failedSeqNo,
			"rollbackSeqNo", currentRollbackSeqNo,
			"attempt", attempt+1,
		)

		failOverCtx, failOverCancel := context.WithTimeout(ctx, time.Minute)
		failOverLogs, err := s.GetFailOverLogsWithContext(failOverCtx, vbID)
		failOverCancel()
		if err != nil {
			logger.Log.Error("error while get failOver logs when rollback", "error", err)
			return err
		}

		targetUUID, effectiveSeqNo := selectRollbackVbUUID(failOverLogs, currentRollbackSeqNo)
		attemptLatestSeqNo := latestSeqNo
		// In finite mode, any DCP rollback may drop the vBucket's current high seqNo below
		// latestSeqNo (e.g., hard failover to a lagging replica). Always clamp the rolled-back
		// stream's end seqNo against the server's bucket-level high seqNo so finite mode
		// terminates promptly instead of waiting indefinitely for future writes.
		if latestSeqNo != gocbcore.SeqNo(helpers.MaxIntValue) {
			seqNos, seqErr := s.getRollbackSeqNosCoalesced(ctx)
			if seqErr != nil {
				logger.Log.Error("error while getting vBucket seqNos for finite rollback clamp", "vbID", vbID, "error", seqErr)
				return seqErr
			}
			serverSeq, ok := seqNos.Load(vbID)
			if !ok {
				return fmt.Errorf("missing vBucket %d seqNo after rollback", vbID)
			}
			attemptLatestSeqNo = max(effectiveSeqNo, min(latestSeqNo, gocbcore.SeqNo(serverSeq)))
		}
		err = s.invokeOpenStreamAttempt(
			ctx, vbID, targetUUID, effectiveSeqNo, attemptLatestSeqNo, effectiveSeqNo, effectiveSeqNo, observer, openStreamOptions, true,
		)
		if err == nil {
			return nil
		}

		var nestedRollback gocbcore.DCPRollbackError
		if errors.As(err, &nestedRollback) {
			s.streamRollbacks.Add(1)
			currentRollbackSeqNo = nestedRollback.SeqNo
			continue
		}

		return err
	}

	return fmt.Errorf("exceeded max rollback attempts (%d) for vbID %d", maxRollbackAttempts, vbID)
}

func (s *client) getRollbackSeqNosCoalesced(ctx context.Context) (*wrapper.ConcurrentSwissMap[uint16, uint64], error) {
	ch := s.rollbackSeqNoGroup.DoChan("rollback-seqnos", func() (any, error) {
		seqCtx, seqCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer seqCancel()
		return s.GetVBucketSeqNosWithContext(seqCtx, false)
	})
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case res := <-ch:
		if res.Err != nil {
			return nil, res.Err
		}
		seqNos, _ := res.Val.(*wrapper.ConcurrentSwissMap[uint16, uint64])
		return seqNos, nil
	}
}

func (s *client) openStreamWithOptions(
	ctx context.Context,
	vbID uint16,
	openStreamOptions gocbcore.OpenStreamOptions,
	offset *models.Offset,
	observer Observer,
) error {
	if s.openStreamAttemptFn == nil && s.getDcpAgent() == nil {
		return errNilAgent
	}
	if offset == nil {
		return fmt.Errorf("nil offset for vbID %d", vbID)
	}
	if observer == nil {
		return fmt.Errorf("nil observer for vbID %d", vbID)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var startSeqNo, endSeqNo uint64
	if offset.SnapshotMarker != nil {
		startSeqNo = offset.StartSeqNo
		endSeqNo = offset.EndSeqNo
	}

	err := s.invokeOpenStreamAttempt(
		ctx,
		vbID,
		offset.VbUUID,
		gocbcore.SeqNo(offset.SeqNo),
		gocbcore.SeqNo(offset.LatestSeqNo),
		gocbcore.SeqNo(startSeqNo),
		gocbcore.SeqNo(endSeqNo),
		observer,
		openStreamOptions,
		false,
	)
	if err != nil {
		var rollbackErr gocbcore.DCPRollbackError
		if errors.As(err, &rollbackErr) {
			s.streamRollbacks.Add(1)
			logger.Log.Info("need to rollback", "vbID", vbID, "vbUUID", offset.VbUUID)
			return s.openStreamWithRollback(ctx, vbID, gocbcore.SeqNo(offset.SeqNo), rollbackErr.SeqNo,
				gocbcore.SeqNo(offset.LatestSeqNo), observer, openStreamOptions)
		}
	}
	return err
}

func (s *client) OpenStream(
	vbID uint16,
	collectionIDs map[uint32]string,
	offset *models.Offset,
	observer Observer,
) error {
	return s.OpenStreamWithContext(context.Background(), vbID, collectionIDs, offset, observer)
}

func (s *client) OpenStreamWithContext(
	ctx context.Context,
	vbID uint16,
	collectionIDs map[uint32]string,
	offset *models.Offset,
	observer Observer,
) error {
	if s.getDcpAgent() == nil {
		return errNilAgent
	}
	opts, err := s.buildOpenStreamOptions(collectionIDs)
	if err != nil {
		return err
	}
	return s.openStreamWithOptions(ctx, vbID, opts, offset, observer)
}

func (s *client) OpenStreamWithFilter(
	vbID uint16,
	filter StreamFilter,
	offset *models.Offset,
	observer Observer,
) error {
	return s.OpenStreamWithFilterContext(context.Background(), vbID, filter, offset, observer)
}

func (s *client) OpenStreamWithFilterContext(
	ctx context.Context,
	vbID uint16,
	filter StreamFilter,
	offset *models.Offset,
	observer Observer,
) error {
	if s.getDcpAgent() == nil {
		return errNilAgent
	}
	opts, err := s.buildOpenStreamOptionsFromFilter(filter)
	if err != nil {
		return err
	}
	return s.openStreamWithOptions(ctx, vbID, opts, offset, observer)
}

func (s *client) CloseStream(vbID uint16) error {
	if s.getDcpAgent() == nil {
		return errNilAgent
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second*60)
	defer cancel()

	return s.CloseStreamWithContext(ctx, vbID)
}

func (s *client) CloseStreamWithContext(ctx context.Context, vbID uint16) error {
	dcpAgent := s.getDcpAgent()
	if dcpAgent == nil {
		return errNilAgent
	}
	if ctx == nil {
		ctx = context.Background()
	}

	callCtx, cancel := context.WithTimeout(ctx, time.Second*60)
	defer cancel()

	opm := NewAsyncOp(callCtx)
	ch := make(chan error, 1)

	op, err := dcpAgent.CloseStream(
		vbID,
		gocbcore.CloseStreamOptions{},
		func(err error) {
			ch <- err
			opm.Resolve()
		},
	)

	err = opm.Wait(op, err)
	if err != nil {
		return err
	}

	return <-ch
}

func (s *client) getCollectionID(ctx context.Context, scopeName string, collectionName string) (uint32, error) {
	agent := s.GetAgent()
	if agent == nil {
		return 0, errNilAgent
	}

	type colIDOutcome struct {
		id  uint32
		err error
	}

	opm := NewAsyncOp(ctx)
	outcomeCh := make(chan colIDOutcome, 1)

	op, err := agent.GetCollectionID(
		scopeName,
		collectionName,
		gocbcore.GetCollectionIDOptions{
			Deadline:      resolveDocOpDeadline(ctx),
			RetryStrategy: gocbcore.NewBestEffortRetryStrategy(nil),
		},
		func(result *gocbcore.GetCollectionIDResult, err error) {
			var cid uint32
			if err == nil && result != nil {
				cid = result.CollectionID
			}
			outcomeCh <- colIDOutcome{id: cid, err: err}
			opm.Resolve()
		},
	)
	err = opm.Wait(op, err)
	if err != nil {
		return 0, err
	}

	outcome := <-outcomeCh
	return outcome.id, outcome.err
}

func (s *client) GetCollectionManifest() (*gocbcore.Manifest, error) {
	return s.getCollectionManifestWithContext(context.Background())
}

func (s *client) getCollectionManifestWithContext(parent context.Context) (*gocbcore.Manifest, error) {
	dcpAgent := s.getDcpAgent()
	if dcpAgent == nil || !dcpAgent.HasCollectionsSupport() {
		return nil, nil
	}
	agent := s.GetAgent()
	if agent == nil {
		return nil, errNilAgent
	}
	if parent == nil {
		parent = context.Background()
	}

	ctx, cancel := context.WithTimeout(parent, time.Minute)
	defer cancel()

	type manifestOutcome struct {
		manifest *gocbcore.Manifest
		err      error
	}

	opm := NewAsyncOp(ctx)
	outcomeCh := make(chan manifestOutcome, 1)

	op, err := agent.GetCollectionManifest(
		gocbcore.GetCollectionManifestOptions{
			Deadline:      resolveDocOpDeadline(ctx),
			RetryStrategy: gocbcore.NewBestEffortRetryStrategy(nil),
		},
		func(result *gocbcore.GetCollectionManifestResult, cbErr error) {
			if cbErr != nil {
				outcomeCh <- manifestOutcome{err: cbErr}
				opm.Resolve()
				return
			}
			if result == nil {
				outcomeCh <- manifestOutcome{err: errors.New("empty collection manifest result")}
				opm.Resolve()
				return
			}
			var manifest gocbcore.Manifest
			if uErr := json.Unmarshal(result.Manifest, &manifest); uErr != nil {
				outcomeCh <- manifestOutcome{err: uErr}
				opm.Resolve()
				return
			}
			outcomeCh <- manifestOutcome{manifest: &manifest}
			opm.Resolve()
		},
	)
	if waitErr := opm.Wait(op, err); waitErr != nil {
		return nil, waitErr
	}

	outcome := <-outcomeCh
	return outcome.manifest, outcome.err
}

func (s *client) GetCollectionIDs(scopeName string, collectionNames []string) (map[uint32]string, error) {
	return s.getCollectionIDsWithContext(context.Background(), scopeName, collectionNames)
}

func (s *client) getCollectionIDsWithContext(
	parent context.Context,
	scopeName string,
	collectionNames []string,
) (map[uint32]string, error) {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeout(parent, time.Minute)
	defer cancel()

	collectionIDs := map[uint32]string{}

	dcpAgent := s.getDcpAgent()
	if dcpAgent != nil && dcpAgent.HasCollectionsSupport() {
		for _, collectionName := range collectionNames {
			collectionID, err := s.getCollectionID(ctx, scopeName, collectionName)
			if err != nil {
				logger.Log.Error("error while get collection ids", "error", err)
				return nil, err
			}

			collectionIDs[collectionID] = collectionName
		}
	}

	return collectionIDs, nil
}

func NewClient(config *config.Dcp) Client {
	return &client{
		agent:    nil,
		dcpAgent: nil,
		config:   config,
	}
}
