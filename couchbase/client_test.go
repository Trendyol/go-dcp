package couchbase

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/tracing"
	"github.com/Trendyol/go-dcp/wrapper"
	"github.com/couchbase/gocbcore/v10"
	"github.com/couchbase/gocbcore/v10/connstr"
	"github.com/couchbase/gocbcore/v10/memd"
)

func TestClient_ResolveHttpAddress(t *testing.T) {
	t.Run("single host with port", func(t *testing.T) {
		resolvedHosts := resolveHostsAsHTTP([]string{"localhost:8091"})
		if !reflect.DeepEqual(resolvedHosts, []string{"localhost:8091"}) {
			t.Errorf("Unexpected result. got %v", resolvedHosts)
		}
	})

	t.Run("single host without port", func(t *testing.T) {
		resolvedHosts := resolveHostsAsHTTP([]string{"localhost"})
		if !reflect.DeepEqual(resolvedHosts, []string{"localhost:8091"}) {
			t.Errorf("Unexpected result. got %v", resolvedHosts)
		}
	})

	t.Run("multi host with port", func(t *testing.T) {
		givenHosts := []string{"localhost:8091", "localhost_2:8091", "localhost_3:8091"}
		resolvedHosts := resolveHostsAsHTTP(givenHosts)
		if !reflect.DeepEqual(resolvedHosts, givenHosts) {
			t.Errorf("Unexpected result. got %v", resolvedHosts)
		}
	})

	t.Run("multi host without port", func(t *testing.T) {
		resolvedHosts := resolveHostsAsHTTP([]string{"localhost", "localhost_2", "localhost_3"})
		expected := []string{"localhost:8091", "localhost_2:8091", "localhost_3:8091"}
		if !reflect.DeepEqual(resolvedHosts, expected) {
			t.Errorf("Unexpected result. got %v want %v", resolvedHosts, expected)
		}
	})

	t.Run("invalid connection string panics on parse", func(t *testing.T) {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected panic on invalid connection string scheme")
			}
		}()
		resolveHostsAsHTTP([]string{"ftp://localhost"})
	})

	t.Run("invalid connection string panics on resolve", func(t *testing.T) {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected panic on invalid port for scheme")
			}
		}()
		resolveHostsAsHTTP([]string{"couchbase://localhost:8091"})
	})
}

func TestClient_ServiceEndpointAndLatencies(t *testing.T) {
	printLatenciesOfServiceEndpoints(nil)

	res := &gocbcore.PingResult{
		Services: map[gocbcore.ServiceType][]gocbcore.EndpointPingResult{
			gocbcore.MemdService: {
				{Endpoint: "bad:11210", State: gocbcore.PingStateError, Error: errors.New("fail"), Latency: time.Millisecond},
				{Endpoint: "ok:11210", State: gocbcore.PingStateOK, Latency: 2 * time.Millisecond},
			},
			gocbcore.MgmtService: {
				{Endpoint: "down:8091", State: gocbcore.PingStateTimeout, Latency: time.Second},
			},
		},
	}

	printLatenciesOfServiceEndpoints(res)

	if got := getServiceEndpoint(res, gocbcore.MemdService); got != "ok:11210" {
		t.Fatalf("MemdService endpoint = %q, want ok:11210", got)
	}
	if got := getServiceEndpoint(res, gocbcore.MgmtService); got != "" {
		t.Fatalf("MgmtService endpoint = %q, want empty", got)
	}
	if got := getServiceEndpoint(res, gocbcore.N1qlService); got != "" {
		t.Fatalf("missing service endpoint = %q, want empty", got)
	}
}

func writeTestCertPEM(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "test-ca"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IsCA:         true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	certPath := filepath.Join(t.TempDir(), "ca.pem")
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	if err := os.WriteFile(certPath, pemBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	return certPath
}

func TestClient_SecurityConfigAndTLS(t *testing.T) {
	insecure := CreateSecurityConfig("user", "pass", false, "")
	if insecure.UseTLS || insecure.TLSRootCAProvider != nil {
		t.Fatal("expected insecure security config")
	}

	certPath := writeTestCertPEM(t)
	secure := CreateSecurityConfig("user", "pass", true, certPath)
	if !secure.UseTLS || secure.TLSRootCAProvider == nil {
		t.Fatal("expected secure config with TLSRootCAProvider")
	}
	if pool := secure.TLSRootCAProvider(); pool == nil {
		t.Fatal("expected non-nil cert pool")
	}

	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic on missing cert file")
		}
	}()
	CreateTLSRootCaProvider(filepath.Join(t.TempDir(), "does-not-exist.pem"))
}

func TestClient_BasicHelpersAndSameHost(t *testing.T) {
	cfg := &config.Dcp{
		Hosts: []string{"h2:8091", "h1:8091"},
		Metadata: config.Metadata{
			Config: map[string]string{
				config.CouchbaseMetadataHostsConfig: "h1:8091,h2:8091",
			},
		},
	}

	c := NewClient(cfg).(*client)
	if c.GetAgent() != nil || c.GetMetaAgent() != nil {
		t.Fatal("expected nil agents before Connect")
	}
	if !c.isDcpAndMetadataSameHost() {
		t.Fatal("expected isDcpAndMetadataSameHost true for reordered identical hosts")
	}

	cfg.Metadata.Config[config.CouchbaseMetadataHostsConfig] = "h3:8091"
	if c.isDcpAndMetadataSameHost() {
		t.Fatal("expected isDcpAndMetadataSameHost false for different hosts")
	}

	// Safe Close/DcpClose on nil agents.
	c.Close()
	c.DcpClose()
}

func TestClient_HardeningHelpers(t *testing.T) {
	// Bare host under TLS defaults to SSL port 18091.
	tlsHosts := resolveHostsAsHTTPWithTLS([]string{"cb-node"}, true)
	if !reflect.DeepEqual(tlsHosts, []string{"cb-node:18091"}) {
		t.Fatalf("resolveHostsAsHTTPWithTLS = %v, want [cb-node:18091]", tlsHosts)
	}

	// Secure config with empty rootCAPath allows system CAs without panicking.
	secSys := CreateSecurityConfig("u", "p", true, "")
	if !secSys.UseTLS || secSys.TLSRootCAProvider != nil {
		t.Fatal("expected system CA fallback when rootCAPath is empty")
	}

	// Malformed PEM cert panics loudly instead of silently returning empty pool.
	badCert := filepath.Join(t.TempDir(), "bad.pem")
	if err := os.WriteFile(badCert, []byte("not-a-pem"), 0o600); err != nil {
		t.Fatal(err)
	}
	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected panic on malformed PEM cert")
			}
		}()
		CreateTLSRootCaProvider(badCert)
	}()

	// canReuseSourceAgentForMetadata must reject credential or TLS mismatches.
	c := NewClient(&config.Dcp{
		Hosts:            []string{"h1:8091"},
		BucketName:       "b",
		Username:         "u1",
		Password:         "p1",
		SecureConnection: false,
	}).(*client)
	metaSame := &config.CouchbaseMetadata{Hosts: []string{"h1:8091"}, Bucket: "b", Username: "u1", Password: "p1"}
	metaTLS := &config.CouchbaseMetadata{Hosts: []string{"h1:8091"}, Bucket: "b", Username: "u1", Password: "p1", SecureConnection: true}
	if !c.canReuseSourceAgentForMetadata(metaSame) || c.canReuseSourceAgentForMetadata(metaTLS) {
		t.Fatal("unexpected canReuseSourceAgentForMetadata results")
	}

	// Nil agent operations return errNilAgent cleanly instead of panicking.
	if _, err := c.Ping(); !errors.Is(err, errNilAgent) {
		t.Fatalf("Ping err = %v, want errNilAgent", err)
	}
	if _, err := c.GetFailOverLogs(0); !errors.Is(err, errNilAgent) {
		t.Fatalf("GetFailOverLogs err = %v, want errNilAgent", err)
	}
	if err := c.OpenStream(0, nil, nil, nil); !errors.Is(err, errNilAgent) {
		t.Fatalf("OpenStream err = %v, want errNilAgent", err)
	}
	if err := c.CloseStream(0); !errors.Is(err, errNilAgent) {
		t.Fatalf("CloseStream err = %v, want errNilAgent", err)
	}
	if queues := c.GetAgentQueues(); len(queues) != 0 {
		t.Fatalf("expected empty queues for nil agents, got %d", len(queues))
	}
	if queues := extractPipelineQueues(nil, false); queues != nil {
		t.Fatalf("expected nil queues for nil snapshot")
	}
}

func TestSelectRollbackVbUUID(t *testing.T) {
	// selectRollbackVbUUID handles newest-first multi-entry logs, duplicate head seqNos,
	// empty logs, and truncated failover logs.
	multiLogs := []gocbcore.FailoverEntry{
		{VbUUID: 30, SeqNo: 80},
		{VbUUID: 20, SeqNo: 50},
		{VbUUID: 10, SeqNo: 0},
	}
	for _, tc := range []struct {
		logs    []gocbcore.FailoverEntry
		seq     gocbcore.SeqNo
		wantID  gocbcore.VbUUID
		wantSeq gocbcore.SeqNo
	}{
		{multiLogs, 100, 30, 100},
		{multiLogs, 80, 30, 80},
		{multiLogs, 60, 20, 60},
		{multiLogs, 50, 20, 50},
		{multiLogs, 49, 10, 49},
		{multiLogs, 0, 10, 0},
		{[]gocbcore.FailoverEntry{{VbUUID: 20, SeqNo: 0}, {VbUUID: 10, SeqNo: 0}}, 0, 20, 0},
		{[]gocbcore.FailoverEntry{{VbUUID: 20, SeqNo: 100}}, 50, 0, 0},
		{[]gocbcore.FailoverEntry{{VbUUID: 20, SeqNo: 100}}, 0, 0, 0},
		{nil, 50, 0, 0},
		{nil, 0, 0, 0},
	} {
		uuid, seq := selectRollbackVbUUID(tc.logs, tc.seq)
		if uuid != tc.wantID || seq != tc.wantSeq {
			t.Fatalf("selectRollbackVbUUID(%v, %d) = (%d, %d), want (%d, %d)",
				tc.logs, tc.seq, uuid, seq, tc.wantID, tc.wantSeq)
		}
	}
}

func TestSelectVbUUIDForSeqNo(t *testing.T) {
	multiLogs := []gocbcore.FailoverEntry{
		{VbUUID: 30, SeqNo: 80},
		{VbUUID: 20, SeqNo: 50},
		{VbUUID: 10, SeqNo: 0},
	}
	if got := SelectVbUUIDForSeqNo(nil, 10); got != 0 {
		t.Fatalf("SelectVbUUIDForSeqNo(nil, 10) = %d, want 0", got)
	}
	for _, tc := range []struct {
		seq  gocbcore.SeqNo
		want gocbcore.VbUUID
	}{
		{0, 10},
		{49, 10},
		{50, 20},
		{79, 20},
		{80, 30},
		{500, 30},
	} {
		if got := SelectVbUUIDForSeqNo(multiLogs, tc.seq); got != tc.want {
			t.Fatalf("SelectVbUUIDForSeqNo(seq=%d) = %d, want %d", tc.seq, got, tc.want)
		}
	}
	if got := SelectVbUUIDForSeqNo([]gocbcore.FailoverEntry{{VbUUID: 20, SeqNo: 100}}, 50); got != 20 {
		t.Fatalf("truncated SelectVbUUIDForSeqNo(50) = %d, want 20", got)
	}
}

func TestClient_SanitizeAndIPv6Resolution(t *testing.T) {
	// sanitizeHostsForLog masks credentials with '@' in username/password and leaves query '@' intact.
	sanitized := sanitizeHostsForLog([]string{
		"http://alice@corp.com:p@ssword@cb1:8091/bucket?opt=a@b",
		"couchbase://cb2:11210/bucket?opt=a@b",
		"cb3:8091",
	})
	if sanitized[0] != "http://*****@cb1:8091/bucket?opt=a@b" ||
		sanitized[1] != "couchbase://cb2:11210/bucket?opt=a@b" ||
		sanitized[2] != "cb3:8091" {
		t.Fatalf("unexpected sanitized hosts: %v", sanitized)
	}

	// IPv6 host resolution must not double-bracket [::1].
	ipv6Hosts := resolveHostsAsHTTPWithTLS([]string{"[::1]:8091", "[::1]"}, true)
	if !reflect.DeepEqual(ipv6Hosts, []string{"[::1]:8091", "[::1]:18091"}) {
		t.Fatalf("IPv6 hosts double-bracketed or malformed: %v", ipv6Hosts)
	}
}

func TestClient_ResolveDcpOpenFlags(t *testing.T) {
	if got := resolveDcpOpenFlags(false, false, false); got != memd.DcpOpenFlagProducer {
		t.Fatalf("resolveDcpOpenFlags(false, false, false) = %v, want %v", got, memd.DcpOpenFlagProducer)
	}
	wantExpiry := memd.DcpOpenFlagProducer | memd.DcpOpenFlagIncludeDeleteTimes
	if got := resolveDcpOpenFlags(true, false, false); got != wantExpiry {
		t.Fatalf("resolveDcpOpenFlags(true, false, false) = %v, want %v", got, wantExpiry)
	}
	wantXattr := memd.DcpOpenFlagProducer | memd.DcpOpenFlagIncludeXattrs
	if got := resolveDcpOpenFlags(false, true, false); got != wantXattr {
		t.Fatalf("resolveDcpOpenFlags(false, true, false) = %v, want %v", got, wantXattr)
	}
	wantNoValue := memd.DcpOpenFlagProducer | memd.DcpOpenFlagNoValue
	if got := resolveDcpOpenFlags(false, false, true); got != wantNoValue {
		t.Fatalf("resolveDcpOpenFlags(false, false, true) = %v, want %v", got, wantNoValue)
	}
	wantAll := memd.DcpOpenFlagProducer | memd.DcpOpenFlagIncludeDeleteTimes | memd.DcpOpenFlagIncludeXattrs | memd.DcpOpenFlagNoValue
	if got := resolveDcpOpenFlags(true, true, true); got != wantAll {
		t.Fatalf("resolveDcpOpenFlags(true, true, true) = %v, want %v", got, wantAll)
	}
}

func TestClient_ContextStreamAndFailoverLogHelpers(t *testing.T) {
	c := NewClient(&config.Dcp{
		Hosts:      []string{"h1:8091"},
		BucketName: "b",
	}).(*client)

	if _, err := c.GetFailOverLogsWithContext(context.Background(), 0); !errors.Is(err, errNilAgent) {
		t.Fatalf("GetFailOverLogsWithContext err = %v, want errNilAgent", err)
	}
	if err := c.OpenStreamWithContext(context.Background(), 0, nil, nil, nil); !errors.Is(err, errNilAgent) {
		t.Fatalf("OpenStreamWithContext err = %v, want errNilAgent", err)
	}
	if err := c.OpenStreamWithFilterContext(context.Background(), 0, StreamFilter{}, nil, nil); !errors.Is(err, errNilAgent) {
		t.Fatalf("OpenStreamWithFilterContext err = %v, want errNilAgent", err)
	}
	if err := c.CloseStreamWithContext(context.Background(), 0); !errors.Is(err, errNilAgent) {
		t.Fatalf("CloseStreamWithContext err = %v, want errNilAgent", err)
	}

	retryable := []error{
		gocbcore.ErrTemporaryFailure,
		gocbcore.ErrBusy,
		gocbcore.ErrSocketClosed,
		gocbcore.ErrRequestCanceled,
		gocbcore.ErrTimeout,
		gocbcore.ErrUnambiguousTimeout,
		gocbcore.ErrAmbiguousTimeout,
	}
	for _, err := range retryable {
		if isNonRetryableFailoverLogErr(err) {
			t.Fatalf("expected %v to be retryable", err)
		}
	}

	nonRetryable := []error{
		context.Canceled,
		context.DeadlineExceeded,
		gocbcore.ErrShutdown,
		gocbcore.ErrInvalidArgument,
		errNilAgent,
	}
	for _, err := range nonRetryable {
		if !isNonRetryableFailoverLogErr(err) {
			t.Fatalf("expected %v to be non-retryable", err)
		}
	}
}

func TestClient_ResolveSeedConfig_SRVAndNSServer(t *testing.T) {
	origResolve := resolveConnStr
	t.Cleanup(func() { resolveConnStr = origResolve })

	t.Run("preserves SRVRecord and MemdAddrs", func(t *testing.T) {
		resolveConnStr = func(spec connstr.ConnSpec) (connstr.ResolvedConnSpec, error) {
			return connstr.ResolvedConnSpec{
				MemdHosts: []connstr.Address{
					{Host: "node1.cb.example.com", Port: 11210},
					{Host: "[::1]", Port: 11210},
				},
				SrvRecord: &connstr.SrvRecord{
					Proto:  "tcp",
					Scheme: "couchbase",
					Host:   "cb.example.com",
				},
			}, nil
		}

		seed := resolveSeedConfig([]string{"couchbase://cb.example.com"}, false)
		wantSRV := &gocbcore.SRVRecord{Proto: "tcp", Scheme: "couchbase", Host: "cb.example.com"}
		if !reflect.DeepEqual(seed.SRVRecord, wantSRV) {
			t.Fatalf("SRVRecord = %+v, want %+v", seed.SRVRecord, wantSRV)
		}
		wantMemd := []string{"node1.cb.example.com:11210", "[::1]:11210"}
		if !reflect.DeepEqual(seed.MemdAddrs, wantMemd) {
			t.Fatalf("MemdAddrs = %v, want %v", seed.MemdAddrs, wantMemd)
		}
		if len(seed.HTTPAddrs) != 0 {
			t.Fatalf("expected empty HTTPAddrs for pure SRV resolution, got %v", seed.HTTPAddrs)
		}
	})

	t.Run("supports ns_server host", func(t *testing.T) {
		resolveConnStr = func(spec connstr.ConnSpec) (connstr.ResolvedConnSpec, error) {
			return connstr.ResolvedConnSpec{
				NSServerHost: &connstr.Address{Host: "127.0.0.1", Port: 8091},
			}, nil
		}

		seed := resolveSeedConfig([]string{"ns_server://127.0.0.1:8091"}, false)
		if !reflect.DeepEqual(seed.HTTPAddrs, []string{"127.0.0.1:8091"}) {
			t.Fatalf("HTTPAddrs = %v, want [127.0.0.1:8091]", seed.HTTPAddrs)
		}
		if seed.SRVRecord != nil {
			t.Fatalf("expected nil SRVRecord, got %+v", seed.SRVRecord)
		}
	})
}

func TestClient_GetVBucketSeqNosWithContext_RetriesTransientErrors(t *testing.T) {
	t.Run("retries transient topology errors including per-attempt timeout", func(t *testing.T) {
		c := NewClient(&config.Dcp{Hosts: []string{"h1:8091"}, BucketName: "b"}).(*client)
		c.vbSeqNosRetryDelay = time.Millisecond

		transientErrs := []error{
			gocbcore.ErrSocketClosed,
			errNoKVServers,
			context.DeadlineExceeded, // simulates inner attemptCtx timeout while outer ctx is still active
		}
		attempts := 0
		c.vbSeqNosAttemptFn = func(_ context.Context, _ bool) (*wrapper.ConcurrentSwissMap[uint16, uint64], error) {
			attempts++
			if attempts <= len(transientErrs) {
				return nil, transientErrs[attempts-1]
			}
			m := wrapper.CreateConcurrentSwissMap[uint16, uint64](2)
			m.Store(0, 42)
			m.Store(1, 99)
			return m, nil
		}

		seqNos, err := c.GetVBucketSeqNosWithContext(context.Background(), false)
		if err != nil {
			t.Fatalf("unexpected error after transient retries: %v", err)
		}
		if attempts != 4 {
			t.Fatalf("attempts = %d, want 4", attempts)
		}
		if v, ok := seqNos.Load(0); !ok || v != 42 {
			t.Fatalf("vb 0 seqNo = (%d, %v), want (42, true)", v, ok)
		}
		if v, ok := seqNos.Load(1); !ok || v != 99 {
			t.Fatalf("vb 1 seqNo = (%d, %v), want (99, true)", v, ok)
		}
	})

	t.Run("does not retry non-retryable errors", func(t *testing.T) {
		for _, permanentErr := range []error{
			errNilAgent,
			gocbcore.ErrShutdown,
			gocbcore.ErrInvalidArgument,
			gocbcore.ErrCollectionsUnsupported,
		} {
			c := NewClient(&config.Dcp{Hosts: []string{"h1:8091"}, BucketName: "b"}).(*client)
			c.vbSeqNosRetryDelay = time.Millisecond
			attempts := 0
			c.vbSeqNosAttemptFn = func(_ context.Context, _ bool) (*wrapper.ConcurrentSwissMap[uint16, uint64], error) {
				attempts++
				return nil, permanentErr
			}

			_, err := c.GetVBucketSeqNosWithContext(context.Background(), false)
			if !errors.Is(err, permanentErr) {
				t.Fatalf("err = %v, want %v", err, permanentErr)
			}
			if attempts != 1 {
				t.Fatalf("non-retryable error %v retried: attempts = %d, want 1", permanentErr, attempts)
			}
		}
	})

	t.Run("stops promptly when outer context is canceled", func(t *testing.T) {
		c := NewClient(&config.Dcp{Hosts: []string{"h1:8091"}, BucketName: "b"}).(*client)
		c.vbSeqNosRetryDelay = 5 * time.Second

		ctx, cancel := context.WithCancel(context.Background())
		c.vbSeqNosAttemptFn = func(_ context.Context, _ bool) (*wrapper.ConcurrentSwissMap[uint16, uint64], error) {
			cancel()
			return nil, gocbcore.ErrTemporaryFailure
		}

		_, err := c.GetVBucketSeqNosWithContext(ctx, false)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
	})
}

func TestResolveSeedConfig_PreservesMemdHostsWithoutSRV(t *testing.T) {
	orig := resolveConnStr
	t.Cleanup(func() { resolveConnStr = orig })

	t.Run("custom KV port without SRV or HTTP hosts", func(t *testing.T) {
		resolveConnStr = func(spec connstr.ConnSpec) (connstr.ResolvedConnSpec, error) {
			return connstr.ResolvedConnSpec{
				MemdHosts: []connstr.Address{{Host: "127.0.0.1", Port: 12000}},
			}, nil
		}

		seed := resolveSeedConfig([]string{"couchbase://127.0.0.1:12000"}, false)
		if !reflect.DeepEqual(seed.MemdAddrs, []string{"127.0.0.1:12000"}) {
			t.Fatalf("MemdAddrs = %v, want [127.0.0.1:12000]", seed.MemdAddrs)
		}
	})

	t.Run("bare host with secureConnection adjusts default MemdPort to TLS", func(t *testing.T) {
		resolveConnStr = func(spec connstr.ConnSpec) (connstr.ResolvedConnSpec, error) {
			return connstr.ResolvedConnSpec{
				MemdHosts: []connstr.Address{{Host: "cb1.internal", Port: connstr.DefaultMemdPort}},
				HttpHosts: []connstr.Address{{Host: "cb1.internal", Port: connstr.DefaultHttpPort}},
			}, nil
		}

		seed := resolveSeedConfig([]string{"cb1.internal"}, true)
		wantMemd := []string{"cb1.internal:11207"}
		if !reflect.DeepEqual(seed.MemdAddrs, wantMemd) {
			t.Fatalf("MemdAddrs = %v, want %v", seed.MemdAddrs, wantMemd)
		}
		wantHTTP := []string{"cb1.internal:18091"}
		if !reflect.DeepEqual(seed.HTTPAddrs, wantHTTP) {
			t.Fatalf("HTTPAddrs = %v, want %v", seed.HTTPAddrs, wantHTTP)
		}
	})
}

func TestClient_EmptyExplicitCollectionFilterReturnsErrFilterEmpty(t *testing.T) {
	reg, err := NewCollectionRegistry(&config.Dcp{
		ScopeName:       "shop",
		CollectionNames: []string{"orders"},
	}, &gocbcore.Manifest{
		UID: 1,
		Scopes: []gocbcore.ManifestScope{
			{UID: 8, Name: "shop", Collections: []gocbcore.ManifestCollection{{UID: 10, Name: "orders"}}},
		},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	reg.ApplyCollectionDeleted(models.DcpCollectionDeletion{
		DcpCollectionDeletion: &gocbcore.DcpCollectionDeletion{ManifestUID: 2, ScopeID: 8, CollectionID: 10},
	})

	// Test resolveSeqNoCollectionIDs directly when active collection IDs are empty.
	c := NewClient(&config.Dcp{Hosts: []string{"h1:8091"}, BucketName: "b"}).(*client)
	c.SetCollectionRegistry(reg)

	// Without a live dcpAgent, verify buildOpenStreamOptionsFromFilter / resolveSeqNoCollectionIDs invariants.
	filter := reg.ActiveFilter()
	if filter.Mode != StreamFilterModeCollections || len(filter.CollectionIDs) != 0 {
		t.Fatalf("expected empty collections filter, got %+v", filter)
	}
	if _, filterErr := buildOpenStreamOptionsForFilter(filter, true); !errors.Is(filterErr, gocbcore.ErrDCPStreamFilterEmpty) {
		t.Fatalf("buildOpenStreamOptionsForFilter(empty) err = %v, want ErrDCPStreamFilterEmpty", filterErr)
	}
	bucketOpts, bucketErr := buildOpenStreamOptionsForFilter(StreamFilter{Mode: StreamFilterModeBucket}, true)
	if bucketErr != nil || bucketOpts.FilterOptions != nil {
		t.Fatalf("bucket mode should intentionally keep nil FilterOptions: opts=%+v err=%v", bucketOpts, bucketErr)
	}
}

func TestResolveSeedConfigWithTLS_SchemesAndPorts(t *testing.T) {
	t.Run("couchbases scheme enables effective TLS even when secureConnection is false", func(t *testing.T) {
		origResolve := resolveConnStr
		t.Cleanup(func() { resolveConnStr = origResolve })
		resolveConnStr = func(cs connstr.ConnSpec) (connstr.ResolvedConnSpec, error) {
			if cs.Scheme != "couchbases" {
				t.Fatalf("expected scheme couchbases, got %q", cs.Scheme)
			}
			return connstr.ResolvedConnSpec{
				UseSsl:    true,
				MemdHosts: []connstr.Address{{Host: "cb.capella.cloud", Port: connstr.DefaultSslMemdPort}},
				HttpHosts: []connstr.Address{{Host: "cb.capella.cloud", Port: connstr.DefaultSslHttpPort}},
			}, nil
		}

		seed, useTLS := resolveSeedConfigWithTLS([]string{"couchbases://cb.capella.cloud"}, false)
		if !useTLS {
			t.Fatal("expected effective TLS=true for couchbases:// scheme")
		}
		if !reflect.DeepEqual(seed.MemdAddrs, []string{"cb.capella.cloud:11207"}) {
			t.Fatalf("MemdAddrs = %v", seed.MemdAddrs)
		}
	})

	t.Run("couchbase scheme with secureConnection upgrades to TLS ports", func(t *testing.T) {
		origResolve := resolveConnStr
		t.Cleanup(func() { resolveConnStr = origResolve })
		resolveConnStr = func(cs connstr.ConnSpec) (connstr.ResolvedConnSpec, error) {
			if cs.Scheme != "couchbases" {
				t.Fatalf("expected upgraded scheme couchbases, got %q", cs.Scheme)
			}
			return connstr.ResolvedConnSpec{
				UseSsl:    true,
				MemdHosts: []connstr.Address{{Host: "cb1", Port: connstr.DefaultSslMemdPort}},
				HttpHosts: []connstr.Address{{Host: "cb1", Port: connstr.DefaultSslHttpPort}},
			}, nil
		}

		seed, useTLS := resolveSeedConfigWithTLS([]string{"couchbase://cb1"}, true)
		if !useTLS || !reflect.DeepEqual(seed.MemdAddrs, []string{"cb1:11207"}) {
			t.Fatalf("unexpected seed=%+v useTLS=%v", seed, useTLS)
		}
	})

	t.Run("https scheme and bare host:18091 resolve without panicking", func(t *testing.T) {
		seed1, tls1 := resolveSeedConfigWithTLS([]string{"https://cb1:18091"}, true)
		if !tls1 || len(seed1.HTTPAddrs) == 0 {
			t.Fatalf("https://cb1:18091 failed: seed=%+v tls=%v", seed1, tls1)
		}
		seed2, tls2 := resolveSeedConfigWithTLS([]string{"cb1:18091"}, true)
		if !tls2 || len(seed2.HTTPAddrs) == 0 {
			t.Fatalf("cb1:18091 failed: seed=%+v tls=%v", seed2, tls2)
		}
	})
}

func TestClient_IdempotentCloseNilOffsetAndIncompleteSeqNosRetry(t *testing.T) {
	c := NewClient(&config.Dcp{Hosts: []string{"h1:8091"}, BucketName: "b"}).(*client)
	// Repeated Close/DcpClose on nil/closed client must be idempotent and never panic.
	c.Close()
	c.Close()
	c.DcpClose()
	c.DcpClose()

	// Nil offset guard (verify openStreamWithOptions rejects nil offset cleanly when dcpAgent is checked).
	if err := c.openStreamWithOptions(context.Background(), 0, gocbcore.OpenStreamOptions{}, nil, nil); err == nil {
		t.Fatal("expected error for nil agent/offset")
	}

	// Incomplete seqNo snapshot error must be retryable by GetVBucketSeqNosWithContext.
	if isNonRetryableVBSeqNosErr(errIncompleteVBucketSeqNos) {
		t.Fatal("errIncompleteVBucketSeqNos must be retryable")
	}
	var attempts atomic.Int32
	c.vbSeqNosRetryDelay = time.Millisecond
	c.vbSeqNosAttemptFn = func(_ context.Context, _ bool) (*wrapper.ConcurrentSwissMap[uint16, uint64], error) {
		if attempts.Add(1) == 1 {
			return nil, errIncompleteVBucketSeqNos
		}
		m := wrapper.CreateConcurrentSwissMap[uint16, uint64](4)
		m.Store(0, 10)
		return m, nil
	}
	res, err := c.GetVBucketSeqNosWithContext(context.Background(), false)
	if err != nil || attempts.Load() != 2 {
		t.Fatalf("expected retry on incomplete seqNos to succeed on attempt 2, got attempts=%d err=%v", attempts.Load(), err)
	}
	if v, ok := res.Load(0); !ok || v != 10 {
		t.Fatalf("unexpected seqNos result: v=%d ok=%v", v, ok)
	}
}

func TestClient_RollbackFailoverSeqNoAndNilAgentBranches(t *testing.T) {
	// 1. Nil-agent guards and utility methods across client.
	c := NewClient(&config.Dcp{
		Hosts:           []string{"couchbase://user:secret@cb1:11210"},
		BucketName:      "b",
		ScopeName:       "shop",
		CollectionNames: []string{"orders"},
	}).(*client)
	if m := c.GetMetric(); m.StreamRollbacks != 0 {
		t.Fatalf("expected 0 initial rollbacks, got %d", m.StreamRollbacks)
	}
	if c.getCollectionRegistry() != nil {
		t.Fatal("expected nil initial registry")
	}
	closeReplacedAgents(nil, nil)
	if got := sanitizeHostsForLog(nil); got != nil {
		t.Fatalf("sanitizeHostsForLog(nil) = %v", got)
	}
	if got := getServiceEndpoint(nil, gocbcore.MemdService); got != "" {
		t.Fatalf("getServiceEndpoint(nil) = %q", got)
	}
	if got := extractPipelineQueues(nil, true); got != nil {
		t.Fatalf("extractPipelineQueues(nil) = %v", got)
	}
	if _, _, err := c.resolveSeqNoCollectionIDs(context.Background(), nil, true); err != nil {
		t.Fatalf("resolveSeqNoCollectionIDs(nil) = %v", err)
	}
	if err := c.fetchNodeVBucketSeqNos(context.Background(), nil, 0, gocbcore.GetVbucketSeqnoOptions{}, nil, nil); !errors.Is(err, errNilAgent) {
		t.Fatalf("fetchNodeVBucketSeqNos(nil) = %v", err)
	}
	if _, err := c.getVBucketSeqNosOnce(context.Background(), false); !errors.Is(err, errNilAgent) {
		t.Fatalf("getVBucketSeqNosOnce(nil) = %v", err)
	}
	if _, err := c.getFailOverLogsOnce(context.Background(), 0); !errors.Is(err, errNilAgent) {
		t.Fatalf("getFailOverLogsOnce(nil) = %v", err)
	}
	if _, err := c.GetFailOverLogs(0); !errors.Is(err, errNilAgent) {
		t.Fatalf("GetFailOverLogs(nil) = %v", err)
	}
	if err := c.openStreamAttempt(context.Background(), 0, 0, 0, 0, 0, 0, nil, gocbcore.OpenStreamOptions{}, false); !errors.Is(err, errNilAgent) {
		t.Fatalf("openStreamAttempt(nil) = %v", err)
	}
	if opts, err := c.buildOpenStreamOptions(map[uint32]string{1: "a"}); err != nil || opts.FilterOptions != nil {
		t.Fatalf("expected empty options without dcpAgent, got opts=%+v err=%v", opts, err)
	}
	if _, err := buildOpenStreamOptionsForFilter(StreamFilter{Mode: StreamFilterModeCollections}, true); !errors.Is(err, gocbcore.ErrDCPStreamFilterEmpty) {
		t.Fatalf("expected ErrDCPStreamFilterEmpty for empty collections filter, got %v", err)
	}
	if opts, err := c.buildOpenStreamOptionsFromFilter(StreamFilter{Mode: StreamFilterModeScope, ScopeID: 5}); err != nil || opts.FilterOptions != nil {
		t.Fatalf("unexpected filter opts without dcpAgent: opts=%+v err=%v", opts, err)
	}
	if opts, err := buildOpenStreamOptionsForFilter(StreamFilter{Mode: StreamFilterModeScope, ScopeID: 5}, true); err != nil || opts.FilterOptions == nil || opts.FilterOptions.ScopeID != 5 {
		t.Fatalf("unexpected scope filter opts: opts=%+v err=%v", opts, err)
	}
	if opts, err := buildOpenStreamOptionsForFilter(StreamFilter{Mode: StreamFilterModeCollections, CollectionIDs: []uint32{8, 9}}, true); err != nil || len(opts.FilterOptions.CollectionIDs) != 2 {
		t.Fatalf("unexpected collections filter opts: opts=%+v err=%v", opts, err)
	}
	if err := c.OpenStreamWithFilter(0, StreamFilter{}, nil, nil); !errors.Is(err, errNilAgent) {
		t.Fatalf("OpenStreamWithFilter(nil) = %v", err)
	}
	c.bestEffortCloseStream(0)
	if err := c.CloseStream(0); !errors.Is(err, errNilAgent) {
		t.Fatalf("CloseStream(nil) = %v", err)
	}
	if _, err := c.getCollectionID(context.Background(), "s", "c"); !errors.Is(err, errNilAgent) {
		t.Fatalf("getCollectionID(nil) = %v", err)
	}
	if m, err := c.GetCollectionManifest(); m != nil || err != nil {
		t.Fatalf("GetCollectionManifest(nil) = (%v, %v)", m, err)
	}
	if ids, err := c.GetCollectionIDs("s", []string{"c"}); err != nil || len(ids) != 0 {
		t.Fatalf("GetCollectionIDs(nil) = (%v, %v)", ids, err)
	}
	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected GetNumVBuckets to panic with nil dcpAgent")
			}
		}()
		c.GetNumVBuckets()
	}()

	// normalizeHostForSeed extra branches: http:// with secureConnection, bare host:11207, explicit port preserved.
	if h, tls := normalizeHostForSeed("http://cb1", true); h != "couchbases://cb1" || !tls {
		t.Fatalf("normalizeHostForSeed(http://cb1, true) = (%q, %v)", h, tls)
	}
	if h, tls := normalizeHostForSeed("cb1:11207", false); h != "couchbases://cb1:11207" || !tls {
		t.Fatalf("normalizeHostForSeed(cb1:11207, false) = (%q, %v)", h, tls)
	}
	if h, tls := normalizeHostForSeed("couchbase://cb1:11210", true); h != "couchbase://cb1:11210" || tls {
		t.Fatalf("normalizeHostForSeed(explicit port) = (%q, %v)", h, tls)
	}

	// 2. resolveSeqNoCollectionIDsWithContext across Bucket, Scope, Collections, and no-registry modes.
	manifest := &gocbcore.Manifest{
		UID: 1,
		Scopes: []gocbcore.ManifestScope{
			{UID: 7, Name: "shop", Collections: []gocbcore.ManifestCollection{{UID: 11, Name: "orders"}, {UID: 12, Name: "items"}}},
		},
	}
	colReg, _ := NewCollectionRegistry(&config.Dcp{ScopeName: "shop", CollectionNames: []string{"orders"}}, manifest, nil)
	c.SetCollectionRegistry(colReg)
	if ids, ok, err := c.resolveSeqNoCollectionIDsWithContext(context.Background(), true, true); err != nil || !ok || len(ids) != 1 || ids[0] != 11 {
		t.Fatalf("collections seqNo IDs = (%v, %v, %v)", ids, ok, err)
	}
	scopeReg, _ := NewCollectionRegistry(&config.Dcp{ScopeName: "shop", CollectionNames: []string{config.WildcardCollectionName}}, manifest, nil)
	c.SetCollectionRegistry(scopeReg)
	if ids, ok, err := c.resolveSeqNoCollectionIDsWithContext(context.Background(), true, true); err != nil || !ok || len(ids) != 2 {
		t.Fatalf("scope seqNo IDs = (%v, %v, %v)", ids, ok, err)
	}
	bucketReg, _ := NewCollectionRegistry(&config.Dcp{ScopeName: config.WildcardScopeName}, manifest, nil)
	c.SetCollectionRegistry(bucketReg)
	if ids, ok, err := c.resolveSeqNoCollectionIDsWithContext(context.Background(), true, true); err != nil || ok || ids != nil {
		t.Fatalf("bucket seqNo IDs = (%v, %v, %v)", ids, ok, err)
	}
	c.SetCollectionRegistry(nil)
	if ids, ok, err := c.resolveSeqNoCollectionIDsWithContext(context.Background(), true, true); err != nil || ok || len(ids) != 0 {
		t.Fatalf("fallback without registry = (%v, %v, %v)", ids, ok, err)
	}

	// 3. GetVBucketSeqNos wrapper and GetFailOverLogs / GetFailOverLogsWithContext retry & cancellation.
	c.vbSeqNosRetryDelay = time.Millisecond
	c.vbSeqNosAttemptFn = func(_ context.Context, _ bool) (*wrapper.ConcurrentSwissMap[uint16, uint64], error) {
		m := wrapper.CreateConcurrentSwissMap[uint16, uint64](2)
		m.Store(0, 75)
		return m, nil
	}
	if seqs, err := c.GetVBucketSeqNos(false); err != nil || seqs.Count() != 1 {
		t.Fatalf("GetVBucketSeqNos = (%v, %v)", seqs, err)
	}

	c.failoverLogRetryDelay = time.Millisecond
	var flAttempts int
	c.failoverLogsOnceFn = func(_ context.Context, _ uint16) ([]gocbcore.FailoverEntry, error) {
		flAttempts++
		if flAttempts == 1 {
			return nil, gocbcore.ErrTemporaryFailure
		}
		return []gocbcore.FailoverEntry{{VbUUID: 500, SeqNo: 50}, {VbUUID: 400, SeqNo: 0}}, nil
	}
	entries, err := c.GetFailOverLogs(0)
	if err != nil || len(entries) != 2 || flAttempts != 2 {
		t.Fatalf("GetFailOverLogs retry = (entries=%v attempts=%d err=%v)", entries, flAttempts, err)
	}

	cxlCtx, cancelFL := context.WithTimeout(context.Background(), 15*time.Millisecond)
	defer cancelFL()
	c.failoverLogRetryDelay = 5 * time.Second
	c.failoverLogsOnceFn = func(_ context.Context, _ uint16) ([]gocbcore.FailoverEntry, error) {
		return nil, gocbcore.ErrTemporaryFailure
	}
	if _, err := c.GetFailOverLogsWithContext(cxlCtx, 0); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded from GetFailOverLogsWithContext, got %v", err)
	}

	// 4. openStreamWithOptions & openStreamWithRollback: nil observer, finite clamping, nested rollback, max attempts.
	obs := NewObserver(&config.Dcp{RollbackMitigation: config.RollbackMitigation{Disabled: true}}, 0, 100,
		func(models.ListenerArgs) {}, func(models.DcpStreamEndContext) {}, nil, tracing.NewTracerComponent())
	c.failoverLogRetryDelay = time.Millisecond
	c.failoverLogsOnceFn = func(_ context.Context, _ uint16) ([]gocbcore.FailoverEntry, error) {
		return []gocbcore.FailoverEntry{{VbUUID: 500, SeqNo: 50}, {VbUUID: 400, SeqNo: 0}}, nil
	}

	var gotClampedLatest gocbcore.SeqNo
	var openAttemptCalls int
	c.openStreamAttemptFn = func(
		_ context.Context, _ uint16, _ gocbcore.VbUUID, _ gocbcore.SeqNo, latest gocbcore.SeqNo,
		_, _ gocbcore.SeqNo, _ Observer, _ gocbcore.OpenStreamOptions, rolledBack bool,
	) error {
		openAttemptCalls++
		if openAttemptCalls == 1 {
			return gocbcore.DCPRollbackError{SeqNo: 60}
		}
		if !rolledBack {
			t.Error("expected rolledBack=true on rollback retry")
		}
		gotClampedLatest = latest
		return nil
	}
	if err := c.openStreamWithOptions(context.Background(), 0, gocbcore.OpenStreamOptions{}, nil, obs); err == nil {
		t.Fatal("expected error for nil offset")
	}
	if err := c.openStreamWithOptions(context.Background(), 0, gocbcore.OpenStreamOptions{}, &models.Offset{}, nil); err == nil {
		t.Fatal("expected error for nil observer")
	}
	err = c.openStreamWithOptions(context.Background(), 0, gocbcore.OpenStreamOptions{}, &models.Offset{
		SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 10, EndSeqNo: 90},
		VbUUID:         400,
		SeqNo:          80,
		LatestSeqNo:    100, // finite mode: serverSeq=75 clamps attemptLatestSeqNo to 75!
	}, obs)
	if err != nil || gotClampedLatest != 75 || c.GetMetric().StreamRollbacks != 1 {
		t.Fatalf("finite rollback clamp failed: err=%v latest=%d rollbacks=%d", err, gotClampedLatest, c.GetMetric().StreamRollbacks)
	}

	// Exceeding maxRollbackAttempts returns explicit error.
	c.openStreamAttemptFn = func(
		_ context.Context, _ uint16, _ gocbcore.VbUUID, _, _, _, _ gocbcore.SeqNo,
		_ Observer, _ gocbcore.OpenStreamOptions, _ bool,
	) error {
		return gocbcore.DCPRollbackError{SeqNo: 10}
	}
	if err := c.openStreamWithRollback(context.Background(), 0, 50, 20, gocbcore.SeqNo(helpers.MaxIntValue), obs, gocbcore.OpenStreamOptions{}); err == nil {
		t.Fatal("expected max rollback attempts error")
	}

	// Finite rollback error when vbID missing from seqNos snapshot or GetVBucketSeqNos fails.
	c.vbSeqNosAttemptFn = func(_ context.Context, _ bool) (*wrapper.ConcurrentSwissMap[uint16, uint64], error) {
		return wrapper.CreateConcurrentSwissMap[uint16, uint64](2), nil
	}
	if err := c.openStreamWithRollback(context.Background(), 0, 50, 20, 100, obs, gocbcore.OpenStreamOptions{}); err == nil {
		t.Fatal("expected error when vbID missing from seqNos during finite rollback")
	}
	c.vbSeqNosAttemptFn = func(_ context.Context, _ bool) (*wrapper.ConcurrentSwissMap[uint16, uint64], error) {
		return nil, gocbcore.ErrShutdown
	}
	if err := c.openStreamWithRollback(context.Background(), 0, 50, 20, 100, obs, gocbcore.OpenStreamOptions{}); !errors.Is(err, gocbcore.ErrShutdown) {
		t.Fatalf("expected ErrShutdown from seqNos during finite rollback, got %v", err)
	}
}

func TestClient_ConnectDcpConnectAndDocOpHelpers(t *testing.T) {
	// Allocate a guaranteed-unused localhost port for fast connection timeout tests.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closedAddr := ln.Addr().String()
	_ = ln.Close()

	// CreateAgent: empty hosts -> gocbcore.CreateAgent error; closed port -> WaitUntilReady timeout.
	if _, err := CreateAgent(nil, "b", "u", "p", false, "", 16, 1, 1024, 25*time.Millisecond); err == nil {
		t.Fatal("expected error from CreateAgent with empty hosts")
	}
	if _, err := CreateAgent(
		[]string{"http://" + closedAddr}, "b", "u", "p", false, "", 16, 1, 1024, 30*time.Millisecond,
	); err == nil {
		t.Fatal("expected timeout error from CreateAgent on closed port")
	}

	// Connect (including metadata buffer/timeout promotion branch) and createMetadataAgent reuse vs separate.
	cfg := &config.Dcp{
		Hosts:                []string{"http://" + closedAddr},
		BucketName:           "source",
		Username:             "u",
		Password:             "p",
		ConnectionBufferSize: 1024,
		ConnectionTimeout:    25 * time.Millisecond,
		Dcp: config.ExternalDcp{
			BufferSize:           1024,
			ConnectionBufferSize: 1024,
			ConnectionTimeout:    30 * time.Millisecond,
			Group:                config.DCPGroup{Name: "grp"},
		},
		Metadata: config.Metadata{
			Type: config.MetadataTypeCouchbase,
			Config: map[string]string{
				"bucket":               "source",
				"hosts":                "http://" + closedAddr,
				"username":             "u",
				"password":             "p",
				"connectionBufferSize": "4096",
				"connectionTimeout":    "35ms",
			},
		},
	}
	c := NewClient(cfg).(*client)
	if err := c.Connect(); err == nil {
		t.Fatal("expected Connect error on closed port")
	}

	// createMetadataAgent: reuse source agent path vs separate agent error path.
	reuseCfg := &config.CouchbaseMetadata{
		Bucket:   "source",
		Hosts:    []string{"http://" + closedAddr},
		Username: "u",
		Password: "p",
	}
	if ag, err := c.createMetadataAgent(nil, reuseCfg); err != nil || ag != nil {
		t.Fatalf("expected createMetadataAgent reuse path (nil, nil), got (%v, %v)", ag, err)
	}
	separateCfg := &config.CouchbaseMetadata{
		Bucket:            "other-meta",
		Hosts:             nil,
		Username:          "u",
		Password:          "p",
		ConnectionTimeout: 25 * time.Millisecond,
	}
	if _, err := c.createMetadataAgent(nil, separateCfg); err == nil {
		t.Fatal("expected error from createMetadataAgent with separate empty hosts")
	}

	// DcpConnect / DcpConnectWithOptions: empty hosts error + WaitUntilReady timeout error.
	cEmpty := NewClient(&config.Dcp{
		BucketName: "source",
		Dcp: config.ExternalDcp{
			BufferSize:           1024,
			ConnectionBufferSize: 1024,
			ConnectionTimeout:    25 * time.Millisecond,
			Group:                config.DCPGroup{Name: "grp"},
		},
	}).(*client)
	if err := cEmpty.DcpConnect(true, false); err == nil {
		t.Fatal("expected error from DcpConnect with empty hosts")
	}
	if err := c.DcpConnect(false, true); err == nil {
		t.Fatal("expected timeout error from DcpConnect on closed port")
	}

	// doc_op helpers: resolveDocOpDeadline & extractMutateInErr.
	if d := resolveDocOpDeadline(context.TODO()); time.Until(d) <= 0 {
		t.Fatalf("expected future default deadline, got %v", d)
	}
	wantDL := time.Now().Add(2 * time.Second)
	dlCtx, dlCancel := context.WithDeadline(context.Background(), wantDL)
	defer dlCancel()
	if got := resolveDocOpDeadline(dlCtx); !got.Equal(wantDL) {
		t.Fatalf("resolveDocOpDeadline = %v, want %v", got, wantDL)
	}
	if err := extractMutateInErr(nil, gocbcore.ErrDocumentExists); !errors.Is(err, gocbcore.ErrDocumentExists) {
		t.Fatalf("expected ErrDocumentExists, got %v", err)
	}
	if err := extractMutateInErr(&gocbcore.MutateInResult{
		Ops: []gocbcore.SubDocResult{{}, {Err: gocbcore.ErrPathExists}},
	}, nil); !errors.Is(err, gocbcore.ErrPathExists) {
		t.Fatalf("expected subdoc ErrPathExists, got %v", err)
	}
	if err := extractMutateInErr(&gocbcore.MutateInResult{
		Ops: []gocbcore.SubDocResult{{}},
	}, nil); err != nil {
		t.Fatalf("expected nil from clean MutateInResult, got %v", err)
	}

	// TLS detection for SSL ports/schemes & mixed-host seed config resolution.
	for _, host := range []string{"cb1:18091", "cb1:11207", "ns_server://cb1:18091", "https://cb1", "couchbases://cb1"} {
		if !hostsRequireTLS([]string{host}) {
			t.Fatalf("expected hostsRequireTLS(%q) == true", host)
		}
	}
	seedMixed, tlsMixed := resolveSeedConfigWithTLS([]string{"node1", "couchbases://node2"}, false)
	if !tlsMixed || !reflect.DeepEqual(seedMixed.HTTPAddrs, []string{"node1:18091", "node2:18091"}) {
		t.Fatalf("mixed TLS seed mismatch: tls=%v http=%v memd=%v", tlsMixed, seedMixed.HTTPAddrs, seedMixed.MemdAddrs)
	}
	seedMulti, tlsMulti := resolveSeedConfigWithTLS([]string{"couchbase://node1:11207,node2"}, true)
	if !tlsMulti || !reflect.DeepEqual(seedMulti.HTTPAddrs, []string{"node2:18091"}) {
		t.Fatalf("multi-host TLS seed mismatch: tls=%v http=%v memd=%v", tlsMulti, seedMulti.HTTPAddrs, seedMulti.MemdAddrs)
	}
	seedSynth, _ := resolveSeedConfigWithTLS([]string{"cb1:8091"}, true)
	for _, ma := range seedSynth.MemdAddrs {
		if ma == "cb1:11210" {
			t.Fatalf("expected synthesized memd port upgraded from 11210 under TLS, got %v", seedSynth.MemdAddrs)
		}
	}

	// Pre-canceled context guard in checkDocOpPreconditions & DeletePathsWithCas.
	cxlCtx, cxlCancel := context.WithCancel(context.Background())
	cxlCancel()
	if err := checkDocOpPreconditions(cxlCtx, &gocbcore.Agent{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from checkDocOpPreconditions, got %v", err)
	}
	if _, err := DeletePathsWithCas(cxlCtx, &gocbcore.Agent{}, "_default", "_default", []byte("k"), []string{"p"}, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from DeletePathsWithCas, got %v", err)
	}
	if cas, err := DeletePathsWithCas(context.Background(), nil, "", "", nil, nil, 7); err != nil || cas != 7 {
		t.Fatalf("expected empty DeletePathsWithCas no-op (7, nil), got (%d, %v)", cas, err)
	}

	// GetVBucketSeqNosWithContext does not spin-retry ErrCollectionNotFound / ErrScopeNotFound.
	for _, missingErr := range []error{gocbcore.ErrCollectionNotFound, gocbcore.ErrScopeNotFound} {
		var attempts atomic.Int32
		cli := NewClient(&config.Dcp{}).(*client)
		cli.vbSeqNosRetryDelay = time.Millisecond
		cli.vbSeqNosAttemptFn = func(_ context.Context, _ bool) (*wrapper.ConcurrentSwissMap[uint16, uint64], error) {
			attempts.Add(1)
			return nil, missingErr
		}
		_, err := cli.GetVBucketSeqNosWithContext(context.Background(), true)
		if !errors.Is(err, missingErr) {
			t.Fatalf("expected %v, got %v", missingErr, err)
		}
		if attempts.Load() != 1 {
			t.Fatalf("expected 1 attempt for %v without spin-retry, got %d", missingErr, attempts.Load())
		}
	}

	// PingKVWithContext returns errNilAgent when agent is nil and buildPingResult checks only requested services.
	nilCli := NewClient(&config.Dcp{}).(*client)
	if _, err := nilCli.PingKVWithContext(context.Background()); !errors.Is(err, errNilAgent) {
		t.Fatalf("expected errNilAgent from PingKVWithContext, got %v", err)
	}
	kvOnlyRes := &gocbcore.PingResult{
		Services: map[gocbcore.ServiceType][]gocbcore.EndpointPingResult{
			gocbcore.MemdService: {{Endpoint: "10.0.0.1:11210", State: gocbcore.PingStateOK}},
			gocbcore.MgmtService: {{Endpoint: "10.0.0.1:8091", State: gocbcore.PingStateError, Error: errors.New("mgmt down")}},
		},
	}
	pr, err := buildPingResult(kvOnlyRes, []gocbcore.ServiceType{gocbcore.MemdService}, nil)
	if err != nil || pr.MemdEndpoint != "10.0.0.1:11210" {
		t.Fatalf("expected KV-only ping to succeed when Mgmt is down, got pr=%+v err=%v", pr, err)
	}
	if _, err := buildPingResult(kvOnlyRes, []gocbcore.ServiceType{gocbcore.MemdService, gocbcore.MgmtService}, nil); err == nil {
		t.Fatal("expected KV+Mgmt ping to fail when Mgmt is down")
	}

	// resolveSeedConfigWithTLS upgrades synthesized 8091 -> 18091 and preserves explicit multi-port entries.
	seed1, useTLS := resolveSeedConfigWithTLS([]string{"couchbase://cb1:11210"}, true)
	if !useTLS || len(seed1.HTTPAddrs) != 1 || seed1.HTTPAddrs[0] != "cb1:18091" {
		t.Fatalf("expected synthesized HTTP port upgraded to cb1:18091, got useTLS=%v seed=%+v", useTLS, seed1)
	}
	seed2, _ := resolveSeedConfigWithTLS([]string{"couchbase://127.0.0.1:11210,127.0.0.1:11211"}, true)
	if len(seed2.MemdAddrs) != 2 || seed2.MemdAddrs[0] != "127.0.0.1:11210" || seed2.MemdAddrs[1] != "127.0.0.1:11211" {
		t.Fatalf("expected explicit multi-port localhost preserved, got %+v", seed2.MemdAddrs)
	}

	// httpClient.GetBucketInfo rejects empty and dot-segment bucket names.
	for _, bad := range []string{"", ".", ".."} {
		hc := NewHTTPClient(&config.Dcp{BucketName: bad}, nil).(*httpClient)
		hc.baseURL = "http://127.0.0.1:8091"
		if _, bErr := hc.GetBucketInfo(); bErr == nil {
			t.Fatalf("expected GetBucketInfo(%q) to fail", bad)
		}
	}
}

func TestClient_TLSCommaSeedsNSServerNoPanicsHTTPTraversalAndSingleflight(t *testing.T) {
	// 1. Comma/semicolon scheme-less TLS host strings enable TLS.
	for _, entry := range []string{"cb1:18091,cb2:18091", "cb1:11207;cb2:11207"} {
		if !hostsRequireTLS([]string{entry}) {
			t.Fatalf("expected hostsRequireTLS(%q) == true", entry)
		}
		_, useTLS, _, err := resolveSeedConfigWithTLSErr([]string{entry}, false)
		if err != nil || !useTLS {
			t.Fatalf("resolveSeedConfigWithTLSErr(%q) = (useTLS=%v, err=%v)", entry, useTLS, err)
		}
	}

	// 2. ns_server:// sets noTLSSeedNode=true alongside useTLS=true.
	_, useTLS, noTLSSeed, err := resolveSeedConfigWithTLSErr([]string{"ns_server://127.0.0.1"}, false)
	if err != nil || !useTLS || !noTLSSeed {
		t.Fatalf("expected ns_server:// useTLS=true noTLSSeed=true, got (%v, %v, %v)", useTLS, noTLSSeed, err)
	}

	// 3. CreateAgent returns error instead of panicking on bad CA path or invalid scheme.
	if _, err := CreateAgent([]string{"bad://host"}, "b", "u", "p", false, "", 0, 0, 0, time.Second); err == nil {
		t.Fatal("expected error for invalid scheme")
	}
	if _, err := CreateAgent([]string{"couchbases://127.0.0.1"}, "b", "u", "p", true, filepath.Join(t.TempDir(), "missing.pem"), 0, 0, 0, time.Second); err == nil {
		t.Fatal("expected error for missing root CA")
	}

	// 4. httpClient rejects traversal bucket names and malformed MgmtEndpoints; DisablePathNormalizing is enabled.
	for _, bad := range []string{"x/../../settings", `a\b`, "bad#frag", "bad?q=1", "%2e%2e", "x%2f..%2fsettings"} {
		hc := NewHTTPClient(&config.Dcp{BucketName: bad}, nil).(*httpClient)
		if !hc.httpClient.DisablePathNormalizing {
			t.Fatal("expected fasthttp.Client.DisablePathNormalizing=true")
		}
		hc.baseURL = "http://127.0.0.1:8091"
		if _, err := hc.GetBucketInfo(); err == nil {
			t.Fatalf("expected GetBucketInfo(%q) rejected", bad)
		}
	}
	for _, badEp := range []string{"", "ftp://evil:8091", "http://user:pass@cb:8091", "http://cb:8091?x=1", "http://cb:8091/extra"} {
		if _, err := validateMgmtEndpoint(badEp); err == nil {
			t.Fatalf("expected validateMgmtEndpoint(%q) rejected", badEp)
		}
	}

	// 5. getRollbackSeqNosCoalesced coalesces concurrent callers via singleflight.
	var calls atomic.Int32
	gate := make(chan struct{})
	seqMap := wrapper.CreateConcurrentSwissMap[uint16, uint64](2)
	seqMap.Store(0, 42)
	c := &client{
		config: &config.Dcp{},
		vbSeqNosAttemptFn: func(_ context.Context, _ bool) (*wrapper.ConcurrentSwissMap[uint16, uint64], error) {
			calls.Add(1)
			<-gate
			return seqMap, nil
		},
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if m, sErr := c.getRollbackSeqNosCoalesced(context.Background()); sErr != nil || m == nil {
				t.Errorf("unexpected rollback seqno err=%v", sErr)
			}
		}()
	}
	time.Sleep(25 * time.Millisecond)
	close(gate)
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatalf("expected singleflight to coalesce 8 callers into 1 RPC, got %d", calls.Load())
	}
}
