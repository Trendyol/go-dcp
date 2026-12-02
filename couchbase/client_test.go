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
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/models"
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
