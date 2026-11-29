package couchbase

import (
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
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/couchbase/gocbcore/v10"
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
