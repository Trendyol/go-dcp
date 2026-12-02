package couchbase

import (
	"encoding/base64"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/models"
)

func TestNewHTTPClient_MaxIdemponentCallAttempts(t *testing.T) {
	t.Run("configured value is copied", func(t *testing.T) {
		cfg := &config.Dcp{MaxIdemponentCallAttempts: 3}

		hc, ok := NewHTTPClient(cfg, nil).(*httpClient)
		if !ok {
			t.Fatal("expected *httpClient")
		}

		if hc.httpClient.MaxIdemponentCallAttempts != 3 {
			t.Errorf("got %d want %d", hc.httpClient.MaxIdemponentCallAttempts, 3)
		}
	})

	t.Run("zero falls back to 1", func(t *testing.T) {
		cfg := &config.Dcp{}

		hc, ok := NewHTTPClient(cfg, nil).(*httpClient)
		if !ok {
			t.Fatal("expected *httpClient")
		}

		if hc.httpClient.MaxIdemponentCallAttempts != 1 {
			t.Errorf("got %d want %d", hc.httpClient.MaxIdemponentCallAttempts, 1)
		}
	})
}

func TestBucketInfo_Helpers(t *testing.T) {
	if !(&BucketInfo{BucketType: "ephemeral"}).IsEphemeral() {
		t.Fatal("expected IsEphemeral true")
	}
	if (&BucketInfo{BucketType: "membase"}).IsEphemeral() {
		t.Fatal("expected IsEphemeral false")
	}
	if !(&BucketInfo{StorageBackend: "magma"}).IsMagma() {
		t.Fatal("expected IsMagma true")
	}
	if (&BucketInfo{StorageBackend: "couchstore"}).IsMagma() {
		t.Fatal("expected IsMagma false")
	}
}

func TestHTTPClient_ConnectVersionAndBucketInfo(t *testing.T) {
	expectedAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("admin:secret"))

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != expectedAuth {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/pools":
			_, _ = w.Write([]byte(`{"implementationVersion":"7.6.5-1234-enterprise"}`))
		case "/pools/default/buckets/mybucket":
			_, _ = w.Write([]byte(`{"bucketType":"membase","storageBackend":"magma"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	mc := &mockClient{
		PingFunc: func() (*models.PingResult, error) {
			return &models.PingResult{MgmtEndpoint: srv.URL}, nil
		},
	}
	cfg := &config.Dcp{Username: "admin", Password: "secret", BucketName: "mybucket"}
	hc := NewHTTPClient(cfg, mc)

	if err := hc.Connect(); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}

	ver, err := hc.GetVersion()
	if err != nil {
		t.Fatalf("GetVersion failed: %v", err)
	}
	if !ver.Equal(&Version{7, 6, 5, 1234}) {
		t.Fatalf("unexpected version: %+v", ver)
	}

	info, err := hc.GetBucketInfo()
	if err != nil {
		t.Fatalf("GetBucketInfo failed: %v", err)
	}
	if info.IsEphemeral() || !info.IsMagma() {
		t.Fatalf("unexpected bucket info: %+v", info)
	}
}

func TestHTTPClient_ErrorPaths(t *testing.T) {
	t.Run("connect fails on ping error", func(t *testing.T) {
		mc := &mockClient{
			PingFunc: func() (*models.PingResult, error) {
				return nil, errors.New("ping error")
			},
		}
		hc := NewHTTPClient(&config.Dcp{}, mc)
		if err := hc.Connect(); err == nil {
			t.Fatal("expected Connect error")
		}
	})

	t.Run("invalid json and invalid version", func(t *testing.T) {
		mode := "bad-json"
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if mode == "bad-json" {
				_, _ = w.Write([]byte("{invalid"))
			} else {
				_, _ = w.Write([]byte(`{"implementationVersion":"not-a-version"}`))
			}
		}))
		defer srv.Close()

		hc := NewHTTPClient(&config.Dcp{BucketName: "b"}, &mockClient{
			PingFunc: func() (*models.PingResult, error) {
				return &models.PingResult{MgmtEndpoint: srv.URL}, nil
			},
		})
		if err := hc.Connect(); err != nil {
			t.Fatal(err)
		}

		if _, err := hc.GetVersion(); err == nil {
			t.Fatal("expected JSON error from GetVersion")
		}
		if _, err := hc.GetBucketInfo(); err == nil {
			t.Fatal("expected JSON error from GetBucketInfo")
		}

		mode = "bad-version"
		if _, err := hc.GetVersion(); err == nil {
			t.Fatal("expected version parse error from GetVersion")
		}
	})

	t.Run("unreachable server", func(t *testing.T) {
		hc := NewHTTPClient(&config.Dcp{BucketName: "b"}, &mockClient{
			PingFunc: func() (*models.PingResult, error) {
				return &models.PingResult{MgmtEndpoint: "http://127.0.0.1:1"}, nil
			},
		})
		_ = hc.Connect()
		if _, err := hc.GetVersion(); err == nil {
			t.Fatal("expected dial error")
		}
	})
}

func TestHTTPClient_Non2xxAndTimeout(t *testing.T) {
	t.Run("non-2xx status code returns error instead of silent empty bucketInfo", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"message":"Forbidden"}`))
		}))
		defer srv.Close()

		hc := NewHTTPClient(&config.Dcp{BucketName: "ephemeral-bucket"}, &mockClient{
			PingFunc: func() (*models.PingResult, error) {
				return &models.PingResult{MgmtEndpoint: srv.URL}, nil
			},
		})
		_ = hc.Connect()
		if _, err := hc.GetBucketInfo(); err == nil {
			t.Fatal("expected error on HTTP 403 response")
		}
	})

	t.Run("slow server respects timeout", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			time.Sleep(300 * time.Millisecond)
			_, _ = w.Write([]byte(`{"bucketType":"membase"}`))
		}))
		defer srv.Close()

		hc := NewHTTPClient(&config.Dcp{BucketName: "b", ConnectionTimeout: 40 * time.Millisecond}, &mockClient{
			PingFunc: func() (*models.PingResult, error) {
				return &models.PingResult{MgmtEndpoint: srv.URL}, nil
			},
		})
		_ = hc.Connect()
		if _, err := hc.GetBucketInfo(); err == nil {
			t.Fatal("expected timeout error from slow HTTP server")
		}
	})
}

func TestHTTPClient_TLSWithCustomRootCAE2E(t *testing.T) {
	tlsSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/pools":
			_, _ = w.Write([]byte(`{"implementationVersion":"7.6.5-1000-enterprise"}`))
		case "/pools/default/buckets/my%20bucket", "/pools/default/buckets/my bucket":
			_, _ = w.Write([]byte(`{"bucketType":"ephemeral","storageBackend":"couchstore"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer tlsSrv.Close()

	caPath := filepath.Join(t.TempDir(), "tls-ca.pem")
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: tlsSrv.Certificate().Raw})
	if err := os.WriteFile(caPath, pemBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Dcp{
		Username:         "u",
		Password:         "p",
		BucketName:       "my bucket",
		SecureConnection: true,
		RootCAPath:       caPath,
	}
	hc := NewHTTPClient(cfg, &mockClient{
		PingFunc: func() (*models.PingResult, error) {
			return &models.PingResult{MgmtEndpoint: tlsSrv.URL}, nil
		},
	})
	if err := hc.Connect(); err != nil {
		t.Fatal(err)
	}

	ver, err := hc.GetVersion()
	if err != nil || !ver.Equal(&Version{7, 6, 5, 1000}) {
		t.Fatalf("TLS GetVersion failed: ver=%+v err=%v", ver, err)
	}
	info, err := hc.GetBucketInfo()
	if err != nil || !info.IsEphemeral() {
		t.Fatalf("TLS GetBucketInfo failed: info=%+v err=%v", info, err)
	}

	// Refuses plaintext http:// endpoint when SecureConnection is true.
	plainHC := NewHTTPClient(cfg, &mockClient{
		PingFunc: func() (*models.PingResult, error) {
			return &models.PingResult{MgmtEndpoint: "http://127.0.0.1:8091"}, nil
		},
	})
	_ = plainHC.Connect()
	if _, err := plainHC.GetVersion(); err == nil {
		t.Fatal("expected error refusing plaintext endpoint when secureConnection=true")
	}

	// Dual-stack IPv6 dial enabled, nil ping result guarded, and couchbases:// enforces HTTPS.
	rawHC := NewHTTPClient(&config.Dcp{Hosts: []string{"couchbases://cb1"}}, &mockClient{
		PingFunc: func() (*models.PingResult, error) { return nil, nil },
	}).(*httpClient)
	if !rawHC.httpClient.DialDualStack {
		t.Fatal("expected fasthttp.Client.DialDualStack=true for IPv6 cluster support")
	}
	if rawHC.httpClient.TLSConfig == nil {
		t.Fatal("expected TLSConfig configured when hosts use couchbases://")
	}
	if err := rawHC.Connect(); err == nil {
		t.Fatal("expected Connect error when Ping returns nil result")
	}
}
