package couchbase

import (
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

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
