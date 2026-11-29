package api

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/membership"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/servicediscovery"
	"github.com/Trendyol/go-dcp/stream"
	"github.com/Trendyol/go-dcp/wrapper"
	"github.com/asaskevich/EventBus"
	"github.com/prometheus/client_golang/prometheus"
)

type fakeAPIClient struct {
	couchbase.Client
	pingErr error
}

func (f *fakeAPIClient) Ping() (*models.PingResult, error) {
	if f.pingErr != nil {
		return nil, f.pingErr
	}
	return &models.PingResult{}, nil
}

type fakeAPIStream struct {
	stream.Stream
	offsets    *wrapper.ConcurrentSwissMap[uint16, *models.Offset]
	open       bool
	rebalanced atomic.Int32
}

func (f *fakeAPIStream) IsOpen() bool { return f.open }
func (f *fakeAPIStream) Rebalance()   { f.rebalanced.Add(1) }
func (f *fakeAPIStream) GetOffsets() (
	*wrapper.ConcurrentSwissMap[uint16, *models.Offset],
	*wrapper.ConcurrentSwissMap[uint16, bool],
	bool,
) {
	return f.offsets, nil, false
}

type fakeAPISD struct {
	servicediscovery.ServiceDiscovery
	followers []string
}

func (f *fakeAPISD) GetAll() []string { return f.followers }

func doRequest(t *testing.T, a *api, method, target string, body []byte) (int, string) {
	t.Helper()
	req := httptest.NewRequest(method, target, bytes.NewReader(body))
	if len(body) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := a.app.Test(req, -1)
	if err != nil {
		t.Fatalf("%s %s failed: %v", method, target, err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body failed: %v", err)
	}
	return resp.StatusCode, string(b)
}

func TestAPI_Endpoints(t *testing.T) {
	offsets := wrapper.CreateConcurrentSwissMap[uint16, *models.Offset](2)
	offsets.Store(0, &models.Offset{
		SnapshotMarker: &models.SnapshotMarker{StartSeqNo: 1, EndSeqNo: 10},
		SeqNo:          5,
	})

	fc := &fakeAPIClient{}
	fs := &fakeAPIStream{offsets: offsets, open: false}
	fsd := &fakeAPISD{followers: []string{"pod-1", "pod-2"}}
	bus := EventBus.New()

	cfg := &config.Dcp{
		Debug:  true,
		Metric: config.Metric{Path: "/metrics"},
		Dcp:    config.ExternalDcp{Group: config.DCPGroup{Name: "api-test-group"}},
	}

	collector := prometheus.NewCounter(prometheus.CounterOpts{Name: "api_test_counter", Help: "h"})
	a := NewAPI(cfg, fc, fs, fsd, []prometheus.Collector{collector}, bus).(*api)
	defer a.UnregisterMetricCollectors()

	// /status OK and 503 without leaking internal error details
	code, body := doRequest(t, a, http.MethodGet, "/status", nil)
	if code != http.StatusOK || body != "OK" {
		t.Fatalf("/status = %d %q, want 200 OK", code, body)
	}
	fc.pingErr = errors.New("internal couchbase host 10.1.2.3 failed")
	code, body = doRequest(t, a, http.MethodGet, "/status", nil)
	if code != http.StatusServiceUnavailable || strings.Contains(body, "10.1.2.3") {
		t.Fatalf("/status on error = %d %q, want 503 without internal leak", code, body)
	}

	// /states/offset & /rebalance when stream is closed
	code, body = doRequest(t, a, http.MethodGet, "/states/offset", nil)
	if code != http.StatusOK || body != "offset could not get, stream is not open" {
		t.Fatalf("closed /states/offset = %d %q", code, body)
	}
	code, body = doRequest(t, a, http.MethodGet, "/rebalance", nil)
	if code != http.StatusOK || body != "rebalance skipped, stream is not open" {
		t.Fatalf("closed /rebalance = %d %q", code, body)
	}

	// Open stream -> /states/offset & /rebalance succeed
	fs.open = true
	code, body = doRequest(t, a, http.MethodGet, "/states/offset", nil)
	if code != http.StatusOK || !bytes.Contains([]byte(body), []byte(`"SeqNo":5`)) {
		t.Fatalf("open /states/offset = %d %q", code, body)
	}
	code, body = doRequest(t, a, http.MethodGet, "/rebalance", nil)
	if code != http.StatusOK || body != "OK" || fs.rebalanced.Load() != 1 {
		t.Fatalf("open /rebalance = %d %q count=%d", code, body, fs.rebalanced.Load())
	}

	// /states/followers and non-dynamic /membership/info returns 404
	code, body = doRequest(t, a, http.MethodGet, "/states/followers", nil)
	if code != http.StatusOK || body != `["pod-1","pod-2"]` {
		t.Fatalf("/states/followers = %d %q", code, body)
	}
	code, _ = doRequest(t, a, http.MethodPut, "/membership/info", []byte(`{"memberNumber":1,"totalMembers":1}`))
	if code != http.StatusNotFound {
		t.Fatalf("non-dynamic /membership/info = %d, want 404", code)
	}
}

func TestAPI_IsolatedRegistryAndMultiInstanceNoPanic(t *testing.T) {
	cfg := &config.Dcp{
		Debug:       true,
		HealthCheck: config.HealthCheck{Disabled: true},
		Metric:      config.Metric{Path: "/metrics"},
		Dcp:         config.ExternalDcp{Group: config.DCPGroup{Name: "same-group-name"}},
	}

	dup := prometheus.NewCounter(prometheus.CounterOpts{Name: "dup_c", Help: "h"})
	a1 := NewAPI(cfg, &fakeAPIClient{}, &fakeAPIStream{}, nil, []prometheus.Collector{dup, dup}, EventBus.New()).(*api)
	defer a1.UnregisterMetricCollectors()

	// Creating a second API instance with the exact same group name must NOT panic.
	a2 := NewAPI(cfg, &fakeAPIClient{}, &fakeAPIStream{}, nil, nil, EventBus.New()).(*api)
	defer a2.UnregisterMetricCollectors()

	// /metrics still mounts and serves 200 even when duplicate collectors were passed.
	code, _ := doRequest(t, a1, http.MethodGet, "/metrics", nil)
	if code != http.StatusOK {
		t.Fatalf("/metrics = %d, want 200", code)
	}

	code, body := doRequest(t, a1, http.MethodGet, "/states/followers", nil)
	if code != http.StatusOK || body != "service discovery is not enabled" {
		t.Fatalf("/states/followers without sd = %d %q", code, body)
	}
}

func TestAPI_MembershipInfoValidationAndConcurrency(t *testing.T) {
	bus := EventBus.New()
	var events atomic.Int32
	if err := bus.Subscribe(helpers.MembershipChangedBusEventName, func(_ *membership.Model) {
		events.Add(1)
	}); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Dcp{
		Metric: config.Metric{Path: "/metrics"},
		Dcp: config.ExternalDcp{Group: config.DCPGroup{
			Name:       "api-test-info",
			Membership: config.DCPGroupMembership{Type: membership.DynamicMembershipType},
		}},
	}
	a := NewAPI(cfg, &fakeAPIClient{}, &fakeAPIStream{}, nil, nil, bus).(*api)
	defer a.UnregisterMetricCollectors()

	badBodies := []string{
		"{invalid",
		`{"memberNumber":0,"totalMembers":0}`,
		`{"memberNumber":0,"totalMembers":2}`,
		`{"memberNumber":3,"totalMembers":2}`,
		`{"memberNumber":-1,"totalMembers":2}`,
		`{"memberNumber":1,"totalMembers":1000000000}`,
	}
	for _, body := range badBodies {
		code, _ := doRequest(t, a, http.MethodPut, "/membership/info", []byte(body))
		if code != http.StatusBadRequest {
			t.Fatalf("PUT %s status = %d, want 400", body, code)
		}
	}

	code, body := doRequest(t, a, http.MethodPut, "/membership/info", []byte(`{"memberNumber":1,"totalMembers":2}`))
	if code != http.StatusOK || body != "OK" || events.Load() != 1 {
		t.Fatalf("first PUT = %d %q events=%d", code, body, events.Load())
	}

	code, _ = doRequest(t, a, http.MethodPut, "/membership/info", []byte(`{"memberNumber":1,"totalMembers":2}`))
	if code != http.StatusOK || events.Load() != 1 {
		t.Fatalf("duplicate PUT = %d events=%d", code, events.Load())
	}

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			payload := []byte(`{"memberNumber":1,"totalMembers":3}`)
			if idx%2 == 0 {
				payload = []byte(`{"memberNumber":2,"totalMembers":3}`)
			}
			_, _ = doRequest(t, a, http.MethodPut, "/membership/info", payload)
		}(i)
	}
	wg.Wait()
}

func TestAPI_ListenAndShutdownE2E(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	cfg := &config.Dcp{
		API:    config.API{Port: port},
		Metric: config.Metric{Path: "/metrics"},
		Dcp:    config.ExternalDcp{Group: config.DCPGroup{Name: "api-test-listen"}},
	}
	a := NewAPI(cfg, &fakeAPIClient{}, &fakeAPIStream{}, nil, nil, EventBus.New())

	done := make(chan struct{})
	go func() {
		defer close(done)
		a.Listen()
	}()

	// Real HTTP request with keep-alive connection against the live TCP server.
	httpClient := &http.Client{Timeout: time.Second}
	var resp *http.Response
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		resp, err = httpClient.Get(fmt.Sprintf("http://127.0.0.1:%d/status", port))
		if err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err != nil {
		a.Shutdown()
		t.Fatalf("live /status request failed: %v", err)
	}
	_, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("live /status = %d, want 200", resp.StatusCode)
	}

	a.Shutdown()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("API did not shut down cleanly with active keep-alive client")
	}

	// Shutdown before Listen prevents Listen from staying bound.
	a2 := NewAPI(cfg, &fakeAPIClient{}, &fakeAPIStream{}, nil, nil, EventBus.New())
	a2.Shutdown()
	a2.Listen()
}

func TestAPI_ConcurrentListenShutdownNoDeadlock(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	cfg := &config.Dcp{
		API:    config.API{Port: port},
		Metric: config.Metric{Path: "/metrics"},
		Dcp:    config.ExternalDcp{Group: config.DCPGroup{Name: "api-test-race"}},
	}

	for range 10 {
		a := NewAPI(cfg, &fakeAPIClient{}, &fakeAPIStream{}, nil, nil, EventBus.New())
		d := make(chan struct{})
		go func() {
			defer close(d)
			a.Listen()
		}()
		time.Sleep(2 * time.Millisecond)
		a.Shutdown()
		select {
		case <-d:
		case <-time.After(2 * time.Second):
			t.Fatal("Listen/Shutdown race deadlocked")
		}
	}
}
