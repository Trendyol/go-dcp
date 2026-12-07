package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/membership"
	"github.com/Trendyol/go-dcp/metric"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/servicediscovery"
	"github.com/Trendyol/go-dcp/stream"
	"github.com/Trendyol/go-dcp/wrapper"
	"github.com/asaskevich/EventBus"
	"github.com/prometheus/client_golang/prometheus"
	promcollectors "github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promauto"
	dto "github.com/prometheus/client_model/go"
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
	a.pingCacheTTL = 0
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

func allocateFreePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func httpGetWithRetry(t *testing.T, url string) (int, string) {
	t.Helper()
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(2 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		resp, err := client.Get(url)
		if err == nil {
			b, readErr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if readErr != nil {
				t.Fatalf("read %s failed: %v", url, readErr)
			}
			return resp.StatusCode, string(b)
		}
		lastErr = err
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("GET %s failed: %v", url, lastErr)
	return 0, ""
}

type fakeMetricStreamForAPI struct {
	fakeAPIStream
	activeStreams int32
}

func (f *fakeMetricStreamForAPI) GetObservers() *wrapper.ConcurrentSwissMap[uint16, couchbase.Observer] {
	return nil
}

func (f *fakeMetricStreamForAPI) GetMetric() (*stream.Metric, int32) {
	return &stream.Metric{}, f.activeStreams
}

func (f *fakeMetricStreamForAPI) GetCheckpointMetric() *stream.CheckpointMetric {
	return nil
}

func TestAPI_SharedMetricsAcrossMultipleInstances(t *testing.T) {
	port := allocateFreePort(t)

	cfg1 := &config.Dcp{
		BucketName: "orders",
		API:        config.API{Port: port},
		Metric:     config.Metric{Path: "/metrics"},
		Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: "orders-group"}},
	}
	cfg2 := &config.Dcp{
		BucketName: "users",
		API:        config.API{Port: port},
		Metric:     config.Metric{Path: "/metrics"},
		Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: "users-group"}},
	}

	c1 := prometheus.NewCounter(prometheus.CounterOpts{Name: "custom_shared_counter", Help: "custom"})
	c1.Add(11)
	c2 := prometheus.NewCounter(prometheus.CounterOpts{Name: "custom_shared_counter", Help: "custom"})
	c2.Add(22)

	fc1 := &fakeAPIClient{}
	fs1 := &fakeMetricStreamForAPI{activeStreams: 4}
	fc2 := &fakeAPIClient{}
	fs2 := &fakeMetricStreamForAPI{activeStreams: 8}

	a1 := NewAPI(cfg1, fc1, fs1, nil, []prometheus.Collector{
		metric.NewMetricCollector(nil, fs1, nil), c1,
	}, EventBus.New())
	a2 := NewAPI(cfg2, fc2, fs2, nil, []prometheus.Collector{
		metric.NewMetricCollector(nil, fs2, nil), c2,
	}, EventBus.New())

	done1 := make(chan struct{})
	done2 := make(chan struct{})
	go func() { defer close(done1); a1.Listen() }()
	go func() { defer close(done2); a2.Listen() }()

	metricsURL := fmt.Sprintf("http://127.0.0.1:%d/metrics", port)
	code, body := httpGetWithRetry(t, metricsURL)
	if code != http.StatusOK {
		t.Fatalf("GET /metrics = %d, body=%s", code, body)
	}

	wantSubstrings := []string{
		`cbgo_active_stream_current{bucket="orders",group="orders-group"} 4`,
		`cbgo_active_stream_current{bucket="users",group="users-group"} 8`,
		`custom_shared_counter{bucket="orders",group="orders-group"} 11`,
		`custom_shared_counter{bucket="users",group="users-group"} 22`,
	}
	for _, want := range wantSubstrings {
		if !strings.Contains(body, want) {
			t.Fatalf("expected /metrics to contain %q, got:\n%s", want, body)
		}
	}

	// Shutting down instance 1 must unblock its Listen immediately while keeping the shared server alive for instance 2.
	a1.Shutdown()
	a1.UnregisterMetricCollectors()
	select {
	case <-done1:
	case <-time.After(2 * time.Second):
		t.Fatal("a1.Listen did not exit after a1.Shutdown while a2 remained active")
	}

	code, body = httpGetWithRetry(t, metricsURL)
	if code != http.StatusOK {
		t.Fatalf("GET /metrics after a1 shutdown = %d", code)
	}
	if strings.Contains(body, `group="orders-group"`) {
		t.Fatalf("expected orders-group metrics removed after a1 shutdown, got:\n%s", body)
	}
	if !strings.Contains(body, `custom_shared_counter{bucket="users",group="users-group"} 22`) {
		t.Fatalf("expected users-group metrics to remain active, got:\n%s", body)
	}

	// Instance 3 joins dynamically while the shared server is already listening, with custom labels & custom path.
	cfg3 := &config.Dcp{
		BucketName: "inventory",
		API:        config.API{Port: port},
		Metric: config.Metric{
			Path:   "/custom-metrics",
			Labels: map[string]string{"connector": "redis"},
		},
		Dcp: config.ExternalDcp{Group: config.DCPGroup{Name: "inv-group"}},
	}
	c3 := prometheus.NewCounter(prometheus.CounterOpts{Name: "custom_shared_counter", Help: "custom"})
	c3.Add(33)
	a3 := NewAPI(cfg3, &fakeAPIClient{}, &fakeMetricStreamForAPI{activeStreams: 2}, nil, []prometheus.Collector{c3}, EventBus.New())
	done3 := make(chan struct{})
	go func() { defer close(done3); a3.Listen() }()

	code, body = httpGetWithRetry(t, fmt.Sprintf("http://127.0.0.1:%d/custom-metrics", port))
	if code != http.StatusOK {
		t.Fatalf("GET /custom-metrics = %d", code)
	}
	if !strings.Contains(body, `custom_shared_counter{bucket="inventory",connector="redis",group="inv-group"} 33`) ||
		!strings.Contains(body, `custom_shared_counter{bucket="users",group="users-group"} 22`) {
		t.Fatalf("expected both active instances on /custom-metrics, got:\n%s", body)
	}

	a2.Shutdown()
	a2.UnregisterMetricCollectors()
	<-done2

	// /metrics path refcount dropped to 0 while /custom-metrics stays active for a3.
	code, _ = httpGetWithRetry(t, metricsURL)
	if code != http.StatusNotFound {
		t.Fatalf("expected /metrics to return 404 once no instance uses it, got %d", code)
	}

	a3.Shutdown()
	a3.UnregisterMetricCollectors()
	<-done3

	// Port must now be completely released and reusable.
	ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		t.Fatalf("expected port %d to be released after last shutdown, got %v", port, err)
	}
	_ = ln.Close()
}

func TestAPI_SharedServerDuplicateLabelsDisambiguated(t *testing.T) {
	port := allocateFreePort(t)
	cfg := &config.Dcp{
		BucketName: "same-bucket",
		API:        config.API{Port: port},
		Metric:     config.Metric{Path: "/metrics"},
		Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: "same-group"}},
	}

	c1 := prometheus.NewCounter(prometheus.CounterOpts{Name: "dup_shared_counter", Help: "h"})
	c1.Add(1)
	c2 := prometheus.NewCounter(prometheus.CounterOpts{Name: "dup_shared_counter", Help: "h"})
	c2.Add(2)

	a1 := NewAPI(cfg, &fakeAPIClient{}, &fakeAPIStream{}, nil, []prometheus.Collector{c1}, EventBus.New()).(*api)
	a2 := NewAPI(cfg, &fakeAPIClient{}, &fakeAPIStream{}, nil, []prometheus.Collector{c2}, EventBus.New()).(*api)
	defer a1.Shutdown()
	defer a2.Shutdown()

	code, body := doRequest(t, a1, http.MethodGet, "/metrics", nil)
	if code != http.StatusOK {
		t.Fatalf("GET /metrics with identical config = %d, body=%s", code, body)
	}
	if !strings.Contains(body, `dup_shared_counter{bucket="same-bucket",group="same-group"} 1`) ||
		!strings.Contains(body, `dup_shared_counter{bucket="same-bucket",dcp_instance="2",group="same-group"} 2`) {
		t.Fatalf("expected automatic disambiguator label on duplicate config, got:\n%s", body)
	}
}

func TestAPI_SharedServerMultiInstanceEndpoints(t *testing.T) {
	port := allocateFreePort(t)

	offsets1 := wrapper.CreateConcurrentSwissMap[uint16, *models.Offset](2)
	offsets1.Store(0, &models.Offset{SeqNo: 10})
	offsets2 := wrapper.CreateConcurrentSwissMap[uint16, *models.Offset](2)
	offsets2.Store(1, &models.Offset{SeqNo: 20})

	fc1 := &fakeAPIClient{}
	fc2 := &fakeAPIClient{}
	fs1 := &fakeMetricStreamForAPI{fakeAPIStream: fakeAPIStream{offsets: offsets1, open: true}, activeStreams: 1}
	fs2 := &fakeMetricStreamForAPI{fakeAPIStream: fakeAPIStream{offsets: offsets2, open: true}, activeStreams: 1}
	bus1 := EventBus.New()
	bus2 := EventBus.New()

	var events1, events2 atomic.Int32
	_ = bus1.Subscribe(helpers.MembershipChangedBusEventName, func(_ *membership.Model) { events1.Add(1) })
	_ = bus2.Subscribe(helpers.MembershipChangedBusEventName, func(_ *membership.Model) { events2.Add(1) })

	cfg1 := &config.Dcp{
		BucketName: "b1",
		Debug:      false,
		API:        config.API{Port: port},
		Dcp: config.ExternalDcp{Group: config.DCPGroup{
			Name:       "g1",
			Membership: config.DCPGroupMembership{Type: membership.DynamicMembershipType},
		}},
	}
	cfg2 := &config.Dcp{
		BucketName: "b2",
		Debug:      true,
		API:        config.API{Port: port},
		Dcp: config.ExternalDcp{Group: config.DCPGroup{
			Name:       "g2",
			Membership: config.DCPGroupMembership{Type: membership.DynamicMembershipType},
		}},
	}

	a1 := NewAPI(cfg1, fc1, fs1, &fakeAPISD{followers: []string{"p1"}}, nil, bus1).(*api)
	defer a1.Shutdown()

	// Debug is disabled on a1 so /debug/pprof/ returns 404 before a2 joins.
	code, _ := doRequest(t, a1, http.MethodGet, "/debug/pprof/", nil)
	if code != http.StatusNotFound {
		t.Fatalf("/debug/pprof/ without debug instance = %d, want 404", code)
	}

	a2 := NewAPI(cfg2, fc2, fs2, &fakeAPISD{followers: []string{"p2"}}, nil, bus2).(*api)
	defer a2.Shutdown()

	// Once a2 (Debug: true) joins, /debug/pprof/ is enabled dynamically.
	code, _ = doRequest(t, a1, http.MethodGet, "/debug/pprof/", nil)
	if code != http.StatusOK {
		t.Fatalf("/debug/pprof/ with debug instance = %d, want 200", code)
	}

	// /status returns 200 when all healthy, 503 if any fails, and supports ?group= filter.
	a1.pingCacheTTL = 0
	a2.pingCacheTTL = 0
	code, body := doRequest(t, a1, http.MethodGet, "/status", nil)
	if code != http.StatusOK || body != "OK" {
		t.Fatalf("/status all healthy = %d %q", code, body)
	}
	fc2.pingErr = errors.New("boom")
	code, _ = doRequest(t, a1, http.MethodGet, "/status", nil)
	if code != http.StatusServiceUnavailable {
		t.Fatalf("/status with one unhealthy = %d, want 503", code)
	}
	code, body = doRequest(t, a1, http.MethodGet, "/status?group=g1", nil)
	if code != http.StatusOK || body != "OK" {
		t.Fatalf("/status?group=g1 = %d %q, want 200 OK", code, body)
	}
	fc2.pingErr = nil

	// /status also reports 503 with instance prefix when one instance has missing active streams.
	fs2.activeStreams = 0
	code, body = doRequest(t, a1, http.MethodGet, "/status", nil)
	if code != http.StatusServiceUnavailable || !strings.Contains(body, "b2/g2") {
		t.Fatalf("/status with missing stream = %d %q, want 503 naming b2/g2", code, body)
	}
	fs2.activeStreams = 1

	// /rebalance hits all open instances, or filtered instance via ?bucket=.
	code, _ = doRequest(t, a1, http.MethodGet, "/rebalance", nil)
	if code != http.StatusOK || fs1.rebalanced.Load() != 1 || fs2.rebalanced.Load() != 1 {
		t.Fatalf("/rebalance = %d counts=%d,%d", code, fs1.rebalanced.Load(), fs2.rebalanced.Load())
	}
	code, _ = doRequest(t, a1, http.MethodGet, "/rebalance?bucket=b2", nil)
	if code != http.StatusOK || fs1.rebalanced.Load() != 1 || fs2.rebalanced.Load() != 2 {
		t.Fatalf("/rebalance?bucket=b2 = %d counts=%d,%d", code, fs1.rebalanced.Load(), fs2.rebalanced.Load())
	}

	// Enable debug on a1 as well to verify multi-instance keyed JSON on /states/offset & /states/followers.
	cfg1.Debug = true
	code, body = doRequest(t, a1, http.MethodGet, "/states/offset", nil)
	if code != http.StatusOK || !strings.Contains(body, `"b1/g1"`) || !strings.Contains(body, `"b2/g2"`) {
		t.Fatalf("multi /states/offset = %d %q", code, body)
	}
	code, body = doRequest(t, a1, http.MethodGet, "/states/followers", nil)
	if code != http.StatusOK || !strings.Contains(body, `"b1/g1":["p1"]`) || !strings.Contains(body, `"b2/g2":["p2"]`) {
		t.Fatalf("multi /states/followers = %d %q", code, body)
	}

	// /membership/info updates all dynamic instances or filtered instance.
	code, _ = doRequest(t, a1, http.MethodPut, "/membership/info?group=g2", []byte(`{"memberNumber":1,"totalMembers":2}`))
	if code != http.StatusOK || events1.Load() != 0 || events2.Load() != 1 {
		t.Fatalf("filtered /membership/info = %d events=%d,%d", code, events1.Load(), events2.Load())
	}
	code, _ = doRequest(t, a1, http.MethodPut, "/membership/info", []byte(`{"memberNumber":2,"totalMembers":2}`))
	if code != http.StatusOK || events1.Load() != 1 || events2.Load() != 2 {
		t.Fatalf("broadcast /membership/info = %d events=%d,%d", code, events1.Load(), events2.Load())
	}
}

func TestAPI_SharedServerConcurrentJoinLeaveStress(t *testing.T) {
	port := allocateFreePort(t)
	var wg sync.WaitGroup
	for i := range 6 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			cfg := &config.Dcp{
				BucketName: fmt.Sprintf("bucket-%d", idx),
				API:        config.API{Port: port},
				Metric:     config.Metric{Path: "/metrics"},
				Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: fmt.Sprintf("group-%d", idx)}},
			}
			cnt := prometheus.NewCounter(prometheus.CounterOpts{Name: "stress_counter", Help: "h"})
			cnt.Add(float64(idx + 1))
			a := NewAPI(cfg, &fakeAPIClient{}, &fakeAPIStream{}, nil, []prometheus.Collector{cnt}, EventBus.New())
			done := make(chan struct{})
			go func() {
				defer close(done)
				a.Listen()
			}()
			time.Sleep(15 * time.Millisecond)
			a.Shutdown()
			a.UnregisterMetricCollectors()
			<-done
		}(i)
	}
	wg.Wait()

	ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		t.Fatalf("expected port %d released after concurrent stress, got %v", port, err)
	}
	_ = ln.Close()
}

func TestAPI_SharedServerCanonicalMetricPathsAndSurvivingInstance(t *testing.T) {
	port := allocateFreePort(t)
	cfg1 := &config.Dcp{
		BucketName: "b1",
		API:        config.API{Port: port},
		Metric:     config.Metric{Path: "/metrics"},
		Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: "g1"}},
	}
	cfg2 := &config.Dcp{
		BucketName: "b2",
		API:        config.API{Port: port},
		Metric:     config.Metric{Path: " /metrics/ "},
		Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: "g2"}},
	}
	cfg3 := &config.Dcp{
		BucketName: "b3",
		API:        config.API{Port: port},
		Metric:     config.Metric{Path: "custom-metrics/"},
		Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: "g3"}},
	}

	a1 := NewAPI(cfg1, &fakeAPIClient{}, &fakeAPIStream{}, nil, nil, EventBus.New()).(*api)
	a2 := NewAPI(cfg2, &fakeAPIClient{}, &fakeAPIStream{}, nil, nil, EventBus.New()).(*api)
	a3 := NewAPI(cfg3, &fakeAPIClient{}, &fakeAPIStream{}, nil, nil, EventBus.New()).(*api)
	defer func() {
		a2.Shutdown()
		a3.Shutdown()
	}()

	// Shut down the first instance; surviving "/metrics/" instance must keep /metrics alive.
	a1.Shutdown()

	code, _ := doRequest(t, a2, http.MethodGet, "/metrics", nil)
	if code != http.StatusOK {
		t.Fatalf("expected surviving canonical /metrics to return 200, got %d", code)
	}
	code, _ = doRequest(t, a3, http.MethodGet, "/custom-metrics", nil)
	if code != http.StatusOK {
		t.Fatalf("expected canonical secondary /custom-metrics to return 200, got %d", code)
	}
}

type failingTestCollector struct {
	desc *prometheus.Desc
}

func (f *failingTestCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- f.desc
}

func (f *failingTestCollector) Collect(ch chan<- prometheus.Metric) {
	ch <- prometheus.NewInvalidMetric(f.desc, errors.New("collector boom"))
}

func TestAPI_SharedServerBuiltInLabelCollisionAndContinueOnError(t *testing.T) {
	port := allocateFreePort(t)
	cfg1 := &config.Dcp{
		BucketName: "same-bucket",
		API:        config.API{Port: port},
		Metric:     config.Metric{Path: "/metrics", Labels: map[string]string{"type": "orders"}},
		Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: "same-group"}},
	}
	cfg2 := &config.Dcp{
		BucketName: "same-bucket",
		API:        config.API{Port: port},
		Metric:     config.Metric{Path: "/metrics", Labels: map[string]string{"type": "payments"}},
		Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: "same-group"}},
	}

	c1 := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "test_builtin_var_collision_total", Help: "h"}, []string{"type"})
	c1.WithLabelValues("mutation").Add(1)
	c2 := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "test_builtin_var_collision_total", Help: "h"}, []string{"type"})
	c2.WithLabelValues("mutation").Add(2)
	bad := &failingTestCollector{desc: prometheus.NewDesc("test_bad_collector_metric", "h", nil, nil)}

	a1 := NewAPI(cfg1, &fakeAPIClient{}, &fakeAPIStream{}, nil, []prometheus.Collector{c1}, EventBus.New()).(*api)
	a2 := NewAPI(cfg2, &fakeAPIClient{}, &fakeAPIStream{}, nil, []prometheus.Collector{c2, bad}, EventBus.New()).(*api)
	defer func() {
		a1.Shutdown()
		a2.Shutdown()
	}()

	code, body := doRequest(t, a1, http.MethodGet, "/metrics", nil)
	if code != http.StatusOK {
		t.Fatalf("expected 200 on /metrics with ContinueOnError and disambiguation, got %d: %s", code, body)
	}
	if !strings.Contains(body, `dcp_instance="2"`) {
		t.Fatalf("expected second instance to be disambiguated when differing only on built-in variable label 'type', body:\n%s", body)
	}
}

func TestAPI_SharedServerListenerUnexpectedExitCleansUp(t *testing.T) {
	port := allocateFreePort(t)
	cfg1 := &config.Dcp{
		BucketName: "b1",
		API:        config.API{Port: port},
		Metric:     config.Metric{Path: "/metrics"},
		Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: "g1"}},
	}
	a1 := NewAPI(cfg1, &fakeAPIClient{}, &fakeAPIStream{}, nil, nil, EventBus.New()).(*api)
	listenDone := make(chan struct{})
	go func() {
		defer close(listenDone)
		a1.Listen()
	}()

	// Wait until listener is bound.
	deadline := time.Now().Add(2 * time.Second)
	var ln net.Listener
	for time.Now().Before(deadline) {
		a1.server.mu.RLock()
		ln = a1.server.listener
		a1.server.mu.RUnlock()
		if ln != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if ln == nil {
		t.Fatal("timed out waiting for listener")
	}

	// Simulate unexpected listener failure by closing ln directly.
	_ = ln.Close()
	select {
	case <-listenDone:
	case <-time.After(3 * time.Second):
		t.Fatal("Listen did not exit after listener closed")
	}

	// Shared server map must have evicted the dead server so a fresh instance can bind the same port.
	sharedServersMu.Lock()
	_, stillRegistered := sharedServers[sharedServerKey{port: port}]
	sharedServersMu.Unlock()
	if stillRegistered {
		t.Fatalf("expected dead sharedServer on port %d to be evicted", port)
	}

	a1.Shutdown()

	cfg2 := &config.Dcp{
		BucketName: "b2",
		API:        config.API{Port: port},
		Metric:     config.Metric{Path: "/metrics"},
		Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: "g2"}},
	}
	a2 := NewAPI(cfg2, &fakeAPIClient{}, &fakeAPIStream{}, nil, nil, EventBus.New())
	defer a2.Shutdown()

	listenDone2 := make(chan struct{})
	go func() {
		defer close(listenDone2)
		a2.Listen()
	}()
	readyDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(readyDeadline) {
		resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/status", port))
		if err == nil {
			_ = resp.Body.Close()
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	a2.Shutdown()
	<-listenDone2
}

type nilOffsetsStream struct {
	fakeAPIStream
}

func (*nilOffsetsStream) GetOffsets() (
	*wrapper.ConcurrentSwissMap[uint16, *models.Offset],
	*wrapper.ConcurrentSwissMap[uint16, bool],
	bool,
) {
	return nil, nil, false
}

func TestAPI_EdgeAndSharedServerFallbackBranches(t *testing.T) {
	// Helper normalization edge cases.
	if got := canonicalMetricPath("///"); got != "/" {
		t.Fatalf("canonicalMetricPath(///) = %q, want /", got)
	}
	if got := normalizeMetricPath(nil); got != "/metrics" {
		t.Fatalf("normalizeMetricPath(nil) = %q, want /metrics", got)
	}
	if got := resolveMetricLabels(nil); len(got) != 0 {
		t.Fatalf("resolveMetricLabels(nil) = %v, want empty", got)
	}
	if got := labelsFingerprint(nil); got != "" {
		t.Fatalf("labelsFingerprint(nil) = %q, want empty", got)
	}
	if got := baseInstanceID(prometheus.Labels{"bucket": "only-b"}); got != "only-b" {
		t.Fatalf("baseInstanceID(bucket) = %q", got)
	}
	if got := baseInstanceID(prometheus.Labels{"group": "only-g"}); got != "only-g" {
		t.Fatalf("baseInstanceID(group) = %q", got)
	}
	if got := baseInstanceID(prometheus.Labels{}); got != "default" {
		t.Fatalf("baseInstanceID(empty) = %q", got)
	}

	// Nil config & nil stream / nil offsets guards on api.
	nilAPI := &api{}
	if nilAPI.groupName() != "" || nilAPI.bucketName() != "" {
		t.Fatal("expected empty group/bucket for nil config")
	}
	if open, _, _ := nilAPI.activeStreamStatus(); open {
		t.Fatal("expected closed status for nil stream")
	}
	nilOffAPI := &api{stream: &nilOffsetsStream{fakeAPIStream: fakeAPIStream{open: true}}}
	if open, _, _ := nilOffAPI.activeStreamStatus(); open {
		t.Fatal("expected closed status for nil offsets map")
	}

	// Pre-existing dcp_instance label triggers suffixed disambiguator, plus multi-instance 404/closed/nil-SD/bad-JSON paths.
	port := allocateFreePort(t)
	cfgA := &config.Dcp{
		BucketName: "bA",
		Debug:      true,
		API:        config.API{Port: port},
		Metric:     config.Metric{Path: "/metrics", Labels: map[string]string{"dcp_instance": "custom"}},
		Dcp: config.ExternalDcp{Group: config.DCPGroup{
			Name:       "gA",
			Membership: config.DCPGroupMembership{Type: membership.DynamicMembershipType},
		}},
	}
	cfgB := &config.Dcp{
		BucketName: "bA",
		Debug:      true,
		API:        config.API{Port: port},
		Metric:     config.Metric{Path: "/metrics", Labels: map[string]string{"dcp_instance": "custom"}},
		Dcp: config.ExternalDcp{Group: config.DCPGroup{
			Name:       "gA",
			Membership: config.DCPGroupMembership{Type: membership.DynamicMembershipType},
		}},
	}
	a1 := NewAPI(cfgA, &fakeAPIClient{}, &fakeAPIStream{open: false}, nil, nil, EventBus.New()).(*api)
	a2 := NewAPI(cfgB, &fakeAPIClient{}, &fakeAPIStream{open: false}, nil, nil, EventBus.New()).(*api)

	if !strings.HasPrefix(a2.metricLabels[disambiguatorLabelName], "custom-") {
		t.Fatalf("expected suffixed disambiguator, got %q", a2.metricLabels[disambiguatorLabelName])
	}

	// Filtered 404s across shared handlers.
	for _, ep := range []struct{ method, path string }{
		{http.MethodGet, "/status?group=nope"},
		{http.MethodGet, "/livez?group=nope"},
		{http.MethodGet, "/readyz?group=nope"},
		{http.MethodGet, "/rebalance?group=nope"},
		{http.MethodGet, "/states/offset?group=nope"},
		{http.MethodGet, "/states/followers?group=nope"},
		{http.MethodPut, "/membership/info?group=nope"},
	} {
		code, _ := doRequest(t, a1, ep.method, ep.path, nil)
		if code != http.StatusNotFound {
			t.Fatalf("%s %s = %d, want 404", ep.method, ep.path, code)
		}
	}

	// Multi-instance rebalance skipped when all streams closed; offset closed string; followers nil SD string.
	code, body := doRequest(t, a1, http.MethodGet, "/rebalance", nil)
	if code != http.StatusOK || !strings.Contains(body, "skipped") {
		t.Fatalf("multi closed /rebalance = %d %q", code, body)
	}
	code, body = doRequest(t, a1, http.MethodGet, "/states/offset", nil)
	if code != http.StatusOK || !strings.Contains(body, "stream is not open") {
		t.Fatalf("multi closed /states/offset = %d %q", code, body)
	}
	code, body = doRequest(t, a1, http.MethodGet, "/states/followers", nil)
	if code != http.StatusOK || !strings.Contains(body, "service discovery is not enabled") {
		t.Fatalf("multi nil-SD /states/followers = %d %q", code, body)
	}
	code, _ = doRequest(t, a1, http.MethodPut, "/membership/info", []byte(`{bad-json`))
	if code != http.StatusBadRequest {
		t.Fatalf("multi bad JSON /membership/info = %d, want 400", code)
	}
	code, _ = doRequest(t, a1, http.MethodPut, "/membership/info", []byte(`{"memberNumber":5,"totalMembers":2}`))
	if code != http.StatusBadRequest {
		t.Fatalf("multi invalid range /membership/info = %d, want 400", code)
	}

	// Listen error when port is already bound.
	blocker, err := net.Listen("tcp", a1.server.listenAddress())
	if err != nil {
		t.Fatal(err)
	}
	a1.Listen() // returns immediately because port is occupied
	_ = blocker.Close()

	// Detach already-detached instance and ensureListening on detached/stopped server.
	srv := a1.server
	a1.Shutdown()
	srv.detach(a1) // second detach hits idx == -1
	if srv.ensureListening(a1) {
		t.Fatal("expected ensureListening false for detached instance")
	}
	a2.Shutdown()
}

type blockingCtxPingClient struct {
	fakeAPIClient
	startedCh chan struct{}
	calls     atomic.Int32
}

func (b *blockingCtxPingClient) PingWithContext(ctx context.Context) (*models.PingResult, error) {
	if b.calls.Add(1) == 1 {
		close(b.startedCh)
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

type slowCollector struct {
	delay time.Duration
	desc  *prometheus.Desc
}

func (s *slowCollector) Describe(ch chan<- *prometheus.Desc) { ch <- s.desc }
func (s *slowCollector) Collect(ch chan<- prometheus.Metric) {
	time.Sleep(s.delay)
	ch <- prometheus.MustNewConstMetric(s.desc, prometheus.GaugeValue, 1)
}

func TestAPI_DetachDrainsInFlightCancelsPingAndConcurrentGather(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	pingClient := &blockingCtxPingClient{startedCh: make(chan struct{})}

	mkCfg := func(group string) *config.Dcp {
		c := &config.Dcp{
			BucketName:  "b",
			API:         config.API{Port: port},
			HealthCheck: config.HealthCheck{Timeout: time.Minute},
		}
		c.Dcp.Group.Name = group
		return c
	}

	c1 := &slowCollector{delay: 120 * time.Millisecond, desc: prometheus.NewDesc("test_slow_1", "h", nil, nil)}
	c2 := &slowCollector{delay: 120 * time.Millisecond, desc: prometheus.NewDesc("test_slow_2", "h", nil, nil)}
	c3 := &slowCollector{delay: 120 * time.Millisecond, desc: prometheus.NewDesc("test_slow_3", "h", nil, nil)}

	a1 := NewAPI(mkCfg("g1"), pingClient, &fakeAPIStream{open: true}, nil, []prometheus.Collector{c1}, EventBus.New()).(*api)
	a2 := NewAPI(mkCfg("g2"), &fakeAPIClient{}, &fakeAPIStream{open: true}, nil, []prometheus.Collector{c2}, EventBus.New()).(*api)
	a3 := NewAPI(mkCfg("g3"), &fakeAPIClient{}, &fakeAPIStream{open: true}, nil, []prometheus.Collector{c3}, EventBus.New()).(*api)
	defer a2.Shutdown()
	defer a3.Shutdown()

	// Concurrent Gather across 3 slow instances (120ms each) completes well under sequential 360ms.
	start := time.Now()
	if _, err := (&compositeRegistry{server: a1.server}).Gather(); err != nil {
		t.Fatalf("concurrent Gather failed: %v", err)
	}
	if elapsed := time.Since(start); elapsed >= 300*time.Millisecond {
		t.Fatalf("expected concurrent gather (<300ms), took %s", elapsed)
	}

	// Multiple concurrent /status probes on a1 deduplicate via singleflight, and a1.Shutdown() cancels the ping and drains in-flight.
	var wg sync.WaitGroup
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = doRequest(t, a1, http.MethodGet, "/status?group=g1", nil)
		}()
	}
	select {
	case <-pingClient.startedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for status ping to start")
	}
	time.Sleep(25 * time.Millisecond)

	shutStart := time.Now()
	a1.Shutdown()
	if elapsed := time.Since(shutStart); elapsed > time.Second {
		t.Fatalf("expected Shutdown to cancel in-flight status ping promptly, took %s", elapsed)
	}
	wg.Wait()
	if calls := pingClient.calls.Load(); calls != 1 {
		t.Fatalf("expected singleflight to deduplicate 3 concurrent pings into 1, got %d", calls)
	}
}

func TestAPI_SharedServerCaseInsensitiveMetricPathsPatternSafetyAndEmptyLabels(t *testing.T) {
	// 1. Mixed-case primary path detaching must not 404 a surviving lowercase /metrics instance.
	port := allocateFreePort(t)
	cfg1 := &config.Dcp{
		BucketName: "b1",
		API:        config.API{Port: port},
		Metric:     config.Metric{Path: "/Metrics"},
		Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: "g1"}},
	}
	cfg2 := &config.Dcp{
		BucketName: "b2",
		API:        config.API{Port: port},
		Metric:     config.Metric{Path: "/metrics"},
		Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: "g2"}},
	}
	a1 := NewAPI(cfg1, &fakeAPIClient{}, &fakeAPIStream{}, nil, nil, EventBus.New()).(*api)
	a2 := NewAPI(cfg2, &fakeAPIClient{}, &fakeAPIStream{}, nil, nil, EventBus.New()).(*api)
	defer a2.Shutdown()

	a1.Shutdown()
	code, _ := doRequest(t, a2, http.MethodGet, "/metrics", nil)
	if code != http.StatusOK {
		t.Fatalf("expected surviving /metrics to return 200 after /Metrics detach, got %d", code)
	}

	// 2. Wildcard metric.path passed directly to NewAPI must not hijack /status.
	port2 := allocateFreePort(t)
	unhealthy := &fakeAPIClient{pingErr: errors.New("down")}
	aWild := NewAPI(&config.Dcp{
		BucketName: "bw",
		API:        config.API{Port: port2},
		Metric:     config.Metric{Path: "/*"},
		Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: "gw"}},
	}, unhealthy, &fakeAPIStream{}, nil, nil, EventBus.New()).(*api)
	defer aWild.Shutdown()

	code, _ = doRequest(t, aWild, http.MethodGet, "/status", nil)
	if code != http.StatusServiceUnavailable {
		t.Fatalf("expected /status to return 503 (not hijacked by /* metric path), got %d", code)
	}

	// 3. Empty-string label value matches absent label in labelsFingerprint so disambiguator is assigned.
	fpWithEmpty := labelsFingerprint(prometheus.Labels{"bucket": "b", "group": "g", "env": ""})
	fpWithout := labelsFingerprint(prometheus.Labels{"bucket": "b", "group": "g"})
	if fpWithEmpty != fpWithout {
		t.Fatalf("expected identical fingerprint for empty vs absent label, got %q vs %q", fpWithEmpty, fpWithout)
	}
}

type kvCountingPingClient struct {
	couchbase.Client
	kvCalls   atomic.Int32
	fullCalls atomic.Int32
	delay     time.Duration
	kvErr     atomic.Pointer[error]
}

func (c *kvCountingPingClient) Ping() (*models.PingResult, error) {
	c.fullCalls.Add(1)
	return &models.PingResult{}, errors.New("unexpected full Ping call")
}

func (c *kvCountingPingClient) PingWithContext(_ context.Context) (*models.PingResult, error) {
	c.fullCalls.Add(1)
	return &models.PingResult{}, errors.New("unexpected full PingWithContext call")
}

func (c *kvCountingPingClient) PingKVWithContext(ctx context.Context) (*models.PingResult, error) {
	c.kvCalls.Add(1)
	if c.delay > 0 {
		timer := time.NewTimer(c.delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
	if p := c.kvErr.Load(); p != nil {
		return nil, *p
	}
	return &models.PingResult{MemdEndpoint: "127.0.0.1:11210"}, nil
}

func TestAPI_ProbeCachingKVPreferenceDisabledHealthCheckAndParallelMultiInstance(t *testing.T) {
	// 1. /status, /livez, /readyz stay registered even when healthCheck.disabled=true,
	// prefer PingKVWithContext, and share the short TTL cache across /status and /readyz.
	kvCli := &kvCountingPingClient{}
	cfg := &config.Dcp{
		BucketName:  "b1",
		HealthCheck: config.HealthCheck{Disabled: true},
		Dcp:         config.ExternalDcp{Group: config.DCPGroup{Name: "g1"}},
	}
	st := &atomicStatusStream{open: true, active: 2, expected: 2}
	a := NewAPI(cfg, kvCli, st, nil, nil, EventBus.New()).(*api)
	defer a.Shutdown()
	a.pingCacheTTL = 80 * time.Millisecond

	if code, _ := doRequest(t, a, http.MethodGet, "/livez", nil); code != http.StatusOK {
		t.Fatalf("/livez = %d, want 200", code)
	}
	if kvCli.kvCalls.Load() != 0 || kvCli.fullCalls.Load() != 0 {
		t.Fatalf("/livez must not call Couchbase ping, got kv=%d full=%d", kvCli.kvCalls.Load(), kvCli.fullCalls.Load())
	}

	if code, _ := doRequest(t, a, http.MethodGet, "/status", nil); code != http.StatusOK {
		t.Fatalf("/status with healthCheck.disabled=true = %d, want 200", code)
	}
	// Staggered /readyz within TTL hits cache without issuing another ping.
	if code, _ := doRequest(t, a, http.MethodGet, "/readyz", nil); code != http.StatusOK {
		t.Fatalf("/readyz = %d, want 200", code)
	}
	if kvCli.kvCalls.Load() != 1 || kvCli.fullCalls.Load() != 0 {
		t.Fatalf("expected 1 cached KV-only ping, got kv=%d full=%d", kvCli.kvCalls.Load(), kvCli.fullCalls.Load())
	}

	// After TTL expires, next probe executes a fresh KV ping and observes failure.
	time.Sleep(100 * time.Millisecond)
	downErr := errors.New("kv unreachable")
	kvCli.kvErr.Store(&downErr)
	if code, _ := doRequest(t, a, http.MethodGet, "/status", nil); code != http.StatusServiceUnavailable {
		t.Fatalf("/status after TTL expiry = %d, want 503", code)
	}
	if code, _ := doRequest(t, a, http.MethodGet, "/readyz", nil); code != http.StatusServiceUnavailable {
		t.Fatalf("/readyz after TTL expiry = %d, want 503", code)
	}
	// /livez still returns 200 while Couchbase is unreachable.
	if code, _ := doRequest(t, a, http.MethodGet, "/livez", nil); code != http.StatusOK {
		t.Fatalf("/livez while Couchbase down = %d, want 200", code)
	}
	if kvCli.kvCalls.Load() != 2 {
		t.Fatalf("expected 2 total KV pings (failure cached), got %d", kvCli.kvCalls.Load())
	}

	// 2. Multi-instance /status and /readyz execute concurrently across shared-server instances.
	port := allocateFreePort(t)
	mkInst := func(group string) *api {
		return NewAPI(&config.Dcp{
			BucketName: "b",
			API:        config.API{Port: port},
			Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: group}},
		}, &kvCountingPingClient{delay: 80 * time.Millisecond}, &atomicStatusStream{open: true, active: 1, expected: 1}, nil, nil, EventBus.New()).(*api)
	}
	i1, i2, i3 := mkInst("p1"), mkInst("p2"), mkInst("p3")
	defer i1.Shutdown()
	defer i2.Shutdown()
	defer i3.Shutdown()
	i1.pingCacheTTL = 0
	i2.pingCacheTTL = 0
	i3.pingCacheTTL = 0

	start := time.Now()
	if code, _ := doRequest(t, i1, http.MethodGet, "/status", nil); code != http.StatusOK {
		t.Fatalf("multi-instance /status = %d, want 200", code)
	}
	if elapsed := time.Since(start); elapsed >= 200*time.Millisecond {
		t.Fatalf("expected concurrent multi-instance /status (<200ms for 3x80ms), took %s", elapsed)
	}

	start = time.Now()
	if code, _ := doRequest(t, i1, http.MethodGet, "/readyz", nil); code != http.StatusOK {
		t.Fatalf("multi-instance /readyz = %d, want 200", code)
	}
	if elapsed := time.Since(start); elapsed >= 200*time.Millisecond {
		t.Fatalf("expected concurrent multi-instance /readyz (<200ms for 3x80ms), took %s", elapsed)
	}
}

type stallAndResetMockStream struct {
	stream.Stream
	open      bool
	active    int32
	expected  int32
	oldestAge time.Duration
	unacked   int64
	offsets   *wrapper.ConcurrentSwissMap[uint16, *models.Offset]
	resetRes  *models.CheckpointResetResult
	resetErr  error
	lastReq   models.CheckpointResetRequest
}

func (s *stallAndResetMockStream) IsOpen() bool { return s.open }
func (s *stallAndResetMockStream) ActiveStreamStatus() (bool, int32, int32) {
	return s.open, s.active, s.expected
}
func (s *stallAndResetMockStream) OldestUnackedAge() time.Duration { return s.oldestAge }
func (s *stallAndResetMockStream) GetOffsets() (*wrapper.ConcurrentSwissMap[uint16, *models.Offset], *wrapper.ConcurrentSwissMap[uint16, bool], bool) {
	return s.offsets, nil, false
}

func (s *stallAndResetMockStream) GetMetric() (*stream.Metric, int32) {
	return &stream.Metric{
		UnackedEvents:           s.unacked,
		OldestUnackedAgeSeconds: s.oldestAge.Seconds(),
	}, s.active
}

func (s *stallAndResetMockStream) ResetCheckpoints(_ context.Context, req models.CheckpointResetRequest) (*models.CheckpointResetResult, error) {
	s.lastReq = req
	if s.resetErr != nil {
		return nil, s.resetErr
	}
	return s.resetRes, nil
}

type seqNoMockClient struct {
	fakeAPIClient
	seqNos *wrapper.ConcurrentSwissMap[uint16, uint64]
}

func (c *seqNoMockClient) GetVBucketSeqNos(bool) (*wrapper.ConcurrentSwissMap[uint16, uint64], error) {
	return c.seqNos, nil
}

func TestAPI_StallWatchdogLagAndCheckpointReset(t *testing.T) {
	offsets := wrapper.CreateConcurrentSwissMap[uint16, *models.Offset](2)
	offsets.Store(2, &models.Offset{VbUUID: 22, SeqNo: 40})
	offsets.Store(0, &models.Offset{VbUUID: 11, SeqNo: 10})
	high := wrapper.CreateConcurrentSwissMap[uint16, uint64](2)
	high.Store(0, 25)
	high.Store(2, 40)

	st := &stallAndResetMockStream{
		open:      true,
		active:    2,
		expected:  2,
		oldestAge: 500 * time.Millisecond,
		unacked:   3,
		offsets:   offsets,
		resetRes:  &models.CheckpointResetResult{Mode: "earliest", VBuckets: []uint16{0}, ResetCount: 1, Reopened: true},
	}
	cli := &seqNoMockClient{seqNos: high}
	cfg := &config.Dcp{
		Debug:       true,
		BucketName:  "orders",
		HealthCheck: config.HealthCheck{MaxAckAge: time.Second},
		Dcp:         config.ExternalDcp{Group: config.DCPGroup{Name: "g1"}},
	}
	a := NewAPI(cfg, cli, st, nil, nil, EventBus.New()).(*api)
	defer a.Shutdown()
	a.pingCacheTTL = 0

	// 1. Stall watchdog: below MaxAckAge => 200; above MaxAckAge => 503 on /livez, /readyz, /status.
	if code, _ := doRequest(t, a, http.MethodGet, "/livez", nil); code != http.StatusOK {
		t.Fatalf("/livez below MaxAckAge = %d, want 200", code)
	}
	st.oldestAge = 2 * time.Second
	for _, path := range []string{"/livez", "/readyz", "/status"} {
		code, body := doRequest(t, a, http.MethodGet, path, nil)
		if code != http.StatusServiceUnavailable || !strings.Contains(body, "consumer stalled") {
			t.Fatalf("%s when stalled = %d %q, want 503 consumer stalled", path, code, body)
		}
	}
	st.oldestAge = 200 * time.Millisecond

	// 2. GET /states/lag returns sorted per-vBucket snapshot with unacked & oldest age.
	code, body := doRequest(t, a, http.MethodGet, "/states/lag", nil)
	if code != http.StatusOK {
		t.Fatalf("GET /states/lag = %d %q, want 200", code, body)
	}
	var snap models.LagSnapshot
	if err := json.Unmarshal([]byte(body), &snap); err != nil {
		t.Fatalf("unmarshal lag snapshot: %v", err)
	}
	if !snap.Open || snap.TotalLag != 15 || snap.UnackedEvents != 3 || len(snap.VBuckets) != 2 || snap.VBuckets[0].VbID != 0 || snap.VBuckets[1].VbID != 2 {
		t.Fatalf("unexpected lag snapshot: %+v", snap)
	}

	// 3. POST /checkpoints/reset succeeds on single instance, maps validation/read-only errors to 400.
	code, body = doRequest(t, a, http.MethodPost, "/checkpoints/reset", []byte(`{"mode":"earliest","vBuckets":[0]}`))
	if code != http.StatusOK || !strings.Contains(body, `"reopened":true`) {
		t.Fatalf("POST /checkpoints/reset = %d %q, want 200 reopened", code, body)
	}
	if st.lastReq.Mode != "earliest" || len(st.lastReq.VBuckets) != 1 || st.lastReq.VBuckets[0] != 0 {
		t.Fatalf("unexpected reset request forwarded: %+v", st.lastReq)
	}
	st.resetErr = stream.ErrReadOnlyMetadata
	if code, _ := doRequest(t, a, http.MethodPost, "/checkpoints/reset", []byte(`{"mode":"clear"}`)); code != http.StatusBadRequest {
		t.Fatalf("read-only reset = %d, want 400", code)
	}
	st.resetErr = nil

	// 4. Multi-instance shared server: /checkpoints/reset requires ?group= or ?bucket=; /states/lag returns map; debug=false returns 404.
	port := allocateFreePort(t)
	mk := func(group string, debug bool) *api {
		return NewAPI(&config.Dcp{
			Debug:      debug,
			BucketName: "b",
			API:        config.API{Port: port},
			Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: group}},
		}, cli, st, nil, nil, EventBus.New()).(*api)
	}
	m1 := mk("gA", true)
	m2 := mk("gB", true)
	m3 := mk("gNoDebug", false)
	defer m1.Shutdown()
	defer m2.Shutdown()
	defer m3.Shutdown()

	if code, _ := doRequest(t, m1, http.MethodGet, "/states/lag?group=gNoDebug", nil); code != http.StatusNotFound {
		t.Fatalf("non-debug /states/lag = %d, want 404", code)
	}
	if code, _ := doRequest(t, m1, http.MethodPost, "/checkpoints/reset?group=gNoDebug", []byte(`{"mode":"clear"}`)); code != http.StatusNotFound {
		t.Fatalf("non-debug /checkpoints/reset = %d, want 404", code)
	}
	if code, _ := doRequest(t, m1, http.MethodPost, "/checkpoints/reset", []byte(`{"mode":"clear"}`)); code != http.StatusBadRequest {
		t.Fatalf("unfiltered multi-instance /checkpoints/reset = %d, want 400", code)
	}
	if code, _ := doRequest(t, m1, http.MethodPost, "/checkpoints/reset?group=gA", []byte(`{"mode":"clear"}`)); code != http.StatusOK {
		t.Fatalf("filtered multi-instance /checkpoints/reset = %d, want 200", code)
	}
	code, body = doRequest(t, m1, http.MethodGet, "/states/lag", nil)
	if code != http.StatusOK || !strings.Contains(body, "b/gA") || !strings.Contains(body, "b/gB") {
		t.Fatalf("multi-instance /states/lag = %d %q, want both b/gA and b/gB", code, body)
	}
}

type blockingResetStream struct {
	stallAndResetMockStream
	entered chan struct{}
	release chan struct{}
}

func (*stallAndResetMockStream) Rebalance() {}

func (b *blockingResetStream) ResetCheckpoints(ctx context.Context, _ models.CheckpointResetRequest) (*models.CheckpointResetResult, error) {
	select {
	case b.entered <- struct{}{}:
	default:
	}
	select {
	case <-b.release:
		return &models.CheckpointResetResult{Mode: "clear"}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

type panicGatherer struct{}

func (panicGatherer) Gather() ([]*dto.MetricFamily, error) {
	panic("boom-gather")
}

type panicPingClient struct {
	fakeAPIClient
}

func (panicPingClient) Ping() (*models.PingResult, error) {
	panic("boom-ping")
}

func TestAPI_Iteration4Hardening(t *testing.T) {
	t.Run("strict JSON rejects unknown fields and trailing tokens on reset and membership", func(t *testing.T) {
		cfg := &config.Dcp{
			Debug: true,
			Dcp: config.ExternalDcp{Group: config.DCPGroup{
				Name:       "g-strict",
				Membership: config.DCPGroupMembership{Type: membership.DynamicMembershipType},
			}},
		}
		st := &stallAndResetMockStream{open: true, resetRes: &models.CheckpointResetResult{Mode: "clear"}}
		a := NewAPI(cfg, &fakeAPIClient{}, st, nil, nil, EventBus.New()).(*api)
		defer a.Shutdown()

		if code, _ := doRequest(t, a, http.MethodPost, "/checkpoints/reset", []byte(`{"mode":"clear","vbucket":[0]}`)); code != http.StatusBadRequest {
			t.Fatalf("unknown field in /checkpoints/reset = %d, want 400", code)
		}
		if code, _ := doRequest(t, a, http.MethodPost, "/checkpoints/reset", []byte(`{"mode":"clear"}{"extra":1}`)); code != http.StatusBadRequest {
			t.Fatalf("trailing JSON in /checkpoints/reset = %d, want 400", code)
		}
		if code, _ := doRequest(t, a, http.MethodPut, "/membership/info", []byte(`{"memberNumber":1,"totalMembers":1,"extra":true}`)); code != http.StatusBadRequest {
			t.Fatalf("unknown field in /membership/info = %d, want 400", code)
		}
		if code, _ := doRequest(t, a, http.MethodPost, "/rebalance", nil); code != http.StatusOK {
			t.Fatalf("POST /rebalance = %d, want 200", code)
		}
	})

	t.Run("bearer authToken protects control and debug endpoints while keeping probes public", func(t *testing.T) {
		cfg := &config.Dcp{
			Debug: true,
			API:   config.API{AuthToken: "secret-tok-123"},
			Dcp:   config.ExternalDcp{Group: config.DCPGroup{Name: "g-auth"}},
		}
		st := &stallAndResetMockStream{open: true, resetRes: &models.CheckpointResetResult{Mode: "clear"}}
		a := NewAPI(cfg, &fakeAPIClient{}, st, nil, nil, EventBus.New()).(*api)
		defer a.Shutdown()

		if code, _ := doRequest(t, a, http.MethodGet, "/livez", nil); code != http.StatusOK {
			t.Fatalf("GET /livez without token = %d, want 200", code)
		}
		if code, _ := doRequest(t, a, http.MethodPost, "/rebalance", nil); code != http.StatusUnauthorized {
			t.Fatalf("POST /rebalance without token = %d, want 401", code)
		}
		if code, _ := doRequest(t, a, http.MethodPost, "/checkpoints/reset", []byte(`{"mode":"clear"}`)); code != http.StatusUnauthorized {
			t.Fatalf("POST /checkpoints/reset without token = %d, want 401", code)
		}

		req := httptest.NewRequest(http.MethodPost, "/rebalance", nil)
		req.Header.Set("Authorization", "Bearer wrong")
		resp, err := a.app.Test(req)
		if err != nil || resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("wrong bearer token = %v %v, want 401", resp, err)
		}
		_ = resp.Body.Close()

		reqOK := httptest.NewRequest(http.MethodPost, "/rebalance", nil)
		reqOK.Header.Set("Authorization", "Bearer secret-tok-123")
		respOK, err := a.app.Test(reqOK)
		if err != nil || respOK.StatusCode != http.StatusOK {
			t.Fatalf("valid bearer token = %v %v, want 200", respOK, err)
		}
		_ = respOK.Body.Close()
	})

	t.Run("concurrent checkpoint reset returns 409 and instance query filter disambiguates", func(t *testing.T) {
		bst := &blockingResetStream{
			stallAndResetMockStream: stallAndResetMockStream{open: true},
			entered:                 make(chan struct{}, 1),
			release:                 make(chan struct{}),
		}
		port := allocateFreePort(t)
		cfg1 := &config.Dcp{Debug: true, BucketName: "b", API: config.API{Port: port}, Dcp: config.ExternalDcp{Group: config.DCPGroup{Name: "same"}}}
		cfg2 := &config.Dcp{Debug: true, BucketName: "b", API: config.API{Port: port}, Dcp: config.ExternalDcp{Group: config.DCPGroup{Name: "same"}}}
		a1 := NewAPI(cfg1, &fakeAPIClient{}, bst, nil, nil, EventBus.New()).(*api)
		a2 := NewAPI(cfg2, &fakeAPIClient{}, &stallAndResetMockStream{open: true, resetRes: &models.CheckpointResetResult{Mode: "clear"}}, nil, nil, EventBus.New()).(*api)
		defer a1.Shutdown()
		defer a2.Shutdown()

		// Disambiguate identical bucket+group via ?instance=
		if code, _ := doRequest(t, a1, http.MethodPost, "/checkpoints/reset?instance="+url.QueryEscape(a2.instanceID), []byte(`{"mode":"clear"}`)); code != http.StatusOK {
			t.Fatalf("?instance= reset = %d, want 200", code)
		}

		// Concurrent reset on a1 returns 409 Conflict.
		firstDone := make(chan int, 1)
		go func() {
			code, _ := doRequest(t, a1, http.MethodPost, "/checkpoints/reset?instance="+url.QueryEscape(a1.instanceID), []byte(`{"mode":"clear"}`))
			firstDone <- code
		}()
		<-bst.entered
		if code, _ := doRequest(t, a1, http.MethodPost, "/checkpoints/reset?instance="+url.QueryEscape(a1.instanceID), []byte(`{"mode":"clear"}`)); code != http.StatusConflict {
			t.Fatalf("concurrent /checkpoints/reset = %d, want 409", code)
		}
		close(bst.release)
		if code := <-firstDone; code != http.StatusOK {
			t.Fatalf("first /checkpoints/reset = %d, want 200", code)
		}
	})

	t.Run("child goroutine panics in Gather and runProbe are recovered", func(t *testing.T) {
		port := allocateFreePort(t)
		cfg := &config.Dcp{BucketName: "b", API: config.API{Port: port}, Dcp: config.ExternalDcp{Group: config.DCPGroup{Name: "g"}}}
		a1 := NewAPI(cfg, panicPingClient{}, &stallAndResetMockStream{open: true}, nil, nil, EventBus.New()).(*api)
		a2 := NewAPI(cfg, &fakeAPIClient{}, &stallAndResetMockStream{open: true}, nil, nil, EventBus.New()).(*api)
		defer a1.Shutdown()
		defer a2.Shutdown()
		a1.pingCacheTTL = 0
		a2.pingCacheTTL = 0

		if code, _ := doRequest(t, a1, http.MethodGet, "/status", nil); code != http.StatusServiceUnavailable {
			t.Fatalf("recovered panic in /status = %d, want 503", code)
		}
		a1.gatherer = panicGatherer{}
		comp := &compositeRegistry{Registerer: a1.server.baseRegistry, server: a1.server}
		if _, err := comp.Gather(); err == nil {
			t.Fatal("expected error from recovered panic in compositeRegistry.Gather")
		}
	})

	t.Run("authMiddleware resists case and trailing-slash bypass and isolates shared-port tokens", func(t *testing.T) {
		port := allocateFreePort(t)
		cfgA := &config.Dcp{
			Debug:      true,
			BucketName: "b",
			API:        config.API{Port: port, AuthToken: "token-A"},
			Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: "gA"}},
		}
		cfgB := &config.Dcp{
			Debug:      true,
			BucketName: "b",
			API:        config.API{Port: port, AuthToken: "token-B"},
			Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: "gB"}},
		}
		aA := NewAPI(cfgA, &fakeAPIClient{}, &stallAndResetMockStream{open: true, resetRes: &models.CheckpointResetResult{Mode: "clear"}}, nil, nil, EventBus.New()).(*api)
		aB := NewAPI(cfgB, &fakeAPIClient{}, &stallAndResetMockStream{open: true, resetRes: &models.CheckpointResetResult{Mode: "clear"}}, nil, nil, EventBus.New()).(*api)
		defer aA.Shutdown()
		defer aB.Shutdown()

		// Case variations and trailing slashes must never bypass auth.
		for _, tc := range []struct{ method, path string }{
			{http.MethodPost, "/REBALANCE"},
			{http.MethodPost, "/rebalance/"},
			{http.MethodPost, "/checkpoints/reset/?group=gA"},
			{http.MethodPost, "/Checkpoints/Reset?group=gA"},
			{http.MethodGet, "/STATES/LAG/?group=gA"},
		} {
			if code, _ := doRequest(t, aA, tc.method, tc.path, []byte(`{"mode":"clear"}`)); code != http.StatusUnauthorized {
				t.Fatalf("%s %s without token = %d, want 401", tc.method, tc.path, code)
			}
		}

		// Token A must NOT authorize requests targeting instance B or unfiltered broadcast.
		callWithTok := func(method, target, tok string, body []byte) int {
			req := httptest.NewRequest(method, target, bytes.NewReader(body))
			req.Header.Set("Authorization", "Bearer "+tok)
			resp, err := aA.app.Test(req)
			if err != nil {
				t.Fatalf("%s %s failed: %v", method, target, err)
			}
			_ = resp.Body.Close()
			return resp.StatusCode
		}
		if code := callWithTok(http.MethodPost, "/checkpoints/reset?group=gB", "token-A", []byte(`{"mode":"clear"}`)); code != http.StatusUnauthorized {
			t.Fatalf("token-A accessing gB = %d, want 401", code)
		}
		if code := callWithTok(http.MethodPost, "/rebalance", "token-A", nil); code != http.StatusUnauthorized {
			t.Fatalf("token-A broadcast across distinct-token instances = %d, want 401", code)
		}
		if code := callWithTok(http.MethodPost, "/checkpoints/reset?group=gA", "token-A", []byte(`{"mode":"clear"}`)); code != http.StatusOK {
			t.Fatalf("token-A accessing gA = %d, want 200", code)
		}
		// Process-wide /debug/pprof/* must ignore ?group= bypasses (non-matching or unauthenticated debug sibling).
		cfgNoAuthDbg := &config.Dcp{
			Debug:      true,
			BucketName: "b",
			API:        config.API{Port: port},
			Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: "gDbgOpen"}},
		}
		aDbgOpen := NewAPI(cfgNoAuthDbg, &fakeAPIClient{}, &stallAndResetMockStream{open: true}, nil, nil, EventBus.New()).(*api)
		defer aDbgOpen.Shutdown()
		if code, _ := doRequest(t, aA, http.MethodGet, "/debug/pprof/?group=gDbgOpen", nil); code != http.StatusUnauthorized {
			t.Fatalf("GET /debug/pprof/?group=gDbgOpen without token = %d, want 401", code)
		}
		if code := callWithTok(http.MethodGet, "/debug/pprof/?group=nonexistent", "token-A", nil); code != http.StatusUnauthorized {
			t.Fatalf("GET /debug/pprof/?group=nonexistent with only token-A across A+B = %d, want 401", code)
		}
	})

	t.Run("sharedServers isolates bindAddress and never attaches to stopped server", func(t *testing.T) {
		port := allocateFreePort(t)
		aLoop := NewAPI(&config.Dcp{API: config.API{BindAddress: "127.0.0.1", Port: port}}, &fakeAPIClient{}, &stallAndResetMockStream{}, nil, nil, EventBus.New()).(*api)
		aWild := NewAPI(&config.Dcp{API: config.API{BindAddress: "", Port: port}}, &fakeAPIClient{}, &stallAndResetMockStream{}, nil, nil, EventBus.New()).(*api)
		defer aLoop.Shutdown()
		defer aWild.Shutdown()
		if aLoop.server == aWild.server {
			t.Fatal("distinct bindAddresses on same port must not share a sharedServer")
		}

		// Simulate a stopped server still present in sharedServers map during bind-failure window.
		aLoop.server.mu.Lock()
		aLoop.server.stopped = true
		aLoop.server.mu.Unlock()
		aFresh := NewAPI(&config.Dcp{API: config.API{BindAddress: "127.0.0.1", Port: port}}, &fakeAPIClient{}, &stallAndResetMockStream{}, nil, nil, EventBus.New()).(*api)
		defer aFresh.Shutdown()
		if aFresh.server == aLoop.server || aFresh.server.stopped {
			t.Fatal("acquireServerForInstance attached to a stopped sharedServer")
		}
	})
}

func TestSharedServer_DefaultGathererWithMultiDCPAndDeduplication(t *testing.T) {
	origReg := prometheus.DefaultRegisterer
	origGath := prometheus.DefaultGatherer
	t.Cleanup(func() {
		prometheus.DefaultRegisterer = origReg
		prometheus.DefaultGatherer = origGath
	})

	t.Run("exposes promauto metrics once across multi-dcp without go/process duplicates", func(t *testing.T) {
		defReg := prometheus.NewRegistry()
		defReg.MustRegister(promcollectors.NewGoCollector())
		defReg.MustRegister(promcollectors.NewProcessCollector(promcollectors.ProcessCollectorOpts{}))
		prometheus.DefaultRegisterer = defReg
		prometheus.DefaultGatherer = defReg

		freshness := promauto.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "external_end_to_end_freshness_histogram_seconds",
			Help:    "External end to end freshness at indexer processing in seconds",
			Buckets: []float64{0.1, 1},
		}, []string{"live", "consumer_type", "app_type"})
		freshness.WithLabelValues("true", "es", "api").Observe(0.25)

		c1 := prometheus.NewGauge(prometheus.GaugeOpts{Name: "custom_instance_gauge", Help: "inst"})
		c1.Set(11)
		c2 := prometheus.NewGauge(prometheus.GaugeOpts{Name: "custom_instance_gauge", Help: "inst"})
		c2.Set(22)

		port := allocateFreePort(t)
		a1 := NewAPI(&config.Dcp{
			BucketName: "orders",
			API:        config.API{BindAddress: "127.0.0.1", Port: port},
			Metric:     config.Metric{Path: "/metrics"},
			Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: "orders-group"}},
		}, &fakeAPIClient{}, &stallAndResetMockStream{}, nil, []prometheus.Collector{c1}, EventBus.New()).(*api)
		a2 := NewAPI(&config.Dcp{
			BucketName: "users",
			API:        config.API{BindAddress: "127.0.0.1", Port: port},
			Metric:     config.Metric{Path: "/metrics"},
			Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: "users-group"}},
		}, &fakeAPIClient{}, &stallAndResetMockStream{}, nil, []prometheus.Collector{c2}, EventBus.New()).(*api)
		defer a2.Shutdown()

		// Direct composite Gather must return zero duplicate-metric errors even with Go/Process collectors in DefaultGatherer.
		compReg := &compositeRegistry{Registerer: a1.server.baseRegistry, server: a1.server}
		if _, err := compReg.Gather(); err != nil {
			t.Fatalf("compositeRegistry.Gather() returned unexpected error: %v", err)
		}

		code, body := doRequest(t, a1, http.MethodGet, "/metrics", nil)
		if code != http.StatusOK {
			t.Fatalf("GET /metrics = %d, want 200", code)
		}
		wantFreshness := `external_end_to_end_freshness_histogram_seconds_count{app_type="api",consumer_type="es",live="true"} 1`
		if cnt := strings.Count(body, "external_end_to_end_freshness_histogram_seconds_count{"); cnt != 1 || !strings.Contains(body, wantFreshness) {
			t.Fatalf("expected single unlabeled promauto histogram series (%d found):\n%s", cnt, body)
		}
		if cnt := strings.Count(body, "# TYPE go_goroutines gauge"); cnt != 1 {
			t.Fatalf("expected single go_goroutines family, got %d", cnt)
		}
		for _, want := range []string{
			`custom_instance_gauge{bucket="orders",group="orders-group"} 11`,
			`custom_instance_gauge{bucket="users",group="users-group"} 22`,
		} {
			if !strings.Contains(body, want) {
				t.Fatalf("missing multi-dcp metric %q in:\n%s", want, body)
			}
		}

		// Closing one instance removes its metrics while preserving sibling and DefaultGatherer metrics.
		a1.Shutdown()
		code, body = doRequest(t, a2, http.MethodGet, "/metrics", nil)
		if code != http.StatusOK {
			t.Fatalf("GET /metrics after a1 shutdown = %d, want 200", code)
		}
		if strings.Contains(body, `group="orders-group"`) {
			t.Fatalf("expected orders-group removed after shutdown:\n%s", body)
		}
		if !strings.Contains(body, `custom_instance_gauge{bucket="users",group="users-group"} 22`) || !strings.Contains(body, wantFreshness) {
			t.Fatalf("expected users-group and promauto metric preserved:\n%s", body)
		}
	})

	t.Run("skips DefaultGatherer duplicate when promauto collector is also passed to SetMetricCollectors", func(t *testing.T) {
		defReg := prometheus.NewRegistry()
		prometheus.DefaultRegisterer = defReg
		prometheus.DefaultGatherer = defReg

		sharedHist := promauto.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "shared_promauto_and_explicit_seconds",
			Help:    "Registered via both promauto and SetMetricCollectors",
			Buckets: []float64{1},
		}, []string{"live"})
		sharedHist.WithLabelValues("true").Observe(0.5)

		inst := NewAPI(&config.Dcp{
			BucketName: "orders",
			Metric:     config.Metric{Path: "/metrics"},
			Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: "orders-group"}},
		}, &fakeAPIClient{}, &stallAndResetMockStream{}, nil, []prometheus.Collector{sharedHist}, EventBus.New()).(*api)
		defer inst.Shutdown()

		compReg := &compositeRegistry{Registerer: inst.server.baseRegistry, server: inst.server}
		if _, err := compReg.Gather(); err != nil {
			t.Fatalf("compositeRegistry.Gather() returned unexpected error: %v", err)
		}
		code, body := doRequest(t, inst, http.MethodGet, "/metrics", nil)
		if code != http.StatusOK {
			t.Fatalf("GET /metrics = %d, want 200", code)
		}
		if cnt := strings.Count(body, "shared_promauto_and_explicit_seconds_count{"); cnt != 1 {
			t.Fatalf("expected exactly 1 labeled series (no unlabeled duplicate), got %d:\n%s", cnt, body)
		}
		want := `shared_promauto_and_explicit_seconds_count{bucket="orders",group="orders-group",live="true"} 1`
		if !strings.Contains(body, want) {
			t.Fatalf("expected labeled instance metric %q in:\n%s", want, body)
		}
		// Base registry still exposes go_goroutines even when DefaultGatherer lacks GoCollector.
		if !strings.Contains(body, "go_goroutines ") {
			t.Fatalf("expected baseRegistry go_goroutines even with empty DefaultGatherer")
		}
	})

	t.Run("handles nil and panicking DefaultGatherer gracefully", func(t *testing.T) {
		c := prometheus.NewGauge(prometheus.GaugeOpts{Name: "surviving_instance_metric", Help: "ok"})
		c.Set(7)
		inst := NewAPI(&config.Dcp{
			BucketName: "b",
			Metric:     config.Metric{Path: "/metrics"},
			Dcp:        config.ExternalDcp{Group: config.DCPGroup{Name: "g"}},
		}, &fakeAPIClient{}, &stallAndResetMockStream{}, nil, []prometheus.Collector{c}, EventBus.New()).(*api)
		defer inst.Shutdown()

		prometheus.DefaultGatherer = nil
		code, body := doRequest(t, inst, http.MethodGet, "/metrics", nil)
		if code != http.StatusOK || !strings.Contains(body, `surviving_instance_metric{bucket="b",group="g"} 7`) {
			t.Fatalf("nil DefaultGatherer: code=%d body=%s", code, body)
		}

		prometheus.DefaultGatherer = prometheus.GathererFunc(func() ([]*dto.MetricFamily, error) {
			panic("boom default gatherer")
		})
		code, body = doRequest(t, inst, http.MethodGet, "/metrics", nil)
		if code != http.StatusOK || !strings.Contains(body, `surviving_instance_metric{bucket="b",group="g"} 7`) {
			t.Fatalf("panicking DefaultGatherer: code=%d body=%s", code, body)
		}
	})
}
