package api

import (
	"bytes"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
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

func withIsolatedPrometheus(t *testing.T) {
	t.Helper()
	origReg := prometheus.DefaultRegisterer
	origGatherer := prometheus.DefaultGatherer
	reg := prometheus.NewRegistry()
	prometheus.DefaultRegisterer = reg
	prometheus.DefaultGatherer = reg
	t.Cleanup(func() {
		prometheus.DefaultRegisterer = origReg
		prometheus.DefaultGatherer = origGatherer
	})
}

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
	withIsolatedPrometheus(t)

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

	// /status OK and error
	code, body := doRequest(t, a, http.MethodGet, "/status", nil)
	if code != http.StatusOK || body != "OK" {
		t.Fatalf("/status = %d %q, want 200 OK", code, body)
	}
	fc.pingErr = errors.New("ping fail")
	code, _ = doRequest(t, a, http.MethodGet, "/status", nil)
	if code != http.StatusInternalServerError {
		t.Fatalf("/status on error = %d, want 500", code)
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

	// /states/followers
	code, body = doRequest(t, a, http.MethodGet, "/states/followers", nil)
	if code != http.StatusOK || body != `["pod-1","pod-2"]` {
		t.Fatalf("/states/followers = %d %q", code, body)
	}
}

func TestAPI_FollowersWithoutServiceDiscoveryAndDuplicateCollector(t *testing.T) {
	withIsolatedPrometheus(t)

	cfg := &config.Dcp{
		Debug:       true,
		HealthCheck: config.HealthCheck{Disabled: true},
		Metric:      config.Metric{Path: "/metrics"},
		Dcp:         config.ExternalDcp{Group: config.DCPGroup{Name: "api-test-nosd"}},
	}

	dup := prometheus.NewCounter(prometheus.CounterOpts{Name: "dup_c", Help: "h"})
	a := NewAPI(cfg, &fakeAPIClient{}, &fakeAPIStream{}, nil, []prometheus.Collector{dup, dup}, EventBus.New()).(*api)
	defer a.UnregisterMetricCollectors()

	code, body := doRequest(t, a, http.MethodGet, "/states/followers", nil)
	if code != http.StatusOK || body != "service discovery is not enabled" {
		t.Fatalf("/states/followers without sd = %d %q", code, body)
	}
}

func TestAPI_MembershipInfoAndConcurrency(t *testing.T) {
	withIsolatedPrometheus(t)

	bus := EventBus.New()
	var events atomic.Int32
	if err := bus.Subscribe(helpers.MembershipChangedBusEventName, func(_ *membership.Model) {
		events.Add(1)
	}); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Dcp{
		Metric: config.Metric{Path: "/metrics"},
		Dcp:    config.ExternalDcp{Group: config.DCPGroup{Name: "api-test-info"}},
	}
	a := NewAPI(cfg, &fakeAPIClient{}, &fakeAPIStream{}, nil, nil, bus).(*api)
	defer a.UnregisterMetricCollectors()

	code, _ := doRequest(t, a, http.MethodPut, "/membership/info", []byte("{invalid"))
	if code != http.StatusBadRequest {
		t.Fatalf("invalid body status = %d, want 400", code)
	}

	code, body := doRequest(t, a, http.MethodPut, "/membership/info", []byte(`{"memberNumber":1,"totalMembers":2}`))
	if code != http.StatusOK || body != "OK" || events.Load() != 1 {
		t.Fatalf("first PUT = %d %q events=%d", code, body, events.Load())
	}

	// Same payload does not trigger new event.
	code, _ = doRequest(t, a, http.MethodPut, "/membership/info", []byte(`{"memberNumber":1,"totalMembers":2}`))
	if code != http.StatusOK || events.Load() != 1 {
		t.Fatalf("duplicate PUT = %d events=%d", code, events.Load())
	}

	// Concurrent updates test for race freedom.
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

func TestAPI_ListenAndShutdown(t *testing.T) {
	withIsolatedPrometheus(t)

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

	time.Sleep(50 * time.Millisecond)
	a.Shutdown()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("API did not shut down in time")
	}
}
