package api

import (
	"errors"
	"net/http/httptest"
	"testing"

	dcp "github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/stream"
	"github.com/Trendyol/go-dcp/wrapper"

	"github.com/gofiber/fiber/v2"
)

// fakeClient only implements Ping; the embedded interface satisfies the rest.
type fakeClient struct {
	couchbase.Client
	pingErr error
}

func (c *fakeClient) Ping() (*models.PingResult, error) {
	return &models.PingResult{}, c.pingErr
}

// fakeStream only implements what status() reads; the embedded interface
// satisfies the rest.
type fakeStream struct {
	stream.Stream
	open          bool
	assignedVbIDs int
	activeStreams int32
}

func (s *fakeStream) IsOpen() bool { return s.open }

func (s *fakeStream) GetOffsets() (
	*wrapper.ConcurrentSwissMap[uint16, *models.Offset],
	*wrapper.ConcurrentSwissMap[uint16, bool],
	bool,
) {
	offsets := wrapper.CreateConcurrentSwissMap[uint16, *models.Offset](uint64(s.assignedVbIDs))
	for i := range s.assignedVbIDs {
		offsets.Store(uint16(i), &models.Offset{})
	}
	return offsets, nil, false
}

func (s *fakeStream) GetMetric() (*stream.Metric, int32) {
	return &stream.Metric{}, s.activeStreams
}

func TestStatus(t *testing.T) {
	cases := []struct {
		name          string
		pingErr       error
		mode          dcp.DcpMode
		open          bool
		assignedVbIDs int
		activeStreams int32
		wantStatus    int
	}{
		{name: "ok when all assigned streams are active", open: true, assignedVbIDs: 4, activeStreams: 4, wantStatus: fiber.StatusOK},
		{
			name: "unavailable when some streams are abandoned", open: true,
			assignedVbIDs: 4, activeStreams: 2, wantStatus: fiber.StatusServiceUnavailable,
		},
		{
			name: "ok during rebalance even with fewer active streams", open: false,
			assignedVbIDs: 4, activeStreams: 0, wantStatus: fiber.StatusOK,
		},
		{
			name: "ok in finite mode when some streams already completed", mode: dcp.DcpModeFinite,
			open: true, assignedVbIDs: 4, activeStreams: 1, wantStatus: fiber.StatusOK,
		},
		{
			name: "unavailable when couchbase ping fails", pingErr: errors.New("ping failed"),
			open: true, assignedVbIDs: 4, activeStreams: 4, wantStatus: fiber.StatusServiceUnavailable,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := &api{
				config: &dcp.Dcp{Dcp: dcp.ExternalDcp{Mode: tc.mode}},
				client: &fakeClient{pingErr: tc.pingErr},
				stream: &fakeStream{
					open:          tc.open,
					assignedVbIDs: tc.assignedVbIDs,
					activeStreams: tc.activeStreams,
				},
			}

			app := fiber.New()
			app.Get("/status", a.status)

			resp, err := app.Test(httptest.NewRequest(fiber.MethodGet, "/status", nil))
			if err != nil {
				t.Fatalf("request failed: %v", err)
			}
			defer resp.Body.Close()

			if resp.StatusCode != tc.wantStatus {
				t.Fatalf("got status %d, want %d", resp.StatusCode, tc.wantStatus)
			}
		})
	}
}

type closingRaceStream struct {
	fakeStream
	openCalls int
}

func (s *closingRaceStream) IsOpen() bool {
	s.openCalls++
	return s.openCalls == 1
}

type atomicStatusStream struct {
	stream.Stream
	open     bool
	active   int32
	expected int32
}

func (s *atomicStatusStream) ActiveStreamStatus() (bool, int32, int32) {
	return s.open, s.active, s.expected
}

func TestStatus_AvoidsFalse503DuringClosingRaceAndUsesAtomicSnapshot(t *testing.T) {
	t.Run("fallback re-checks IsOpen after reading metrics", func(t *testing.T) {
		a := &api{
			client: &fakeClient{},
			stream: &closingRaceStream{
				fakeStream: fakeStream{open: true, assignedVbIDs: 4, activeStreams: 0},
			},
		}
		app := fiber.New()
		app.Get("/status", a.status)

		resp, err := app.Test(httptest.NewRequest(fiber.MethodGet, "/status", nil))
		if err != nil {
			t.Fatalf("request failed: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != fiber.StatusOK {
			t.Fatalf("got status %d, want 200 when stream closed mid-probe", resp.StatusCode)
		}
	})

	t.Run("uses atomic ActiveStreamStatus when available", func(t *testing.T) {
		a := &api{
			client: &fakeClient{},
			stream: &atomicStatusStream{open: true, active: 3, expected: 4},
		}
		app := fiber.New()
		app.Get("/status", a.status)

		resp, err := app.Test(httptest.NewRequest(fiber.MethodGet, "/status", nil))
		if err != nil {
			t.Fatalf("request failed: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != fiber.StatusServiceUnavailable {
			t.Fatalf("got status %d, want 503 for 3/4 active streams", resp.StatusCode)
		}
	})
}

type closableStatusStream struct {
	atomicStatusStream
	closed bool
}

func (s *closableStatusStream) IsClosed() bool { return s.closed }

func TestLivezAndReadyz(t *testing.T) {
	t.Run("livez stays 200 without pinging couchbase and returns 503 when closed or shutting down", func(t *testing.T) {
		st := &closableStatusStream{atomicStatusStream: atomicStatusStream{open: false}}
		doneCh := make(chan struct{})
		a := &api{
			client: &fakeClient{pingErr: errors.New("couchbase down")},
			stream: st,
			doneCh: doneCh,
		}
		app := fiber.New()
		app.Get("/livez", a.livez)

		resp, err := app.Test(httptest.NewRequest(fiber.MethodGet, "/livez", nil))
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != fiber.StatusOK {
			t.Fatalf("/livez while open=false & pingErr!=nil = %d, want 200", resp.StatusCode)
		}

		st.closed = true
		resp, err = app.Test(httptest.NewRequest(fiber.MethodGet, "/livez", nil))
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != fiber.StatusServiceUnavailable {
			t.Fatalf("/livez when stream closed = %d, want 503", resp.StatusCode)
		}

		st.closed = false
		close(doneCh)
		resp, err = app.Test(httptest.NewRequest(fiber.MethodGet, "/livez", nil))
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != fiber.StatusServiceUnavailable {
			t.Fatalf("/livez when shutting down = %d, want 503", resp.StatusCode)
		}
	})

	readyCases := []struct {
		name       string
		pingErr    error
		mode       dcp.DcpMode
		open       bool
		closed     bool
		active     int32
		expected   int32
		wantStatus int
	}{
		{name: "503 before stream opens or during full rebalance", open: false, wantStatus: fiber.StatusServiceUnavailable},
		{name: "503 when stream permanently closed", open: true, closed: true, active: 2, expected: 2, wantStatus: fiber.StatusServiceUnavailable},
		{name: "503 when active streams below expected in infinite mode", open: true, active: 2, expected: 4, wantStatus: fiber.StatusServiceUnavailable},
		{name: "503 when couchbase ping fails", open: true, active: 4, expected: 4, pingErr: errors.New("down"), wantStatus: fiber.StatusServiceUnavailable},
		{name: "200 when open with all streams active", open: true, active: 4, expected: 4, wantStatus: fiber.StatusOK},
		{name: "200 when open with zero assigned vBuckets", open: true, active: 0, expected: 0, wantStatus: fiber.StatusOK},
		{name: "200 in finite mode with partially completed streams", mode: dcp.DcpModeFinite, open: true, active: 1, expected: 4, wantStatus: fiber.StatusOK},
	}

	for _, tc := range readyCases {
		t.Run(tc.name, func(t *testing.T) {
			a := &api{
				config: &dcp.Dcp{Dcp: dcp.ExternalDcp{Mode: tc.mode}},
				client: &fakeClient{pingErr: tc.pingErr},
				stream: &closableStatusStream{
					atomicStatusStream: atomicStatusStream{open: tc.open, active: tc.active, expected: tc.expected},
					closed:             tc.closed,
				},
			}
			app := fiber.New()
			app.Get("/readyz", a.readyz)

			resp, err := app.Test(httptest.NewRequest(fiber.MethodGet, "/readyz", nil))
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != tc.wantStatus {
				t.Fatalf("got status %d, want %d", resp.StatusCode, tc.wantStatus)
			}
		})
	}
}
