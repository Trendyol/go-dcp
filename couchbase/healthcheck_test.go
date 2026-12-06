package couchbase

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/wrapper"
	"github.com/couchbase/gocbcore/v10"
)

func init() {
	logger.InitDefaultLogger("info")
}

func TestHealthCheck_Start_Stop(t *testing.T) {
	cfg := &config.HealthCheck{
		Interval: 20 * time.Millisecond,
	}

	pingCh := make(chan struct{}, 3)
	mc := &mockClient{}
	mc.PingFunc = func() (*models.PingResult, error) {
		mc.PingCallCount.Add(1)
		select {
		case pingCh <- struct{}{}:
		default:
		}
		return &models.PingResult{}, nil
	}

	sut := NewHealthCheck(cfg, mc)
	sut.Start()

	expectedPings := 3
	timeout := time.After(2 * time.Second)
	for i := range expectedPings {
		select {
		case <-pingCh:
		case <-timeout:
			sut.Stop()
			t.Fatalf("Timed out waiting for %d Ping calls, only received %d", expectedPings, i)
		}
	}

	sut.Stop()

	if int(mc.PingCallCount.Load()) < expectedPings {
		t.Fatalf("Ping called %d times, want >= %d", mc.PingCallCount.Load(), expectedPings)
	}
}

func TestHealthCheck_PingFailure(t *testing.T) {
	cfg := &config.HealthCheck{
		Interval: 20 * time.Millisecond,
	}

	mc := &mockClient{}
	pingCh := make(chan struct{}, 3)

	mc.PingFunc = func() (*models.PingResult, error) {
		count := mc.PingCallCount.Add(1)
		select {
		case pingCh <- struct{}{}:
		default:
		}
		if count <= 2 {
			return nil, errors.New("ping failed")
		}
		return &models.PingResult{}, nil
	}

	sut := NewHealthCheck(cfg, mc).(*healthCheck)
	sut.retryInterval = 10 * time.Millisecond
	sut.Start()

	expectedPings := 3
	timeout := time.After(5 * time.Second)
	for i := range expectedPings {
		select {
		case <-pingCh:
		case <-timeout:
			sut.Stop()
			t.Fatalf("Timed out waiting for %d Ping calls, only received %d", expectedPings, i)
		}
	}

	sut.Stop()

	if int(mc.PingCallCount.Load()) < expectedPings {
		t.Fatalf("Ping called %d times, want >= %d", mc.PingCallCount.Load(), expectedPings)
	}
}

func TestHealthCheck_PanicFailure(t *testing.T) {
	cfg := &config.HealthCheck{
		Interval: 10 * time.Millisecond,
	}

	mc := &mockClient{}
	pingCh := make(chan struct{}, 5)

	mc.PingFunc = func() (*models.PingResult, error) {
		mc.PingCallCount.Add(1)
		pingCh <- struct{}{}
		return nil, errors.New("ping failed")
	}

	sut := healthCheck{
		config:        cfg,
		client:        mc,
		retryInterval: 10 * time.Millisecond,
	}

	panicked := make(chan bool, 1)
	sut.wg.Add(1)
	go func() {
		defer func() {
			panicked <- recover() != nil
		}()

		sut.run(context.Background())
	}()

	expectedPings := 5
	timeout := time.After(5 * time.Second)
	for i := range expectedPings {
		select {
		case <-pingCh:
		case <-timeout:
			t.Fatalf("Timed out waiting for Ping call %d", i+1)
		}
	}

	sut.wg.Wait()
	if !<-panicked {
		t.Fatal("expected health check to panic after max retries")
	}
	if int(mc.PingCallCount.Load()) < expectedPings {
		t.Fatalf("Ping called %d times, want >= %d", mc.PingCallCount.Load(), expectedPings)
	}
}

func TestHealthCheck_CanceledDuringRetryAndConcurrentStartStop(t *testing.T) {
	cfg := &config.HealthCheck{Interval: 10 * time.Millisecond}
	firstPing := make(chan struct{}, 1)
	mc := &mockClient{
		PingFunc: func() (*models.PingResult, error) {
			select {
			case firstPing <- struct{}{}:
			default:
			}
			return nil, errors.New("fail")
		},
	}

	sut := NewHealthCheck(cfg, mc).(*healthCheck)
	sut.retryInterval = time.Second
	sut.Start()

	select {
	case <-firstPing:
	case <-time.After(time.Second):
		sut.Stop()
		t.Fatal("timed out waiting for first ping")
	}

	// Stop cancels ctx while performHealthCheck is waiting on retryInterval.
	sut.Stop()

	// Concurrent Start/Stop race check.
	hc2 := NewHealthCheck(&config.HealthCheck{Interval: 5 * time.Millisecond}, &mockClient{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); hc2.Start() }()
	go func() { defer wg.Done(); hc2.Stop() }()
	wg.Wait()
	hc2.Stop()

	// Nil config or nil client must not panic when started and stopped.
	hcNilClient := NewHealthCheck(nil, nil)
	hcNilClient.Start()
	hcNilClient.Stop()
}

type mockClient struct {
	PingFunc             func() (*models.PingResult, error)
	GetNumVBucketsFunc   func() int
	GetFailOverLogsFunc  func(vbID uint16) ([]gocbcore.FailoverEntry, error)
	GetMetaAgentFunc     func() *gocbcore.Agent
	GetAgentFunc         func() *gocbcore.Agent
	GetDcpConfigSnapFunc func() (*gocbcore.ConfigSnapshot, error)
	PingCallCount        atomic.Int32
}

var _ Client = (*mockClient)(nil)

func (m *mockClient) Ping() (*models.PingResult, error) {
	if m.PingFunc != nil {
		return m.PingFunc()
	}

	m.PingCallCount.Add(1)
	return &models.PingResult{}, nil
}

func (m *mockClient) GetAgent() *gocbcore.Agent {
	if m.GetAgentFunc != nil {
		return m.GetAgentFunc()
	}
	return nil
}

func (m *mockClient) GetMetaAgent() *gocbcore.Agent {
	if m.GetMetaAgentFunc != nil {
		return m.GetMetaAgentFunc()
	}
	return nil
}

func (m *mockClient) Connect() error {
	panic("implement me")
}

func (m *mockClient) Close() {
	panic("implement me")
}

func (m *mockClient) DcpConnect(useExpiryOpcode bool, useChangeStreams bool) error {
	panic("implement me")
}

func (m *mockClient) DcpClose() {
	panic("implement me")
}

func (m *mockClient) GetVBucketSeqNos(awareCollection bool) (*wrapper.ConcurrentSwissMap[uint16, uint64], error) {
	panic("implement me")
}

func (m *mockClient) GetNumVBuckets() int {
	if m.GetNumVBucketsFunc != nil {
		return m.GetNumVBucketsFunc()
	}
	return 1
}

func (m *mockClient) GetFailOverLogs(vbID uint16) ([]gocbcore.FailoverEntry, error) {
	if m.GetFailOverLogsFunc != nil {
		return m.GetFailOverLogsFunc(vbID)
	}
	return nil, nil
}

func (m *mockClient) OpenStream(vbID uint16, collectionIDs map[uint32]string, offset *models.Offset, observer Observer) error {
	panic("implement me")
}

func (m *mockClient) CloseStream(vbID uint16) error {
	panic("implement me")
}

func (m *mockClient) GetCollectionIDs(scopeName string, collectionNames []string) (map[uint32]string, error) {
	panic("implement me")
}

func (m *mockClient) GetAgentConfigSnapshot() (*gocbcore.ConfigSnapshot, error) {
	panic("implement me")
}

func (m *mockClient) GetDcpAgentConfigSnapshot() (*gocbcore.ConfigSnapshot, error) {
	if m.GetDcpConfigSnapFunc != nil {
		return m.GetDcpConfigSnapFunc()
	}
	return nil, nil
}

func (m *mockClient) GetAgentQueues() []*models.AgentQueue {
	panic("implement me")
}

type mockKVContextPinger struct {
	mockClient
	kvCalls atomic.Int32
	kvErr   error
}

func (m *mockKVContextPinger) PingKVWithContext(_ context.Context) (*models.PingResult, error) {
	m.kvCalls.Add(1)
	if m.kvErr != nil {
		return nil, m.kvErr
	}
	return &models.PingResult{}, nil
}

func TestHealthCheck_PrefersKVPingAndInvokesFailureHandler(t *testing.T) {
	mc := &mockKVContextPinger{}
	mc.PingFunc = func() (*models.PingResult, error) {
		t.Fatal("expected PingKVWithContext to be called instead of full Ping")
		return nil, nil
	}
	hc := NewHealthCheck(&config.HealthCheck{Interval: time.Hour}, mc).(*healthCheck)
	hc.retryInterval = time.Millisecond
	hc.performHealthCheck(context.Background())
	if mc.kvCalls.Load() != 1 {
		t.Fatalf("expected 1 KV ping, got %d", mc.kvCalls.Load())
	}

	wantErr := errors.New("kv unreachable")
	mc.kvErr = wantErr
	var handledErr error
	hc.SetFailureHandler(func(err error) {
		handledErr = err
	})
	hc.performHealthCheck(context.Background())
	if !errors.Is(handledErr, wantErr) {
		t.Fatalf("expected failure handler called with %v, got %v", wantErr, handledErr)
	}
}
