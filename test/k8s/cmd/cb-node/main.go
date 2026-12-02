package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	dcp "github.com/Trendyol/go-dcp"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/models"
)

const (
	configPath         = "/app/config.yml"
	defaultControlPort = 8080
	defaultDCPAPIPort  = 8081
	sinkPostAttempts   = 10
	sinkPostBackoff    = 150 * time.Millisecond
)

type sinkEvent struct {
	Key           string `json:"key"`
	Value         string `json:"value"`
	Pod           string `json:"pod"`
	DeploymentRev string `json:"deploymentRev"`
	SeqNo         uint64 `json:"seqNo"`
	VbID          uint16 `json:"vbID"`
}

type sinkKeyRecord struct {
	Value         string `json:"value"`
	LastPod       string `json:"lastPod"`
	DeploymentRev string `json:"deploymentRev"`
	SeqNo         uint64 `json:"seqNo"`
	Count         int    `json:"count"`
	VbID          uint16 `json:"vbID"`
}

type sinkSnapshot struct {
	Keys        map[string]sinkKeyRecord `json:"keys"`
	TotalEvents int64                    `json:"totalEvents"`
}

type cbNodeState struct {
	PodName         string   `json:"podName"`
	PodIP           string   `json:"podIP"`
	DeploymentRev   string   `json:"deploymentRev"`
	OwnedVBuckets   []uint16 `json:"ownedVBuckets"`
	OwnedVBCount    int      `json:"ownedVBCount"`
	RebalanceStarts int64    `json:"rebalanceStarts"`
	RebalanceEnds   int64    `json:"rebalanceEnds"`
	StreamStarts    int64    `json:"streamStarts"`
	StreamStops     int64    `json:"streamStops"`
	ReceivedTotal   int64    `json:"receivedTotal"`
	Ready           bool     `json:"ready"`
	StatusOK        bool     `json:"statusOK"`
}

func envInt(name string, fallback int) int {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return fallback
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v <= 0 {
		return fallback
	}
	return v
}

func runSinkServer(controlPort int) {
	var (
		mu          sync.RWMutex
		totalEvents int64
		keys        = make(map[string]sinkKeyRecord)
	)

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/event", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var ev sinkEvent
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&ev); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		totalEvents++
		rec := keys[ev.Key]
		rec.Value = ev.Value
		rec.LastPod = ev.Pod
		rec.DeploymentRev = ev.DeploymentRev
		rec.VbID = ev.VbID
		rec.SeqNo = ev.SeqNo
		rec.Count++
		keys[ev.Key] = rec
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/events", func(w http.ResponseWriter, _ *http.Request) {
		mu.RLock()
		copied := make(map[string]sinkKeyRecord, len(keys))
		for k, v := range keys {
			copied[k] = v
		}
		snap := sinkSnapshot{
			TotalEvents: totalEvents,
			Keys:        copied,
		}
		mu.RUnlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(snap)
	})

	srv := &http.Server{
		Addr:              fmt.Sprintf(":%d", controlPort),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Log.Error("cb-node sink http server error", "error", err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	<-sigCh

	shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutCancel()
	_ = srv.Shutdown(shutCtx)
}

type consumerRuntime struct {
	httpClient      *http.Client
	dcpClient       dcp.Dcp
	podName         string
	podIP           string
	deploymentRev   string
	sinkHost        string
	apiPort         int
	ready           atomic.Bool
	rebalanceStarts atomic.Int64
	rebalanceEnds   atomic.Int64
	streamStarts    atomic.Int64
	streamStops     atomic.Int64
	receivedTotal   atomic.Int64
}

func (c *consumerRuntime) BeforeRebalanceStart() { c.rebalanceStarts.Add(1) }
func (c *consumerRuntime) AfterRebalanceStart()  {}
func (c *consumerRuntime) BeforeRebalanceEnd()   {}
func (c *consumerRuntime) AfterRebalanceEnd()    { c.rebalanceEnds.Add(1) }
func (c *consumerRuntime) BeforeStreamStart()    {}
func (c *consumerRuntime) AfterStreamStart()     { c.streamStarts.Add(1) }
func (c *consumerRuntime) BeforeStreamStop()     {}
func (c *consumerRuntime) AfterStreamStop()      { c.streamStops.Add(1) }

func (c *consumerRuntime) postToSink(ev sinkEvent) bool {
	if c.sinkHost == "" {
		return true
	}
	payload, err := json.Marshal(ev)
	if err != nil {
		return false
	}
	endpoint := "http://" + c.sinkHost + "/event"
	for attempt := range sinkPostAttempts {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		req, reqErr := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
		if reqErr != nil {
			cancel()
			return false
		}
		req.Header.Set("Content-Type", "application/json")
		resp, doErr := c.httpClient.Do(req)
		if doErr == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			cancel()
			if resp.StatusCode == http.StatusOK {
				return true
			}
		} else {
			cancel()
		}
		if attempt+1 < sinkPostAttempts {
			time.Sleep(sinkPostBackoff)
		}
	}
	logger.Log.Error("failed posting mutation to event sink", "key", ev.Key, "pod", c.podName)
	return false
}

func (c *consumerRuntime) onMessage(ctx *models.ListenerContext) {
	switch ev := ctx.Event.(type) {
	case models.DcpMutation:
		if !c.postToSink(sinkEvent{
			Key:           string(ev.Key),
			Value:         string(ev.Value),
			Pod:           c.podName,
			DeploymentRev: c.deploymentRev,
			VbID:          ev.VbID,
			SeqNo:         ev.SeqNo,
		}) {
			return
		}
		c.receivedTotal.Add(1)
		ctx.Ack()
	case models.DcpDeletion, models.DcpExpiration:
		ctx.Ack()
	default:
		ctx.Ack()
	}
}

func (c *consumerRuntime) checkDCPStatus(ctx context.Context) bool {
	url := fmt.Sprintf("http://127.0.0.1:%d/status", c.apiPort)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return false
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

func (c *consumerRuntime) fetchOwnedVBuckets(ctx context.Context) []uint16 {
	url := fmt.Sprintf("http://127.0.0.1:%d/states/offset", c.apiPort)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil
	}
	var raw map[string]json.RawMessage
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		return nil
	}
	vbs := make([]uint16, 0, len(raw))
	for k := range raw {
		parsed, parseErr := strconv.ParseUint(k, 10, 16)
		if parseErr == nil {
			vbs = append(vbs, uint16(parsed))
		}
	}
	slices.Sort(vbs)
	return vbs
}

func (c *consumerRuntime) buildMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if !c.ready.Load() || !c.checkDCPStatus(r.Context()) {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/state", func(w http.ResponseWriter, r *http.Request) {
		statusOK := c.ready.Load() && c.checkDCPStatus(r.Context())
		var vbs []uint16
		if c.ready.Load() {
			vbs = c.fetchOwnedVBuckets(r.Context())
		}
		st := cbNodeState{
			PodName:         c.podName,
			PodIP:           c.podIP,
			DeploymentRev:   c.deploymentRev,
			OwnedVBuckets:   vbs,
			OwnedVBCount:    len(vbs),
			RebalanceStarts: c.rebalanceStarts.Load(),
			RebalanceEnds:   c.rebalanceEnds.Load(),
			StreamStarts:    c.streamStarts.Load(),
			StreamStops:     c.streamStops.Load(),
			ReceivedTotal:   c.receivedTotal.Load(),
			Ready:           c.ready.Load(),
			StatusOK:        statusOK,
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(st)
	})
	mux.HandleFunc("/commit", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if c.dcpClient != nil && c.ready.Load() {
			c.dcpClient.Commit()
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	return mux
}

func main() {
	controlPort := envInt("CONTROL_PORT", defaultControlPort)
	if strings.EqualFold(strings.TrimSpace(os.Getenv("NODE_ROLE")), "sink") {
		runSinkServer(controlPort)
		return
	}

	podName := os.Getenv("POD_NAME")
	if podName == "" {
		podName, _ = os.Hostname()
	}

	rt := &consumerRuntime{
		httpClient: &http.Client{
			Timeout: 3 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        32,
				MaxIdleConnsPerHost: 32,
				IdleConnTimeout:     30 * time.Second,
			},
		},
		podName:       podName,
		podIP:         os.Getenv("POD_IP"),
		deploymentRev: os.Getenv("DEPLOYMENT_REV"),
		sinkHost:      strings.TrimSpace(os.Getenv("EVENT_SINK_HOST")),
		apiPort:       envInt("DCP_API_PORT", defaultDCPAPIPort),
	}

	dcpClient, err := dcp.NewDcp(configPath, rt.onMessage)
	if err != nil {
		panic(fmt.Errorf("create dcp client from %q: %w", configPath, err))
	}
	rt.dcpClient = dcpClient
	dcpClient.SetEventHandler(rt)

	httpSrv := &http.Server{
		Addr:              fmt.Sprintf(":%d", controlPort),
		Handler:           rt.buildMux(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		if srvErr := httpSrv.ListenAndServe(); srvErr != nil && !errors.Is(srvErr, http.ErrServerClosed) {
			logger.Log.Error("cb-node control http server error", "error", srvErr)
		}
	}()

	go func() {
		<-dcpClient.WaitUntilReady()
		rt.ready.Store(true)
	}()

	dcpClient.Start()

	logger.Log.Info("cb-node shutting down", "pod", podName)
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutCancel()
	_ = httpSrv.Shutdown(shutCtx)
}
