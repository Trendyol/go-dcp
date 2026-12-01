package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/kubernetes"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/membership"
	"github.com/Trendyol/go-dcp/servicediscovery"
	"github.com/Trendyol/go-dcp/stream"
	"github.com/asaskevich/EventBus"
	"gopkg.in/yaml.v3"
)

type nodeState struct {
	PodName            string   `json:"podName"`
	PodIP              string   `json:"podIP"`
	MemberID           string   `json:"memberID"`
	AssignmentStrategy string   `json:"assignmentStrategy"`
	Services           []string `json:"services"`
	MemberIDs          []string `json:"memberIDs"`
	Epoch              uint64   `json:"epoch"`
	RPCPort            int      `json:"rpcPort"`
	MemberNumber       int      `json:"memberNumber"`
	TotalMembers       int      `json:"totalMembers"`
	RPCTLSEnabled      bool     `json:"rpcTLSEnabled"`
}

const configPath = "/app/config.yml"

func loadConfig() (*config.Dcp, error) {
	raw, err := os.ReadFile(configPath)
	if err != nil {
		return nil, err
	}
	var cfg config.Dcp
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		return nil, err
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func main() {
	cfg, err := loadConfig()
	if err != nil {
		panic(fmt.Errorf("load config %q: %w", configPath, err))
	}

	bus := EventBus.New()
	haMem := kubernetes.NewHaMembership(cfg, bus)

	var (
		mu          sync.RWMutex
		latestModel *membership.Model
	)
	if err := bus.Subscribe(helpers.MembershipChangedBusEventName, func(m *membership.Model) {
		mu.Lock()
		latestModel = m
		mu.Unlock()
	}); err != nil {
		panic(fmt.Errorf("subscribe membership event: %w", err))
	}

	sd := servicediscovery.NewServiceDiscovery(cfg, bus)
	sd.StartHeartbeat()
	sd.StartMonitor()

	le := stream.NewLeaderElection(cfg, sd, bus)
	le.Start()

	podName := os.Getenv("POD_NAME")
	if podName == "" {
		podName, _ = os.Hostname()
	}
	podIP := os.Getenv("POD_IP")

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/state", func(w http.ResponseWriter, _ *http.Request) {
		mu.RLock()
		m := latestModel
		mu.RUnlock()

		st := nodeState{
			PodName:       podName,
			PodIP:         podIP,
			RPCPort:       cfg.LeaderElection.RPC.Port,
			RPCTLSEnabled: cfg.LeaderElection.RPC.TLS.Enabled,
			Services:      sd.GetAll(),
		}
		if m != nil {
			st.MemberNumber = m.MemberNumber
			st.TotalMembers = m.TotalMembers
			st.MemberID = m.MemberID
			st.MemberIDs = m.MemberIDs
			st.AssignmentStrategy = m.AssignmentStrategy
			st.Epoch = m.Epoch
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(st)
	})

	httpSrv := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.API.Port),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		if srvErr := httpSrv.ListenAndServe(); srvErr != nil && !errors.Is(srvErr, http.ErrServerClosed) {
			logger.Log.Error("ha-node http server error", "error", srvErr)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	<-sigCh

	logger.Log.Info("ha-node shutting down", "pod", podName)

	le.Stop()
	sd.StopMonitor()
	sd.StopHeartbeat()
	sd.RemoveAll()
	sd.RemoveLeader()
	haMem.Close()

	shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutCancel()
	_ = httpSrv.Shutdown(shutCtx)
}
