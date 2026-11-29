package integration

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp"
	"github.com/Trendyol/go-dcp/models"
)

func TestCouchbase(t *testing.T) {
	_ = getClusterEnv(t)

	var mutationCount atomic.Uint64
	var mu sync.Mutex
	seenKeys := make(map[string]struct{}, 31591)

	newDcp, err := dcp.NewDcp("config.yml", func(ctx *models.ListenerContext) {
		switch ev := ctx.Event.(type) {
		case models.DcpMutation:
			mu.Lock()
			if _, exists := seenKeys[string(ev.Key)]; !exists {
				seenKeys[string(ev.Key)] = struct{}{}
				mutationCount.Add(1)
			}
			mu.Unlock()
		}
		ctx.Ack()
	})
	if err != nil {
		t.Fatalf("couldn't create dcp: %v", err)
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		newDcp.Start()
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			newDcp.Close()
			wg.Wait()
			t.Fatalf("could not process all 31591 distinct travel-sample events in 60s, got %d", mutationCount.Load())
		case <-ticker.C:
			if mutationCount.Load() >= 31591 {
				newDcp.Close()
				wg.Wait()
				if got := mutationCount.Load(); got != 31591 {
					t.Fatalf("expected 31591 distinct documents, got %d", got)
				}
				return
			}
		}
	}
}
