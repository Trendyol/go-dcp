package integration

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp"
	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/membership"
	"github.com/Trendyol/go-dcp/models"
)

func TestCouchbase(t *testing.T) {
	env := getClusterEnv(t)

	cfg := &config.Dcp{
		Hosts:                     env.hosts,
		Username:                  env.username,
		Password:                  env.password,
		BucketName:                "travel-sample",
		MaxIdemponentCallAttempts: 1,
		Dcp: config.ExternalDcp{
			Group: config.DCPGroup{
				Name: "groupName",
				Membership: config.DCPGroupMembership{
					Type: membership.StaticMembershipType,
				},
			},
		},
		Metadata: config.Metadata{
			Type:     config.MetadataTypeCouchbase,
			ReadOnly: true,
			Config: map[string]string{
				config.CouchbaseMetadataBucketConfig: "travel-sample",
			},
		},
	}

	var mutationCount atomic.Uint64
	var mu sync.Mutex
	seenKeys := make(map[string]struct{}, 31591)

	newDcp, err := dcp.NewDcp(cfg, func(ctx *models.ListenerContext) {
		if ev, ok := ctx.Event.(models.DcpMutation); ok {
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
