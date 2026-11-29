package integration

import (
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	godcp "github.com/Trendyol/go-dcp"
	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/models"
	"github.com/couchbase/gocbcore/v10"
)

func TestDcpFiniteMode(t *testing.T) {
	if os.Getenv("DCP_FINITE_LOCAL_ONLY") != "yes" {
		t.Skip("requires an isolated local Couchbase network")
	}
	password := os.Getenv("DCP_FINITE_PASSWORD")
	if password == "" {
		t.Fatal("local Couchbase password is required")
	}
	cfg := &config.Dcp{
		Hosts: []string{"dcp-poc-cb:8091"}, Username: "pocadmin", Password: password,
		BucketName: "poc-source", API: config.API{Disabled: true},
		Logging:            config.Logging{Level: "error"},
		Metadata:           config.Metadata{Type: "couchbase", Config: map[string]string{"bucket": "poc-meta"}},
		Checkpoint:         config.Checkpoint{Type: "manual", AutoReset: "earliest"},
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
		Dcp: config.ExternalDcp{Mode: config.DcpModeFinite, Group: config.DCPGroup{
			Name: "finite-mode-test", Membership: config.DCPGroupMembership{Type: "static"},
		}},
	}
	cfg.ApplyDefaults()
	writer := couchbase.NewClient(cfg)
	if err := writer.Connect(); err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	const documents = 256
	for i := range documents {
		result := make(chan error, 1)
		_, err := writer.GetAgent().Set(gocbcore.SetOptions{
			Key: []byte(fmt.Sprintf("finite-%d", i)), Value: []byte(`{"test":"finite"}`),
			Deadline: time.Now().Add(5 * time.Second),
		}, func(_ *gocbcore.StoreResult, err error) { result <- err })
		if err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-result:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("local write timed out")
		}
	}
	var mu sync.Mutex
	keys := make(map[string]int)
	consumer, err := godcp.NewDcp(cfg, func(ctx *models.ListenerContext) {
		if event, ok := ctx.Event.(models.DcpMutation); ok {
			mu.Lock()
			keys[string(event.Key)]++
			mu.Unlock()
		}
		ctx.Ack()
	})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { consumer.Start(); close(done) }()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("finite Start did not return without an explicit Close")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(keys) != documents {
		t.Fatalf("consumed %d distinct documents, want %d", len(keys), documents)
	}
	for i := range documents {
		key := fmt.Sprintf("finite-%d", i)
		if keys[key] != 1 {
			t.Fatalf("document %s consumed %d times, want 1", key, keys[key])
		}
	}
	t.Logf("consumed all %d documents; Start returned without Close", documents)
}

func TestIntegration_FiniteMode_NoDataLoss(t *testing.T) {
	env := getClusterEnv(t)

	srcBucket := "dcp-it-finite-src"
	metaBucket := "dcp-it-finite-meta"
	env.createBucket(t, srcBucket, "couchbase", 100, 0)
	env.createBucket(t, metaBucket, "couchbase", 100, 0)

	writer := env.connectKVClient(t, srcBucket)
	const batch1 = 512
	const batch2 = 256
	const groupName = "it-finite-mode"

	writeDocsWithOptions(t, writer, "_default", "_default", "fin1", 0, batch1, `{"batch":1}`, 0)

	// Run 1: finite mode drains all batch1 documents and returns from Start() automatically.
	cfg1 := env.baseConfig(srcBucket, groupName)
	cfg1.Dcp.Mode = config.DcpModeFinite
	cfg1.Metadata = config.Metadata{
		Type:   config.MetadataTypeCouchbase,
		Config: map[string]string{config.CouchbaseMetadataBucketConfig: metaBucket},
	}
	cfg1.Checkpoint.Type = config.CheckpointTypeAuto

	tr1 := newEventTracker()
	_, done1 := startDcpAsync(t, cfg1, tr1.listener)
	select {
	case <-done1:
	case <-time.After(60 * time.Second):
		t.Fatal("finite mode run 1 did not exit automatically")
	}

	if missing := tr1.missingMutations("fin1", 0, batch1); len(missing) > 0 {
		t.Fatalf("finite run 1 missed %d docs (first: %s)", len(missing), missing[0])
	}
	for i := range batch1 {
		key := fmt.Sprintf("fin1-%d", i)
		if tr1.mutCounts[key] != 1 {
			t.Fatalf("finite run 1 key %s consumed %d times, want 1", key, tr1.mutCounts[key])
		}
	}

	// Run 2: write batch2 while stopped, resume in finite mode and verify only new docs drain with zero loss.
	writeDocsWithOptions(t, writer, "_default", "_default", "fin2", 0, batch2, `{"batch":2}`, 0)

	cfg2 := env.baseConfig(srcBucket, groupName)
	cfg2.Dcp.Mode = config.DcpModeFinite
	cfg2.Metadata = config.Metadata{
		Type:   config.MetadataTypeCouchbase,
		Config: map[string]string{config.CouchbaseMetadataBucketConfig: metaBucket},
	}
	cfg2.Checkpoint.Type = config.CheckpointTypeAuto

	tr2 := newEventTracker()
	_, done2 := startDcpAsync(t, cfg2, tr2.listener)
	select {
	case <-done2:
	case <-time.After(60 * time.Second):
		t.Fatal("finite mode run 2 did not exit automatically")
	}

	if missing := tr2.missingMutations("fin2", 0, batch2); len(missing) > 0 {
		t.Fatalf("finite run 2 missed %d docs (first: %s)", len(missing), missing[0])
	}
}
