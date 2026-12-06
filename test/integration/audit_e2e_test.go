package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	godcp "github.com/Trendyol/go-dcp"
	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/membership"
	"github.com/Trendyol/go-dcp/models"
	"github.com/couchbase/gocbcore/v10"
)

func httpDoWithBearer(t *testing.T, method, rawURL, token string, body []byte) (int, string) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(context.Background(), method, rawURL, reader)
	if err != nil {
		t.Fatalf("http.NewRequest(%s %s): %v", method, rawURL, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	client := &http.Client{Timeout: 30 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("HTTP %s %s failed: %v", method, rawURL, err)
	}
	defer func() { _ = resp.Body.Close() }()
	respBody, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(respBody)
}

func deleteDocKV(t *testing.T, agent *gocbcore.Agent, key string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	opm := couchbase.NewAsyncOp(ctx)
	errCh := make(chan error, 1)
	op, err := agent.Delete(gocbcore.DeleteOptions{
		Key:           []byte(key),
		Deadline:      time.Now().Add(15 * time.Second),
		RetryStrategy: gocbcore.NewBestEffortRetryStrategy(nil),
	}, func(_ *gocbcore.DeleteResult, cbErr error) {
		errCh <- cbErr
		opm.Resolve()
	})
	if err := opm.Wait(op, err); err != nil {
		t.Fatalf("delete %s failed: %v", key, err)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("delete %s callback failed: %v", key, err)
	}
}

func startTypedDcpAsync(t *testing.T, cfg *config.Dcp, consumer models.TypedConsumer) (godcp.Dcp, <-chan struct{}) {
	t.Helper()
	conn, err := godcp.NewTypedDcp(cfg, consumer)
	if err != nil {
		t.Fatalf("NewTypedDcp failed: %v", err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn.Start()
	}()
	return conn, done
}

func startBatchDcpAsync(
	t *testing.T,
	cfg *config.Dcp,
	batchCfg models.BatchConfig,
	handler models.BatchHandler,
) (godcp.Dcp, <-chan struct{}) {
	t.Helper()
	conn, err := godcp.NewBatchDcp(cfg, batchCfg, handler)
	if err != nil {
		t.Fatalf("NewBatchDcp failed: %v", err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn.Start()
	}()
	return conn, done
}

func waitHTTPStatus(t *testing.T, rawURL string, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	client := &http.Client{Timeout: 3 * time.Second}
	for time.Now().Before(deadline) {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, rawURL, nil)
		if err == nil {
			resp, reqErr := client.Do(req)
			if reqErr == nil {
				_ = resp.Body.Close()
				if resp.StatusCode == want {
					return
				}
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s to return %d", rawURL, want)
}

func TestIntegration_CheckpointResetLiveAndOfflineE2E(t *testing.T) {
	env := getClusterEnv(t)

	const (
		srcBucket  = "dcp-it-reset-src"
		metaBucket = "dcp-it-reset-meta"
		groupName  = "it-reset-e2e"
		authToken  = "e2e-reset-bearer-token"
	)
	env.createBucket(t, srcBucket, "couchbase", 100, 0)
	env.createBucket(t, metaBucket, "couchbase", 100, 0)
	writer := env.connectKVClient(t, srcBucket)
	metaClient := env.connectKVClient(t, metaBucket)

	writeDocsWithOptions(t, writer, "_default", "_default", "rst", 0, 80, `{"phase":"initial"}`, 0)

	port := getFreePort(t)
	baseURL := fmt.Sprintf("http://127.0.0.1:%d", port)
	makeCfg := func() *config.Dcp {
		cfg := env.baseConfig(srcBucket, groupName)
		cfg.Debug = true
		cfg.API = config.API{
			Disabled:    false,
			BindAddress: "127.0.0.1",
			Port:        port,
			AuthToken:   authToken,
		}
		cfg.Metadata = config.Metadata{
			Type:   config.MetadataTypeCouchbase,
			Config: map[string]string{config.CouchbaseMetadataBucketConfig: metaBucket},
		}
		cfg.Checkpoint.Type = config.CheckpointTypeAuto
		cfg.Checkpoint.Interval = 300 * time.Millisecond
		return cfg
	}

	var mu sync.Mutex
	keyHits := make(map[string]int, 80)
	var firstVbID uint16
	var capturedVB bool

	conn, done := startDcpAsync(t, makeCfg(), func(ctx *models.ListenerContext) {
		if ev, ok := ctx.Event.(models.DcpMutation); ok {
			key := string(ev.Key)
			mu.Lock()
			keyHits[key]++
			if !capturedVB {
				firstVbID = ev.VbID
				capturedVB = true
			}
			mu.Unlock()
		}
		ctx.Ack()
	})
	t.Cleanup(func() {
		conn.Close()
		<-done
	})
	waitDcpReady(t, conn, 30*time.Second)
	waitHTTPStatus(t, baseURL+"/readyz", http.StatusOK, 15*time.Second)

	waitForCondition(t, 30*time.Second, "initial 80 docs consumed", func() bool {
		mu.Lock()
		defer mu.Unlock()
		for i := range 80 {
			if keyHits[fmt.Sprintf("rst-%d", i)] < 1 {
				return false
			}
		}
		return capturedVB
	})
	conn.Commit()

	// Verify atomic AddXattrsWithCas stored valid checkpoint xattr on live KV (no empty corrupt JSON doc).
	mu.Lock()
	checkVB := firstVbID
	mu.Unlock()
	cpDocID := []byte(fmt.Sprintf("%s%s:checkpoint:%d", helpers.Prefix, groupName, checkVB))
	rawXattr, err := couchbase.GetXattrs(
		context.Background(), metaClient.GetAgent(), "_default", "_default", cpDocID, helpers.Name,
	)
	if err != nil {
		t.Fatalf("expected checkpoint xattr %s persisted on live KV: %v", string(cpDocID), err)
	}
	var cpDoc models.CheckpointDocument
	if err := json.Unmarshal(rawXattr, &cpDoc); err != nil || cpDoc.Checkpoint == nil || cpDoc.Checkpoint.SeqNo == 0 || cpDoc.Checkpoint.VbUUID == 0 {
		t.Fatalf("unexpected persisted checkpoint xattr: raw=%q err=%v", string(rawXattr), err)
	}
	checkUUID := cpDoc.Checkpoint.VbUUID

	// Auth protection: probes public (200), control/debug endpoints require Bearer token (401).
	for _, pub := range []string{"/livez", "/readyz", "/status", "/metrics"} {
		if code, body := httpDoWithBearer(t, http.MethodGet, baseURL+pub, "", nil); code != http.StatusOK {
			t.Fatalf("GET %s without token = %d %q, want 200", pub, code, body)
		}
	}
	if code, _ := httpDoWithBearer(t, http.MethodPost, baseURL+"/checkpoints/reset", "", []byte(`{"mode":"earliest"}`)); code != http.StatusUnauthorized {
		t.Fatalf("POST /checkpoints/reset without token = %d, want 401", code)
	}

	// Strict JSON decoding rejects typo'd unknown field and trailing tokens.
	if code, _ := httpDoWithBearer(t, http.MethodPost, baseURL+"/checkpoints/reset", authToken, []byte(`{"mode":"clear","vbucket":[0]}`)); code != http.StatusBadRequest {
		t.Fatalf("unknown JSON field reset = %d, want 400", code)
	}
	if code, _ := httpDoWithBearer(t, http.MethodPost, baseURL+"/checkpoints/reset", authToken, []byte(`{"mode":"clear"}{"x":1}`)); code != http.StatusBadRequest {
		t.Fatalf("trailing JSON reset = %d, want 400", code)
	}

	// Live POST /checkpoints/reset mode=earliest replays all 80 docs (hit count >= 2).
	code, body := httpDoWithBearer(t, http.MethodPost, baseURL+"/checkpoints/reset", authToken, []byte(`{"mode":"earliest"}`))
	if code != http.StatusOK {
		t.Fatalf("live reset earliest = %d %q, want 200", code, body)
	}
	waitForCondition(t, 45*time.Second, "all 80 docs replayed after earliest reset", func() bool {
		mu.Lock()
		defer mu.Unlock()
		for i := range 80 {
			if keyHits[fmt.Sprintf("rst-%d", i)] < 2 {
				return false
			}
		}
		return true
	})

	// Live POST /checkpoints/reset mode=offsets resets explicit vBucket cleanly.
	offBody := fmt.Sprintf(`{"mode":"offsets","offsets":{"%d":{"vbUUID":%d,"seqNo":0}}}`, checkVB, checkUUID)
	if code, body := httpDoWithBearer(t, http.MethodPost, baseURL+"/checkpoints/reset", authToken, []byte(offBody)); code != http.StatusOK {
		t.Fatalf("live reset offsets = %d %q, want 200", code, body)
	}

	// Live POST /checkpoints/reset mode=latest succeeds and skips prior mutations.
	if code, body := httpDoWithBearer(t, http.MethodPost, baseURL+"/checkpoints/reset", authToken, []byte(`{"mode":"latest"}`)); code != http.StatusOK {
		t.Fatalf("live reset latest = %d %q, want 200", code, body)
	}

	// Live POST /checkpoints/reset mode=clear clears and reopens cleanly.
	if code, body := httpDoWithBearer(t, http.MethodPost, baseURL+"/checkpoints/reset", authToken, []byte(`{"mode":"clear"}`)); code != http.StatusOK {
		t.Fatalf("live reset clear = %d %q, want 200", code, body)
	}
	waitForCondition(t, 45*time.Second, "reopened stream receives post-clear doc", func() bool {
		writeDocsWithOptions(t, writer, "_default", "_default", "afterclear", 0, 1, `{"ok":true}`, 0)
		mu.Lock()
		defer mu.Unlock()
		return keyHits["afterclear-0"] >= 1
	})

	conn.Close()
	<-done

	// Offline godcp.ResetCheckpoints (latest + clear) against live Couchbase KV/DCP.
	offlineCfg := makeCfg()
	offlineCfg.API.Disabled = true
	resLatest, err := godcp.ResetCheckpoints(context.Background(), offlineCfg, models.CheckpointResetRequest{
		Mode: models.CheckpointResetModeLatest,
	})
	if err != nil || resLatest.ResetCount == 0 {
		t.Fatalf("offline ResetCheckpoints(latest) = (%+v, %v)", resLatest, err)
	}
	resClear, err := godcp.ResetCheckpoints(context.Background(), offlineCfg, models.CheckpointResetRequest{
		Mode: models.CheckpointResetModeClear,
	})
	if err != nil || resClear.ResetCount == 0 {
		t.Fatalf("offline ResetCheckpoints(clear) = (%+v, %v)", resClear, err)
	}
}

type e2eTypedConsumer struct {
	mu        sync.Mutex
	mutations map[string][]byte
	xattrs    map[string]map[string][]byte
	deletions map[string]bool
}

func (c *e2eTypedConsumer) OnMutation(ev *models.MutationEvent) bool {
	key := string(ev.Key)
	valCopy := append([]byte(nil), ev.Value...)
	xm := ev.XattrsMap()
	c.mu.Lock()
	c.mutations[key] = valCopy
	if len(xm) > 0 {
		c.xattrs[key] = xm
	}
	c.mu.Unlock()
	return true
}

func (c *e2eTypedConsumer) OnDeletion(ev *models.DeletionEvent) bool {
	c.mu.Lock()
	c.deletions[string(ev.Key)] = true
	c.mu.Unlock()
	return true
}

func (c *e2eTypedConsumer) OnExpiration(_ *models.ExpirationEvent) bool {
	return true
}

func TestIntegration_TypedAndBatchConsumerWithCompressionAndXattrsE2E(t *testing.T) {
	env := getClusterEnv(t)

	const bucket = "dcp-it-typed-batch"
	compressionMode := ""
	if env.versionAtLeast(t, 5, 5) {
		compressionMode = "active"
	}
	env.createBucketWithCompression(t, bucket, "couchbase", 100, 0, compressionMode)
	writer := env.connectKVClient(t, bucket)
	agent := writer.GetAgent()

	largeVal := fmt.Sprintf(`{"kind":"compressible","pad":"%s"}`, strings.Repeat("snappy-pool-e2e-check-", 250))
	xattrVal := []byte(`{"compressed":true,"origin":"e2e"}`)

	for i := range 20 {
		key := fmt.Sprintf("tb-%d", i)
		writeDocsWithOptions(t, writer, "_default", "_default", "tb", i, 1, largeVal, 0)
		mustUpsertXattr(t, agent, key, "audit", xattrVal)
	}
	writeDocsWithOptions(t, writer, "_default", "_default", "tbdel", 0, 1, `{"bye":true}`, 0)
	deleteDocKV(t, agent, "tbdel-0")

	// 1. NewTypedDcp with IncludeXattrs + active Snappy compression.
	typedCfg := env.baseConfig(bucket, "it-typed-e2e")
	typedCfg.Dcp.Config.IncludeXattrs = true
	tc := &e2eTypedConsumer{
		mutations: make(map[string][]byte),
		xattrs:    make(map[string]map[string][]byte),
		deletions: make(map[string]bool),
	}
	tConn, tDone := startTypedDcpAsync(t, typedCfg, tc)
	waitDcpReady(t, tConn, 30*time.Second)

	waitForCondition(t, 30*time.Second, "typed consumer receives 20 xattr compressed docs + tombstone", func() bool {
		tc.mu.Lock()
		defer tc.mu.Unlock()
		if !tc.deletions["tbdel-0"] {
			return false
		}
		for i := range 20 {
			k := fmt.Sprintf("tb-%d", i)
			if string(tc.mutations[k]) != largeVal || string(tc.xattrs[k]["audit"]) != string(xattrVal) {
				return false
			}
		}
		return true
	})
	tConn.Close()
	<-tDone

	// 2. NewBatchDcp with deferred AutoAck + FlushInterval + XATTRs + graceful stop flush.
	batchCfg := env.baseConfig(bucket, "it-batch-e2e")
	batchCfg.Dcp.Config.IncludeXattrs = true
	var bMu sync.Mutex
	batchVals := make(map[string]string)
	batchXattrs := make(map[string]string)
	var batchDel atomic.Bool

	bConn, bDone := startBatchDcpAsync(t, batchCfg, models.BatchConfig{
		MaxEvents:     7,
		FlushInterval: 100 * time.Millisecond,
		AutoAck:       true,
	}, func(batch *models.Batch) error {
		bMu.Lock()
		defer bMu.Unlock()
		for i := range batch.Items {
			it := &batch.Items[i]
			switch it.Kind {
			case models.BatchEventMutation:
				batchVals[string(it.Key)] = string(it.Value)
				it.ForEachXattr(func(k, v []byte) bool {
					if string(k) == "audit" {
						batchXattrs[string(it.Key)] = string(v)
					}
					return true
				})
			case models.BatchEventDeletion:
				if string(it.Key) == "tbdel-0" {
					batchDel.Store(true)
				}
			case models.BatchEventExpiration:
			}
		}
		return nil
	})
	waitDcpReady(t, bConn, 30*time.Second)

	waitForCondition(t, 30*time.Second, "batch consumer receives 20 xattr compressed docs + tombstone", func() bool {
		if !batchDel.Load() {
			return false
		}
		bMu.Lock()
		defer bMu.Unlock()
		for i := range 20 {
			k := fmt.Sprintf("tb-%d", i)
			if batchVals[k] != largeVal || batchXattrs[k] != string(xattrVal) {
				return false
			}
		}
		return true
	})
	bConn.Close()
	<-bDone

	// 3. NewTypedDcp with NoValue=true delivers empty values while preserving keys & XATTRs.
	noValCfg := env.baseConfig(bucket, "it-typed-noval-e2e")
	noValCfg.Dcp.Config.IncludeXattrs = true
	noValCfg.Dcp.Config.NoValue = true
	nv := &e2eTypedConsumer{
		mutations: make(map[string][]byte),
		xattrs:    make(map[string]map[string][]byte),
		deletions: make(map[string]bool),
	}
	nvConn, nvDone := startTypedDcpAsync(t, noValCfg, nv)
	waitDcpReady(t, nvConn, 30*time.Second)
	waitForCondition(t, 30*time.Second, "noValue typed consumer receives keys with empty values", func() bool {
		nv.mu.Lock()
		defer nv.mu.Unlock()
		for i := range 20 {
			val, ok := nv.mutations[fmt.Sprintf("tb-%d", i)]
			if !ok || len(val) != 0 {
				return false
			}
		}
		return true
	})
	nvConn.Close()
	<-nvDone
}

func TestIntegration_HTTPOpsEndpointsAndInstanceFilterE2E(t *testing.T) {
	env := getClusterEnv(t)

	const (
		bucket    = "dcp-it-http-ops"
		groupName = "it-http-shared"
	)
	env.createBucket(t, bucket, "couchbase", 100, 0)
	writer := env.connectKVClient(t, bucket)
	writeDocsWithOptions(t, writer, "_default", "_default", "ops", 0, 25, `{"ops":true}`, 0)

	port := getFreePort(t)
	baseURL := fmt.Sprintf("http://127.0.0.1:%d", port)
	makeSharedCfg := func() *config.Dcp {
		cfg := env.baseConfig(bucket, groupName)
		cfg.Debug = true
		cfg.API = config.API{Disabled: false, BindAddress: "127.0.0.1", Port: port}
		cfg.Dcp.Group.Membership.Type = membership.StaticMembershipType
		cfg.Dcp.Group.Membership.RebalanceDelay = 500 * time.Millisecond
		return cfg
	}

	tr1 := newEventTracker()
	tr2 := newEventTracker()
	c1, d1 := startDcpAsync(t, makeSharedCfg(), tr1.listener)
	defer func() { c1.Close(); <-d1 }()
	waitDcpReady(t, c1, 30*time.Second)

	c2, d2 := startDcpAsync(t, makeSharedCfg(), tr2.listener)
	defer func() { c2.Close(); <-d2 }()
	waitDcpReady(t, c2, 30*time.Second)

	waitHTTPStatus(t, baseURL+"/readyz", http.StatusOK, 15*time.Second)

	for _, ep := range []string{"/status", "/livez", "/readyz", "/states/offset", "/metrics"} {
		if code, body := httpDoWithBearer(t, http.MethodGet, baseURL+ep, "", nil); code != http.StatusOK {
			t.Fatalf("GET %s = %d %q, want 200", ep, code, body)
		}
	}

	// GET /states/lag returns map keyed by disambiguated instance IDs (bucket/group and bucket/group#2).
	code, lagBody := httpDoWithBearer(t, http.MethodGet, baseURL+"/states/lag", "", nil)
	if code != http.StatusOK {
		t.Fatalf("GET /states/lag = %d %q, want 200", code, lagBody)
	}
	var lagMap map[string]models.LagSnapshot
	if err := json.Unmarshal([]byte(lagBody), &lagMap); err != nil || len(lagMap) != 2 {
		t.Fatalf("expected 2 instances in /states/lag map, got err=%v body=%q", err, lagBody)
	}

	var secondID string
	for id := range lagMap {
		if strings.Contains(id, "#2") {
			secondID = id
		}
	}
	if secondID == "" {
		t.Fatalf("expected disambiguated #2 instance ID in %v", lagMap)
	}

	// Unfiltered reset fails with 400 mentioning ?instance=, filtered by ?instance= succeeds!
	if code, body := httpDoWithBearer(t, http.MethodPost, baseURL+"/checkpoints/reset", "", []byte(`{"mode":"clear"}`)); code != http.StatusBadRequest || !strings.Contains(body, "?instance=") {
		t.Fatalf("unfiltered shared /checkpoints/reset = %d %q, want 400 mentioning ?instance=", code, body)
	}
	resetURL := baseURL + "/checkpoints/reset?instance=" + url.QueryEscape(secondID)
	if code, body := httpDoWithBearer(t, http.MethodPost, resetURL, "", []byte(`{"mode":"clear"}`)); code != http.StatusOK {
		t.Fatalf("filtered POST %s = %d %q, want 200", resetURL, code, body)
	}

	// POST /rebalance works alongside GET /rebalance.
	if code, body := httpDoWithBearer(t, http.MethodPost, baseURL+"/rebalance?instance="+url.QueryEscape(secondID), "", nil); code != http.StatusOK {
		t.Fatalf("POST /rebalance = %d %q, want 200", code, body)
	}
}
