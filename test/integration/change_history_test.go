package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/models"
	"github.com/couchbase/gocbcore/v10"
	"github.com/couchbase/gocbcore/v10/memd"
)

const (
	// Couchbase Server enforces a 2 GiB minimum for non-zero historyRetentionBytes (cap, not preallocated).
	minChangeHistoryRetentionBytes   = 2 * 1024 * 1024 * 1024
	changeHistoryRetentionSeconds    = 3600
	magmaMinRAMQuotaMBPre8           = 1024
	magmaMinRAMQuotaMB8Plus          = 128
	changeHistoryQuotaHeadroomMB     = 64
	changeHistoryDurabilityTimeout   = 15 * time.Second
	changeHistoryStreamDrainTimeout  = 2 * time.Minute
	changeHistoryCompactionTimeout   = 5 * time.Minute
	changeHistoryMutationVersionStep = 4
)

type recordedHistoryEvent struct {
	kind  string
	value string
	seqNo uint64
	revNo uint64
}

type historyRecorder struct {
	mu     sync.Mutex
	events map[string][]recordedHistoryEvent
}

func newHistoryRecorder() *historyRecorder {
	return &historyRecorder{
		events: make(map[string][]recordedHistoryEvent),
	}
}

func (r *historyRecorder) listener(ctx *models.ListenerContext) {
	switch ev := ctx.Event.(type) {
	case models.DcpMutation:
		key := string(ev.Key)
		val := string(ev.Value)
		r.mu.Lock()
		r.events[key] = append(r.events[key], recordedHistoryEvent{
			kind:  "mutation",
			value: val,
			seqNo: ev.SeqNo,
			revNo: ev.RevNo,
		})
		r.mu.Unlock()
	case models.DcpDeletion:
		key := string(ev.Key)
		r.mu.Lock()
		r.events[key] = append(r.events[key], recordedHistoryEvent{
			kind:  "deletion",
			seqNo: ev.SeqNo,
			revNo: ev.RevNo,
		})
		r.mu.Unlock()
	}
	ctx.Ack()
}

func (r *historyRecorder) forKey(key string) []recordedHistoryEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	src := r.events[key]
	out := make([]recordedHistoryEvent, len(src))
	copy(out, src)
	return out
}

func ensureAvailableMemoryQuota(t *testing.T, env *clusterEnv, needMB int) {
	t.Helper()
	resp, err := env.doREST(http.MethodGet, "/pools/default", "", "")
	if err != nil {
		t.Fatalf("GET /pools/default: %v", err)
	}
	body, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if readErr != nil {
		t.Fatalf("read /pools/default: %v", readErr)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		t.Fatalf("GET /pools/default status=%d body=%s", resp.StatusCode, string(body))
	}

	var parsed struct {
		MemoryQuota   int `json:"memoryQuota"`
		StorageTotals struct {
			RAM struct {
				QuotaUsedPerNode int64 `json:"quotaUsedPerNode"`
			} `json:"ram"`
		} `json:"storageTotals"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		t.Fatalf("unmarshal /pools/default memory quota: %v", err)
	}

	const bytesPerMB = 1024 * 1024
	usedMB := int((parsed.StorageTotals.RAM.QuotaUsedPerNode + bytesPerMB - 1) / bytesPerMB)
	availMB := parsed.MemoryQuota - usedMB
	if availMB >= needMB {
		return
	}

	origQuota := parsed.MemoryQuota
	targetQuota := usedMB + needMB + changeHistoryQuotaHeadroomMB
	form := url.Values{"memoryQuota": {strconv.Itoa(targetQuota)}}
	upResp, err := env.doREST(http.MethodPost, "/pools/default", "application/x-www-form-urlencoded", form.Encode())
	if err != nil {
		t.Fatalf("POST /pools/default memoryQuota=%d: %v", targetQuota, err)
	}
	upBody, _ := io.ReadAll(upResp.Body)
	_ = upResp.Body.Close()
	if upResp.StatusCode < 200 || upResp.StatusCode >= 300 {
		req := strings.ToLower(strings.TrimSpace(os.Getenv("CB_REQUIRE_CLUSTER")))
		if req == "1" || req == "true" {
			t.Fatalf("cannot raise cluster KV memoryQuota from %d MB to %d MB for Magma bucket (status=%d body=%s)",
				origQuota, targetQuota, upResp.StatusCode, string(upBody))
		}
		t.Skipf("cannot raise cluster KV memoryQuota from %d MB to %d MB for Magma bucket (status=%d body=%s)",
			origQuota, targetQuota, upResp.StatusCode, string(upBody))
	}

	// Registered before createMagmaBucketWithHistory's cleanup so LIFO deletes the bucket first.
	t.Cleanup(func() {
		restore := url.Values{"memoryQuota": {strconv.Itoa(origQuota)}}
		r, rErr := env.doREST(http.MethodPost, "/pools/default", "application/x-www-form-urlencoded", restore.Encode())
		if rErr == nil {
			_, _ = io.Copy(io.Discard, r.Body)
			_ = r.Body.Close()
		}
	})
}

func createMagmaBucketWithHistory(t *testing.T, env *clusterEnv, name string, ramMB int) {
	t.Helper()
	_ = env.deleteBucketIgnoreNotFound(name)
	env.waitBucketDeleted(name, 30*time.Second)

	form := url.Values{
		"name":                              {name},
		"bucketType":                        {"couchbase"},
		"storageBackend":                    {"magma"},
		"ramQuotaMB":                        {strconv.Itoa(ramMB)},
		"replicaNumber":                     {"0"},
		"flushEnabled":                      {"1"},
		"historyRetentionCollectionDefault": {"true"},
		"historyRetentionBytes":             {strconv.FormatInt(minChangeHistoryRetentionBytes, 10)},
		"historyRetentionSeconds":           {strconv.Itoa(changeHistoryRetentionSeconds)},
	}
	resp, err := env.doREST(http.MethodPost, "/pools/default/buckets", "application/x-www-form-urlencoded", form.Encode())
	if err != nil {
		t.Fatalf("POST /pools/default/buckets (%s): %v", name, err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode == http.StatusBadRequest {
		lower := strings.ToLower(string(body))
		if strings.Contains(lower, "enterprise") || strings.Contains(lower, "community") {
			t.Skipf("Magma change history requires Couchbase Enterprise Edition: %s", string(body))
		}
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		t.Fatalf("create Magma bucket %s status=%d body=%s", name, resp.StatusCode, string(body))
	}

	t.Cleanup(func() {
		_ = env.deleteBucketIgnoreNotFound(name)
		env.waitBucketDeleted(name, 30*time.Second)
	})

	env.waitBucketHealthy(t, name)
}

func createCollectionWithHistory(t *testing.T, env *clusterEnv, bucket, scope, collection string, history bool) {
	t.Helper()
	colPath := fmt.Sprintf("/pools/default/buckets/%s/scopes/%s/collections", url.PathEscape(bucket), url.PathEscape(scope))
	form := url.Values{
		"name":    {collection},
		"history": {strconv.FormatBool(history)},
	}
	env.mustREST(t, http.MethodPost, colPath, form)
	time.Sleep(time.Second)
}

func mustSetPersisted(t *testing.T, agent *gocbcore.Agent, scope, collection, key, value string) {
	t.Helper()
	var lastErr error
	for attempt := range 10 {
		ctx, cancel := context.WithTimeout(context.Background(), changeHistoryDurabilityTimeout)
		opm := couchbase.NewAsyncOp(ctx)
		errCh := make(chan error, 1)
		op, err := agent.Set(gocbcore.SetOptions{
			Key:                    []byte(key),
			Value:                  []byte(value),
			ScopeName:              scope,
			CollectionName:         collection,
			DurabilityLevel:        memd.DurabilityLevelPersistToMajority,
			DurabilityLevelTimeout: 10 * time.Second,
			Deadline:               time.Now().Add(changeHistoryDurabilityTimeout),
			RetryStrategy:          gocbcore.NewBestEffortRetryStrategy(nil),
		}, func(_ *gocbcore.StoreResult, cbErr error) {
			errCh <- cbErr
			opm.Resolve()
		})
		waitErr := opm.Wait(op, err)
		cancel()
		if waitErr == nil {
			lastErr = <-errCh
			if lastErr == nil {
				return
			}
		} else {
			lastErr = waitErr
		}
		if attempt < 9 {
			time.Sleep(300 * time.Millisecond)
		}
	}
	t.Fatalf("persisted set %s.%s/%s failed: %v", scope, collection, key, lastErr)
}

func mustDeletePersisted(t *testing.T, agent *gocbcore.Agent, scope, collection, key string) {
	t.Helper()
	var lastErr error
	for attempt := range 10 {
		ctx, cancel := context.WithTimeout(context.Background(), changeHistoryDurabilityTimeout)
		opm := couchbase.NewAsyncOp(ctx)
		errCh := make(chan error, 1)
		op, err := agent.Delete(gocbcore.DeleteOptions{
			Key:                    []byte(key),
			ScopeName:              scope,
			CollectionName:         collection,
			DurabilityLevel:        memd.DurabilityLevelPersistToMajority,
			DurabilityLevelTimeout: 10 * time.Second,
			Deadline:               time.Now().Add(changeHistoryDurabilityTimeout),
			RetryStrategy:          gocbcore.NewBestEffortRetryStrategy(nil),
		}, func(_ *gocbcore.DeleteResult, cbErr error) {
			errCh <- cbErr
			opm.Resolve()
		})
		waitErr := opm.Wait(op, err)
		cancel()
		if waitErr == nil {
			lastErr = <-errCh
			if lastErr == nil {
				return
			}
		} else {
			lastErr = waitErr
		}
		if attempt < 9 {
			time.Sleep(300 * time.Millisecond)
		}
	}
	t.Fatalf("persisted delete %s.%s/%s failed: %v", scope, collection, key, lastErr)
}

func compactBucketAndWait(t *testing.T, env *clusterEnv, bucket string) {
	t.Helper()
	path := fmt.Sprintf("/pools/default/buckets/%s/controller/compactBucket", url.PathEscape(bucket))
	env.mustREST(t, http.MethodPost, path, nil)

	// Brief settle so ns_server registers the compaction task before polling for completion.
	time.Sleep(time.Second)
	waitForCondition(t, changeHistoryCompactionTimeout, fmt.Sprintf("bucket %s compaction idle", bucket), func() bool {
		resp, err := env.doREST(http.MethodGet, "/pools/default/tasks", "", "")
		if err != nil {
			return false
		}
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil || resp.StatusCode != http.StatusOK {
			return false
		}
		var tasks []struct {
			Type   string `json:"type"`
			Bucket string `json:"bucket"`
			Status string `json:"status"`
		}
		if json.Unmarshal(body, &tasks) != nil {
			return false
		}
		for _, task := range tasks {
			if task.Type == "bucket_compaction" && task.Bucket == bucket && task.Status == "running" {
				return false
			}
		}
		return true
	})
}

func drainFiniteStream(t *testing.T, cfg *config.Dcp) *historyRecorder {
	t.Helper()
	cfg.Dcp.Mode = config.DcpModeFinite
	rec := newHistoryRecorder()
	connector, done := startDcpAsync(t, cfg, rec.listener)
	select {
	case <-done:
	case <-time.After(changeHistoryStreamDrainTimeout):
		connector.Close()
		<-done
		t.Fatalf("finite DCP stream (%s) did not complete within %s", cfg.Dcp.Group.Name, changeHistoryStreamDrainTimeout)
	}
	return rec
}

func assertStrictAscendingSeqNo(t *testing.T, key string, events []recordedHistoryEvent) {
	t.Helper()
	for i := 1; i < len(events); i++ {
		if events[i].seqNo <= events[i-1].seqNo {
			t.Fatalf("key %s seqNo not strictly ascending at idx %d: %d <= %d (events=%+v)",
				key, i, events[i].seqNo, events[i-1].seqNo, events)
		}
	}
}

func TestIntegration_ChangeHistory_PreservesIntermediateMutations(t *testing.T) {
	env := getClusterEnv(t)
	if !env.versionAtLeast(t, 7, 2) {
		t.Skipf("Couchbase %s does not support Magma change history (requires >= 7.2)", env.serverVersionString(t))
	}

	const (
		bucket          = "dcp-it-change-history"
		scopeName       = "ch-scope"
		colHistory      = "col-history"
		colNoHistory    = "col-no-history"
		histDocCount    = 12
		histDelCount    = 6
		noHistDocCount  = 8
		resumeGroupName = "it-ch-resume"
	)

	ramMB := magmaMinRAMQuotaMBPre8
	if env.versionAtLeast(t, 8, 0) {
		ramMB = magmaMinRAMQuotaMB8Plus
	}
	ensureAvailableMemoryQuota(t, env, ramMB)
	createMagmaBucketWithHistory(t, env, bucket, ramMB)

	env.createScope(t, bucket, scopeName)
	createCollectionWithHistory(t, env, bucket, scopeName, colHistory, true)
	createCollectionWithHistory(t, env, bucket, scopeName, colNoHistory, false)

	writer := env.connectKVClient(t, bucket)
	agent := writer.GetAgent()

	// Write sequential persisted versions per key so each revision lands in Magma's disk history.
	for i := range histDocCount {
		key := fmt.Sprintf("hist-%d", i)
		for v := 1; v <= changeHistoryMutationVersionStep; v++ {
			mustSetPersisted(t, agent, scopeName, colHistory, key, fmt.Sprintf(`{"v":%d}`, v))
		}
	}
	for i := range histDelCount {
		key := fmt.Sprintf("histdel-%d", i)
		mustSetPersisted(t, agent, scopeName, colHistory, key, `{"state":"created"}`)
		mustSetPersisted(t, agent, scopeName, colHistory, key, `{"state":"updated"}`)
		mustDeletePersisted(t, agent, scopeName, colHistory, key)
	}
	for i := range noHistDocCount {
		key := fmt.Sprintf("nohist-%d", i)
		for v := 1; v <= changeHistoryMutationVersionStep; v++ {
			mustSetPersisted(t, agent, scopeName, colNoHistory, key, fmt.Sprintf(`{"v":%d}`, v))
		}
	}

	compactBucketAndWait(t, env, bucket)

	checkpointFile := filepath.Join(t.TempDir(), "change-history-checkpoint.json")

	t.Run("change_streams_enabled_default", func(t *testing.T) {
		cfg := env.baseConfig(bucket, resumeGroupName)
		cfg.ScopeName = scopeName
		cfg.CollectionNames = []string{colHistory}
		cfg.Metadata = config.Metadata{
			Type: config.MetadataTypeFile,
			Config: map[string]string{
				config.FileMetadataFileNameConfig: checkpointFile,
			},
		}
		cfg.Checkpoint.Type = config.CheckpointTypeAuto

		rec := drainFiniteStream(t, cfg)

		wantVals := []string{`{"v":1}`, `{"v":2}`, `{"v":3}`, `{"v":4}`}
		for i := range histDocCount {
			key := fmt.Sprintf("hist-%d", i)
			got := rec.forKey(key)
			if len(got) != len(wantVals) {
				t.Fatalf("key %s received %d events, want %d full history versions: %+v", key, len(got), len(wantVals), got)
			}
			assertStrictAscendingSeqNo(t, key, got)
			for idx, want := range wantVals {
				if got[idx].kind != "mutation" || got[idx].value != want {
					t.Fatalf("key %s event[%d] = (%s, %q), want (mutation, %q)", key, idx, got[idx].kind, got[idx].value, want)
				}
				if idx > 0 && got[idx].revNo <= got[idx-1].revNo {
					t.Fatalf("key %s revNo not ascending at idx %d: %d <= %d", key, idx, got[idx].revNo, got[idx-1].revNo)
				}
			}
		}

		for i := range histDelCount {
			key := fmt.Sprintf("histdel-%d", i)
			got := rec.forKey(key)
			if len(got) != 3 {
				t.Fatalf("key %s received %d events, want 3 (created, updated, deletion): %+v", key, len(got), got)
			}
			assertStrictAscendingSeqNo(t, key, got)
			if got[0].kind != "mutation" || got[0].value != `{"state":"created"}` ||
				got[1].kind != "mutation" || got[1].value != `{"state":"updated"}` ||
				got[2].kind != "deletion" {
				t.Fatalf("key %s unexpected lifecycle sequence: %+v", key, got)
			}
		}
	})

	t.Run("change_streams_disabled_deduplicates", func(t *testing.T) {
		cfg := env.baseConfig(bucket, "it-ch-disabled")
		cfg.ScopeName = scopeName
		cfg.CollectionNames = []string{colHistory}
		cfg.Dcp.Config.DisableChangeStreams = true
		cfg.Metadata = config.Metadata{Type: config.MetadataTypeNoop}

		rec := drainFiniteStream(t, cfg)

		totalMutEvents := 0
		for i := range histDocCount {
			key := fmt.Sprintf("hist-%d", i)
			got := rec.forKey(key)
			if len(got) == 0 {
				t.Fatalf("key %s received 0 events with disableChangeStreams=true", key)
			}
			assertStrictAscendingSeqNo(t, key, got)
			last := got[len(got)-1]
			if last.kind != "mutation" || last.value != `{"v":4}` {
				t.Fatalf("key %s final event = (%s, %q), want (mutation, {\"v\":4})", key, last.kind, last.value)
			}
			totalMutEvents += len(got)
		}
		if totalMutEvents != histDocCount {
			t.Fatalf("expected deduplicated disk backfill (%d events for %d keys) with disableChangeStreams=true, got %d",
				histDocCount, histDocCount, totalMutEvents)
		}

		for i := range histDelCount {
			key := fmt.Sprintf("histdel-%d", i)
			got := rec.forKey(key)
			if len(got) != 1 || got[0].kind != "deletion" {
				t.Fatalf("key %s with disableChangeStreams=true = %+v, want single deletion tombstone", key, got)
			}
		}
	})

	t.Run("collection_without_history_streams_cleanly", func(t *testing.T) {
		cfg := env.baseConfig(bucket, "it-ch-no-history-col")
		cfg.ScopeName = scopeName
		cfg.CollectionNames = []string{colNoHistory}
		cfg.Metadata = config.Metadata{Type: config.MetadataTypeNoop}

		rec := drainFiniteStream(t, cfg)

		// Magma does not guarantee immediate deduplication of history=false collections
		// when reading via a bucket-level change_streams=true connection (uncompacted
		// LSM revisions may remain visible until full level compaction drops them).
		// Verify ordered, lossless delivery terminating at the latest version.
		for i := range noHistDocCount {
			key := fmt.Sprintf("nohist-%d", i)
			got := rec.forKey(key)
			if len(got) == 0 || len(got) > changeHistoryMutationVersionStep {
				t.Fatalf("key %s in history=false collection received %d events, want 1..%d: %+v",
					key, len(got), changeHistoryMutationVersionStep, got)
			}
			assertStrictAscendingSeqNo(t, key, got)
			for idx, ev := range got {
				if ev.kind != "mutation" {
					t.Fatalf("key %s event[%d] kind = %s, want mutation", key, idx, ev.kind)
				}
				if idx > 0 && ev.revNo <= got[idx-1].revNo {
					t.Fatalf("key %s revNo not ascending at idx %d: %d <= %d", key, idx, ev.revNo, got[idx-1].revNo)
				}
			}
			last := got[len(got)-1]
			if last.value != `{"v":4}` {
				t.Fatalf("key %s final event value = %q, want {\"v\":4} (events=%+v)", key, last.value, got)
			}
		}
	})

	t.Run("checkpoint_resume_preserves_subsequent_history", func(t *testing.T) {
		for i := range histDocCount {
			key := fmt.Sprintf("hist-%d", i)
			mustSetPersisted(t, agent, scopeName, colHistory, key, `{"v":5}`)
			mustSetPersisted(t, agent, scopeName, colHistory, key, `{"v":6}`)
		}

		cfg := env.baseConfig(bucket, resumeGroupName)
		cfg.ScopeName = scopeName
		cfg.CollectionNames = []string{colHistory}
		cfg.Metadata = config.Metadata{
			Type: config.MetadataTypeFile,
			Config: map[string]string{
				config.FileMetadataFileNameConfig: checkpointFile,
			},
		}
		cfg.Checkpoint.Type = config.CheckpointTypeAuto

		rec := drainFiniteStream(t, cfg)

		wantVals := []string{`{"v":5}`, `{"v":6}`}
		for i := range histDocCount {
			key := fmt.Sprintf("hist-%d", i)
			got := rec.forKey(key)
			if len(got) != len(wantVals) {
				t.Fatalf("resumed key %s received %d events, want %d (v5, v6 without replay): %+v", key, len(got), len(wantVals), got)
			}
			assertStrictAscendingSeqNo(t, key, got)
			for idx, want := range wantVals {
				if got[idx].kind != "mutation" || got[idx].value != want {
					t.Fatalf("resumed key %s event[%d] = (%s, %q), want (mutation, %q)", key, idx, got[idx].kind, got[idx].value, want)
				}
			}
		}
		for i := range histDelCount {
			key := fmt.Sprintf("histdel-%d", i)
			if got := rec.forKey(key); len(got) != 0 {
				t.Fatalf("resumed key %s unexpectedly replayed %d old events: %+v", key, len(got), got)
			}
		}
	})
}
