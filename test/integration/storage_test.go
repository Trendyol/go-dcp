package integration

import (
	"context"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	godcp "github.com/Trendyol/go-dcp"
	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/membership"
	"github.com/Trendyol/go-dcp/storage"
)

type testMergeState struct {
	LastMergedBy string `json:"lastMergedBy"`
	Revision     int    `json:"revision"`
}

func storageFreePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen free port failed: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func TestIntegration_ConnectorStorage_SourceBucketWatchLeaseAndDCPFiltering(t *testing.T) {
	env := getClusterEnv(t)

	srcBucket := "dcp-it-storage"
	env.createBucket(t, srcBucket, "couchbase", 100, 0)
	writer := env.connectKVClient(t, srcBucket)

	apiPort := storageFreePort(t)
	newPodCfg := func(memberNum int, enableAPI bool) *config.Dcp {
		cfg := env.baseConfig(srcBucket, "it-storage-group")
		cfg.Metadata = config.Metadata{Type: config.MetadataTypeNoop}
		cfg.Dcp.Group.Membership = config.DCPGroupMembership{
			Type:         membership.StaticMembershipType,
			MemberNumber: memberNum,
			TotalMembers: 2,
		}
		cfg.Storage = config.Storage{
			Target:               config.StorageTargetAuto,
			DefaultWatchInterval: 100 * time.Millisecond,
		}
		if enableAPI {
			cfg.API.Disabled = false
			cfg.API.Port = apiPort
		}
		return cfg
	}

	tracker1 := newEventTracker()
	tracker2 := newEventTracker()
	pod1, done1 := startDcpAsync(t, newPodCfg(1, true), tracker1.listener)
	pod2, done2 := startDcpAsync(t, newPodCfg(2, false), tracker2.listener)
	defer func() {
		pod1.Close()
		pod2.Close()
		<-done1
		<-done2
	}()

	waitDcpReady(t, pod1, 30*time.Second)
	waitDcpReady(t, pod2, 30*time.Second)

	root1 := godcp.GetStorage(pod1)
	root2 := godcp.GetStorage(pod2)
	if root1 == nil || root2 == nil {
		t.Fatal("expected non-nil connector storage on both pods")
	}
	store1, err := root1.Namespace("bigquery")
	if err != nil {
		t.Fatalf("pod1 Namespace failed: %v", err)
	}
	store2, err := root2.Namespace("bigquery")
	if err != nil {
		t.Fatalf("pod2 Namespace failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Pod 2 watches merge_state over KV CAS while Pod 1 mutates it on the shared source bucket.
	watcher, err := store2.Watch(ctx, "merge_state",
		storage.WithPollInterval(100*time.Millisecond),
		storage.WithEmitInitial(true),
	)
	if err != nil {
		t.Fatalf("pod2 Watch failed: %v", err)
	}
	defer watcher.Close()

	waitWatch := func(desc string, check func(storage.WatchEvent) bool) {
		t.Helper()
		deadline := time.After(15 * time.Second)
		for {
			select {
			case ev, open := <-watcher.Events():
				if !open {
					t.Fatalf("watcher closed unexpectedly while waiting for %s", desc)
				}
				if ev.Err != nil {
					t.Fatalf("watch error while waiting for %s: %v", desc, ev.Err)
				}
				if check(ev) {
					return
				}
			case <-deadline:
				t.Fatalf("timed out waiting for watch event: %s", desc)
			}
		}
	}

	waitWatch("initial absent state", func(ev storage.WatchEvent) bool { return ev.Deleted })

	if _, err = storage.CreateJSON(ctx, store1, "merge_state", testMergeState{LastMergedBy: "pod-1", Revision: 1},
		storage.WithTTL(2*time.Minute)); err != nil {
		t.Fatalf("CreateJSON failed: %v", err)
	}
	waitWatch("revision 1 create", func(ev storage.WatchEvent) bool {
		return !ev.Deleted && strings.Contains(string(ev.Entry.Value), `"revision":1`)
	})

	updated, _, err := storage.UpdateJSON(ctx, store1, "merge_state",
		func(cur testMergeState, exists bool) (testMergeState, bool, error) {
			if !exists {
				t.Error("expected merge_state to exist during UpdateJSON")
			}
			cur.Revision++
			return cur, true, nil
		},
		storage.WithTTL(2*time.Minute),
	)
	if err != nil || updated.Revision != 2 {
		t.Fatalf("UpdateJSON failed: updated=%+v err=%v", updated, err)
	}
	waitWatch("revision 2 update", func(ev storage.WatchEvent) bool {
		return !ev.Deleted && strings.Contains(string(ev.Entry.Value), `"revision":2`)
	})

	// Verify distributed lease mutual exclusion across pod 1 and pod 2 over Couchbase KV.
	lm1 := storage.NewLeaseManager(store1)
	lm2 := storage.NewLeaseManager(store2)

	h1, won1, err := lm1.TryAcquire(ctx, "merge_lock", "pod-1", 30*time.Second)
	if err != nil || !won1 {
		t.Fatalf("pod1 TryAcquire failed: won=%v err=%v", won1, err)
	}
	_, won2, err := lm2.TryAcquire(ctx, "merge_lock", "pod-2", 30*time.Second)
	if err != nil || won2 {
		t.Fatalf("pod2 should not acquire active lease: won=%v err=%v", won2, err)
	}
	h1, err = lm1.Renew(ctx, h1, 30*time.Second)
	if err != nil {
		t.Fatalf("pod1 Renew failed: %v", err)
	}
	if err = lm1.Release(ctx, h1); err != nil {
		t.Fatalf("pod1 Release failed: %v", err)
	}
	h2, won2, err := lm2.TryAcquire(ctx, "merge_lock", "pod-2", 30*time.Second)
	if err != nil || !won2 {
		t.Fatalf("pod2 TryAcquire after release failed: won=%v err=%v", won2, err)
	}
	if h2.Record.FencingToken <= h1.Record.FencingToken {
		t.Fatalf("expected monotonic fencing token after release: h1=%d h2=%d", h1.Record.FencingToken, h2.Record.FencingToken)
	}
	if err = lm2.Release(ctx, h2); err != nil {
		t.Fatalf("pod2 Release failed: %v", err)
	}

	if err = store1.Delete(ctx, "merge_state"); err != nil {
		t.Fatalf("Delete merge_state failed: %v", err)
	}
	waitWatch("delete notification", func(ev storage.WatchEvent) bool { return ev.Deleted })

	// Write normal user documents and verify all 20 arrive while 0 _connector:cbgo: storage keys leak through DCP.
	const userDocs = 20
	writeDocsWithOptions(t, writer, "_default", "_default", "usr", 0, userDocs, `{"ok":true}`, 0)

	waitForCondition(t, 30*time.Second, "all user docs delivered across both pods", func() bool {
		m1 := tracker1.snapshotMutationKeys()
		m2 := tracker2.snapshotMutationKeys()
		total := 0
		for i := range userDocs {
			k := "usr-" + strconv.Itoa(i)
			if _, ok := m1[k]; ok {
				total++
			} else if _, ok := m2[k]; ok {
				total++
			}
		}
		return total == userDocs
	})

	for _, tr := range []*eventTracker{tracker1, tracker2} {
		tr.mu.Lock()
		for k := range tr.mutations {
			if helpers.HasMetadataPrefix([]byte(k)) {
				tr.mu.Unlock()
				t.Fatalf("internal storage mutation key %q leaked into DCP consumer stream", k)
			}
		}
		for k := range tr.deletions {
			if helpers.HasMetadataPrefix([]byte(k)) {
				tr.mu.Unlock()
				t.Fatalf("internal storage deletion key %q leaked into DCP consumer stream", k)
			}
		}
		for k := range tr.expirations {
			if helpers.HasMetadataPrefix([]byte(k)) {
				tr.mu.Unlock()
				t.Fatalf("internal storage expiration key %q leaked into DCP consumer stream", k)
			}
		}
		tr.mu.Unlock()
	}

	// Verify Prometheus /metrics on pod 1 exposes cbgo_storage_* metrics.
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:"+strconv.Itoa(apiPort)+"/metrics", nil)
	if err != nil {
		t.Fatalf("NewRequest failed: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /metrics failed: %v", err)
	}
	bodyBytes, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics bad response: status=%d err=%v", resp.StatusCode, err)
	}
	body := string(bodyBytes)
	for _, metricName := range []string{
		"cbgo_storage_operations_total",
		"cbgo_storage_operation_duration_seconds_total",
		"cbgo_storage_active_watchers",
	} {
		if !strings.Contains(body, metricName) {
			t.Errorf("expected %q in /metrics output", metricName)
		}
	}
}
