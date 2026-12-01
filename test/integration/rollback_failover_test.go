package integration

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	godcp "github.com/Trendyol/go-dcp"
	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/couchbase/gocbcore/v10"
)

func TestIntegration_Rollback_NoDataLoss(t *testing.T) {
	env := getClusterEnv(t)

	metaBucket := "dcp-it-rb-meta"
	env.createBucket(t, metaBucket, "couchbase", 100, 0)
	metaClient := env.connectKVClient(t, metaBucket)

	t.Run("diverged vbuuid and checkpoint ahead triggers real DCPRollbackError without losing new branch docs", func(t *testing.T) {
		srcBucket := "dcp-it-rb-diverged"
		env.createBucket(t, srcBucket, "couchbase", 100, 0)
		writer := env.connectKVClient(t, srcBucket)
		const groupName = "it-rb-diverged"

		// Step 1: write initial batch, consume & save real checkpoints, then close.
		writeDocsWithOptions(t, writer, "_default", "_default", "pre", 0, 200, `{"phase":"pre"}`, 0)

		cfg1 := env.baseConfig(srcBucket, groupName)
		cfg1.Metadata = config.Metadata{
			Type:   config.MetadataTypeCouchbase,
			Config: map[string]string{config.CouchbaseMetadataBucketConfig: metaBucket},
		}
		cfg1.Checkpoint.Type = config.CheckpointTypeAuto

		tr1 := newEventTracker()
		dcp1, done1 := startDcpAsync(t, cfg1, tr1.listener)
		waitDcpReady(t, dcp1, 30*time.Second)
		waitForCondition(t, 30*time.Second, "pre-rollback docs consumed", func() bool {
			return tr1.hasAllMutationsWithPrefix("pre", 0, 200)
		})
		dcp1.Commit()
		dcp1.Close()
		<-done1

		// Step 2: overwrite saved checkpoints with diverged VbUUID + SeqNo ahead of server
		// (reproduces post-hard-failover state where Couchbase returns DCPRollbackError).
		bucketUUID := getBucketUUIDViaAgent(t, writer)
		numVB := getNumVBucketsViaAgent(t, writer)
		overwriteCheckpointsForRollback(t, metaClient, groupName, bucketUUID, numVB, 50)

		// Step 3: write 200 brand-new documents on the active branch.
		writeDocsWithOptions(t, writer, "_default", "_default", "postrb", 0, 200, `{"phase":"post-rollback"}`, 0)

		// Step 4: restart go-dcp; it must NOT crash on SeqNo > currentSeqNo and must NOT
		// drop new-branch documents (verifying rollback recovery without SetCatchup data loss).
		cfg2 := env.baseConfig(srcBucket, groupName)
		cfg2.Metadata = config.Metadata{
			Type:   config.MetadataTypeCouchbase,
			Config: map[string]string{config.CouchbaseMetadataBucketConfig: metaBucket},
		}
		cfg2.Checkpoint.Type = config.CheckpointTypeAuto

		tr2 := newEventTracker()
		dcp2, done2 := startDcpAsync(t, cfg2, tr2.listener)
		waitDcpReady(t, dcp2, 30*time.Second)
		waitForCondition(t, 45*time.Second, "post-rollback new-branch docs delivered", func() bool {
			return tr2.hasAllMutationsWithPrefix("postrb", 0, 200) &&
				tr2.hasAllMutationsWithPrefix("pre", 0, 200)
		})

		dcp2.Close()
		<-done2
	})

	t.Run("bucket flush resets mismatched BucketUUID checkpoints without losing post-flush docs", func(t *testing.T) {
		srcBucket := "dcp-it-rb-flush"
		env.createBucket(t, srcBucket, "couchbase", 100, 0)
		writer := env.connectKVClient(t, srcBucket)
		const groupName = "it-rb-flush"

		writeDocsWithOptions(t, writer, "_default", "_default", "beforeflush", 0, 200, `{"v":1}`, 0)

		cfg1 := env.baseConfig(srcBucket, groupName)
		cfg1.Metadata = config.Metadata{
			Type:   config.MetadataTypeCouchbase,
			Config: map[string]string{config.CouchbaseMetadataBucketConfig: metaBucket},
		}
		cfg1.Checkpoint.Type = config.CheckpointTypeAuto

		tr1 := newEventTracker()
		dcp1, done1 := startDcpAsync(t, cfg1, tr1.listener)
		waitDcpReady(t, dcp1, 30*time.Second)
		waitForCondition(t, 30*time.Second, "before-flush docs consumed", func() bool {
			return tr1.hasAllMutationsWithPrefix("beforeflush", 0, 200)
		})
		dcp1.Commit()
		dcp1.Close()
		<-done1

		// Flush bucket -> generates a brand-new BucketUUID and resets seqNos to 0.
		env.flushBucket(t, srcBucket)

		// Write fresh post-flush documents.
		writerAfter := env.connectKVClient(t, srcBucket)
		writeDocsWithOptions(t, writerAfter, "_default", "_default", "afterflush", 0, 200, `{"v":2}`, 0)

		// Restart with the exact same group & metadata; BucketUUID mismatch must reset cleanly.
		cfg2 := env.baseConfig(srcBucket, groupName)
		cfg2.Metadata = config.Metadata{
			Type:   config.MetadataTypeCouchbase,
			Config: map[string]string{config.CouchbaseMetadataBucketConfig: metaBucket},
		}
		cfg2.Checkpoint.Type = config.CheckpointTypeAuto

		tr2 := newEventTracker()
		dcp2, done2 := startDcpAsync(t, cfg2, tr2.listener)
		waitDcpReady(t, dcp2, 30*time.Second)
		waitForCondition(t, 45*time.Second, "all 200 post-flush docs delivered", func() bool {
			return tr2.hasAllMutationsWithPrefix("afterflush", 0, 200)
		})

		dcp2.Close()
		<-done2
	})

	t.Run("rollbackToZeroWhenCorrupted replays all vBuckets and repairs storage without loop", func(t *testing.T) {
		srcBucket := "dcp-it-rb-zero"
		env.createBucket(t, srcBucket, "couchbase", 100, 0)
		writer := env.connectKVClient(t, srcBucket)
		const groupName = "it-rb-zero"

		writeDocsWithOptions(t, writer, "_default", "_default", "rbz", 0, 200, `{"v":1}`, 0)

		makeCfg := func(rollbackToZero bool) *config.Dcp {
			cfg := env.baseConfig(srcBucket, groupName)
			cfg.Metadata = config.Metadata{
				Type:   config.MetadataTypeCouchbase,
				Config: map[string]string{config.CouchbaseMetadataBucketConfig: metaBucket},
			}
			cfg.Checkpoint.Type = config.CheckpointTypeAuto
			cfg.Checkpoint.AutoReset = "latest"
			cfg.Checkpoint.RollbackToZeroWhenCorrupted = rollbackToZero
			return cfg
		}

		// Phase 1: consume and persist valid checkpoints (with autoReset=earliest on initial load).
		cfg1 := makeCfg(false)
		cfg1.Checkpoint.AutoReset = "earliest"
		tr1 := newEventTracker()
		dcp1, done1 := startDcpAsync(t, cfg1, tr1.listener)
		waitDcpReady(t, dcp1, 30*time.Second)
		waitForCondition(t, 30*time.Second, "initial 200 docs consumed", func() bool {
			return tr1.hasAllMutationsWithPrefix("rbz", 0, 200)
		})
		dcp1.Commit()
		dcp1.Close()
		<-done1

		// Corrupt only the first 16 vBuckets (leaving the rest valid).
		bucketUUID := getBucketUUIDViaAgent(t, writer)
		overwriteCheckpointsForRollback(t, metaClient, groupName, bucketUUID, 16, 500)

		// Phase 2: restart with RollbackToZeroWhenCorrupted=true + AutoReset=latest;
		// ALL 200 docs across all vBuckets must replay from zero and repair storage.
		tr2 := newEventTracker()
		dcp2, done2 := startDcpAsync(t, makeCfg(true), tr2.listener)
		waitDcpReady(t, dcp2, 30*time.Second)
		waitForCondition(t, 45*time.Second, "all 200 docs replayed from zero after corruption", func() bool {
			return tr2.hasAllMutationsWithPrefix("rbz", 0, 200)
		})
		dcp2.Commit()
		dcp2.Close()
		<-done2

		// Phase 3: write 50 new docs and restart again; repaired checkpoints must NOT
		// trigger another rollback loop or replay phase-1 docs.
		writeDocsWithOptions(t, writer, "_default", "_default", "afterrepair", 0, 50, `{"v":2}`, 0)

		tr3 := newEventTracker()
		dcp3, done3 := startDcpAsync(t, makeCfg(true), tr3.listener)
		waitDcpReady(t, dcp3, 30*time.Second)
		waitForCondition(t, 45*time.Second, "only 50 post-repair docs delivered", func() bool {
			return tr3.hasAllMutationsWithPrefix("afterrepair", 0, 50)
		})
		dcp3.Close()
		<-done3

		snap3 := tr3.snapshotMutationKeys()
		for k := range snap3 {
			if strings.HasPrefix(k, "rbz-") {
				t.Fatalf("unexpected rollback loop replayed %q after checkpoints were repaired", k)
			}
		}
	})
}

func setNodeRecoveryType(env *clusterEnv, targetOTPNode, recoveryType string) (int, string, error) {
	resp, err := env.doREST(
		http.MethodPost,
		"/controller/setRecoveryType",
		"application/x-www-form-urlencoded",
		url.Values{"otpNode": {targetOTPNode}, "recoveryType": {recoveryType}}.Encode(),
	)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b), nil
}

func recoverAndRebalanceCluster(t *testing.T, env *clusterEnv, targetOTPNode string) {
	t.Helper()

	env.waitRebalanceIdle(t, 2*time.Minute)

	// Set recovery type when target node is failed over; try delta first, then fall back to full.
	pd := env.getPoolsDefault(t)
	needsRecovery := false
	for _, n := range pd.Nodes {
		if n.OTPNode == targetOTPNode && n.ClusterMembership == "inactiveFailed" {
			needsRecovery = true
			break
		}
	}
	if needsRecovery {
		status, body, err := setNodeRecoveryType(env, targetOTPNode, "delta")
		if err != nil || status < 200 || status >= 300 {
			status2, body2, err2 := setNodeRecoveryType(env, targetOTPNode, "full")
			if err2 != nil || status2 < 200 || status2 >= 300 {
				t.Fatalf(
					"setRecoveryType failed for %s: delta=(status=%d err=%v body=%s), full=(status=%d err=%v body=%s)",
					targetOTPNode, status, err, body, status2, err2, body2,
				)
			}
		}
	}

	var lastErr string
	rebalanceDeadline := time.Now().Add(30 * time.Second)
	for {
		pdNow, err := env.tryGetPoolsDefault()
		if err != nil {
			lastErr = err.Error()
		} else {
			known := make([]string, 0, len(pdNow.Nodes))
			for _, n := range pdNow.Nodes {
				known = append(known, n.OTPNode)
			}
			form := url.Values{
				"knownNodes":   {strings.Join(known, ",")},
				"ejectedNodes": {""},
			}
			resp, postErr := env.doREST(
				http.MethodPost,
				"/controller/rebalance",
				"application/x-www-form-urlencoded",
				form.Encode(),
			)
			if postErr != nil {
				lastErr = postErr.Error()
			} else {
				b, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode >= 200 && resp.StatusCode < 300 {
					break
				}
				lastErr = fmt.Sprintf("status=%d body=%s", resp.StatusCode, string(b))
			}
		}

		if time.Now().After(rebalanceDeadline) {
			t.Fatalf("POST /controller/rebalance failed after retries: %s", lastErr)
		}
		time.Sleep(500 * time.Millisecond)
	}

	env.waitClusterActiveAndHealthy(t, 3*time.Minute)
}

func countActiveKVNodes(pd cbPoolsDefault) int {
	count := 0
	for _, n := range pd.Nodes {
		if n.ClusterMembership == "active" && (len(n.Services) == 0 || slices.Contains(n.Services, "kv")) {
			count++
		}
	}
	return count
}

func waitClientKVServerCount(t *testing.T, client couchbase.Client, wantServers int, timeout time.Duration) {
	t.Helper()
	waitForCondition(t, timeout, fmt.Sprintf("KV client cluster map converged to %d servers", wantServers), func() bool {
		if client == nil {
			return false
		}
		snap, err := client.GetAgentConfigSnapshot()
		if err != nil || snap == nil {
			return false
		}
		numServers, err := snap.NumServers()
		return err == nil && numServers == wantServers
	})
}

func formatSnapshotSummary(snap *gocbcore.ConfigSnapshot) string {
	if snap == nil {
		return "nil"
	}
	servers, err := snap.NumServers()
	if err != nil {
		return fmt.Sprintf("rev=%d,err=%v", snap.RevID(), err)
	}
	return fmt.Sprintf("servers=%d,rev=%d", servers, snap.RevID())
}

func formatMissingDiag(
	writer couchbase.Client,
	connector godcp.Dcp,
	tr *eventTracker,
	prefix string,
	start, count int,
) func() string {
	return func() string {
		missing := tr.missingMutations(prefix, start, count)
		sample := missing
		if len(sample) > 5 {
			sample = sample[:5]
		}
		var snap *gocbcore.ConfigSnapshot
		if writer != nil && writer.GetAgent() != nil {
			snap, _ = writer.GetAgent().ConfigSnapshot()
		}
		var dcpSnap *gocbcore.ConfigSnapshot
		if connector != nil && connector.GetClient() != nil {
			dcpSnap, _ = connector.GetClient().GetDcpAgentConfigSnapshot()
		}
		formatted := make([]string, 0, len(sample))
		for idx, k := range sample {
			entry := k
			if snap != nil {
				if vb, err := snap.KeyToVbucket([]byte(k)); err == nil {
					entry = fmt.Sprintf("%s(vb=%d)", k, vb)
				}
			}
			if idx == 0 && writer != nil && writer.GetAgent() != nil {
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				_, getErr := couchbase.Get(ctx, writer.GetAgent(), "_default", "_default", []byte(k))
				cancel()
				if getErr == nil {
					entry += "[kv=ok]"
				} else {
					entry += fmt.Sprintf("[kv=%v]", getErr)
				}
			}
			formatted = append(formatted, entry)
		}
		return fmt.Sprintf(
			"missing %d/%d docs, writer=(%s), dcp=(%s), sample=%v",
			len(missing),
			count,
			formatSnapshotSummary(snap),
			formatSnapshotSummary(dcpSnap),
			formatted,
		)
	}
}

func TestIntegration_CouchbaseFailover_NoDataLoss(t *testing.T) {
	env := getClusterEnv(t)

	pd := env.getPoolsDefault(t)
	if len(pd.Nodes) < 2 {
		t.Skipf("requires multi-node Couchbase cluster (>=2 nodes), found %d", len(pd.Nodes))
	}

	// Pick a non-master node (not matching our primary REST host) to fail over.
	primaryHost := strings.Split(env.hosts[0], ":")[0]
	var targetNode cbNodeInfo
	for _, n := range pd.Nodes {
		if !strings.Contains(n.Hostname, primaryHost) {
			targetNode = n
			break
		}
	}
	if targetNode.OTPNode == "" {
		targetNode = pd.Nodes[len(pd.Nodes)-1]
	}

	runFailoverMode := func(t *testing.T, mode, endpoint string) {
		t.Helper()
		env.waitClusterActiveAndHealthy(t, 30*time.Second)

		srcBucket := "dcp-it-fo-" + mode
		metaBucket := "dcp-it-fo-meta-" + mode
		env.createBucket(t, srcBucket, "couchbase", 100, 1)
		env.createBucket(t, metaBucket, "couchbase", 100, 1)

		// Registered after createBucket so LIFO cleanup recovers the cluster
		// before bucket deletion and before the next subtest starts.
		t.Cleanup(func() {
			pdNow, err := env.tryGetPoolsDefault()
			if err != nil {
				return
			}
			for _, n := range pdNow.Nodes {
				if n.Status != "healthy" || n.ClusterMembership != "active" {
					recoverAndRebalanceCluster(t, env, targetNode.OTPNode)
					return
				}
			}
		})

		writer := env.connectKVClient(t, srcBucket)
		cfg := env.baseConfig(srcBucket, "it-failover-"+mode)
		cfg.Metadata = config.Metadata{
			Type:   config.MetadataTypeCouchbase,
			Config: map[string]string{config.CouchbaseMetadataBucketConfig: metaBucket},
		}
		// Enable RollbackMitigation to verify live ObserveVb + failover recovery without panics or deadlocks.
		cfg.RollbackMitigation = config.RollbackMitigation{
			Disabled:            false,
			Interval:            500 * time.Millisecond,
			ConfigWatchInterval: 2 * time.Second,
		}
		cfg.Checkpoint.Type = config.CheckpointTypeAuto

		tr := newEventTracker()
		connector, done := startDcpAsync(t, cfg, tr.listener)
		var closeOnce sync.Once
		closeConnector := func() {
			closeOnce.Do(func() {
				connector.Close()
				<-done
			})
		}
		t.Cleanup(closeConnector)
		waitDcpReady(t, connector, 30*time.Second)

		// Wave 1: pre-failover writes.
		writeDocsWithOptions(t, writer, "_default", "_default", "fo-"+mode, 0, 250, `{"wave":1}`, 0)
		waitForConditionWithDiag(t, 90*time.Second, "wave 1 consumed before failover", func() bool {
			return tr.hasAllMutationsWithPrefix("fo-"+mode, 0, 250)
		}, formatMissingDiag(writer, connector, tr, "fo-"+mode, 0, 250))

		// Trigger real Couchbase failover of targetNode and wait until failover completes.
		env.mustREST(t, http.MethodPost, endpoint, url.Values{"otpNode": {targetNode.OTPNode}})
		env.waitNodeFailedOver(t, targetNode.OTPNode, 150*time.Second)

		// Wait until the KV writer's cluster map drops targetNode before writing wave 2.
		// On Couchbase 5.x, a hard-failed-over node can still accept KV sets for its old
		// active vBuckets for ~1s before tearing down the bucket; writing via a stale
		// 3-node config silently loses those writes on the ejected node.
		degradedKVNodes := countActiveKVNodes(env.getPoolsDefault(t))
		waitClientKVServerCount(t, writer, degradedKVNodes, 30*time.Second)

		// Wave 2: writes immediately after failover while cluster is degraded.
		writeDocsWithOptions(t, writer, "_default", "_default", "fo-"+mode, 250, 250, `{"wave":2}`, 0)
		waitForConditionWithDiag(t, 120*time.Second, "wave 2 consumed during degraded failover state", func() bool {
			return tr.hasAllMutationsWithPrefix("fo-"+mode, 0, 500)
		}, formatMissingDiag(writer, connector, tr, "fo-"+mode, 0, 500))

		// Recover failed-over node and rebalance cluster back to full 3-node topology.
		recoverAndRebalanceCluster(t, env, targetNode.OTPNode)
		recoveredKVNodes := countActiveKVNodes(env.getPoolsDefault(t))
		waitClientKVServerCount(t, writer, recoveredKVNodes, 30*time.Second)

		// Wave 3: writes after node recovery and rebalance.
		writeDocsWithOptions(t, writer, "_default", "_default", "fo-"+mode, 500, 250, `{"wave":3}`, 0)
		waitForConditionWithDiag(t, 120*time.Second, "all 750 docs consumed across failover and recovery", func() bool {
			return tr.hasAllMutationsWithPrefix("fo-"+mode, 0, 750)
		}, formatMissingDiag(writer, connector, tr, "fo-"+mode, 0, 750))

		closeConnector()

		if missing := tr.missingMutations("fo-"+mode, 0, 750); len(missing) > 0 {
			t.Fatalf("%s failover lost %d docs (first: %s)", mode, len(missing), missing[0])
		}
	}

	t.Run("hard failover and recovery", func(t *testing.T) {
		runFailoverMode(t, "hard", "/controller/failOver")
	})

	t.Run("graceful failover and recovery", func(t *testing.T) {
		runFailoverMode(t, "graceful", "/controller/startGracefulFailover")
	})
}
