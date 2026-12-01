package integration

import (
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
)

func triggerClusterRebalance(t *testing.T, env *clusterEnv, ejectedOTPNode string) {
	t.Helper()

	env.waitRebalanceIdle(t, 2*time.Minute)

	var lastErr string
	deadline := time.Now().Add(30 * time.Second)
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
				"ejectedNodes": {ejectedOTPNode},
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
					return
				}
				lastErr = fmt.Sprintf("status=%d body=%s", resp.StatusCode, string(b))
			}
		}

		if time.Now().After(deadline) {
			t.Fatalf("POST /controller/rebalance (eject=%q) failed after retries: %s", ejectedOTPNode, lastErr)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func waitClientReplicaCount(t *testing.T, client couchbase.Client, wantReplicas int, timeout time.Duration) {
	t.Helper()
	waitForCondition(t, timeout, fmt.Sprintf("DCP client config converged to %d replicas", wantReplicas), func() bool {
		if client == nil {
			return false
		}
		snap, err := client.GetDcpAgentConfigSnapshot()
		if err != nil || snap == nil {
			return false
		}
		replicas, err := snap.NumReplicas()
		return err == nil && replicas == wantReplicas
	})
}

func waitDCPServerCount(t *testing.T, client couchbase.Client, wantServers int, timeout time.Duration) {
	t.Helper()
	waitForCondition(t, timeout, fmt.Sprintf("DCP client config converged to %d servers", wantServers), func() bool {
		if client == nil {
			return false
		}
		snap, err := client.GetDcpAgentConfigSnapshot()
		if err != nil || snap == nil {
			return false
		}
		servers, err := snap.NumServers()
		return err == nil && servers == wantServers
	})
}

func doUnauthNodePost(httpClient *http.Client, targetHost, path string, form url.Values) (int, string, error) {
	u := fmt.Sprintf("http://%s%s", targetHost, path)
	req, err := http.NewRequest(http.MethodPost, u, strings.NewReader(form.Encode()))
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := httpClient.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b), nil
}

func isNodeInPoolsDefault(pd cbPoolsDefault, otpNode string) bool {
	for _, n := range pd.Nodes {
		if n.OTPNode == otpNode {
			return true
		}
	}
	return false
}

func rejoinAndRebalanceNode(t *testing.T, env *clusterEnv, primaryIP, targetHost, targetIP, targetOTPNode string) {
	t.Helper()

	env.waitRebalanceIdle(t, 2*time.Minute)

	pd, err := env.tryGetPoolsDefault()
	if err == nil && !isNodeInPoolsDefault(pd, targetOTPNode) {
		// Wait until the ejected node finishes resetting its ns_server state and accepts
		// rename + doJoinCluster (matching scripts/create_cluster.sh across Couchbase 5.x-7.x).
		var lastErr string
		joinDeadline := time.Now().Add(90 * time.Second)
		joined := false
		for time.Now().Before(joinDeadline) {
			if pdNow, pdErr := env.tryGetPoolsDefault(); pdErr == nil && isNodeInPoolsDefault(pdNow, targetOTPNode) {
				joined = true
				break
			}

			probeResp, probeErr := env.http.Get(fmt.Sprintf("http://%s/pools", targetHost))
			if probeErr != nil {
				lastErr = probeErr.Error()
				time.Sleep(time.Second)
				continue
			}
			_, _ = io.Copy(io.Discard, probeResp.Body)
			_ = probeResp.Body.Close()
			if probeResp.StatusCode != http.StatusOK {
				lastErr = fmt.Sprintf("GET /pools status=%d", probeResp.StatusCode)
				time.Sleep(time.Second)
				continue
			}

			renameStatus, renameBody, renameErr := doUnauthNodePost(
				env.http, targetHost, "/node/controller/rename",
				url.Values{"hostname": {targetIP}},
			)
			if renameErr != nil || (renameStatus < 200 || renameStatus >= 300) {
				lastErr = fmt.Sprintf("rename status=%d err=%v body=%s", renameStatus, renameErr, renameBody)
				time.Sleep(time.Second)
				continue
			}

			joinStatus, joinBody, joinErr := doUnauthNodePost(
				env.http, targetHost, "/node/controller/doJoinCluster",
				url.Values{
					"hostname": {primaryIP},
					"user":     {env.username},
					"password": {env.password},
					"services": {"kv"},
				},
			)
			if joinErr == nil && joinStatus >= 200 && joinStatus < 300 {
				joined = true
				break
			}
			lastErr = fmt.Sprintf("doJoinCluster status=%d err=%v body=%s", joinStatus, joinErr, joinBody)
			time.Sleep(time.Second)
		}
		if !joined {
			t.Fatalf("failed to rejoin ejected node %s (%s) to %s: %s", targetOTPNode, targetHost, primaryIP, lastErr)
		}
	}

	triggerClusterRebalance(t, env, "")
	env.waitClusterActiveAndHealthy(t, 3*time.Minute)
}

func TestIntegration_CouchbaseTopologyChanges_NoDataLoss(t *testing.T) {
	env := getClusterEnv(t)

	pd := env.getPoolsDefault(t)
	if len(pd.Nodes) < 3 {
		t.Skipf("requires >=3-node Couchbase cluster, found %d", len(pd.Nodes))
	}

	primaryHost := env.hosts[0]
	primaryIP := strings.Split(primaryHost, ":")[0]
	var targetNode cbNodeInfo
	for _, n := range pd.Nodes {
		if !strings.Contains(n.Hostname, primaryIP) {
			targetNode = n
			break
		}
	}
	if targetNode.OTPNode == "" {
		targetNode = pd.Nodes[len(pd.Nodes)-1]
	}
	targetHost := targetNode.Hostname
	if !strings.Contains(targetHost, ":") {
		targetHost += ":8091"
	}
	targetIP := strings.Split(targetHost, ":")[0]

	t.Run("replica_count_change_1_to_0_to_1", func(t *testing.T) {
		env.waitClusterActiveAndHealthy(t, 30*time.Second)

		srcBucket := "dcp-it-topo-rep"
		metaBucket := "dcp-it-topo-rep-meta"
		env.createBucket(t, srcBucket, "couchbase", 100, 1)
		env.createBucket(t, metaBucket, "couchbase", 100, 1)

		writer := env.connectKVClient(t, srcBucket)
		cfg := env.baseConfig(srcBucket, "it-topo-replicas")
		cfg.Metadata = config.Metadata{
			Type:   config.MetadataTypeCouchbase,
			Config: map[string]string{config.CouchbaseMetadataBucketConfig: metaBucket},
		}
		cfg.RollbackMitigation = config.RollbackMitigation{
			Disabled:            false,
			Interval:            500 * time.Millisecond,
			ConfigWatchInterval: time.Second,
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

		// Wave 1: initial replicas=1.
		writeDocsWithOptions(t, writer, "_default", "_default", "topo-rep", 0, 200, `{"replicas":1}`, 0)
		waitForConditionWithDiag(t, 90*time.Second, "wave 1 consumed with 1 replica", func() bool {
			return tr.hasAllMutationsWithPrefix("topo-rep", 0, 200)
		}, formatMissingDiag(writer, connector, tr, "topo-rep", 0, 200))

		// Update bucket replicas 1 -> 0 and rebalance.
		env.mustREST(t, http.MethodPost, "/pools/default/buckets/"+url.PathEscape(srcBucket), url.Values{
			"replicaNumber": {"0"},
		})
		triggerClusterRebalance(t, env, "")
		env.waitClusterActiveAndHealthy(t, 3*time.Minute)
		waitClientReplicaCount(t, connector.GetClient(), 0, 30*time.Second)

		// Wave 2: replicas=0.
		writeDocsWithOptions(t, writer, "_default", "_default", "topo-rep", 200, 200, `{"replicas":0}`, 0)
		waitForConditionWithDiag(t, 90*time.Second, "wave 2 consumed after replica reduction 1->0", func() bool {
			return tr.hasAllMutationsWithPrefix("topo-rep", 0, 400)
		}, formatMissingDiag(writer, connector, tr, "topo-rep", 0, 400))

		// Update bucket replicas 0 -> 1 and rebalance.
		env.mustREST(t, http.MethodPost, "/pools/default/buckets/"+url.PathEscape(srcBucket), url.Values{
			"replicaNumber": {"1"},
		})
		triggerClusterRebalance(t, env, "")
		env.waitClusterActiveAndHealthy(t, 3*time.Minute)
		waitClientReplicaCount(t, connector.GetClient(), 1, 30*time.Second)

		// Wave 3: replicas=1 restored.
		writeDocsWithOptions(t, writer, "_default", "_default", "topo-rep", 400, 200, `{"replicas":1}`, 0)
		waitForConditionWithDiag(t, 90*time.Second, "wave 3 consumed after replica increase 0->1", func() bool {
			return tr.hasAllMutationsWithPrefix("topo-rep", 0, 600)
		}, formatMissingDiag(writer, connector, tr, "topo-rep", 0, 600))

		closeConnector()

		if missing := tr.missingMutations("topo-rep", 0, 600); len(missing) > 0 {
			t.Fatalf("replica change lost %d docs (first: %s)", len(missing), missing[0])
		}
	})

	t.Run("remove_node_rebalance_out_and_readd_rebalance_in", func(t *testing.T) {
		env.waitClusterActiveAndHealthy(t, 30*time.Second)
		initialKVNodes := countActiveKVNodes(env.getPoolsDefault(t))

		srcBucket := "dcp-it-topo-node"
		metaBucket := "dcp-it-topo-node-meta"
		env.createBucket(t, srcBucket, "couchbase", 100, 1)
		env.createBucket(t, metaBucket, "couchbase", 100, 1)

		// Registered after createBucket so LIFO cleanup always restores the 3-node cluster
		// before bucket deletion and before any subsequent test starts.
		t.Cleanup(func() {
			pdNow, err := env.tryGetPoolsDefault()
			if err != nil {
				return
			}
			if !isNodeInPoolsDefault(pdNow, targetNode.OTPNode) || countActiveKVNodes(pdNow) < initialKVNodes {
				rejoinAndRebalanceNode(t, env, primaryIP, targetHost, targetIP, targetNode.OTPNode)
				return
			}
			for _, n := range pdNow.Nodes {
				if n.Status != "healthy" || n.ClusterMembership != "active" {
					rejoinAndRebalanceNode(t, env, primaryIP, targetHost, targetIP, targetNode.OTPNode)
					return
				}
			}
		})

		writer := env.connectKVClient(t, srcBucket)
		cfg := env.baseConfig(srcBucket, "it-topo-nodes")
		cfg.Metadata = config.Metadata{
			Type:   config.MetadataTypeCouchbase,
			Config: map[string]string{config.CouchbaseMetadataBucketConfig: metaBucket},
		}
		cfg.RollbackMitigation = config.RollbackMitigation{
			Disabled:            false,
			Interval:            500 * time.Millisecond,
			ConfigWatchInterval: time.Second,
		}
		cfg.HealthCheck = config.HealthCheck{
			Disabled: false,
			Interval: 2 * time.Second,
			Timeout:  10 * time.Second,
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

		// Wave 1: full 3-node cluster.
		writeDocsWithOptions(t, writer, "_default", "_default", "topo-node", 0, 200, `{"nodes":3}`, 0)
		waitForConditionWithDiag(t, 90*time.Second, "wave 1 consumed on 3-node cluster", func() bool {
			return tr.hasAllMutationsWithPrefix("topo-node", 0, 200)
		}, formatMissingDiag(writer, connector, tr, "topo-node", 0, 200))

		// Eject targetNode and rebalance cluster down to 2 nodes.
		triggerClusterRebalance(t, env, targetNode.OTPNode)

		// Probe GetVBucketSeqNos while topology is shrinking to verify retry-with-fresh-snapshot resilience.
		for range 3 {
			if _, err := connector.GetClient().GetVBucketSeqNos(false); err != nil {
				t.Fatalf("GetVBucketSeqNos failed during node removal rebalance: %v", err)
			}
			time.Sleep(500 * time.Millisecond)
		}

		env.waitClusterActiveAndHealthy(t, 3*time.Minute)
		shrunkKVNodes := initialKVNodes - 1
		waitClientKVServerCount(t, writer, shrunkKVNodes, 30*time.Second)
		waitDCPServerCount(t, connector.GetClient(), shrunkKVNodes, 30*time.Second)

		// Wave 2: 2-node cluster after node removal.
		writeDocsWithOptions(t, writer, "_default", "_default", "topo-node", 200, 200, `{"nodes":2}`, 0)
		waitForConditionWithDiag(t, 120*time.Second, "wave 2 consumed on 2-node cluster", func() bool {
			return tr.hasAllMutationsWithPrefix("topo-node", 0, 400)
		}, formatMissingDiag(writer, connector, tr, "topo-node", 0, 400))

		// Re-add ejected node and rebalance cluster back to 3 nodes.
		rejoinAndRebalanceNode(t, env, primaryIP, targetHost, targetIP, targetNode.OTPNode)
		waitClientKVServerCount(t, writer, initialKVNodes, 30*time.Second)
		waitDCPServerCount(t, connector.GetClient(), initialKVNodes, 30*time.Second)

		// Wave 3: restored 3-node cluster after node addition.
		writeDocsWithOptions(t, writer, "_default", "_default", "topo-node", 400, 200, `{"nodes":3}`, 0)
		waitForConditionWithDiag(t, 120*time.Second, "wave 3 consumed after node re-addition", func() bool {
			return tr.hasAllMutationsWithPrefix("topo-node", 0, 600)
		}, formatMissingDiag(writer, connector, tr, "topo-node", 0, 600))

		closeConnector()

		if missing := tr.missingMutations("topo-node", 0, 600); len(missing) > 0 {
			t.Fatalf("node remove/re-add lost %d docs (first: %s)", len(missing), missing[0])
		}
	})
}
