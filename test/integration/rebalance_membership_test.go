package integration

import (
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	godcp "github.com/Trendyol/go-dcp"
	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/membership"
	"github.com/Trendyol/go-dcp/models"
)

func unionMissing(trackers []*eventTracker, prefix string, start, count int) []string {
	merged := make(map[string]struct{}, count)
	for _, tr := range trackers {
		for k := range tr.snapshotMutationKeys() {
			merged[k] = struct{}{}
		}
	}
	var missing []string
	for i := range count {
		k := fmt.Sprintf("%s-%d", prefix, start+i)
		if _, ok := merged[k]; !ok {
			missing = append(missing, k)
		}
	}
	return missing
}

func TestIntegration_DynamicMembershipScaleOutAndIn_NoDataLoss(t *testing.T) {
	env := getClusterEnv(t)

	srcBucket := "dcp-it-dyn-src"
	metaBucket := "dcp-it-dyn-meta"
	env.createBucket(t, srcBucket, "couchbase", 100, 0)
	env.createBucket(t, metaBucket, "couchbase", 100, 0)
	writer := env.connectKVClient(t, srcBucket)

	const groupName = "it-dynamic-scale"
	port1 := getFreePort(t)
	port2 := getFreePort(t)

	makeDynCfg := func(port int) *config.Dcp {
		cfg := env.baseConfig(srcBucket, groupName)
		cfg.API = config.API{Disabled: false, Port: port}
		cfg.Metadata = config.Metadata{
			Type:   config.MetadataTypeCouchbase,
			Config: map[string]string{config.CouchbaseMetadataBucketConfig: metaBucket},
		}
		cfg.Checkpoint.Type = config.CheckpointTypeAuto
		cfg.Checkpoint.Interval = 500 * time.Millisecond
		cfg.Dcp.Group.Membership.Type = membership.DynamicMembershipType
		return cfg
	}

	tr1 := newEventTracker()
	dcp1, done1 := startDcpAsync(t, makeDynCfg(port1), tr1.listener)
	putMembershipInfoHTTP(t, port1, 1, 1)
	waitDcpReady(t, dcp1, 30*time.Second)

	// Wave 1: 300 docs on single member (1/1).
	writeDocsWithOptions(t, writer, "_default", "_default", "dyn", 0, 300, `{"wave":1}`, 0)
	waitForCondition(t, 30*time.Second, "wave 1 consumed by member 1", func() bool {
		return tr1.hasAllMutationsWithPrefix("dyn", 0, 300)
	})

	// Scale out to 2 members while writing Wave 2 (300..599) concurrently.
	tr2 := newEventTracker()
	dcp2, done2 := startDcpAsync(t, makeDynCfg(port2), tr2.listener)
	putMembershipInfoHTTP(t, port1, 1, 2)
	putMembershipInfoHTTP(t, port2, 2, 2)
	waitDcpReady(t, dcp2, 30*time.Second)

	writeDocsWithOptions(t, writer, "_default", "_default", "dyn", 300, 300, `{"wave":2}`, 0)
	waitForCondition(t, 45*time.Second, "wave 2 consumed across 2 members", func() bool {
		return len(unionMissing([]*eventTracker{tr1, tr2}, "dyn", 0, 600)) == 0 &&
			len(tr2.snapshotMutationKeys()) > 0
	})

	// Scale back down to 1 member while writing Wave 3 (600..899).
	dcp2.Close()
	<-done2
	putMembershipInfoHTTP(t, port1, 1, 1)

	writeDocsWithOptions(t, writer, "_default", "_default", "dyn", 600, 300, `{"wave":3}`, 0)
	waitForCondition(t, 45*time.Second, "all 900 docs consumed with zero loss", func() bool {
		return len(unionMissing([]*eventTracker{tr1, tr2}, "dyn", 0, 900)) == 0
	})

	dcp1.Close()
	<-done1

	if missing := unionMissing([]*eventTracker{tr1, tr2}, "dyn", 0, 900); len(missing) > 0 {
		t.Fatalf("dynamic membership lost %d docs (first: %s)", len(missing), missing[0])
	}
}

func TestIntegration_CouchbaseMembershipAutoRebalance_NoDataLoss(t *testing.T) {
	env := getClusterEnv(t)

	srcBucket := "dcp-it-cbm-src"
	metaBucket := "dcp-it-cbm-meta"
	env.createBucket(t, srcBucket, "couchbase", 100, 0)
	env.createBucket(t, metaBucket, "couchbase", 100, 0)
	writer := env.connectKVClient(t, srcBucket)

	makeCBMConfig := func(groupName string) *config.Dcp {
		cfg := env.baseConfig(srcBucket, groupName)
		cfg.Metadata = config.Metadata{
			Type:   config.MetadataTypeCouchbase,
			Config: map[string]string{config.CouchbaseMetadataBucketConfig: metaBucket},
		}
		cfg.Checkpoint.Type = config.CheckpointTypeAuto
		cfg.Checkpoint.Interval = 500 * time.Millisecond
		cfg.Dcp.Group.Membership = config.DCPGroupMembership{
			Type:           membership.CouchbaseMembershipType,
			RebalanceDelay: 2 * time.Second,
			Config: map[string]string{
				config.CouchbaseMembershipExpirySecondsConfig:      "10",
				config.CouchbaseMembershipHeartbeatIntervalConfig:  "1s",
				config.CouchbaseMembershipHeartbeatToleranceConfig: "4s",
				config.CouchbaseMembershipMonitorIntervalConfig:    "1s",
				config.CouchbaseMembershipTimeoutConfig:            "10s",
			},
		}
		return cfg
	}

	const groupName = "it-cb-membership"
	trA := newEventTracker()
	dcpA, doneA := startDcpAsync(t, makeCBMConfig(groupName), trA.listener)
	waitDcpReady(t, dcpA, 30*time.Second)

	writeDocsWithOptions(t, writer, "_default", "_default", "cbm", 0, 250, `{"w":1}`, 0)
	waitForCondition(t, 30*time.Second, "wave 1 consumed by member A", func() bool {
		return trA.hasAllMutationsWithPrefix("cbm", 0, 250)
	})

	// Member B joins automatically via Couchbase membership document.
	trB := newEventTracker()
	dcpB, doneB := startDcpAsync(t, makeCBMConfig(groupName), trB.listener)
	waitDcpReady(t, dcpB, 30*time.Second)

	// Allow cluster rebalance to settle across A and B while writing Wave 2.
	time.Sleep(3 * time.Second)
	writeDocsWithOptions(t, writer, "_default", "_default", "cbm", 250, 250, `{"w":2}`, 0)

	waitForCondition(t, 60*time.Second, "wave 2 consumed across A and B", func() bool {
		return len(unionMissing([]*eventTracker{trA, trB}, "cbm", 0, 500)) == 0 &&
			len(trB.snapshotMutationKeys()) > 0
	})

	// Member B departs; Member A automatically detects expiry and re-acquires all vBuckets.
	dcpB.Close()
	<-doneB

	writeDocsWithOptions(t, writer, "_default", "_default", "cbm", 500, 250, `{"w":3}`, 0)
	waitForCondition(t, 90*time.Second, "wave 3 consumed after B departure", func() bool {
		return len(unionMissing([]*eventTracker{trA, trB}, "cbm", 0, 750)) == 0
	})

	dcpA.Close()
	<-doneA

	if missing := unionMissing([]*eventTracker{trA, trB}, "cbm", 0, 750); len(missing) > 0 {
		t.Fatalf("couchbase membership lost %d docs (first: %s)", len(missing), missing[0])
	}
}

func TestIntegration_CouchbaseMembershipWithFileMetadata_NoDataLoss(t *testing.T) {
	env := getClusterEnv(t)

	srcBucket := "dcp-it-cb-file-src"
	env.createBucket(t, srcBucket, "couchbase", 100, 0)
	writer := env.connectKVClient(t, srcBucket)

	// Exercises couchbase membership paired with non-couchbase (file) metadata (verifies metaAgent init fix).
	cfg := env.baseConfig(srcBucket, "it-cb-file")
	cfg.Metadata = config.Metadata{
		Type: config.MetadataTypeFile,
		Config: map[string]string{
			config.FileMetadataFileNameConfig: filepath.Join(t.TempDir(), "cb-file-cp.json"),
		},
	}
	cfg.Dcp.Group.Membership = config.DCPGroupMembership{
		Type:           membership.CouchbaseMembershipType,
		RebalanceDelay: 2 * time.Second,
		Config: map[string]string{
			config.CouchbaseMembershipExpirySecondsConfig:      "15",
			config.CouchbaseMembershipHeartbeatIntervalConfig:  "1s",
			config.CouchbaseMembershipHeartbeatToleranceConfig: "4s",
			config.CouchbaseMembershipMonitorIntervalConfig:    "1s",
			config.CouchbaseMembershipTimeoutConfig:            "10s",
		},
	}

	tr := newEventTracker()
	connector, done := startDcpAsync(t, cfg, tr.listener)
	waitDcpReady(t, connector, 30*time.Second)

	writeDocsWithOptions(t, writer, "_default", "_default", "cbf", 0, 300, `{"ok":true}`, 0)
	waitForCondition(t, 45*time.Second, "all 300 couchbase-membership+file-metadata docs consumed", func() bool {
		return tr.hasAllMutationsWithPrefix("cbf", 0, 300)
	})

	connector.Close()
	<-done
}

func TestIntegration_ManualAPIRebalanceUnderActiveWrites_NoDataLoss(t *testing.T) {
	env := getClusterEnv(t)

	srcBucket := "dcp-it-rebal-src"
	metaBucket := "dcp-it-rebal-meta"
	env.createBucket(t, srcBucket, "couchbase", 100, 0)
	env.createBucket(t, metaBucket, "couchbase", 100, 0)
	writer := env.connectKVClient(t, srcBucket)

	port := getFreePort(t)
	cfg := env.baseConfig(srcBucket, "it-manual-rebalance")
	cfg.API = config.API{Disabled: false, Port: port}
	cfg.Metadata = config.Metadata{
		Type:   config.MetadataTypeCouchbase,
		Config: map[string]string{config.CouchbaseMetadataBucketConfig: metaBucket},
	}
	cfg.Checkpoint.Type = config.CheckpointTypeAuto
	cfg.Checkpoint.Interval = 500 * time.Millisecond
	cfg.Dcp.Group.Membership.RebalanceDelay = 2 * time.Second

	var mu sync.Mutex
	rebalanceStarts := 0
	rebalanceEnds := 0
	handler := &countingEventHandler{
		onRebalanceStart: func() { mu.Lock(); rebalanceStarts++; mu.Unlock() },
		onRebalanceEnd:   func() { mu.Lock(); rebalanceEnds++; mu.Unlock() },
	}

	tr := newEventTracker()
	connector, err := godcp.NewDcp(cfg, tr.listener)
	if err != nil {
		t.Fatalf("NewDcp failed: %v", err)
	}
	connector.SetEventHandler(handler)
	done := make(chan struct{})
	go func() {
		defer close(done)
		connector.Start()
	}()
	waitDcpReady(t, connector, 30*time.Second)

	// Continuously write 500 docs while triggering GET /rebalance mid-stream.
	var writeWg sync.WaitGroup
	writeWg.Add(1)
	go func() {
		defer writeWg.Done()
		for batch := range 5 {
			writeDocsWithOptions(t, writer, "_default", "_default", "rebal", batch*100, 100, `{"rebal":true}`, 0)
			time.Sleep(500 * time.Millisecond)
		}
	}()

	time.Sleep(700 * time.Millisecond)
	triggerRebalanceHTTP(t, port)
	writeWg.Wait()

	waitForCondition(t, 45*time.Second, "all 500 docs delivered and manual rebalance finished", func() bool {
		mu.Lock()
		doneRebal := rebalanceStarts > 0 && rebalanceEnds > 0
		mu.Unlock()
		return doneRebal && tr.hasAllMutationsWithPrefix("rebal", 0, 500)
	})

	connector.Close()
	<-done

	if missing := tr.missingMutations("rebal", 0, 500); len(missing) > 0 {
		t.Fatalf("manual rebalance lost %d docs (first: %s)", len(missing), missing[0])
	}
	mu.Lock()
	starts, ends := rebalanceStarts, rebalanceEnds
	mu.Unlock()
	if starts == 0 || ends == 0 {
		t.Fatalf("expected manual rebalance callbacks invoked, got starts=%d ends=%d", starts, ends)
	}
}

type countingEventHandler struct {
	models.EmptyEventHandler
	onRebalanceStart func()
	onRebalanceEnd   func()
}

func (h *countingEventHandler) BeforeRebalanceStart() {
	if h.onRebalanceStart != nil {
		h.onRebalanceStart()
	}
}

func (h *countingEventHandler) AfterRebalanceEnd() {
	if h.onRebalanceEnd != nil {
		h.onRebalanceEnd()
	}
}
