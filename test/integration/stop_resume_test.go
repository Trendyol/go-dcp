package integration

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
)

func TestIntegration_StopResume_NoDataLoss(t *testing.T) {
	env := getClusterEnv(t)

	metaBucket := "dcp-it-sr-meta"
	env.createBucket(t, metaBucket, "couchbase", 100, 0)

	t.Run("couchbase metadata", func(t *testing.T) {
		srcBucket := "dcp-it-sr-cb"
		env.createBucket(t, srcBucket, "couchbase", 100, 0)
		metaCfg := config.Metadata{
			Type: config.MetadataTypeCouchbase,
			Config: map[string]string{
				config.CouchbaseMetadataBucketConfig: metaBucket,
			},
		}
		runStopResumeScenario(t, env, srcBucket, "it-stop-resume-cb", metaCfg)
	})

	t.Run("file metadata", func(t *testing.T) {
		srcBucket := "dcp-it-sr-file"
		env.createBucket(t, srcBucket, "couchbase", 100, 0)
		cpFile := filepath.Join(t.TempDir(), "checkpoint.json")
		metaCfg := config.Metadata{
			Type: config.MetadataTypeFile,
			Config: map[string]string{
				config.FileMetadataFileNameConfig: cpFile,
			},
		}
		runStopResumeScenario(t, env, srcBucket, "it-stop-resume-file", metaCfg)
	})
}

func runStopResumeScenario(t *testing.T, env *clusterEnv, srcBucket, groupName string, metaCfg config.Metadata) {
	t.Helper()
	writer := env.connectKVClient(t, srcBucket)

	const phase1Count = 400
	const phase2NewCount = 400
	const phase2UpdateCount = 80
	const phase2DeleteCount = 40

	// Phase 1: write initial batch, consume completely, commit, and gracefully close.
	p1Keys := writeDocsWithOptions(t, writer, "_default", "_default", "p1", 0, phase1Count, `{"v":1}`, 0)

	cfg1 := env.baseConfig(srcBucket, groupName)
	cfg1.Metadata = metaCfg
	cfg1.Checkpoint.Type = config.CheckpointTypeAuto
	cfg1.Checkpoint.Interval = 500 * time.Millisecond

	tracker1 := newEventTracker()
	dcp1, done1 := startDcpAsync(t, cfg1, tracker1.listener)
	waitDcpReady(t, dcp1, 30*time.Second)

	waitForCondition(t, 45*time.Second, "phase 1 mutations consumed", func() bool {
		return tracker1.hasAllMutationsWithPrefix("p1", 0, phase1Count)
	})

	dcp1.Commit()
	dcp1.Close()
	<-done1

	// Phase 2: while consumer is offline, insert new docs, update subset, and delete subset.
	writeDocsWithOptions(t, writer, "_default", "_default", "p2", 0, phase2NewCount, `{"v":1}`, 0)
	writeDocsWithOptions(t, writer, "_default", "_default", "p1", 0, phase2UpdateCount, `{"v":2}`, 0)
	deletedKeys := p1Keys[phase2UpdateCount : phase2UpdateCount+phase2DeleteCount]
	deleteDocs(t, writer, "_default", "_default", deletedKeys)

	// Phase 3: resume consumer with identical group & metadata and verify zero data loss.
	cfg2 := env.baseConfig(srcBucket, groupName)
	cfg2.Metadata = metaCfg
	cfg2.Checkpoint.Type = config.CheckpointTypeAuto
	cfg2.Checkpoint.Interval = 500 * time.Millisecond

	tracker2 := newEventTracker()
	dcp2, done2 := startDcpAsync(t, cfg2, tracker2.listener)
	waitDcpReady(t, dcp2, 30*time.Second)

	waitForCondition(t, 45*time.Second, "phase 2 new mutations, updates, and deletions resumed", func() bool {
		return tracker2.hasAllMutationsWithPrefix("p2", 0, phase2NewCount) &&
			tracker2.hasAllMutationsWithPayload("p1", 0, phase2UpdateCount, `{"v":2}`) &&
			tracker2.hasAllDeletions(deletedKeys)
	})

	dcp2.Close()
	<-done2

	// Verify checkpoints actually prevented re-streaming unmodified phase-1 keys.
	resumedSnap := tracker2.snapshotMutationKeys()
	replayedUnmodified := 0
	for i := phase2UpdateCount + phase2DeleteCount; i < phase1Count; i++ {
		if _, seen := resumedSnap[p1Keys[i]]; seen {
			replayedUnmodified++
		}
	}
	if replayedUnmodified > 0 {
		t.Fatalf("expected 0 unmodified phase-1 keys replayed after checkpoint resume, got %d", replayedUnmodified)
	}
}
