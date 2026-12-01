package integration

import (
	"context"
	"sync"
	"testing"
	"time"

	godcp "github.com/Trendyol/go-dcp"
	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/models"
)

func TestIntegration_EphemeralBucket_RollbackMitigationAutoDisabled(t *testing.T) {
	env := getClusterEnv(t)

	ephBucket := "dcp-it-ephemeral"
	env.createBucket(t, ephBucket, "ephemeral", 100, 0)
	writer := env.connectKVClient(t, ephBucket)

	cfg := env.baseConfig(ephBucket, "it-ephemeral")
	// Leave RollbackMitigation enabled (default): go-dcp must auto-disable for ephemeral buckets
	// without deadlocking observer.waitRollbackMitigation or mutating caller config.
	cfg.RollbackMitigation.Disabled = false

	tr := newEventTracker()
	connector, done := startDcpAsync(t, cfg, tr.listener)
	waitDcpReady(t, connector, 30*time.Second)

	writeDocsWithOptions(t, writer, "_default", "_default", "eph", 0, 250, `{"ephemeral":true}`, 0)
	waitForCondition(t, 45*time.Second, "all 250 ephemeral docs delivered", func() bool {
		return tr.hasAllMutationsWithPrefix("eph", 0, 250)
	})

	connector.Close()
	<-done

	if cfg.RollbackMitigation.Disabled {
		t.Fatal("go-dcp mutated caller config.RollbackMitigation.Disabled")
	}
}

func TestIntegration_CollectionsDeletionsExpirations_NoDataLoss(t *testing.T) {
	env := getClusterEnv(t)

	srcBucket := "dcp-it-cols-src"
	metaBucket := "dcp-it-cols-meta"
	env.createBucket(t, srcBucket, "couchbase", 100, 0)
	env.createBucket(t, metaBucket, "couchbase", 100, 0)

	supportsCollections := env.versionAtLeast(t, 7, 0)
	supportsExpiryOpcode := env.versionAtLeast(t, 6, 5)

	scopeName := config.DefaultScopeName
	colA := config.DefaultCollectionName
	const colB = "col-b"

	if supportsCollections {
		scopeName = "it-scope"
		colA = "col-a"
		env.createScope(t, srcBucket, scopeName)
		env.createCollection(t, srcBucket, scopeName, colA)
		env.createCollection(t, srcBucket, scopeName, colB)
	}

	writer := env.connectKVClient(t, srcBucket)

	cfg := env.baseConfig(srcBucket, "it-collections")
	cfg.ScopeName = scopeName
	cfg.CollectionNames = []string{colA}
	cfg.Metadata = config.Metadata{
		Type:   config.MetadataTypeCouchbase,
		Config: map[string]string{config.CouchbaseMetadataBucketConfig: metaBucket},
	}
	cfg.Checkpoint.Type = config.CheckpointTypeAuto

	tr := newEventTracker()
	connector, done := startDcpAsync(t, cfg, tr.listener)
	waitDcpReady(t, connector, 30*time.Second)

	// Phase 1: write 200 docs to subscribed col-a (and 100 docs to unsubscribed col-b on >= 7.0).
	// Wait for all col-a mutations to arrive BEFORE deleting any keys, because Couchbase's
	// in-memory checkpoint manager deduplicates SET+DELETE on the same key if DELETE occurs
	// before DCP streams the mutation.
	colAKeys := writeDocsWithOptions(t, writer, scopeName, colA, "cola", 0, 200, `{"col":"a"}`, 0)
	if supportsCollections {
		writeDocsWithOptions(t, writer, scopeName, colB, "colb", 0, 100, `{"col":"b"}`, 0)
	}

	waitForCondition(t, 45*time.Second, "all 200 col-a mutations received", func() bool {
		return tr.hasAllMutationsWithPrefix("cola", 0, 200)
	})

	// Phase 2: delete 50 docs from col-a and verify all 50 arrive as DcpDeletion.
	delKeys := colAKeys[:50]
	deleteDocs(t, writer, scopeName, colA, delKeys)

	waitForCondition(t, 45*time.Second, "all 50 col-a deletions received", func() bool {
		return tr.hasAllDeletions(delKeys)
	})

	// Phase 3: write 20 short-TTL docs (6s TTL so mutations stream before expiry even on busy CI)
	// and trigger lazy expiration via Get once Couchbase's server clock passes the TTL.
	ttlKeys := writeDocsWithOptions(t, writer, scopeName, colA, "ttl", 0, 20, `{"ttl":true}`, 6)

	waitForCondition(t, 45*time.Second, "all 20 col-a ttl mutations received", func() bool {
		return tr.hasAllMutationsWithPrefix("ttl", 0, 20)
	})

	// Trigger lazy expiration via Get once Couchbase's server clock passes the 6s TTL.
	// Couchbase >= 6.5 emits DcpExpiration via UseExpiryOpcode + IncludeDeleteTimes;
	// Couchbase < 6.5 does not have a DCP expiration opcode and emits DcpDeletion instead.
	var lastGetErr error
	expDeadline := time.Now().Add(45 * time.Second)
	for time.Now().Before(expDeadline) {
		allExpired := true
		for _, k := range ttlKeys {
			tr.mu.Lock()
			var expired bool
			if supportsExpiryOpcode {
				expired = tr.expirations[k] > 0
			} else {
				expired = tr.deletions[k] > 0
			}
			tr.mu.Unlock()
			if !expired {
				allExpired = false
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_, lastGetErr = couchbase.Get(ctx, writer.GetAgent(), scopeName, colA, []byte(k))
				cancel()
			}
		}
		if allExpired {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	tr.mu.Lock()
	gotExp := 0
	ttlAsDel := 0
	for _, k := range ttlKeys {
		if tr.expirations[k] > 0 {
			gotExp++
		}
		if tr.deletions[k] > 0 {
			ttlAsDel++
		}
	}
	gotDel := len(tr.deletions)
	tr.mu.Unlock()
	if supportsExpiryOpcode {
		if gotExp != len(ttlKeys) || ttlAsDel != 0 {
			t.Fatalf("expected %d TTL expirations (0 as deletions), got expirations=%d deletions=%d ttlAsDeletion=%d lastGetErr=%v",
				len(ttlKeys), gotExp, gotDel, ttlAsDel, lastGetErr)
		}
	} else {
		if ttlAsDel != len(ttlKeys) || gotExp != 0 {
			t.Fatalf("Couchbase %s (< 6.5): expected %d TTL expirations as deletions (0 as expirations), got expirations=%d ttlAsDeletion=%d lastGetErr=%v",
				env.serverVersionString(t), len(ttlKeys), gotExp, ttlAsDel, lastGetErr)
		}
	}

	connector.Close()
	<-done

	if supportsCollections {
		// Verify zero unsubscribed col-b documents leaked into consumer.
		snap := tr.snapshotMutationKeys()
		for k := range snap {
			if len(k) >= 5 && k[:5] == "colb-" {
				t.Fatalf("unsubscribed collection document %q leaked to consumer", k)
			}
		}
	}
}

func TestIntegration_AsyncBatchingConsumerSameBucketMetadata_NoDataLoss(t *testing.T) {
	env := getClusterEnv(t)

	// Store checkpoints in the SAME bucket as user data so _connector:cbgo:* docs interleave
	// directly with user mutations in the DCP stream, while consumer batches and acks asynchronously.
	bucket := "dcp-it-async-same"
	env.createBucket(t, bucket, "couchbase", 100, 0)
	writer := env.connectKVClient(t, bucket)

	const groupName = "it-async-batch"
	makeCfg := func() *config.Dcp {
		cfg := env.baseConfig(bucket, groupName)
		cfg.Metadata = config.Metadata{
			Type:   config.MetadataTypeCouchbase,
			Config: map[string]string{config.CouchbaseMetadataBucketConfig: bucket},
		}
		cfg.Checkpoint.Type = "manual"
		return cfg
	}

	var mu sync.Mutex
	seen := make(map[string]struct{})
	var metaLeaked int

	runBatchPhase := func(targetTotal int, writeFn func()) {
		var batchMu sync.Mutex
		var pending []*models.ListenerContext
		flushCh := make(chan []*models.ListenerContext, 64)
		stopFlusher := make(chan struct{})
		var flusherWg sync.WaitGroup

		connector, err := godcp.NewDcp(makeCfg(), func(ctx *models.ListenerContext) {
			batchMu.Lock()
			pending = append(pending, ctx)
			if len(pending) >= 40 {
				items := pending
				pending = nil
				batchMu.Unlock()
				flushCh <- items
				return
			}
			batchMu.Unlock()
		})
		if err != nil {
			t.Fatalf("NewDcp failed: %v", err)
		}

		flusherWg.Add(1)
		go func() {
			defer flusherWg.Done()
			flush := func(items []*models.ListenerContext) {
				if len(items) == 0 {
					return
				}
				// Simulate async sink write latency before acking & committing.
				time.Sleep(15 * time.Millisecond)
				for _, item := range items {
					if ev, ok := item.Event.(models.DcpMutation); ok {
						k := string(ev.Key)
						mu.Lock()
						if len(k) >= 11 && k[:11] == "_connector:" {
							metaLeaked++
						} else {
							seen[k] = struct{}{}
						}
						mu.Unlock()
					}
					item.Ack()
				}
				connector.Commit()
			}

			ticker := time.NewTicker(50 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case items := <-flushCh:
					flush(items)
				case <-ticker.C:
					batchMu.Lock()
					items := pending
					pending = nil
					batchMu.Unlock()
					flush(items)
				case <-stopFlusher:
					batchMu.Lock()
					items := pending
					pending = nil
					batchMu.Unlock()
					flush(items)
					return
				}
			}
		}()

		done := make(chan struct{})
		go func() {
			defer close(done)
			connector.Start()
		}()
		waitDcpReady(t, connector, 30*time.Second)

		writeFn()

		waitForCondition(t, 45*time.Second, "async batching consumer caught up", func() bool {
			mu.Lock()
			defer mu.Unlock()
			return len(seen) >= targetTotal
		})

		close(stopFlusher)
		flusherWg.Wait()
		connector.Commit()
		connector.Close()
		<-done
	}

	// Phase 1: 400 docs written & consumed via async batching + same-bucket metadata.
	runBatchPhase(400, func() {
		writeDocsWithOptions(t, writer, "_default", "_default", "ab", 0, 400, `{"async":1}`, 0)
	})

	// Phase 2: 400 more docs written offline + online, resumed from same-bucket checkpoints.
	writeDocsWithOptions(t, writer, "_default", "_default", "ab", 400, 200, `{"async":2}`, 0)
	runBatchPhase(800, func() {
		writeDocsWithOptions(t, writer, "_default", "_default", "ab", 600, 200, `{"async":3}`, 0)
	})

	if metaLeaked > 0 {
		t.Fatalf("%d internal _connector: metadata documents leaked to user consumer", metaLeaked)
	}
	if len(seen) != 800 {
		t.Fatalf("expected 800 unique user docs with zero data loss, got %d", len(seen))
	}
}
