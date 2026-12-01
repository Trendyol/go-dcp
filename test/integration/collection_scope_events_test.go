package integration

import (
	"path/filepath"
	"sync"
	"testing"
	"time"

	godcp "github.com/Trendyol/go-dcp"
	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/models"
)

type liveSystemEventRecorder struct {
	models.EmptySystemEventHandler
	mu          sync.Mutex
	createdCols []models.DcpCollectionCreation
	deletedCols []models.DcpCollectionDeletion
	modCols     []models.DcpCollectionModification
	createdSc   []models.DcpScopeCreation
	deletedSc   []models.DcpScopeDeletion
}

func (r *liveSystemEventRecorder) OnCollectionCreated(ev models.DcpCollectionCreation) {
	r.mu.Lock()
	r.createdCols = append(r.createdCols, ev)
	r.mu.Unlock()
}

func (r *liveSystemEventRecorder) OnCollectionDeleted(ev models.DcpCollectionDeletion) {
	r.mu.Lock()
	r.deletedCols = append(r.deletedCols, ev)
	r.mu.Unlock()
}

func (r *liveSystemEventRecorder) OnCollectionModified(ev models.DcpCollectionModification) {
	r.mu.Lock()
	r.modCols = append(r.modCols, ev)
	r.mu.Unlock()
}

func (r *liveSystemEventRecorder) OnScopeCreated(ev models.DcpScopeCreation) {
	r.mu.Lock()
	r.createdSc = append(r.createdSc, ev)
	r.mu.Unlock()
}

func (r *liveSystemEventRecorder) OnScopeDeleted(ev models.DcpScopeDeletion) {
	r.mu.Lock()
	r.deletedSc = append(r.deletedSc, ev)
	r.mu.Unlock()
}

func (r *liveSystemEventRecorder) countCreatedCol(scope, col string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, ev := range r.createdCols {
		if ev.ScopeName == scope && ev.CollectionName == col {
			n++
		}
	}
	return n
}

func (r *liveSystemEventRecorder) countDeletedCol(scope, col string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, ev := range r.deletedCols {
		if ev.ScopeName == scope && ev.CollectionName == col {
			n++
		}
	}
	return n
}

func (r *liveSystemEventRecorder) countModifiedCol(scope, col string, ttl uint32) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, ev := range r.modCols {
		if ev.ScopeName == scope && ev.CollectionName == col && ev.Ttl == ttl {
			n++
		}
	}
	return n
}

func (r *liveSystemEventRecorder) countCreatedScope(scope string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, ev := range r.createdSc {
		if ev.ScopeName == scope {
			n++
		}
	}
	return n
}

func (r *liveSystemEventRecorder) countDeletedScope(scope string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, ev := range r.deletedSc {
		if ev.ScopeName == scope {
			n++
		}
	}
	return n
}

func TestIntegration_CollectionAndScopeSystemEvents_NoDataLoss(t *testing.T) {
	env := getClusterEnv(t)
	if !env.versionAtLeast(t, 7, 0) {
		t.Skipf("Couchbase %s does not support scopes and collections (requires >= 7.0)", env.serverVersionString(t))
	}

	t.Run("scope wildcard dynamically streams new modified and dropped collections", func(t *testing.T) {
		bucket := "dcp-it-scope-wild"
		env.createBucket(t, bucket, "couchbase", 100, 0)
		const scopeName = "it-dyn-scope"
		env.createScope(t, bucket, scopeName)
		env.createCollection(t, bucket, scopeName, "col-initial")

		writer := env.connectKVClient(t, bucket)

		cfg := env.baseConfig(bucket, "it-scope-wild")
		cfg.ScopeName = scopeName
		cfg.CollectionNames = []string{config.WildcardCollectionName}

		var mu sync.Mutex
		mutScopeCol := make(map[string]string)

		connector, err := godcp.NewDcp(cfg, func(ctx *models.ListenerContext) {
			if ev, ok := ctx.Event.(models.DcpMutation); ok {
				mu.Lock()
				mutScopeCol[string(ev.Key)] = ev.ScopeName + "." + ev.CollectionName
				mu.Unlock()
			}
			ctx.Ack()
		})
		if err != nil {
			t.Fatalf("NewDcp failed: %v", err)
		}

		sysRec := &liveSystemEventRecorder{}
		connector.SetSystemEventHandler(sysRec)

		done := make(chan struct{})
		go func() {
			defer close(done)
			connector.Start()
		}()
		waitDcpReady(t, connector, 30*time.Second)

		// 1. Initial collection streams cleanly with resolved ScopeName + CollectionName.
		writeDocsWithOptions(t, writer, scopeName, "col-initial", "init", 0, 40, `{"p":1}`, 0)
		waitForCondition(t, 30*time.Second, "initial collection docs delivered", func() bool {
			mu.Lock()
			defer mu.Unlock()
			return mutScopeCol["init-0"] == scopeName+".col-initial" && mutScopeCol["init-39"] == scopeName+".col-initial"
		})

		// 2. Dynamically create a brand-new collection (with maxTTL=60) while streaming (zero restart).
		env.createCollectionWithTTL(t, bucket, scopeName, "col-dynamic", 60)
		waitForCondition(t, 30*time.Second, "OnCollectionCreated deduplicated callback with TTL=60", func() bool {
			sysRec.mu.Lock()
			defer sysRec.mu.Unlock()
			for _, ev := range sysRec.createdCols {
				if ev.ScopeName == scopeName && ev.CollectionName == "col-dynamic" && ev.Ttl == 60 {
					return true
				}
			}
			return false
		})

		writeDocsWithOptions(t, writer, scopeName, "col-dynamic", "dyn", 0, 50, `{"p":2}`, 0)
		waitForCondition(t, 45*time.Second, "all 50 dynamic collection docs delivered with live name", func() bool {
			mu.Lock()
			defer mu.Unlock()
			for i := range 50 {
				k := "dyn-" + itoa(i)
				if mutScopeCol[k] != scopeName+".col-dynamic" {
					return false
				}
			}
			return true
		})

		// 3. Drop col-dynamic and confirm deduplicated callback + col-initial keeps streaming.
		env.deleteCollection(t, bucket, scopeName, "col-dynamic")
		waitForCondition(t, 30*time.Second, "OnCollectionDeleted deduplicated callback", func() bool {
			return sysRec.countDeletedCol(scopeName, "col-dynamic") == 1
		})

		writeDocsWithOptions(t, writer, scopeName, "col-initial", "afterdrop", 0, 30, `{"p":3}`, 0)
		waitForCondition(t, 30*time.Second, "col-initial continues after sibling drop", func() bool {
			mu.Lock()
			defer mu.Unlock()
			return mutScopeCol["afterdrop-0"] == scopeName+".col-initial" &&
				mutScopeCol["afterdrop-29"] == scopeName+".col-initial"
		})

		connector.Close()
		<-done

		if got := sysRec.countCreatedCol(scopeName, "col-dynamic"); got != 1 {
			t.Fatalf("expected exactly 1 deduplicated OnCollectionCreated, got %d", got)
		}
		if got := sysRec.countDeletedCol(scopeName, "col-dynamic"); got != 1 {
			t.Fatalf("expected exactly 1 deduplicated OnCollectionDeleted, got %d", got)
		}
	})

	t.Run("bucket wildcard dynamically streams new scopes and collections", func(t *testing.T) {
		bucket := "dcp-it-bucket-wild"
		env.createBucket(t, bucket, "couchbase", 100, 0)
		writer := env.connectKVClient(t, bucket)

		cfg := env.baseConfig(bucket, "it-bucket-wild")
		cfg.ScopeName = config.WildcardScopeName
		cfg.CollectionNames = []string{config.WildcardCollectionName}

		var mu sync.Mutex
		mutScopeCol := make(map[string]string)

		connector, err := godcp.NewDcp(cfg, func(ctx *models.ListenerContext) {
			if ev, ok := ctx.Event.(models.DcpMutation); ok {
				mu.Lock()
				mutScopeCol[string(ev.Key)] = ev.ScopeName + "." + ev.CollectionName
				mu.Unlock()
			}
			ctx.Ack()
		})
		if err != nil {
			t.Fatalf("NewDcp failed: %v", err)
		}

		sysRec := &liveSystemEventRecorder{}
		connector.SetSystemEventHandler(sysRec)

		done := make(chan struct{})
		go func() {
			defer close(done)
			connector.Start()
		}()
		waitDcpReady(t, connector, 30*time.Second)

		const newScope = "it-new-scope"
		env.createScope(t, bucket, newScope)
		waitForCondition(t, 30*time.Second, "OnScopeCreated deduplicated callback", func() bool {
			return sysRec.countCreatedScope(newScope) == 1
		})

		env.createCollection(t, bucket, newScope, "orders")
		waitForCondition(t, 30*time.Second, "OnCollectionCreated in new scope", func() bool {
			return sysRec.countCreatedCol(newScope, "orders") == 1
		})

		writeDocsWithOptions(t, writer, newScope, "orders", "ord", 0, 40, `{"ok":true}`, 0)
		waitForCondition(t, 45*time.Second, "all 40 docs in new scope delivered", func() bool {
			mu.Lock()
			defer mu.Unlock()
			for i := range 40 {
				if mutScopeCol["ord-"+itoa(i)] != newScope+".orders" {
					return false
				}
			}
			return true
		})

		env.deleteScope(t, bucket, newScope)
		waitForCondition(t, 30*time.Second, "OnScopeDeleted deduplicated callback", func() bool {
			return sysRec.countDeletedScope(newScope) == 1
		})

		// Default scope/collection remains completely healthy.
		writeDocsWithOptions(t, writer, "_default", "_default", "def", 0, 20, `{"ok":true}`, 0)
		waitForCondition(t, 30*time.Second, "default collection continues after scope delete", func() bool {
			mu.Lock()
			defer mu.Unlock()
			return mutScopeCol["def-0"] == "_default._default" && mutScopeCol["def-19"] == "_default._default"
		})

		connector.Close()
		<-done
	})

	t.Run("explicit collection filter survives partial drop rebalance and exits cleanly on full drop", func(t *testing.T) {
		bucket := "dcp-it-col-drop"
		env.createBucket(t, bucket, "couchbase", 100, 0)
		const scopeName = "it-drop-scope"
		env.createScope(t, bucket, scopeName)
		env.createCollection(t, bucket, scopeName, "col-a")
		env.createCollection(t, bucket, scopeName, "col-b")

		writer := env.connectKVClient(t, bucket)
		port := getFreePort(t)

		cfg := env.baseConfig(bucket, "it-explicit-drop")
		cfg.API = config.API{Disabled: false, Port: port}
		cfg.ScopeName = scopeName
		cfg.CollectionNames = []string{"col-a", "col-b"}
		cfg.Dcp.Group.Membership.RebalanceDelay = time.Second

		tr := newEventTracker()
		connector, err := godcp.NewDcp(cfg, tr.listener)
		if err != nil {
			t.Fatalf("NewDcp failed: %v", err)
		}
		sysRec := &liveSystemEventRecorder{}
		connector.SetSystemEventHandler(sysRec)

		done := make(chan struct{})
		go func() {
			defer close(done)
			connector.Start()
		}()
		waitDcpReady(t, connector, 30*time.Second)

		writeDocsWithOptions(t, writer, scopeName, "col-a", "ca", 0, 30, `{"c":"a"}`, 0)
		writeDocsWithOptions(t, writer, scopeName, "col-b", "cb", 0, 30, `{"c":"b"}`, 0)
		waitForCondition(t, 30*time.Second, "initial col-a and col-b docs delivered", func() bool {
			return tr.hasAllMutationsWithPrefix("ca", 0, 30) && tr.hasAllMutationsWithPrefix("cb", 0, 30)
		})

		// Drop col-b: registry prunes dropped ID so manual rebalance & subsequent col-a writes succeed.
		env.deleteCollection(t, bucket, scopeName, "col-b")
		waitForCondition(t, 30*time.Second, "OnCollectionDeleted for col-b", func() bool {
			return sysRec.countDeletedCol(scopeName, "col-b") == 1
		})

		triggerRebalanceHTTP(t, port)
		time.Sleep(2 * time.Second)

		writeDocsWithOptions(t, writer, scopeName, "col-a", "ca", 30, 30, `{"c":"a2"}`, 0)
		waitForCondition(t, 45*time.Second, "col-a docs delivered after col-b drop and rebalance", func() bool {
			return tr.hasAllMutationsWithPrefix("ca", 0, 60)
		})

		// Drop last remaining subscribed collection (col-a) -> Couchbase emits ErrDCPStreamFilterEmpty;
		// go-dcp must exit cleanly without crash-looping.
		env.deleteCollection(t, bucket, scopeName, "col-a")
		select {
		case <-done:
		case <-time.After(45 * time.Second):
			connector.Close()
			<-done
			t.Fatal("expected go-dcp to exit cleanly when all subscribed collections are dropped (ErrDCPStreamFilterEmpty)")
		}
	})
}

func TestIntegration_OSOBackfill_NoDataLossAndCleanResume(t *testing.T) {
	env := getClusterEnv(t)
	if !env.versionAtLeast(t, 7, 1) {
		t.Skipf("Couchbase %s does not support enable_out_of_order_snapshots=true_with_seqno_advanced (requires >= 7.1)", env.serverVersionString(t))
	}

	bucket := "dcp-it-oso"
	env.createBucket(t, bucket, "couchbase", 100, 0)
	const scopeName = "oso-scope"
	env.createScope(t, bucket, scopeName)
	env.createCollection(t, bucket, scopeName, "col-bulk")
	env.createCollection(t, bucket, scopeName, "col-small")

	writer := env.connectKVClient(t, bucket)

	// Populate a bulk collection alongside a small target collection so initial backfill
	// from seqNo 0 qualifies for OSO backfill even under server-side dcp_oso_backfill=auto.
	writeDocsWithOptions(t, writer, scopeName, "col-bulk", "bulk", 0, 500, `{"kind":"bulk"}`, 0)
	writeDocsWithOptions(t, writer, scopeName, "col-small", "small", 0, 40, `{"kind":"small"}`, 0)
	// Allow KV flusher to persist initial items to disk before opening the DCP stream.
	time.Sleep(2 * time.Second)

	checkpointFile := filepath.Join(t.TempDir(), "oso-checkpoint.json")
	makeCfg := func() *config.Dcp {
		cfg := env.baseConfig(bucket, "it-oso-group")
		cfg.ScopeName = scopeName
		cfg.CollectionNames = []string{"col-small"}
		cfg.Dcp.Config.EnableOSOBackfill = true
		cfg.Metadata = config.Metadata{
			Type: config.MetadataTypeFile,
			Config: map[string]string{
				config.FileMetadataFileNameConfig: checkpointFile,
			},
		}
		cfg.Checkpoint.Type = "manual"
		return cfg
	}

	tr1 := newEventTracker()
	conn1, err := godcp.NewDcp(makeCfg(), tr1.listener)
	if err != nil {
		t.Fatalf("NewDcp (run 1) failed: %v", err)
	}
	done1 := make(chan struct{})
	go func() {
		defer close(done1)
		conn1.Start()
	}()
	waitDcpReady(t, conn1, 30*time.Second)

	waitForCondition(t, 45*time.Second, "all 40 col-small OSO backfill docs delivered", func() bool {
		return tr1.hasAllMutationsWithPrefix("small", 0, 40)
	})

	conn1.Commit()
	conn1.Close()
	select {
	case <-done1:
	case <-time.After(30 * time.Second):
		t.Fatal("conn1 did not shut down cleanly")
	}

	// Resume from persisted post-OSO checkpoint and verify subsequent mutations stream cleanly.
	tr2 := newEventTracker()
	conn2, err := godcp.NewDcp(makeCfg(), tr2.listener)
	if err != nil {
		t.Fatalf("NewDcp (run 2) failed: %v", err)
	}
	done2 := make(chan struct{})
	go func() {
		defer close(done2)
		conn2.Start()
	}()
	waitDcpReady(t, conn2, 30*time.Second)

	writeDocsWithOptions(t, writer, scopeName, "col-small", "small", 40, 20, `{"kind":"small-post"}`, 0)
	waitForCondition(t, 45*time.Second, "all 20 post-OSO docs delivered after resume", func() bool {
		return tr2.hasAllMutationsWithPrefix("small", 40, 20)
	})

	conn2.Close()
	select {
	case <-done2:
	case <-time.After(30 * time.Second):
		t.Fatal("conn2 did not shut down cleanly")
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var digits [20]byte
	i := len(digits)
	for n > 0 {
		i--
		digits[i] = byte('0' + n%10)
		n /= 10
	}
	return string(digits[i:])
}
