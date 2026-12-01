package couchbase

import (
	"testing"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/models"
	"github.com/couchbase/gocbcore/v10"
)

const (
	testScopeShop      = "shop"
	testScopeAnalytics = "analytics"
	testColOrders      = "orders"
	testColEvents      = "events"
)

func sampleManifest() *gocbcore.Manifest {
	return &gocbcore.Manifest{
		UID: 10,
		Scopes: []gocbcore.ManifestScope{
			{
				UID:  0,
				Name: "_default",
				Collections: []gocbcore.ManifestCollection{
					{UID: 0, Name: "_default"},
				},
			},
			{
				UID:  8,
				Name: testScopeShop,
				Collections: []gocbcore.ManifestCollection{
					{UID: 10, Name: testColOrders, MaxTTL: 60},
					{UID: 11, Name: "items", MaxTTL: 0},
				},
			},
		},
	}
}

func TestCollectionRegistry_InitModesAndErrors(t *testing.T) {
	manifest := sampleManifest()

	t.Run("explicit collections mode", func(t *testing.T) {
		cfg := &config.Dcp{ScopeName: testScopeShop, CollectionNames: []string{testColOrders, "items"}}
		reg, err := NewCollectionRegistry(cfg, manifest, nil)
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		f := reg.ActiveFilter()
		if f.Mode != StreamFilterModeCollections || len(f.CollectionIDs) != 2 || f.CollectionIDs[0] != 10 || f.CollectionIDs[1] != 11 {
			t.Fatalf("unexpected filter: %+v", f)
		}
		if sc, col := reg.ResolveCollection(10); sc != testScopeShop || col != testColOrders {
			t.Fatalf("ResolveCollection(10) = (%q, %q), want (%s, %s)", sc, col, testScopeShop, testColOrders)
		}
	})

	t.Run("scope wildcard mode", func(t *testing.T) {
		cfg := &config.Dcp{ScopeName: testScopeShop, CollectionNames: []string{config.WildcardCollectionName}}
		reg, err := NewCollectionRegistry(cfg, manifest, nil)
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		f := reg.ActiveFilter()
		if f.Mode != StreamFilterModeScope || f.ScopeID != 8 || len(f.CollectionIDs) != 0 {
			t.Fatalf("unexpected scope filter: %+v", f)
		}
		if !reg.HasActiveTargets() || reg.GetMetric().ActiveCollections != 2 {
			t.Fatalf("unexpected scope targets/metric: %+v", reg.GetMetric())
		}
	})

	t.Run("bucket wildcard mode", func(t *testing.T) {
		cfg := &config.Dcp{ScopeName: config.WildcardScopeName}
		cfg.ApplyDefaults()
		reg, err := NewCollectionRegistry(cfg, manifest, nil)
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		f := reg.ActiveFilter()
		if f.Mode != StreamFilterModeBucket || len(f.CollectionIDs) != 0 {
			t.Fatalf("unexpected bucket filter: %+v", f)
		}
		if reg.GetMetric().ActiveCollections != 3 {
			t.Fatalf("expected 3 active collections across bucket, got %d", reg.GetMetric().ActiveCollections)
		}
	})

	t.Run("missing scope or collection returns error", func(t *testing.T) {
		if _, err := NewCollectionRegistry(&config.Dcp{ScopeName: "missing", CollectionNames: []string{"*"}}, manifest, nil); err == nil {
			t.Fatal("expected error for missing scope")
		}
		badColCfg := &config.Dcp{ScopeName: testScopeShop, CollectionNames: []string{"missing"}}
		if _, err := NewCollectionRegistry(badColCfg, manifest, nil); err == nil {
			t.Fatal("expected error for missing collection")
		}
	})

	t.Run("nil manifest fallback preserves pre-7.0 compatibility", func(t *testing.T) {
		reg, err := NewCollectionRegistry(&config.Dcp{ScopeName: "_default"}, nil, nil)
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		if !reg.HasActiveTargets() {
			t.Fatal("expected HasActiveTargets=true when collections are untracked (pre-7.0)")
		}
	})
}

func TestCollectionRegistry_CreateModifyFlushDedup(t *testing.T) {
	cfg := &config.Dcp{ScopeName: config.WildcardScopeName}
	cfg.ApplyDefaults()
	reg, err := NewCollectionRegistry(cfg, sampleManifest(), nil)
	if err != nil {
		t.Fatal(err)
	}

	scEv := models.DcpScopeCreation{
		DcpScopeCreation: &gocbcore.DcpScopeCreation{ManifestUID: 11, ScopeID: 9, Key: []byte(testScopeAnalytics)},
	}
	sc1, first1 := reg.ApplyScopeCreated(scEv)
	_, first2 := reg.ApplyScopeCreated(scEv)
	if !first1 || first2 || sc1.ScopeName != testScopeAnalytics {
		t.Fatalf("unexpected scope created result: first1=%v first2=%v scope=%q", first1, first2, sc1.ScopeName)
	}

	ccEv := models.DcpCollectionCreation{
		DcpCollectionCreation: &gocbcore.DcpCollectionCreation{
			ManifestUID: 12, ScopeID: 9, CollectionID: 20, Ttl: 30, Key: []byte(testColEvents),
		},
	}
	cc1, firstC1 := reg.ApplyCollectionCreated(ccEv)
	_, firstC2 := reg.ApplyCollectionCreated(ccEv)
	if !firstC1 || firstC2 || cc1.ScopeName != testScopeAnalytics || cc1.CollectionName != testColEvents {
		t.Fatalf("unexpected collection created: first1=%v first2=%v ev=%+v", firstC1, firstC2, cc1)
	}
	if sc, col := reg.ResolveCollection(20); sc != testScopeAnalytics || col != testColEvents {
		t.Fatalf("ResolveCollection(20) = (%q, %q)", sc, col)
	}

	modEv, modFirst := reg.ApplyCollectionModified(models.DcpCollectionModification{
		DcpCollectionModification: &gocbcore.DcpCollectionModification{ManifestUID: 13, CollectionID: 20, Ttl: 120},
	})
	flushEv, flushFirst := reg.ApplyCollectionFlushed(models.DcpCollectionFlush{
		DcpCollectionFlush: &gocbcore.DcpCollectionFlush{ManifestUID: 14, CollectionID: 20},
	})
	if !modFirst || modEv.CollectionName != testColEvents || modEv.ScopeName != testScopeAnalytics ||
		!flushFirst || flushEv.CollectionName != testColEvents {
		t.Fatalf("unexpected mod/flush: mod=%+v flush=%+v", modEv, flushEv)
	}
}

func TestCollectionRegistry_DeleteTombstoneCacheAndMetrics(t *testing.T) {
	cfg := &config.Dcp{ScopeName: config.WildcardScopeName}
	cfg.ApplyDefaults()
	reg, err := NewCollectionRegistry(cfg, sampleManifest(), nil)
	if err != nil {
		t.Fatal(err)
	}

	delEv, delFirst := reg.ApplyCollectionDeleted(models.DcpCollectionDeletion{
		DcpCollectionDeletion: &gocbcore.DcpCollectionDeletion{ManifestUID: 15, ScopeID: 8, CollectionID: 10},
	})
	delEv2, delFirst2 := reg.ApplyCollectionDeleted(models.DcpCollectionDeletion{
		DcpCollectionDeletion: &gocbcore.DcpCollectionDeletion{ManifestUID: 15, ScopeID: 8, CollectionID: 10},
	})
	if !delFirst || delFirst2 || delEv.CollectionName != testColOrders || delEv2.CollectionName != testColOrders {
		t.Fatalf("unexpected delete: first1=%v first2=%v ev1=%+v ev2=%+v", delFirst, delFirst2, delEv, delEv2)
	}
	if sc, col := reg.ResolveCollection(10); sc != testScopeShop || col != testColOrders {
		t.Fatalf("tombstone cache failed for deleted collection 10: (%q, %q)", sc, col)
	}

	delScopeEv, delScopeFirst := reg.ApplyScopeDeleted(models.DcpScopeDeletion{
		DcpScopeDeletion: &gocbcore.DcpScopeDeletion{ManifestUID: 16, ScopeID: 8},
	})
	if !delScopeFirst || delScopeEv.ScopeName != testScopeShop {
		t.Fatalf("unexpected scope delete: first=%v ev=%+v", delScopeFirst, delScopeEv)
	}
	if reg.ResolveScope(8) != testScopeShop {
		t.Fatalf("tombstone cache failed for deleted scope 8: %q", reg.ResolveScope(8))
	}

	m := reg.GetMetric()
	if m.ManifestUID != 16 || m.CollectionDeleted != 1 || m.ScopeDeleted != 1 {
		t.Fatalf("unexpected registry metrics: %+v", m)
	}
}

func TestCollectionRegistry_ExplicitDropAndSyncManifestRecreate(t *testing.T) {
	cfg := &config.Dcp{ScopeName: testScopeShop, CollectionNames: []string{testColOrders, "items"}}
	reg, err := NewCollectionRegistry(cfg, sampleManifest(), nil)
	if err != nil {
		t.Fatal(err)
	}

	reg.ApplyCollectionDeleted(models.DcpCollectionDeletion{
		DcpCollectionDeletion: &gocbcore.DcpCollectionDeletion{ManifestUID: 11, ScopeID: 8, CollectionID: 11},
	})
	f := reg.ActiveFilter()
	if len(f.CollectionIDs) != 1 || f.CollectionIDs[0] != 10 || !reg.HasActiveTargets() {
		t.Fatalf("expected only collection 10 active, got %+v", f)
	}

	reg.ApplyCollectionDeleted(models.DcpCollectionDeletion{
		DcpCollectionDeletion: &gocbcore.DcpCollectionDeletion{ManifestUID: 12, ScopeID: 8, CollectionID: 10},
	})
	if reg.HasActiveTargets() {
		t.Fatal("expected HasActiveTargets=false after all subscribed collections deleted")
	}

	recreated := &gocbcore.Manifest{
		UID: 13,
		Scopes: []gocbcore.ManifestScope{
			{UID: 8, Name: testScopeShop, Collections: []gocbcore.ManifestCollection{{UID: 42, Name: testColOrders}}},
		},
	}
	reg.SyncManifest(recreated)
	f2 := reg.ActiveFilter()
	if !reg.HasActiveTargets() || len(f2.CollectionIDs) != 1 || f2.CollectionIDs[0] != 42 {
		t.Fatalf("expected recreated collection 42 active after SyncManifest, got %+v", f2)
	}
}

func TestCollectionRegistry_NoResurrectionPruningAndRecreatedScopeInExplicitMode(t *testing.T) {
	t.Run("deleted collection cannot be resurrected by lagging vBucket or historical backfill", func(t *testing.T) {
		cfg := &config.Dcp{ScopeName: config.WildcardScopeName}
		reg, err := NewCollectionRegistry(cfg, sampleManifest(), nil) // UID=10, orders=10, items=11
		if err != nil {
			t.Fatal(err)
		}

		// Delete collection 10 at UID=11.
		reg.ApplyCollectionDeleted(models.DcpCollectionDeletion{
			DcpCollectionDeletion: &gocbcore.DcpCollectionDeletion{ManifestUID: 11, ScopeID: 8, CollectionID: 10},
		})
		// Lagging vBucket replays CreateCollection(10, UID=5): must NOT resurrect cid=10.
		reg.ApplyCollectionCreated(models.DcpCollectionCreation{
			DcpCollectionCreation: &gocbcore.DcpCollectionCreation{ManifestUID: 5, ScopeID: 8, CollectionID: 10, Key: []byte(testColOrders)},
		})
		if _, ok := reg.ActiveCollectionIDsMap()[10]; ok {
			t.Fatal("deleted collection 10 must not be resurrected by lagging CreateCollection")
		}

		// Historical backfill event for an already-dropped collection (cid=99, UID=4 <= syncedManifestUID=10).
		reg.ApplyCollectionCreated(models.DcpCollectionCreation{
			DcpCollectionCreation: &gocbcore.DcpCollectionCreation{ManifestUID: 4, ScopeID: 8, CollectionID: 99, Key: []byte("ancient")},
		})
		if _, ok := reg.ActiveCollectionIDsMap()[99]; ok {
			t.Fatal("historical dropped collection 99 (UID <= syncedManifestUID) must not enter activeCollectionIDs")
		}
		if _, name := reg.ResolveCollection(99); name != "ancient" {
			t.Fatalf("expected tombstone name resolution for historical cid=99, got %q", name)
		}
	})

	t.Run("SyncManifest prunes dropped collections and ignores stale manifest UID", func(t *testing.T) {
		cfg := &config.Dcp{ScopeName: config.WildcardScopeName}
		reg, err := NewCollectionRegistry(cfg, sampleManifest(), nil) // UID=10
		if err != nil {
			t.Fatal(err)
		}

		// Newer manifest UID=15 drops collection 11 ("items").
		reg.SyncManifest(&gocbcore.Manifest{
			UID: 15,
			Scopes: []gocbcore.ManifestScope{
				{UID: 8, Name: testScopeShop, Collections: []gocbcore.ManifestCollection{{UID: 10, Name: testColOrders}}},
			},
		})
		active := reg.ActiveCollectionIDsMap()
		if _, stillActive := active[11]; stillActive {
			t.Fatal("expected SyncManifest to prune dropped collection 11 from bucket-wide activeCollectionIDs")
		}

		// Stale manifest UID=10 must be ignored and not resurrect collection 11.
		reg.SyncManifest(sampleManifest())
		if _, resurrected := reg.ActiveCollectionIDsMap()[11]; resurrected {
			t.Fatal("stale SyncManifest must not resurrect pruned collection 11")
		}
	})

	t.Run("recreated scope updates targetScopeID in explicit collections mode", func(t *testing.T) {
		cfg := &config.Dcp{ScopeName: testScopeShop, CollectionNames: []string{testColOrders}}
		reg, err := NewCollectionRegistry(cfg, sampleManifest(), nil) // scope shop=8, orders=10
		if err != nil {
			t.Fatal(err)
		}

		reg.ApplyScopeDeleted(models.DcpScopeDeletion{
			DcpScopeDeletion: &gocbcore.DcpScopeDeletion{ManifestUID: 11, ScopeID: 8},
		})
		if reg.HasActiveTargets() {
			t.Fatal("expected HasActiveTargets=false after target scope deleted")
		}

		// Recreate scope "shop" with new ScopeID=20 and collection "orders" with new CollectionID=30.
		reg.ApplyScopeCreated(models.DcpScopeCreation{
			DcpScopeCreation: &gocbcore.DcpScopeCreation{ManifestUID: 12, ScopeID: 20, Key: []byte(testScopeShop)},
		})
		// Lagging old CreateScope(8, UID=3) must NOT overwrite targetScopeID=20.
		reg.ApplyScopeCreated(models.DcpScopeCreation{
			DcpScopeCreation: &gocbcore.DcpScopeCreation{ManifestUID: 3, ScopeID: 8, Key: []byte(testScopeShop)},
		})
		reg.ApplyCollectionCreated(models.DcpCollectionCreation{
			DcpCollectionCreation: &gocbcore.DcpCollectionCreation{ManifestUID: 13, ScopeID: 20, CollectionID: 30, Key: []byte(testColOrders)},
		})

		f := reg.ActiveFilter()
		if !reg.HasActiveTargets() || len(f.CollectionIDs) != 1 || f.CollectionIDs[0] != 30 {
			t.Fatalf("expected recreated collection 30 under new scope 20 active, got %+v", f)
		}
	})
}
