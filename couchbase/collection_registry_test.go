package couchbase

import (
	"errors"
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

func TestCollectionRegistry_SlidingEvictionBoundedTombstonesAndSelfHealingNames(t *testing.T) {
	t.Run("median-half seenEvents eviction preserves lagging and same-UID events", func(t *testing.T) {
		cfg := &config.Dcp{ScopeName: config.WildcardScopeName}
		reg, err := NewCollectionRegistry(cfg, &gocbcore.Manifest{UID: 1}, nil)
		if err != nil {
			t.Fatal(err)
		}

		// Fill seenEvents up to maxSeenSystemEvents with UIDs 2..maxSeenSystemEvents+1.
		for i := range maxSeenSystemEvents {
			uid := uint64(i + 2)
			reg.ApplyCollectionCreated(models.DcpCollectionCreation{
				DcpCollectionCreation: &gocbcore.DcpCollectionCreation{
					ManifestUID: uid, ScopeID: 0, CollectionID: uint32(i + 100), Key: []byte("c"),
				},
			})
		}

		// Trigger eviction at a higher UID (skipping UID_lagging = maxSeenSystemEvents + 2).
		laggingUID := uint64(maxSeenSystemEvents + 2)
		triggerUID := uint64(maxSeenSystemEvents + 3)
		reg.ApplyCollectionCreated(models.DcpCollectionCreation{
			DcpCollectionCreation: &gocbcore.DcpCollectionCreation{
				ManifestUID: triggerUID, ScopeID: 0, CollectionID: 99999, Key: []byte("trigger"),
			},
		})

		// Lagging event just below triggerUID must still be recognized as first=true!
		_, first := reg.ApplyCollectionCreated(models.DcpCollectionCreation{
			DcpCollectionCreation: &gocbcore.DcpCollectionCreation{
				ManifestUID: laggingUID, ScopeID: 0, CollectionID: 99998, Key: []byte("lagging"),
			},
		})
		if !first {
			t.Fatalf("expected lagging UID %d (just below %d) not to be dropped by seenEvents eviction", laggingUID, triggerUID)
		}
	})

	t.Run("duplicate deletes skip redundant readView clones and tombstones stay bounded", func(t *testing.T) {
		cfg := &config.Dcp{ScopeName: config.WildcardScopeName}
		reg, err := NewCollectionRegistry(cfg, &gocbcore.Manifest{UID: 1}, nil)
		if err != nil {
			t.Fatal(err)
		}
		reg.ApplyCollectionCreated(models.DcpCollectionCreation{
			DcpCollectionCreation: &gocbcore.DcpCollectionCreation{
				ManifestUID: 2, ScopeID: 0, CollectionID: 42, Key: []byte("orders"),
			},
		})
		reg.ApplyCollectionDeleted(models.DcpCollectionDeletion{
			DcpCollectionDeletion: &gocbcore.DcpCollectionDeletion{ManifestUID: 3, ScopeID: 0, CollectionID: 42},
		})
		viewAfterFirstDelete := reg.readView.Load()

		// Second (duplicate vBucket) delete must NOT allocate/swap readView again.
		reg.ApplyCollectionDeleted(models.DcpCollectionDeletion{
			DcpCollectionDeletion: &gocbcore.DcpCollectionDeletion{ManifestUID: 3, ScopeID: 0, CollectionID: 42},
		})
		if reg.readView.Load() != viewAfterFirstDelete {
			t.Fatal("duplicate ApplyCollectionDeleted needlessly cloned readView")
		}

		// Tombstone map stays bounded at maxDeletedTombstones.
		for i := range maxDeletedTombstones + 100 {
			reg.ApplyCollectionDeleted(models.DcpCollectionDeletion{
				DcpCollectionDeletion: &gocbcore.DcpCollectionDeletion{
					ManifestUID: uint64(10 + i), ScopeID: 0, CollectionID: uint32(1000 + i),
				},
			})
		}
		if len(reg.deletedCollections) > maxDeletedTombstones {
			t.Fatalf("deletedCollections grew beyond cap %d: got %d", maxDeletedTombstones, len(reg.deletedCollections))
		}
	})

	t.Run("out-of-order Delete before Create heals tombstone names instead of caching _default", func(t *testing.T) {
		cfg := &config.Dcp{ScopeName: config.WildcardScopeName}
		reg, err := NewCollectionRegistry(cfg, &gocbcore.Manifest{UID: 11}, nil)
		if err != nil {
			t.Fatal(err)
		}

		// Delete arrives before Create on staggered checkpoints (wire delete has no names).
		reg.ApplyCollectionDeleted(models.DcpCollectionDeletion{
			DcpCollectionDeletion: &gocbcore.DcpCollectionDeletion{ManifestUID: 11, ScopeID: 9, CollectionID: 42},
			CollectionName:        DefaultCollectionName,
		})
		reg.ApplyScopeDeleted(models.DcpScopeDeletion{
			DcpScopeDeletion: &gocbcore.DcpScopeDeletion{ManifestUID: 11, ScopeID: 9},
		})

		// Historical Create arrives later from another vBucket -> heals tombstones without resurrecting!
		reg.ApplyScopeCreated(models.DcpScopeCreation{
			DcpScopeCreation: &gocbcore.DcpScopeCreation{ManifestUID: 10, ScopeID: 9, Key: []byte("billing")},
		})
		reg.ApplyCollectionCreated(models.DcpCollectionCreation{
			DcpCollectionCreation: &gocbcore.DcpCollectionCreation{
				ManifestUID: 10, ScopeID: 9, CollectionID: 42, Key: []byte("orders"),
			},
		})

		scName, colName := reg.ResolveCollection(42)
		if scName != "billing" || colName != "orders" {
			t.Fatalf("expected healed tombstone name billing.orders, got %s.%s", scName, colName)
		}
		if _, active := reg.ActiveCollectionIDsMap()[42]; active {
			t.Fatal("healed tombstone must NOT resurrect deleted collection 42 as active")
		}
	})
}

func TestCollectionRegistry_CoverageEdgeBranches(t *testing.T) {
	// 1. HasActiveTargets across untracked, bucket, scope (active/deleted), and collections modes.
	bucketReg, err := NewCollectionRegistry(&config.Dcp{ScopeName: config.WildcardScopeName}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !bucketReg.HasActiveTargets() {
		t.Fatal("untracked registry should report HasActiveTargets=true")
	}
	bucketReg.SyncManifest(nil) // nil manifest is no-op
	bucketReg.SyncManifest(&gocbcore.Manifest{UID: 5})
	if !bucketReg.HasActiveTargets() {
		t.Fatal("bucket mode should report HasActiveTargets=true")
	}
	bucketReg.SyncManifest(&gocbcore.Manifest{UID: 3}) // stale manifest UID ignored

	scopeReg, err := NewCollectionRegistry(&config.Dcp{
		ScopeName:       "shop",
		CollectionNames: []string{config.WildcardCollectionName},
	}, &gocbcore.Manifest{
		UID:    1,
		Scopes: []gocbcore.ManifestScope{{UID: 7, Name: "shop", Collections: []gocbcore.ManifestCollection{{UID: 11, Name: "items"}}}},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !scopeReg.HasActiveTargets() {
		t.Fatal("active scope should report HasActiveTargets=true")
	}
	if scopeReg.ResolveScope(0) != config.DefaultScopeName {
		t.Fatal("scopeID 0 must resolve to _default")
	}
	if scopeReg.ResolveScope(7) != "shop" {
		t.Fatal("target scopeID 7 must resolve to shop")
	}
	if scopeReg.ResolveScope(999) != "shop" {
		t.Fatalf("unknown scope fallback = %q, want shop", scopeReg.ResolveScope(999))
	}

	// Fallback path when readView is nil exercises locked ResolveCollection / ResolveScope.
	scopeReg.readView.Store(nil)
	if sc, col := scopeReg.ResolveCollection(11); sc != "shop" || col != "items" {
		t.Fatalf("slow-path ResolveCollection(11) = %s.%s", sc, col)
	}
	if sc, col := scopeReg.ResolveCollection(9999); sc != "shop" || col != DefaultCollectionName {
		t.Fatalf("slow-path unknown ResolveCollection = %s.%s", sc, col)
	}
	if sc := scopeReg.ResolveScope(7); sc != "shop" {
		t.Fatalf("slow-path ResolveScope(7) = %q", sc)
	}
	if sc := scopeReg.ResolveScope(0); sc != config.DefaultScopeName {
		t.Fatalf("slow-path ResolveScope(0) = %q", sc)
	}
	if sc := scopeReg.ResolveScope(888); sc != "shop" {
		t.Fatalf("slow-path unknown ResolveScope = %q", sc)
	}

	// Deleted scope & collection tombstones with empty names fall back cleanly.
	scopeReg.ApplyCollectionDeleted(models.DcpCollectionDeletion{
		DcpCollectionDeletion: &gocbcore.DcpCollectionDeletion{ManifestUID: 2, ScopeID: 7, CollectionID: 77},
	})
	scopeReg.ApplyScopeDeleted(models.DcpScopeDeletion{
		DcpScopeDeletion: &gocbcore.DcpScopeDeletion{ManifestUID: 3, ScopeID: 7},
	})
	if scopeReg.HasActiveTargets() {
		t.Fatal("deleted target scope should report HasActiveTargets=false")
	}
	if sc, col := scopeReg.ResolveCollection(77); sc != "shop" || col != DefaultCollectionName {
		t.Fatalf("deleted empty-name collection fallback = %s.%s", sc, col)
	}
	scopeReg.readView.Store(nil)
	if sc, col := scopeReg.ResolveCollection(77); sc != "shop" || col != DefaultCollectionName {
		t.Fatalf("slow-path deleted collection fallback = %s.%s", sc, col)
	}

	// 2. RegisterScopeName & RegisterCollectionMeta nil/empty/active/deleted/historical branches.
	var nilReg *CollectionRegistry
	nilReg.RegisterScopeName(1, "s", 1)
	nilReg.RegisterCollectionMeta(1, 1, "c", 0, 1)
	bucketReg.RegisterScopeName(1, "", 1)
	bucketReg.RegisterCollectionMeta(1, 1, "", 0, 1)

	bucketReg.RegisterScopeName(20, "live-scope", 10)
	bucketReg.RegisterScopeName(20, "live-scope", 10) // already active
	bucketReg.RegisterCollectionMeta(20, 200, "live-col", 5, 10)
	bucketReg.RegisterCollectionMeta(20, 200, "live-col", 5, 10) // already active

	// Historical missing manifest UID (<= syncedManifestUID=5) stores in deleted tombstone instead of active.
	bucketReg.RegisterScopeName(21, "hist-scope", 4)
	bucketReg.RegisterCollectionMeta(21, 201, "hist-col", 10, 4)
	if sc, col := bucketReg.ResolveCollection(201); sc != "hist-scope" || col != "hist-col" {
		t.Fatalf("historical tombstone resolution = %s.%s", sc, col)
	}

	// Out-of-order tombstone healing via RegisterScopeName / RegisterCollectionMeta.
	bucketReg.ApplyCollectionDeleted(models.DcpCollectionDeletion{
		DcpCollectionDeletion: &gocbcore.DcpCollectionDeletion{ManifestUID: 20, ScopeID: 30, CollectionID: 300},
	})
	bucketReg.ApplyScopeDeleted(models.DcpScopeDeletion{
		DcpScopeDeletion: &gocbcore.DcpScopeDeletion{ManifestUID: 20, ScopeID: 30},
	})
	bucketReg.RegisterScopeName(30, "healed-scope", 19)
	bucketReg.RegisterCollectionMeta(30, 300, "healed-col", 60, 19)
	if sc, col := bucketReg.ResolveCollection(300); sc != "healed-scope" || col != "healed-col" {
		t.Fatalf("healed prefetch tombstone = %s.%s", sc, col)
	}

	// 3. putDeletedScopeLocked FIFO eviction over maxDeletedTombstones.
	for i := range maxDeletedTombstones + 10 {
		bucketReg.ApplyScopeDeleted(models.DcpScopeDeletion{
			DcpScopeDeletion: &gocbcore.DcpScopeDeletion{ManifestUID: uint64(100 + i), ScopeID: uint32(5000 + i)},
		})
	}
	if len(bucketReg.deletedScopes) > maxDeletedTombstones {
		t.Fatalf("deletedScopes exceeded cap: %d", len(bucketReg.deletedScopes))
	}

	// 4. Tombstone eviction advances evictedTombstoneMaxUID only to evicted tombstone's UID (not current manifestUID),
	// so live collections created at manifestUID-1 arriving slightly out-of-order are NOT tombstoned.
	allCfg := &config.Dcp{ScopeName: config.WildcardScopeName, CollectionNames: []string{config.WildcardCollectionName}}
	colReg, err := NewCollectionRegistry(
		allCfg,
		&gocbcore.Manifest{UID: 1, Scopes: []gocbcore.ManifestScope{{UID: 0, Name: "_default"}}},
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	for i := range maxDeletedTombstones {
		colReg.ApplyCollectionDeleted(models.DcpCollectionDeletion{
			DcpCollectionDeletion: &gocbcore.DcpCollectionDeletion{
				ManifestUID: uint64(10 + i), ScopeID: 0, CollectionID: uint32(1000 + i),
			},
		})
	}
	// Trigger eviction with a high-UID drop (UID 10000); evicted tombstone was deleted at UID 10.
	colReg.ApplyCollectionDeleted(models.DcpCollectionDeletion{
		DcpCollectionDeletion: &gocbcore.DcpCollectionDeletion{
			ManifestUID: 10000, ScopeID: 0, CollectionID: 99999,
		},
	})
	if colReg.evictedCollectionTombstoneMaxUID != 10 {
		t.Fatalf("evictedCollectionTombstoneMaxUID = %d, want evicted entry UID 10", colReg.evictedCollectionTombstoneMaxUID)
	}
	// Live collection created at UID 9999 arriving after UID 10000 drop must stay live, not tombstoned.
	colReg.RegisterCollectionMeta(0, 77777, "fresh-col", 0, 9999)
	colReg.ApplyCollectionCreated(models.DcpCollectionCreation{
		DcpCollectionCreation: &gocbcore.DcpCollectionCreation{
			ManifestUID: 9999, ScopeID: 0, CollectionID: 77777, Key: []byte("fresh-col"),
		},
	})
	if _, active := colReg.ActiveCollectionIDsMap()[77777]; !active {
		t.Fatal("expected live collection 77777 (UID 9999) to remain active after tombstone eviction at UID 10")
	}

	// 5. RegisterCollectionMeta + seenEvents eviction before ApplyCollectionCreated still activates collection.
	evictReg, err := NewCollectionRegistry(
		allCfg,
		&gocbcore.Manifest{UID: 1, Scopes: []gocbcore.ManifestScope{{UID: 0, Name: "_default"}}},
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	evictReg.RegisterCollectionMeta(0, 88888, "pre-cached", 0, 50)
	evictReg.mu.Lock()
	evictReg.evictedBelowManifestUID = 100 // simulates seenEvents eviction while event waited in prefetch queue
	evictReg.mu.Unlock()
	evictReg.ApplyCollectionCreated(models.DcpCollectionCreation{
		DcpCollectionCreation: &gocbcore.DcpCollectionCreation{
			ManifestUID: 50, ScopeID: 0, CollectionID: 88888, Key: []byte("pre-cached"),
		},
	})
	if _, active := evictReg.ActiveCollectionIDsMap()[88888]; !active {
		t.Fatal("expected ApplyCollectionCreated to activate pre-cached collection 88888 even when !first")
	}
}

func TestCollectionRegistry_SyncManifestRaceScopeHealingMinTombstoneAndScopeDeletedFilter(t *testing.T) {
	allCfg := &config.Dcp{ScopeName: config.WildcardScopeName, CollectionNames: []string{config.WildcardCollectionName}}
	baseManifest := &gocbcore.Manifest{
		UID:    10,
		Scopes: []gocbcore.ManifestScope{{UID: 0, Name: "_default"}},
	}

	// 1. Concurrent SyncManifest(UID=10) must NOT prune or tombstone scope/collection registered at UID=11.
	reg, err := NewCollectionRegistry(allCfg, baseManifest, nil)
	if err != nil {
		t.Fatal(err)
	}
	reg.RegisterScopeName(5, "billing", 11)
	reg.RegisterCollectionMeta(5, 50, "invoices", 0, 12)
	reg.SyncManifest(baseManifest) // stale UID=10 arriving before worker runs Apply*

	reg.ApplyScopeCreated(models.DcpScopeCreation{
		DcpScopeCreation: &gocbcore.DcpScopeCreation{ManifestUID: 11, ScopeID: 5, Key: []byte("billing")},
	})
	reg.ApplyCollectionCreated(models.DcpCollectionCreation{
		DcpCollectionCreation: &gocbcore.DcpCollectionCreation{ManifestUID: 12, ScopeID: 5, CollectionID: 50, Key: []byte("invoices")},
	})
	if _, active := reg.ActiveCollectionIDsMap()[50]; !active {
		t.Fatal("expected collection 50 (UID 12) to remain active after concurrent SyncManifest(UID 10)")
	}
	if sc, col := reg.ResolveCollection(50); sc != "billing" || col != "invoices" {
		t.Fatalf("expected billing.invoices, got %s.%s", sc, col)
	}

	// 2. CreateCollection arriving before CreateScope heals both live and deleted scope names (never stuck at _default).
	healReg, err := NewCollectionRegistry(allCfg, baseManifest, nil)
	if err != nil {
		t.Fatal(err)
	}
	healReg.RegisterCollectionMeta(9, 42, "orders", 0, 15)
	healReg.ApplyCollectionCreated(models.DcpCollectionCreation{
		DcpCollectionCreation: &gocbcore.DcpCollectionCreation{ManifestUID: 15, ScopeID: 9, CollectionID: 42, Key: []byte("orders")},
	})
	// Before scope 9 arrives, read-time fallback is _default.
	if sc, col := healReg.ResolveCollection(42); sc != "_default" || col != "orders" {
		t.Fatalf("expected fallback _default.orders before CreateScope, got %s.%s", sc, col)
	}
	// Once scope 9 arrives, live collection 42 heals to analytics.orders.
	healReg.ApplyScopeCreated(models.DcpScopeCreation{
		DcpScopeCreation: &gocbcore.DcpScopeCreation{ManifestUID: 14, ScopeID: 9, Key: []byte("analytics")},
	})
	if sc, col := healReg.ResolveCollection(42); sc != "analytics" || col != "orders" {
		t.Fatalf("expected healed analytics.orders after CreateScope, got %s.%s", sc, col)
	}

	// Deleted collection created before scope name was known also heals when CreateScope arrives.
	healReg.ApplyScopeDeleted(models.DcpScopeDeletion{
		DcpScopeDeletion: &gocbcore.DcpScopeDeletion{ManifestUID: 20, ScopeID: 12},
	})
	healReg.RegisterCollectionMeta(12, 43, "legacy", 0, 18)
	healReg.RegisterScopeName(12, "archive", 17)
	if sc, col := healReg.ResolveCollection(43); sc != "archive" || col != "legacy" {
		t.Fatalf("expected deleted collection to heal to archive.legacy, got %s.%s", sc, col)
	}

	// 3. Min-UID tombstone eviction: a fast vBucket reporting UID=50000 first must NOT jump evictedTombstoneMaxUID.
	tombReg, err := NewCollectionRegistry(allCfg, &gocbcore.Manifest{UID: 1, Scopes: []gocbcore.ManifestScope{{UID: 0, Name: "_default"}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	tombReg.mu.Lock()
	tombReg.putDeletedCollectionLocked(999999, CollectionMeta{ID: 999999, Name: "fast-vb"}, 50000)
	for i := range maxDeletedTombstones {
		id := uint32(100 + i)
		tombReg.putDeletedCollectionLocked(id, CollectionMeta{ID: id, Name: "old"}, uint64(10+i))
	}
	evictedMax := tombReg.evictedCollectionTombstoneMaxUID
	_, fastStillPresent := tombReg.deletedCollections[999999]
	tombReg.mu.Unlock()
	if evictedMax != 10 {
		t.Fatalf("expected min-UID tombstone (10) evicted, got evictedTombstoneMaxUID=%d", evictedMax)
	}
	if !fastStillPresent {
		t.Fatal("expected high-UID tombstone (50000) to be retained during min-UID eviction")
	}

	// 4. StreamFilterModeScope marks ScopeDeleted=true when target scope is dropped.
	scopeCfg := &config.Dcp{ScopeName: "shop", CollectionNames: []string{config.WildcardCollectionName}}
	scopeReg, err := NewCollectionRegistry(scopeCfg, &gocbcore.Manifest{
		UID: 1,
		Scopes: []gocbcore.ManifestScope{
			{UID: 7, Name: "shop", Collections: []gocbcore.ManifestCollection{{UID: 70, Name: "items"}}},
		},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	scopeReg.ApplyScopeDeleted(models.DcpScopeDeletion{
		DcpScopeDeletion: &gocbcore.DcpScopeDeletion{ManifestUID: 2, ScopeID: 7},
	})
	filter := scopeReg.ActiveFilter()
	if filter.Mode != StreamFilterModeScope || !filter.ScopeDeleted {
		t.Fatalf("expected ScopeDeleted=true for dropped target scope, got %+v", filter)
	}
	if _, err := buildOpenStreamOptionsForFilter(filter, true); !errors.Is(err, gocbcore.ErrDCPStreamFilterEmpty) {
		t.Fatalf("expected ErrDCPStreamFilterEmpty for deleted scope filter, got %v", err)
	}
}

func TestCollectionRegistry_MultiScopeSubscriptionsAndDynamicEvents(t *testing.T) {
	manifest := &gocbcore.Manifest{
		UID: 10,
		Scopes: []gocbcore.ManifestScope{
			{UID: 0, Name: "_default", Collections: []gocbcore.ManifestCollection{{UID: 0, Name: "_default"}}},
			{UID: 1, Name: "shop", Collections: []gocbcore.ManifestCollection{{UID: 11, Name: "orders"}, {UID: 12, Name: "carts"}, {UID: 13, Name: "ignored"}}},
			{UID: 2, Name: "users", Collections: []gocbcore.ManifestCollection{{UID: 21, Name: "profiles"}, {UID: 22, Name: "sessions"}}},
			{UID: 3, Name: "other", Collections: []gocbcore.ManifestCollection{{UID: 31, Name: "noise"}}},
		},
	}

	// 1. Multi-scope mixing explicit collections and wildcard scope resolves merged CollectionIDs.
	cfg := &config.Dcp{
		Scopes: []config.ScopeFilter{
			{Name: "shop", Collections: []string{"orders", "carts"}},
			{Name: "users", Collections: []string{"*"}},
		},
	}
	reg, err := NewCollectionRegistry(cfg, manifest, nil)
	if err != nil {
		t.Fatalf("NewCollectionRegistry multi-scope failed: %v", err)
	}
	filter := reg.ActiveFilter()
	wantIDs := []uint32{11, 12, 21, 22}
	if filter.Mode != StreamFilterModeCollections || len(filter.CollectionIDs) != len(wantIDs) {
		t.Fatalf("unexpected multi-scope filter: %+v, want %v", filter, wantIDs)
	}
	for i, id := range wantIDs {
		if filter.CollectionIDs[i] != id {
			t.Fatalf("filter.CollectionIDs = %v, want %v", filter.CollectionIDs, wantIDs)
		}
	}

	// 2. Dynamic collection creation activates watched explicit & wildcard collections only.
	reg.ApplyCollectionCreated(models.DcpCollectionCreation{
		DcpCollectionCreation: &gocbcore.DcpCollectionCreation{ManifestUID: 11, ScopeID: 2, CollectionID: 23, Key: []byte("tokens")},
	})
	reg.ApplyCollectionCreated(models.DcpCollectionCreation{
		DcpCollectionCreation: &gocbcore.DcpCollectionCreation{ManifestUID: 12, ScopeID: 1, CollectionID: 14, Key: []byte("unwatched")},
	})
	reg.ApplyCollectionCreated(models.DcpCollectionCreation{
		DcpCollectionCreation: &gocbcore.DcpCollectionCreation{ManifestUID: 13, ScopeID: 3, CollectionID: 32, Key: []byte("other_col")},
	})
	if ids := reg.ActiveFilter().CollectionIDs; len(ids) != 5 || ids[4] != 23 {
		t.Fatalf("expected only wildcard collection 23 activated, got %v", ids)
	}

	// 3. Stale SyncManifest(10) cannot prune collection 23 created at UID 11.
	reg.SyncManifest(manifest)
	if ids := reg.ActiveFilter().CollectionIDs; len(ids) != 5 || ids[4] != 23 {
		t.Fatalf("stale SyncManifest wrongly dropped UID 11 collection 23: %v", ids)
	}

	// 4. Dropping scope "users" removes its collections while keeping "shop" active; recreating "users" activates new collections.
	reg.ApplyScopeDeleted(models.DcpScopeDeletion{
		DcpScopeDeletion: &gocbcore.DcpScopeDeletion{ManifestUID: 14, ScopeID: 2},
	})
	if !reg.HasActiveTargets() {
		t.Fatal("expected HasActiveTargets=true while shop collections remain")
	}
	if ids := reg.ActiveFilter().CollectionIDs; len(ids) != 2 || ids[0] != 11 || ids[1] != 12 {
		t.Fatalf("expected only shop collections [11 12] after dropping users, got %v", ids)
	}
	reg.ApplyScopeCreated(models.DcpScopeCreation{
		DcpScopeCreation: &gocbcore.DcpScopeCreation{ManifestUID: 15, ScopeID: 20, Key: []byte("users")},
	})
	reg.ApplyCollectionCreated(models.DcpCollectionCreation{
		DcpCollectionCreation: &gocbcore.DcpCollectionCreation{ManifestUID: 16, ScopeID: 20, CollectionID: 201, Key: []byte("profiles")},
	})
	if ids := reg.ActiveFilter().CollectionIDs; len(ids) != 3 || ids[2] != 201 {
		t.Fatalf("expected recreated users.profiles (201) activated, got %v", ids)
	}

	// 5. Single-scope entry in Scopes collapses to server-side StreamFilterModeScope / Bucket.
	singleScopeReg, err := NewCollectionRegistry(&config.Dcp{
		Scopes: []config.ScopeFilter{{Name: "shop", Collections: []string{"*"}}},
	}, manifest, nil)
	if err != nil || singleScopeReg.ActiveFilter().Mode != StreamFilterModeScope || singleScopeReg.ActiveFilter().ScopeID != 1 {
		t.Fatalf("expected single wildcard scope to collapse to StreamFilterModeScope(1), got %+v err=%v", singleScopeReg.ActiveFilter(), err)
	}
	bucketReg, err := NewCollectionRegistry(&config.Dcp{
		Scopes: []config.ScopeFilter{{Name: "*", Collections: []string{"*"}}},
	}, manifest, nil)
	if err != nil || bucketReg.ActiveFilter().Mode != StreamFilterModeBucket {
		t.Fatalf("expected wildcard scope entry to collapse to StreamFilterModeBucket, got %+v err=%v", bucketReg.ActiveFilter(), err)
	}

	// 6. Strict mode errors on missing scope or missing collection.
	if _, err := NewCollectionRegistry(&config.Dcp{
		Scopes: []config.ScopeFilter{
			{Name: "shop", Collections: []string{"orders"}},
			{Name: "missing", Collections: []string{"*"}},
		},
	}, manifest, nil); err == nil {
		t.Fatal("expected error for missing scope in multi-scope strict load")
	}
	if _, err := NewCollectionRegistry(&config.Dcp{
		Scopes: []config.ScopeFilter{
			{Name: "shop", Collections: []string{"orders", "nope"}},
			{Name: "users", Collections: []string{"*"}},
		},
	}, manifest, nil); err == nil {
		t.Fatal("expected error for missing collection in multi-scope strict load")
	}
}

func TestCollectionRegistry_OutOfOrderScopeActivationSplitWatermarksAndTTL(t *testing.T) {
	// 1. ApplyScopeCreated activates live collections registered before CreateScope arrived.
	manifest := &gocbcore.Manifest{
		UID: 10,
		Scopes: []gocbcore.ManifestScope{
			{UID: 8, Name: "shop", Collections: []gocbcore.ManifestCollection{{UID: 19, Name: "orders"}}},
		},
	}
	reg, err := NewCollectionRegistry(&config.Dcp{ScopeName: "shop", CollectionNames: []string{"orders"}}, manifest, nil)
	if err != nil {
		t.Fatal(err)
	}
	reg.ApplyScopeDeleted(models.DcpScopeDeletion{DcpScopeDeletion: &gocbcore.DcpScopeDeletion{ManifestUID: 11, ScopeID: 8}})
	reg.ApplyCollectionCreated(models.DcpCollectionCreation{
		DcpCollectionCreation: &gocbcore.DcpCollectionCreation{ManifestUID: 13, ScopeID: 9, CollectionID: 20, Key: []byte("orders")},
	})
	reg.ApplyScopeCreated(models.DcpScopeCreation{
		DcpScopeCreation: &gocbcore.DcpScopeCreation{ManifestUID: 12, ScopeID: 9, Key: []byte("shop")},
	})
	if !reg.HasActiveTargets() {
		t.Fatal("expected ApplyScopeCreated to activate pre-registered live collection 20")
	}

	// 2. Older ModifyCollection must not regress MaxTTL.
	reg.ApplyCollectionModified(models.DcpCollectionModification{
		DcpCollectionModification: &gocbcore.DcpCollectionModification{ManifestUID: 16, CollectionID: 20, Ttl: 300},
	})
	reg.ApplyCollectionModified(models.DcpCollectionModification{
		DcpCollectionModification: &gocbcore.DcpCollectionModification{ManifestUID: 15, CollectionID: 20, Ttl: 60},
	})
	reg.mu.RLock()
	ttl := reg.collections[20].MaxTTL
	reg.mu.RUnlock()
	if ttl != 300 {
		t.Fatalf("expected MaxTTL=300 preserved against lagging UID 15 modify, got %d", ttl)
	}

	// 3. Collection tombstone eviction must not tombstone unseen live scopes.
	reg.mu.Lock()
	reg.evictedCollectionTombstoneMaxUID = 100
	reg.mu.Unlock()
	reg.ApplyScopeCreated(models.DcpScopeCreation{
		DcpScopeCreation: &gocbcore.DcpScopeCreation{ManifestUID: 50, ScopeID: 33, Key: []byte("analytics")},
	})
	if got := reg.ResolveScope(33); got != "analytics" {
		t.Fatalf("expected scope 33 live despite collection tombstone watermark 100, got %q", got)
	}

	// 4. Single-scope fallback (manifest=nil) does not mis-match _default (scopeID=0) for non-default scope.
	regNoMan, err := NewCollectionRegistry(&config.Dcp{ScopeName: "app", CollectionNames: []string{"orders"}}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	regNoMan.ApplyCollectionCreated(models.DcpCollectionCreation{
		DcpCollectionCreation: &gocbcore.DcpCollectionCreation{ManifestUID: 2, ScopeID: 0, CollectionID: 8, Key: []byte("orders")},
	})
	if len(regNoMan.ActiveFilter().CollectionIDs) != 0 {
		t.Fatalf("expected _default collection 8 ignored for target scope 'app', got %v", regNoMan.ActiveFilter().CollectionIDs)
	}

	// 5. Out-of-order ApplyCollectionModified preserves MaxTTL across late ApplyCollectionCreated.
	regTTL, _ := NewCollectionRegistry(&config.Dcp{ScopeName: config.WildcardScopeName}, nil, nil)
	regTTL.RegisterCollectionMeta(0, 12, "c", 30, 10)
	regTTL.ApplyCollectionModified(models.DcpCollectionModification{
		DcpCollectionModification: &gocbcore.DcpCollectionModification{ManifestUID: 11, CollectionID: 12, Ttl: 300},
	})
	regTTL.ApplyCollectionCreated(models.DcpCollectionCreation{
		DcpCollectionCreation: &gocbcore.DcpCollectionCreation{ManifestUID: 10, ScopeID: 0, CollectionID: 12, Key: []byte("c"), Ttl: 30},
	})
	if regTTL.collections[12].MaxTTL != 300 {
		t.Fatalf("expected MaxTTL=300 preserved across late ApplyCollectionCreated, got %d", regTTL.collections[12].MaxTTL)
	}
	// Also when ApplyCollectionModified arrives before RegisterCollectionMeta/ApplyCollectionCreated.
	regTTL.ApplyCollectionModified(models.DcpCollectionModification{
		DcpCollectionModification: &gocbcore.DcpCollectionModification{ManifestUID: 15, CollectionID: 13, Ttl: 450},
	})
	regTTL.ApplyCollectionCreated(models.DcpCollectionCreation{
		DcpCollectionCreation: &gocbcore.DcpCollectionCreation{ManifestUID: 14, ScopeID: 0, CollectionID: 13, Key: []byte("d"), Ttl: 15},
	})
	if regTTL.collections[13].MaxTTL != 450 {
		t.Fatalf("expected pending MaxTTL=450 applied on ApplyCollectionCreated, got %d", regTTL.collections[13].MaxTTL)
	}

	// 6. Tombstone authority UID prevents deleted-scope collection resurrection after scope tombstone eviction.
	regEv, _ := NewCollectionRegistry(&config.Dcp{ScopeName: config.WildcardScopeName}, nil, nil)
	regEv.evictedScopeTombstoneMaxUID = 30
	regEv.RegisterScopeName(5, "app", 20)
	regEv.ApplyScopeDeleted(models.DcpScopeDeletion{DcpScopeDeletion: &gocbcore.DcpScopeDeletion{ManifestUID: 25, ScopeID: 5}})
	regEv.ApplyCollectionCreated(models.DcpCollectionCreation{
		DcpCollectionCreation: &gocbcore.DcpCollectionCreation{ManifestUID: 22, ScopeID: 5, CollectionID: 11, Key: []byte("items")},
	})
	if _, live := regEv.collections[11]; live {
		t.Fatal("expected collection 11 in deleted historical scope 5 not to resurrect")
	}

	// 7. Single-UID large batch does not advance evictedBelowManifestUID onto active batch UID.
	regBatch, _ := NewCollectionRegistry(&config.Dcp{ScopeName: config.WildcardScopeName}, nil, nil)
	for i := uint32(1); i <= maxSeenSystemEvents; i++ {
		regBatch.recordManifestLocked(50, systemEventKey{manifestUID: 50, collectionID: i, kind: sysEventCollectionCreated})
	}
	regBatch.recordManifestLocked(51, systemEventKey{manifestUID: 51, collectionID: 99999, kind: sysEventCollectionCreated})
	if !regBatch.recordManifestLocked(50, systemEventKey{manifestUID: 50, collectionID: maxSeenSystemEvents + 1, kind: sysEventCollectionCreated}) {
		t.Fatal("expected unseen event at batch ManifestUID=50 not to be suppressed")
	}
}
