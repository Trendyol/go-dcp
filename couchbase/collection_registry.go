package couchbase

import (
	"fmt"
	"maps"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/models"
	"github.com/couchbase/gocbcore/v10"
)

type StreamFilterMode int

const (
	StreamFilterModeCollections StreamFilterMode = iota
	StreamFilterModeScope
	StreamFilterModeBucket
)

type StreamFilter struct {
	CollectionIDs []uint32
	Mode          StreamFilterMode
	ScopeID       uint32
}

type CollectionMeta struct {
	Name      string
	ScopeName string
	ID        uint32
	ScopeID   uint32
	MaxTTL    uint32
}

type CollectionRegistryMetric struct {
	ManifestUID        uint64
	CollectionCreated  uint64
	CollectionDeleted  uint64
	CollectionFlushed  uint64
	CollectionModified uint64
	ScopeCreated       uint64
	ScopeDeleted       uint64
	ActiveCollections  int
}

type systemEventKind uint8

const (
	sysEventCollectionCreated systemEventKind = iota + 1
	sysEventCollectionDeleted
	sysEventCollectionFlushed
	sysEventCollectionModified
	sysEventScopeCreated
	sysEventScopeDeleted
)

const maxSeenSystemEvents = 4096

type systemEventKey struct {
	manifestUID  uint64
	scopeID      uint32
	collectionID uint32
	kind         systemEventKind
}

type collectionReadView struct {
	scopes             map[uint32]string
	deletedScopes      map[uint32]string
	collections        map[uint32]CollectionMeta
	deletedCollections map[uint32]CollectionMeta
	defaultScopeName   string
	targetScopeName    string
	targetScopeID      uint32
	mode               StreamFilterMode
}

// CollectionRegistry tracks live Couchbase scope & collection metadata across
// DCP streams, deduplicates per-vBucket system events by ManifestUID, keeps a
// tombstone name cache for recently dropped collections/scopes so in-flight
// events still resolve human-readable names, and maintains active stream filters.
type CollectionRegistry struct {
	readView                atomic.Pointer[collectionReadView]
	scopes                  map[uint32]string
	deletedScopes           map[uint32]string
	collections             map[uint32]CollectionMeta
	deletedCollections      map[uint32]CollectionMeta
	activeCollectionIDs     map[uint32]struct{}
	configuredNames         map[string]struct{}
	seenEvents              map[systemEventKey]struct{}
	defaultScopeName        string
	targetScopeName         string
	metric                  CollectionRegistryMetric
	manifestUID             uint64
	syncedManifestUID       uint64
	evictedBelowManifestUID uint64
	mode                    StreamFilterMode
	targetScopeID           uint32
	targetScopeDeleted      bool
	collectionsTracked      bool
	mu                      sync.RWMutex
}

func (r *CollectionRegistry) publishReadViewLocked() {
	r.readView.Store(&collectionReadView{
		scopes:             maps.Clone(r.scopes),
		deletedScopes:      maps.Clone(r.deletedScopes),
		collections:        maps.Clone(r.collections),
		deletedCollections: maps.Clone(r.deletedCollections),
		defaultScopeName:   r.defaultScopeName,
		targetScopeName:    r.targetScopeName,
		targetScopeID:      r.targetScopeID,
		mode:               r.mode,
	})
}

func NewCollectionRegistry(
	cfg *config.Dcp,
	manifest *gocbcore.Manifest,
	fallbackCollectionIDs map[uint32]string,
) (*CollectionRegistry, error) {
	defaultScope := config.DefaultScopeName
	targetScope := config.DefaultScopeName
	mode := StreamFilterModeCollections
	configuredNames := make(map[string]struct{})

	if cfg != nil {
		if cfg.ScopeName != "" {
			targetScope = cfg.ScopeName
			if !cfg.IsAllScopes() {
				defaultScope = cfg.ScopeName
			}
		}
		switch {
		case cfg.IsAllScopes():
			mode = StreamFilterModeBucket
		case cfg.IsAllCollections():
			mode = StreamFilterModeScope
		default:
			mode = StreamFilterModeCollections
			for _, name := range cfg.CollectionNames {
				configuredNames[name] = struct{}{}
			}
		}
	}

	r := &CollectionRegistry{
		scopes:              make(map[uint32]string),
		deletedScopes:       make(map[uint32]string),
		collections:         make(map[uint32]CollectionMeta),
		deletedCollections:  make(map[uint32]CollectionMeta),
		activeCollectionIDs: make(map[uint32]struct{}),
		configuredNames:     configuredNames,
		seenEvents:          make(map[systemEventKey]struct{}),
		defaultScopeName:    defaultScope,
		targetScopeName:     targetScope,
		mode:                mode,
	}

	if manifest != nil {
		r.collectionsTracked = true
		if err := r.loadFromManifestLocked(manifest, true); err != nil {
			return nil, err
		}
		return r, nil
	}

	r.collectionsTracked = len(fallbackCollectionIDs) > 0
	r.scopes[0] = defaultScope
	for id, name := range fallbackCollectionIDs {
		r.collections[id] = CollectionMeta{
			ID:        id,
			Name:      name,
			ScopeID:   0,
			ScopeName: defaultScope,
		}
		r.activeCollectionIDs[id] = struct{}{}
	}
	r.metric.ActiveCollections = len(r.activeCollectionIDs)
	r.publishReadViewLocked()
	return r, nil
}

func (r *CollectionRegistry) indexManifestEntriesLocked(manifest *gocbcore.Manifest) *gocbcore.ManifestScope {
	seenScopes := make(map[uint32]struct{}, len(manifest.Scopes))
	seenCollections := make(map[uint32]struct{})
	var matchedScope *gocbcore.ManifestScope
	for i := range manifest.Scopes {
		sc := &manifest.Scopes[i]
		seenScopes[sc.UID] = struct{}{}
		r.scopes[sc.UID] = sc.Name
		delete(r.deletedScopes, sc.UID)

		if sc.Name == r.targetScopeName {
			matchedScope = sc
		}

		for _, col := range sc.Collections {
			seenCollections[col.UID] = struct{}{}
			var ttl uint32
			if col.MaxTTL > 0 {
				ttl = uint32(col.MaxTTL)
			}
			r.collections[col.UID] = CollectionMeta{
				ID:        col.UID,
				Name:      col.Name,
				ScopeID:   sc.UID,
				ScopeName: sc.Name,
				MaxTTL:    ttl,
			}
			delete(r.deletedCollections, col.UID)
		}
	}

	// Prune scopes and collections absent from the authoritative manifest snapshot.
	for scopeID, scopeName := range r.scopes {
		if _, ok := seenScopes[scopeID]; !ok {
			r.deletedScopes[scopeID] = scopeName
			delete(r.scopes, scopeID)
		}
	}
	for colID, meta := range r.collections {
		if _, ok := seenCollections[colID]; !ok {
			r.deletedCollections[colID] = meta
			delete(r.collections, colID)
		}
	}
	return matchedScope
}

func (r *CollectionRegistry) resolveExplicitCollectionsLocked(matchedScope *gocbcore.ManifestScope, strict bool) error {
	if matchedScope == nil {
		if strict {
			return fmt.Errorf("scope %q not found in bucket manifest", r.targetScopeName)
		}
		r.targetScopeDeleted = true
		r.activeCollectionIDs = make(map[uint32]struct{})
		return nil
	}

	r.targetScopeID = matchedScope.UID
	r.targetScopeDeleted = false
	byName := make(map[string]uint32, len(matchedScope.Collections))
	for _, col := range matchedScope.Collections {
		byName[col.Name] = col.UID
	}
	r.activeCollectionIDs = make(map[uint32]struct{}, len(r.configuredNames))
	for name := range r.configuredNames {
		cid, ok := byName[name]
		if !ok {
			if strict {
				return fmt.Errorf("collection %q in scope %q not found in bucket manifest", name, r.targetScopeName)
			}
			continue
		}
		r.activeCollectionIDs[cid] = struct{}{}
	}
	return nil
}

func (r *CollectionRegistry) loadFromManifestLocked(manifest *gocbcore.Manifest, strict bool) error {
	if manifest == nil {
		return nil
	}

	if !strict && manifest.UID < r.manifestUID {
		return nil
	}

	if manifest.UID > r.manifestUID {
		r.manifestUID = manifest.UID
		r.metric.ManifestUID = manifest.UID
	}
	if manifest.UID > r.syncedManifestUID {
		r.syncedManifestUID = manifest.UID
	}

	matchedScope := r.indexManifestEntriesLocked(manifest)

	switch r.mode {
	case StreamFilterModeBucket:
		r.activeCollectionIDs = make(map[uint32]struct{}, len(r.collections))
		for id := range r.collections {
			r.activeCollectionIDs[id] = struct{}{}
		}
	case StreamFilterModeScope:
		if matchedScope == nil {
			if strict {
				return fmt.Errorf("scope %q not found in bucket manifest", r.targetScopeName)
			}
			r.targetScopeDeleted = true
			r.activeCollectionIDs = make(map[uint32]struct{})
		} else {
			r.targetScopeID = matchedScope.UID
			r.targetScopeDeleted = false
			r.activeCollectionIDs = make(map[uint32]struct{}, len(matchedScope.Collections))
			for _, col := range matchedScope.Collections {
				r.activeCollectionIDs[col.UID] = struct{}{}
			}
		}
	case StreamFilterModeCollections:
		if err := r.resolveExplicitCollectionsLocked(matchedScope, strict); err != nil {
			return err
		}
	}

	r.metric.ActiveCollections = len(r.activeCollectionIDs)
	r.publishReadViewLocked()
	return nil
}

// SyncManifest refreshes the registry from a fresh Couchbase manifest snapshot
// (non-strict so dropped collections/scopes are pruned rather than causing errors).
func (r *CollectionRegistry) SyncManifest(manifest *gocbcore.Manifest) {
	if r == nil || manifest == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	_ = r.loadFromManifestLocked(manifest, false)
}

func (r *CollectionRegistry) ActiveFilter() StreamFilter {
	r.mu.RLock()
	defer r.mu.RUnlock()

	filter := StreamFilter{
		Mode:    r.mode,
		ScopeID: r.targetScopeID,
	}
	if r.mode == StreamFilterModeCollections {
		ids := make([]uint32, 0, len(r.activeCollectionIDs))
		for id := range r.activeCollectionIDs {
			ids = append(ids, id)
		}
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		filter.CollectionIDs = ids
	}
	return filter
}

func (r *CollectionRegistry) HasActiveTargets() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if !r.collectionsTracked {
		return true
	}

	switch r.mode {
	case StreamFilterModeBucket:
		return true
	case StreamFilterModeScope:
		return !r.targetScopeDeleted
	case StreamFilterModeCollections:
		return len(r.activeCollectionIDs) > 0
	default:
		return len(r.activeCollectionIDs) > 0
	}
}

func (r *CollectionRegistry) ActiveCollectionIDsMap() map[uint32]string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	out := make(map[uint32]string, len(r.activeCollectionIDs))
	for id := range r.activeCollectionIDs {
		if meta, ok := r.collections[id]; ok {
			out[id] = meta.Name
		}
	}
	return out
}

func (r *CollectionRegistry) ResolveCollection(collectionID uint32) (string, string) {
	if view := r.readView.Load(); view != nil {
		if meta, ok := view.collections[collectionID]; ok {
			return meta.ScopeName, meta.Name
		}
		if meta, ok := view.deletedCollections[collectionID]; ok {
			return meta.ScopeName, meta.Name
		}
		return view.defaultScopeName, DefaultCollectionName
	}

	r.mu.RLock()
	defer r.mu.RUnlock()

	if meta, ok := r.collections[collectionID]; ok {
		return meta.ScopeName, meta.Name
	}
	if meta, ok := r.deletedCollections[collectionID]; ok {
		return meta.ScopeName, meta.Name
	}
	return r.defaultScopeName, DefaultCollectionName
}

func (r *CollectionRegistry) ResolveScope(scopeID uint32) string {
	if view := r.readView.Load(); view != nil {
		if name, ok := view.scopes[scopeID]; ok {
			return name
		}
		if name, ok := view.deletedScopes[scopeID]; ok {
			return name
		}
		if scopeID == 0 {
			return config.DefaultScopeName
		}
		if view.mode != StreamFilterModeBucket && scopeID == view.targetScopeID {
			return view.targetScopeName
		}
		return view.defaultScopeName
	}

	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.resolveScopeLocked(scopeID)
}

func (r *CollectionRegistry) resolveScopeLocked(scopeID uint32) string {
	if name, ok := r.scopes[scopeID]; ok {
		return name
	}
	if name, ok := r.deletedScopes[scopeID]; ok {
		return name
	}
	if scopeID == 0 {
		return config.DefaultScopeName
	}
	if r.mode != StreamFilterModeBucket && scopeID == r.targetScopeID {
		return r.targetScopeName
	}
	return r.defaultScopeName
}

func (r *CollectionRegistry) recordManifestLocked(manifestUID uint64, key systemEventKey) bool {
	if manifestUID > r.manifestUID {
		r.manifestUID = manifestUID
		r.metric.ManifestUID = manifestUID
	}
	if manifestUID > 0 && manifestUID <= r.evictedBelowManifestUID {
		return false
	}
	if _, seen := r.seenEvents[key]; seen {
		return false
	}
	if len(r.seenEvents) >= maxSeenSystemEvents {
		var maxEvicted uint64
		for k := range r.seenEvents {
			if k.manifestUID < r.manifestUID {
				if k.manifestUID > maxEvicted {
					maxEvicted = k.manifestUID
				}
				delete(r.seenEvents, k)
			}
		}
		if maxEvicted > r.evictedBelowManifestUID {
			r.evictedBelowManifestUID = maxEvicted
		}
	}
	r.seenEvents[key] = struct{}{}
	return true
}

func (r *CollectionRegistry) shouldTombstoneCollectionCreationLocked(
	ev models.DcpCollectionCreation,
	meta CollectionMeta,
	alreadyActive bool,
) bool {
	_, alreadyDeleted := r.deletedCollections[ev.CollectionID]
	_, scopeDeleted := r.deletedScopes[ev.ScopeID]
	historicalMissing := r.syncedManifestUID > 0 && ev.ManifestUID > 0 && ev.ManifestUID <= r.syncedManifestUID && !alreadyActive
	if !alreadyDeleted && !scopeDeleted && !historicalMissing {
		return false
	}
	if !alreadyDeleted {
		r.deletedCollections[ev.CollectionID] = meta
		r.publishReadViewLocked()
	}
	return true
}

func (r *CollectionRegistry) activateCollectionLocked(scopeID, collectionID uint32, colName string) {
	switch r.mode {
	case StreamFilterModeBucket:
		r.activeCollectionIDs[collectionID] = struct{}{}
	case StreamFilterModeScope:
		if scopeID == r.targetScopeID && !r.targetScopeDeleted {
			r.activeCollectionIDs[collectionID] = struct{}{}
		}
	case StreamFilterModeCollections:
		if scopeID == r.targetScopeID && !r.targetScopeDeleted {
			if _, watched := r.configuredNames[colName]; watched {
				r.activeCollectionIDs[collectionID] = struct{}{}
			}
		}
	}
}

func (r *CollectionRegistry) ApplyCollectionCreated(ev models.DcpCollectionCreation) (models.DcpCollectionCreation, bool) {
	if ev.DcpCollectionCreation == nil {
		return ev, false
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	colName := string(ev.Key)
	if colName == "" {
		colName = ev.CollectionName
	}
	scopeName := r.resolveScopeLocked(ev.ScopeID)

	ev.ScopeName = scopeName
	ev.CollectionName = colName

	first := r.recordManifestLocked(ev.ManifestUID, systemEventKey{
		manifestUID:  ev.ManifestUID,
		scopeID:      ev.ScopeID,
		collectionID: ev.CollectionID,
		kind:         sysEventCollectionCreated,
	})
	if first {
		r.metric.CollectionCreated++
	}

	meta := CollectionMeta{
		ID:        ev.CollectionID,
		Name:      colName,
		ScopeID:   ev.ScopeID,
		ScopeName: scopeName,
		MaxTTL:    ev.Ttl,
	}

	// Couchbase never reuses CollectionIDs. Never resurrect a collection that has
	// already been deleted, belongs to a deleted scope, or predates the synced
	// manifest snapshot without existing in it.
	_, alreadyActive := r.collections[ev.CollectionID]
	if r.shouldTombstoneCollectionCreationLocked(ev, meta, alreadyActive) {
		return ev, first
	}

	if !first && alreadyActive {
		return ev, false
	}

	r.collections[ev.CollectionID] = meta
	delete(r.deletedCollections, ev.CollectionID)
	r.activateCollectionLocked(ev.ScopeID, ev.CollectionID, colName)
	r.metric.ActiveCollections = len(r.activeCollectionIDs)
	r.publishReadViewLocked()

	return ev, first
}

func (r *CollectionRegistry) ApplyCollectionDeleted(ev models.DcpCollectionDeletion) (models.DcpCollectionDeletion, bool) {
	if ev.DcpCollectionDeletion == nil {
		return ev, false
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	var scopeName, colName string
	if meta, ok := r.collections[ev.CollectionID]; ok {
		scopeName = meta.ScopeName
		colName = meta.Name
		r.deletedCollections[ev.CollectionID] = meta
		delete(r.collections, ev.CollectionID)
	} else if meta, ok := r.deletedCollections[ev.CollectionID]; ok {
		scopeName = meta.ScopeName
		colName = meta.Name
	} else {
		scopeName = r.resolveScopeLocked(ev.ScopeID)
		colName = ev.CollectionName
		r.deletedCollections[ev.CollectionID] = CollectionMeta{
			ID:        ev.CollectionID,
			Name:      colName,
			ScopeID:   ev.ScopeID,
			ScopeName: scopeName,
		}
	}

	delete(r.activeCollectionIDs, ev.CollectionID)
	r.metric.ActiveCollections = len(r.activeCollectionIDs)
	r.publishReadViewLocked()

	ev.ScopeName = scopeName
	ev.CollectionName = colName

	first := r.recordManifestLocked(ev.ManifestUID, systemEventKey{
		manifestUID:  ev.ManifestUID,
		scopeID:      ev.ScopeID,
		collectionID: ev.CollectionID,
		kind:         sysEventCollectionDeleted,
	})
	if first {
		r.metric.CollectionDeleted++
	}
	return ev, first
}

func (r *CollectionRegistry) ApplyCollectionFlushed(ev models.DcpCollectionFlush) (models.DcpCollectionFlush, bool) {
	if ev.DcpCollectionFlush == nil {
		return ev, false
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if meta, ok := r.collections[ev.CollectionID]; ok {
		ev.ScopeName = meta.ScopeName
		ev.CollectionName = meta.Name
	} else if meta, ok := r.deletedCollections[ev.CollectionID]; ok {
		ev.ScopeName = meta.ScopeName
		ev.CollectionName = meta.Name
	} else {
		ev.ScopeName = r.defaultScopeName
	}

	first := r.recordManifestLocked(ev.ManifestUID, systemEventKey{
		manifestUID:  ev.ManifestUID,
		collectionID: ev.CollectionID,
		kind:         sysEventCollectionFlushed,
	})
	if first {
		r.metric.CollectionFlushed++
	}
	return ev, first
}

func (r *CollectionRegistry) ApplyCollectionModified(ev models.DcpCollectionModification) (models.DcpCollectionModification, bool) {
	if ev.DcpCollectionModification == nil {
		return ev, false
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	first := r.recordManifestLocked(ev.ManifestUID, systemEventKey{
		manifestUID:  ev.ManifestUID,
		collectionID: ev.CollectionID,
		kind:         sysEventCollectionModified,
	})
	if first {
		r.metric.CollectionModified++
	}

	if meta, ok := r.collections[ev.CollectionID]; ok {
		if first && (ev.ManifestUID == 0 || ev.ManifestUID >= r.syncedManifestUID) {
			meta.MaxTTL = ev.Ttl
			r.collections[ev.CollectionID] = meta
			r.publishReadViewLocked()
		}
		ev.ScopeName = meta.ScopeName
		ev.CollectionName = meta.Name
	} else if meta, ok := r.deletedCollections[ev.CollectionID]; ok {
		ev.ScopeName = meta.ScopeName
		ev.CollectionName = meta.Name
	} else {
		ev.ScopeName = r.defaultScopeName
	}

	return ev, first
}

func (r *CollectionRegistry) ApplyScopeCreated(ev models.DcpScopeCreation) (models.DcpScopeCreation, bool) {
	if ev.DcpScopeCreation == nil {
		return ev, false
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	scopeName := string(ev.Key)
	if scopeName == "" {
		scopeName = ev.ScopeName
	}
	ev.ScopeName = scopeName

	first := r.recordManifestLocked(ev.ManifestUID, systemEventKey{
		manifestUID: ev.ManifestUID,
		scopeID:     ev.ScopeID,
		kind:        sysEventScopeCreated,
	})
	if first {
		r.metric.ScopeCreated++
	}

	_, alreadyActive := r.scopes[ev.ScopeID]
	_, alreadyDeleted := r.deletedScopes[ev.ScopeID]
	historicalMissing := r.syncedManifestUID > 0 && ev.ManifestUID > 0 && ev.ManifestUID <= r.syncedManifestUID && !alreadyActive
	if alreadyDeleted || historicalMissing {
		if !alreadyDeleted {
			r.deletedScopes[ev.ScopeID] = scopeName
			r.publishReadViewLocked()
		}
		return ev, first
	}

	if !first && alreadyActive {
		return ev, false
	}

	r.scopes[ev.ScopeID] = scopeName
	delete(r.deletedScopes, ev.ScopeID)

	if (r.mode == StreamFilterModeScope || r.mode == StreamFilterModeCollections) && scopeName == r.targetScopeName {
		if r.targetScopeDeleted || ev.ScopeID >= r.targetScopeID {
			r.targetScopeID = ev.ScopeID
			r.targetScopeDeleted = false
		}
	}
	r.publishReadViewLocked()

	return ev, first
}

func (r *CollectionRegistry) ApplyScopeDeleted(ev models.DcpScopeDeletion) (models.DcpScopeDeletion, bool) {
	if ev.DcpScopeDeletion == nil {
		return ev, false
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	scopeName := r.resolveScopeLocked(ev.ScopeID)
	r.deletedScopes[ev.ScopeID] = scopeName
	delete(r.scopes, ev.ScopeID)

	if (r.mode == StreamFilterModeScope || r.mode == StreamFilterModeCollections) && ev.ScopeID == r.targetScopeID {
		r.targetScopeDeleted = true
	}

	for cid, meta := range r.collections {
		if meta.ScopeID == ev.ScopeID {
			r.deletedCollections[cid] = meta
			delete(r.collections, cid)
			delete(r.activeCollectionIDs, cid)
		}
	}
	r.metric.ActiveCollections = len(r.activeCollectionIDs)
	r.publishReadViewLocked()

	ev.ScopeName = scopeName

	first := r.recordManifestLocked(ev.ManifestUID, systemEventKey{
		manifestUID: ev.ManifestUID,
		scopeID:     ev.ScopeID,
		kind:        sysEventScopeDeleted,
	})
	if first {
		r.metric.ScopeDeleted++
	}
	return ev, first
}

func (r *CollectionRegistry) GetMetric() CollectionRegistryMetric {
	if r == nil {
		return CollectionRegistryMetric{}
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.metric
}
