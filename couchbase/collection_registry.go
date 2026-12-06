package couchbase

import (
	"fmt"
	"maps"
	"slices"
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
	ScopeDeleted  bool
}

type CollectionMeta struct {
	Name          string
	ScopeName     string
	createdAtUID  uint64
	modifiedAtUID uint64
	ID            uint32
	ScopeID       uint32
	MaxTTL        uint32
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

const (
	maxSeenSystemEvents     = 4096
	hardMaxSeenSystemEvents = 65536
	maxDeletedTombstones    = 4096
)

type systemEventKey struct {
	manifestUID  uint64
	scopeID      uint32
	collectionID uint32
	kind         systemEventKind
}

type collectionReadView struct {
	scopes             map[uint32]string
	deletedScopes      map[uint32]string
	multiScopeNames    map[uint32]string
	collections        map[uint32]CollectionMeta
	deletedCollections map[uint32]CollectionMeta
	defaultScopeName   string
	targetScopeName    string
	targetScopeID      uint32
	mode               StreamFilterMode
}

type deletedTombstoneEntry struct {
	deletedAtUID uint64
	id           uint32
}

type scopeFilterTarget struct {
	name            string
	collectionNames map[string]struct{}
	scopeID         uint32
	allCollections  bool
	hasScopeID      bool
	deleted         bool
}

// CollectionRegistry tracks live Couchbase scope & collection metadata across
// DCP streams, deduplicates per-vBucket system events by ManifestUID, keeps a
// tombstone name cache for recently dropped collections/scopes so in-flight
// events still resolve human-readable names, and maintains active stream filters.
type CollectionRegistry struct {
	readView                         atomic.Pointer[collectionReadView]
	scopes                           map[uint32]string
	scopeCreatedUID                  map[uint32]uint64
	deletedScopes                    map[uint32]string
	deletedScopeUID                  map[uint32]uint64
	deletedScopeOrder                []deletedTombstoneEntry
	collections                      map[uint32]CollectionMeta
	deletedCollections               map[uint32]CollectionMeta
	deletedCollectionUID             map[uint32]uint64
	deletedCollectionOrder           []deletedTombstoneEntry
	activeCollectionIDs              map[uint32]struct{}
	configuredNames                  map[string]struct{}
	scopeFilters                     map[string]*scopeFilterTarget
	seenEvents                       map[systemEventKey]struct{}
	pendingModifications             map[uint32]pendingCollectionMod
	defaultScopeName                 string
	targetScopeName                  string
	metric                           CollectionRegistryMetric
	manifestUID                      uint64
	syncedManifestUID                uint64
	evictedBelowManifestUID          uint64
	evictedScopeTombstoneMaxUID      uint64
	evictedCollectionTombstoneMaxUID uint64
	nextSeenEventsEvictAt            int
	mode                             StreamFilterMode
	targetScopeID                    uint32
	hasTargetScopeID                 bool
	targetScopeDeleted               bool
	multiScope                       bool
	collectionsTracked               bool
	mu                               sync.RWMutex
}

type pendingCollectionMod struct {
	manifestUID uint64
	maxTTL      uint32
}

const maxPendingCollectionMods = 4096

func (r *CollectionRegistry) publishReadViewLocked() {
	var multiScopeNames map[uint32]string
	if r.multiScope && len(r.scopeFilters) > 0 {
		multiScopeNames = make(map[uint32]string, len(r.scopeFilters))
		for _, target := range r.scopeFilters {
			if target != nil && target.hasScopeID && target.name != "" {
				multiScopeNames[target.scopeID] = target.name
			}
		}
	}
	r.readView.Store(&collectionReadView{
		scopes:             maps.Clone(r.scopes),
		deletedScopes:      maps.Clone(r.deletedScopes),
		multiScopeNames:    multiScopeNames,
		collections:        maps.Clone(r.collections),
		deletedCollections: maps.Clone(r.deletedCollections),
		defaultScopeName:   r.defaultScopeName,
		targetScopeName:    r.targetScopeName,
		targetScopeID:      r.targetScopeID,
		mode:               r.mode,
	})
}

func initScopeFilterConfig(cfg *config.Dcp) (
	defaultScope string,
	targetScope string,
	mode StreamFilterMode,
	configuredNames map[string]struct{},
	scopeFilters map[string]*scopeFilterTarget,
	multiScope bool,
) {
	defaultScope = config.DefaultScopeName
	targetScope = config.DefaultScopeName
	mode = StreamFilterModeCollections
	configuredNames = make(map[string]struct{})
	if cfg == nil {
		return defaultScope, targetScope, mode, configuredNames, nil, false
	}
	if len(cfg.Scopes) > 0 {
		if cfg.IsAllScopes() {
			return defaultScope, config.WildcardScopeName, StreamFilterModeBucket, configuredNames, nil, false
		}
		if len(cfg.Scopes) == 1 {
			sf := cfg.Scopes[0]
			if sf.Name != "" {
				targetScope = sf.Name
				defaultScope = sf.Name
			}
			if slices.Contains(sf.Collections, config.WildcardCollectionName) {
				return defaultScope, targetScope, StreamFilterModeScope, configuredNames, nil, false
			}
			for _, name := range sf.Collections {
				configuredNames[name] = struct{}{}
			}
			return defaultScope, targetScope, StreamFilterModeCollections, configuredNames, nil, false
		}
		scopeFilters = make(map[string]*scopeFilterTarget, len(cfg.Scopes))
		for _, sf := range cfg.Scopes {
			allCols := slices.Contains(sf.Collections, config.WildcardCollectionName)
			cols := make(map[string]struct{}, len(sf.Collections))
			if !allCols {
				for _, name := range sf.Collections {
					cols[name] = struct{}{}
				}
			}
			scopeFilters[sf.Name] = &scopeFilterTarget{
				name:            sf.Name,
				collectionNames: cols,
				allCollections:  allCols,
			}
		}
		return defaultScope, "", StreamFilterModeCollections, configuredNames, scopeFilters, true
	}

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
	return defaultScope, targetScope, mode, configuredNames, nil, false
}

func NewCollectionRegistry(
	cfg *config.Dcp,
	manifest *gocbcore.Manifest,
	fallbackCollectionIDs map[uint32]string,
) (*CollectionRegistry, error) {
	defaultScope, targetScope, mode, configuredNames, scopeFilters, multiScope := initScopeFilterConfig(cfg)

	r := &CollectionRegistry{
		scopes:               make(map[uint32]string),
		scopeCreatedUID:      make(map[uint32]uint64),
		deletedScopes:        make(map[uint32]string),
		deletedScopeUID:      make(map[uint32]uint64),
		collections:          make(map[uint32]CollectionMeta),
		deletedCollections:   make(map[uint32]CollectionMeta),
		deletedCollectionUID: make(map[uint32]uint64),
		activeCollectionIDs:  make(map[uint32]struct{}),
		configuredNames:      configuredNames,
		scopeFilters:         scopeFilters,
		seenEvents:           make(map[systemEventKey]struct{}),
		defaultScopeName:     defaultScope,
		targetScopeName:      targetScope,
		mode:                 mode,
		multiScope:           multiScope,
	}

	if manifest != nil {
		r.collectionsTracked = true
		if err := r.loadFromManifestLocked(manifest, true); err != nil {
			return nil, err
		}
		return r, nil
	}

	r.collectionsTracked = len(fallbackCollectionIDs) > 0
	if !r.multiScope && targetScope == config.DefaultScopeName {
		r.hasTargetScopeID = true
	}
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
		delete(r.scopeCreatedUID, sc.UID)
		delete(r.deletedScopes, sc.UID)
		delete(r.deletedScopeUID, sc.UID)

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
			delete(r.deletedCollectionUID, col.UID)
		}
	}

	// Prune scopes and collections absent from the authoritative manifest snapshot,
	// preserving live entries observed on DCP at a strictly newer ManifestUID.
	for scopeID, scopeName := range r.scopes {
		if _, ok := seenScopes[scopeID]; !ok {
			if manifest.UID > 0 && r.scopeCreatedUID[scopeID] > manifest.UID {
				continue
			}
			r.putDeletedScopeLocked(scopeID, scopeName, manifest.UID)
			delete(r.scopes, scopeID)
			delete(r.scopeCreatedUID, scopeID)
		}
	}
	for colID, meta := range r.collections {
		if _, ok := seenCollections[colID]; !ok {
			if manifest.UID > 0 && meta.createdAtUID > manifest.UID {
				continue
			}
			r.putDeletedCollectionLocked(colID, meta, manifest.UID)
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
	r.hasTargetScopeID = true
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
	if !strict && manifest.UID > 0 && manifest.UID == r.syncedManifestUID && r.manifestUID == manifest.UID {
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
		if err := r.applyScopeManifestLocked(matchedScope, manifest.UID, strict); err != nil {
			return err
		}
	case StreamFilterModeCollections:
		if r.multiScope {
			if err := r.applyMultiScopeManifestLocked(manifest, strict); err != nil {
				return err
			}
		} else if err := r.applyCollectionsManifestLocked(matchedScope, manifest.UID, strict); err != nil {
			return err
		}
	}

	r.metric.ActiveCollections = len(r.activeCollectionIDs)
	r.publishReadViewLocked()
	return nil
}

func (r *CollectionRegistry) retainNewerForTargetLocked(target *scopeFilterTarget, manifestUID uint64, allInScope bool) {
	for cid, meta := range r.collections {
		if meta.ScopeID != target.scopeID {
			continue
		}
		if !allInScope && (manifestUID == 0 || meta.createdAtUID <= manifestUID) {
			continue
		}
		if !target.allCollections {
			if _, watched := target.collectionNames[meta.Name]; !watched {
				continue
			}
		}
		r.activeCollectionIDs[cid] = struct{}{}
	}
}

func (r *CollectionRegistry) applyMultiScopeTargetLocked(
	target *scopeFilterTarget,
	sc *gocbcore.ManifestScope,
	manifestUID uint64,
	strict bool,
) error {
	if sc == nil {
		if strict {
			return fmt.Errorf("scope %q not found in bucket manifest", target.name)
		}
		if manifestUID > 0 && target.hasScopeID &&
			r.scopeCreatedUID[target.scopeID] > manifestUID &&
			r.scopes[target.scopeID] == target.name {
			r.retainNewerForTargetLocked(target, manifestUID, true)
			return nil
		}
		target.deleted = true
		return nil
	}
	target.scopeID = sc.UID
	target.hasScopeID = true
	target.deleted = false
	if target.allCollections {
		for _, col := range sc.Collections {
			r.activeCollectionIDs[col.UID] = struct{}{}
		}
	} else {
		byName := make(map[string]uint32, len(sc.Collections))
		for _, col := range sc.Collections {
			byName[col.Name] = col.UID
		}
		names := make([]string, 0, len(target.collectionNames))
		for name := range target.collectionNames {
			names = append(names, name)
		}
		slices.Sort(names)
		for _, name := range names {
			cid, ok := byName[name]
			if !ok {
				if strict {
					return fmt.Errorf("collection %q in scope %q not found in bucket manifest", name, target.name)
				}
				continue
			}
			r.activeCollectionIDs[cid] = struct{}{}
		}
	}
	if !strict {
		r.retainNewerForTargetLocked(target, manifestUID, false)
	}
	return nil
}

func (r *CollectionRegistry) applyMultiScopeManifestLocked(manifest *gocbcore.Manifest, strict bool) error {
	byName := make(map[string]*gocbcore.ManifestScope, len(manifest.Scopes))
	for i := range manifest.Scopes {
		sc := &manifest.Scopes[i]
		byName[sc.Name] = sc
	}
	scopeNames := make([]string, 0, len(r.scopeFilters))
	for name := range r.scopeFilters {
		scopeNames = append(scopeNames, name)
	}
	slices.Sort(scopeNames)

	r.activeCollectionIDs = make(map[uint32]struct{})
	for _, name := range scopeNames {
		if err := r.applyMultiScopeTargetLocked(r.scopeFilters[name], byName[name], manifest.UID, strict); err != nil {
			return err
		}
	}
	return nil
}

func (r *CollectionRegistry) hasNewerTargetScopeLocked(manifestUID uint64) bool {
	return r.hasTargetScopeID && manifestUID > 0 &&
		r.scopeCreatedUID[r.targetScopeID] > manifestUID &&
		r.scopes[r.targetScopeID] == r.targetScopeName
}

func (r *CollectionRegistry) applyScopeManifestLocked(matchedScope *gocbcore.ManifestScope, manifestUID uint64, strict bool) error {
	if matchedScope == nil {
		if strict {
			return fmt.Errorf("scope %q not found in bucket manifest", r.targetScopeName)
		}
		if !r.hasNewerTargetScopeLocked(manifestUID) {
			r.targetScopeDeleted = true
			r.activeCollectionIDs = make(map[uint32]struct{})
		}
		return nil
	}
	r.targetScopeID = matchedScope.UID
	r.hasTargetScopeID = true
	r.targetScopeDeleted = false
	r.activeCollectionIDs = make(map[uint32]struct{}, len(matchedScope.Collections))
	for _, col := range matchedScope.Collections {
		r.activeCollectionIDs[col.UID] = struct{}{}
	}
	r.retainNewerActiveCollectionsLocked(manifestUID, false)
	return nil
}

func (r *CollectionRegistry) applyCollectionsManifestLocked(matchedScope *gocbcore.ManifestScope, manifestUID uint64, strict bool) error {
	if matchedScope == nil && !strict && r.hasNewerTargetScopeLocked(manifestUID) {
		return nil
	}
	if err := r.resolveExplicitCollectionsLocked(matchedScope, strict); err != nil {
		return err
	}
	if !strict && !r.targetScopeDeleted {
		r.retainNewerActiveCollectionsLocked(manifestUID, true)
	}
	return nil
}

func (r *CollectionRegistry) retainNewerActiveCollectionsLocked(manifestUID uint64, checkConfigured bool) {
	if manifestUID == 0 {
		return
	}
	for cid, meta := range r.collections {
		if meta.createdAtUID <= manifestUID || meta.ScopeID != r.targetScopeID {
			continue
		}
		if checkConfigured {
			if _, watched := r.configuredNames[meta.Name]; !watched {
				continue
			}
		}
		r.activeCollectionIDs[cid] = struct{}{}
	}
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

// ActiveFilterWithCollectionIDs atomically returns the active StreamFilter and
// a sorted snapshot of active collection IDs under a single read lock.
func (r *CollectionRegistry) ActiveFilterWithCollectionIDs() (StreamFilter, []uint32) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	ids := make([]uint32, 0, len(r.activeCollectionIDs))
	for id := range r.activeCollectionIDs {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	filter := StreamFilter{
		Mode:         r.mode,
		ScopeID:      r.targetScopeID,
		ScopeDeleted: r.mode == StreamFilterModeScope && r.targetScopeDeleted,
	}
	if r.mode == StreamFilterModeCollections {
		filter.CollectionIDs = ids
	}
	return filter, ids
}

func (r *CollectionRegistry) ActiveFilter() StreamFilter {
	filter, _ := r.ActiveFilterWithCollectionIDs()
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

func isAuthoritativeTombstone(createUID, deletedAtUID uint64) bool {
	return createUID == 0 || deletedAtUID == 0 || createUID <= deletedAtUID
}

func evictMinTombstone(
	order []deletedTombstoneEntry,
	skipID uint32,
	isLive func(id uint32, uid uint64) bool,
) ([]deletedTombstoneEntry, deletedTombstoneEntry, bool) {
	// Compact stale entries whose ID was restored or superseded.
	writeIdx := 0
	for _, entry := range order {
		if isLive(entry.id, entry.deletedAtUID) {
			order[writeIdx] = entry
			writeIdx++
		}
	}
	order = order[:writeIdx]

	minIdx := -1
	for i, entry := range order {
		if entry.id == skipID {
			continue
		}
		if minIdx == -1 || entry.deletedAtUID < order[minIdx].deletedAtUID {
			minIdx = i
		}
	}
	if minIdx == -1 {
		return order, deletedTombstoneEntry{}, false
	}
	victim := order[minIdx]
	order[minIdx] = order[len(order)-1]
	return order[:len(order)-1], victim, true
}

func putDeletedTombstone[T any](
	entries map[uint32]T,
	uids *map[uint32]uint64,
	order *[]deletedTombstoneEntry,
	evictedMax *uint64,
	id uint32,
	val T,
	deletedAtUID uint64,
) {
	if *uids == nil {
		*uids = make(map[uint32]uint64)
	}
	prevUID, existed := (*uids)[id]
	effectiveUID := max(prevUID, deletedAtUID)
	if !existed || effectiveUID != prevUID {
		(*uids)[id] = effectiveUID
		*order = append(*order, deletedTombstoneEntry{id: id, deletedAtUID: effectiveUID})
	}
	entries[id] = val
	if len(*order) > 2*max(len(entries), 64) {
		compacted := (*order)[:0]
		for _, item := range *order {
			if _, present := entries[item.id]; present && (*uids)[item.id] == item.deletedAtUID {
				compacted = append(compacted, item)
			}
		}
		*order = compacted
	}
	for len(entries) > maxDeletedTombstones && len(*order) > 0 {
		nextOrder, victim, ok := evictMinTombstone(*order, id, func(candID uint32, uid uint64) bool {
			if _, present := entries[candID]; !present {
				return false
			}
			return (*uids)[candID] == uid
		})
		*order = nextOrder
		if !ok {
			break
		}
		delete(entries, victim.id)
		delete(*uids, victim.id)
		if victim.deletedAtUID > *evictedMax {
			*evictedMax = victim.deletedAtUID
		}
	}
}

func (r *CollectionRegistry) putDeletedScopeLocked(scopeID uint32, scopeName string, deletedAtUID uint64) {
	putDeletedTombstone(
		r.deletedScopes, &r.deletedScopeUID, &r.deletedScopeOrder, &r.evictedScopeTombstoneMaxUID,
		scopeID, scopeName, deletedAtUID,
	)
}

func (r *CollectionRegistry) putDeletedCollectionLocked(colID uint32, meta CollectionMeta, deletedAtUID uint64) {
	putDeletedTombstone(
		r.deletedCollections, &r.deletedCollectionUID, &r.deletedCollectionOrder, &r.evictedCollectionTombstoneMaxUID,
		colID, meta, deletedAtUID,
	)
}

func resolveMetaScope(meta CollectionMeta, scopes, deletedScopes map[uint32]string, defaultScope string) string {
	if meta.ScopeName != "" {
		return meta.ScopeName
	}
	if name, ok := scopes[meta.ScopeID]; ok && name != "" {
		return name
	}
	if name, ok := deletedScopes[meta.ScopeID]; ok && name != "" {
		return name
	}
	if meta.ScopeID == 0 {
		return config.DefaultScopeName
	}
	return defaultScope
}

func (r *CollectionRegistry) resolveDeletedCollectionFallback(scopeName, colName, defaultScope string) (string, string) {
	if scopeName == "" {
		scopeName = defaultScope
	}
	if colName == "" {
		colName = DefaultCollectionName
	}
	return scopeName, colName
}

func (r *CollectionRegistry) ResolveCollection(collectionID uint32) (string, string) {
	if view := r.readView.Load(); view != nil {
		if meta, ok := view.collections[collectionID]; ok {
			return resolveMetaScope(meta, view.scopes, view.deletedScopes, view.defaultScopeName), meta.Name
		}
		if meta, ok := view.deletedCollections[collectionID]; ok {
			scope := resolveMetaScope(meta, view.scopes, view.deletedScopes, view.defaultScopeName)
			return r.resolveDeletedCollectionFallback(scope, meta.Name, view.defaultScopeName)
		}
		return view.defaultScopeName, DefaultCollectionName
	}

	r.mu.RLock()
	defer r.mu.RUnlock()

	if meta, ok := r.collections[collectionID]; ok {
		return resolveMetaScope(meta, r.scopes, r.deletedScopes, r.defaultScopeName), meta.Name
	}
	if meta, ok := r.deletedCollections[collectionID]; ok {
		scope := resolveMetaScope(meta, r.scopes, r.deletedScopes, r.defaultScopeName)
		return r.resolveDeletedCollectionFallback(scope, meta.Name, r.defaultScopeName)
	}
	return r.defaultScopeName, DefaultCollectionName
}

func (r *CollectionRegistry) ResolveScope(scopeID uint32) string {
	if view := r.readView.Load(); view != nil {
		if name, ok := view.scopes[scopeID]; ok {
			return name
		}
		if name, ok := view.deletedScopes[scopeID]; ok && name != "" {
			return name
		}
		if scopeID == 0 {
			return config.DefaultScopeName
		}
		if view.mode != StreamFilterModeBucket && scopeID == view.targetScopeID {
			return view.targetScopeName
		}
		if name, ok := view.multiScopeNames[scopeID]; ok && name != "" {
			return name
		}
		return view.defaultScopeName
	}

	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.resolveScopeLocked(scopeID)
}

func (r *CollectionRegistry) matchMultiScopeNameLocked(scopeID uint32) string {
	for _, target := range r.scopeFilters {
		if target.hasScopeID && target.scopeID == scopeID {
			return target.name
		}
	}
	return ""
}

func (r *CollectionRegistry) resolveScopeLocked(scopeID uint32) string {
	if name, ok := r.scopes[scopeID]; ok {
		return name
	}
	if name, ok := r.deletedScopes[scopeID]; ok && name != "" {
		return name
	}
	if scopeID == 0 {
		return config.DefaultScopeName
	}
	if r.multiScope {
		if name := r.matchMultiScopeNameLocked(scopeID); name != "" {
			return name
		}
		return r.defaultScopeName
	}
	if r.mode != StreamFilterModeBucket && scopeID == r.targetScopeID {
		return r.targetScopeName
	}
	return r.defaultScopeName
}

func (r *CollectionRegistry) knownScopeNameLocked(scopeID uint32) string {
	if name, ok := r.scopes[scopeID]; ok {
		return name
	}
	if name, ok := r.deletedScopes[scopeID]; ok && name != "" {
		return name
	}
	if scopeID == 0 {
		return config.DefaultScopeName
	}
	if r.multiScope {
		return r.matchMultiScopeNameLocked(scopeID)
	}
	if r.mode != StreamFilterModeBucket && scopeID == r.targetScopeID {
		return r.targetScopeName
	}
	return ""
}

// RegisterScopeName caches a scope name observed on the DCP reader path so
// prefetched events enqueued behind CreateScope resolve accurately before the
// worker invokes ApplyScopeCreated. Does not record dedup or metrics.
func (r *CollectionRegistry) RegisterScopeName(scopeID uint32, scopeName string, manifestUID uint64) {
	if r == nil || scopeName == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, active := r.scopes[scopeID]; active {
		if manifestUID > r.scopeCreatedUID[scopeID] {
			r.scopeCreatedUID[scopeID] = manifestUID
		}
		return
	}
	if existing, deleted := r.deletedScopes[scopeID]; deleted {
		if isAuthoritativeTombstone(manifestUID, r.deletedScopeUID[scopeID]) {
			if existing == "" {
				r.deletedScopes[scopeID] = scopeName
				r.healDeletedCollectionsScopeLocked(scopeID, scopeName)
				r.publishReadViewLocked()
			}
			return
		}
		delete(r.deletedScopes, scopeID)
		delete(r.deletedScopeUID, scopeID)
	}
	if r.isHistoricalMissingManifestLocked(manifestUID, r.evictedScopeTombstoneMaxUID) {
		authUID := max(manifestUID, max(r.syncedManifestUID, r.evictedScopeTombstoneMaxUID))
		r.putDeletedScopeLocked(scopeID, scopeName, authUID)
		r.healDeletedCollectionsScopeLocked(scopeID, scopeName)
		r.publishReadViewLocked()
		return
	}
	r.scopes[scopeID] = scopeName
	if manifestUID > 0 {
		r.scopeCreatedUID[scopeID] = manifestUID
	}
	r.healLiveCollectionsScopeLocked(scopeID, scopeName)
	r.publishReadViewLocked()
}

// RegisterCollectionMeta caches collection metadata observed on the DCP reader
// path so prefetched events enqueued behind CreateCollection resolve accurately
// before the worker invokes ApplyCollectionCreated. Does not record dedup or metrics.
func (r *CollectionRegistry) RegisterCollectionMeta(
	scopeID, collectionID uint32,
	colName string,
	maxTTL uint32,
	manifestUID uint64,
) {
	if r == nil || colName == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	if existing, active := r.collections[collectionID]; active {
		if manifestUID > existing.createdAtUID {
			existing.createdAtUID = manifestUID
			r.collections[collectionID] = existing
		}
		return
	}
	meta := CollectionMeta{
		ID:           collectionID,
		Name:         colName,
		ScopeID:      scopeID,
		ScopeName:    r.knownScopeNameLocked(scopeID),
		MaxTTL:       maxTTL,
		createdAtUID: manifestUID,
	}
	if existing, deleted := r.deletedCollections[collectionID]; deleted {
		if isAuthoritativeTombstone(manifestUID, r.deletedCollectionUID[collectionID]) {
			if r.healDeletedCollectionLocked(collectionID, existing, meta) {
				r.publishReadViewLocked()
			}
			return
		}
		delete(r.deletedCollections, collectionID)
		delete(r.deletedCollectionUID, collectionID)
	}
	_, scopeDeleted := r.deletedScopes[scopeID]
	scopeTombstoned := scopeDeleted && isAuthoritativeTombstone(manifestUID, r.deletedScopeUID[scopeID])
	histMissing := r.isHistoricalMissingManifestLocked(manifestUID, r.evictedCollectionTombstoneMaxUID)
	if scopeTombstoned || histMissing {
		authUID := manifestUID
		if scopeTombstoned {
			authUID = max(authUID, r.deletedScopeUID[scopeID])
		}
		if histMissing {
			authUID = max(authUID, max(r.syncedManifestUID, r.evictedCollectionTombstoneMaxUID))
		}
		r.putDeletedCollectionLocked(collectionID, meta, authUID)
		r.publishReadViewLocked()
		return
	}
	r.applyPendingModificationLocked(&meta)
	r.collections[collectionID] = meta
	r.publishReadViewLocked()
}

func (r *CollectionRegistry) isHistoricalMissingManifestLocked(manifestUID, evictedMaxUID uint64) bool {
	if manifestUID == 0 {
		return false
	}
	if r.syncedManifestUID > 0 && manifestUID <= r.syncedManifestUID {
		return true
	}
	return evictedMaxUID > 0 && manifestUID <= evictedMaxUID
}

func (r *CollectionRegistry) healDeletedCollectionLocked(colID uint32, existing, incoming CollectionMeta) bool {
	healed := false
	if existing.Name == "" && incoming.Name != "" {
		existing.Name = incoming.Name
		healed = true
	}
	if existing.ScopeName == "" && incoming.ScopeName != "" {
		existing.ScopeName = incoming.ScopeName
		healed = true
	}
	if existing.MaxTTL == 0 && incoming.MaxTTL != 0 {
		existing.MaxTTL = incoming.MaxTTL
		healed = true
	}
	if healed {
		r.deletedCollections[colID] = existing
	}
	return healed
}

func (r *CollectionRegistry) healDeletedCollectionsScopeLocked(scopeID uint32, scopeName string) {
	if scopeName == "" {
		return
	}
	for cid, meta := range r.deletedCollections {
		if meta.ScopeID == scopeID && meta.ScopeName == "" {
			meta.ScopeName = scopeName
			r.deletedCollections[cid] = meta
		}
	}
}

func (r *CollectionRegistry) healLiveCollectionsScopeLocked(scopeID uint32, scopeName string) bool {
	if scopeName == "" {
		return false
	}
	healed := false
	for cid, meta := range r.collections {
		if meta.ScopeID == scopeID && meta.ScopeName == "" {
			meta.ScopeName = scopeName
			r.collections[cid] = meta
			healed = true
		}
	}
	return healed
}

func (r *CollectionRegistry) applyPendingModificationLocked(meta *CollectionMeta) {
	if meta == nil || len(r.pendingModifications) == 0 {
		return
	}
	pending, ok := r.pendingModifications[meta.ID]
	if !ok {
		return
	}
	if pending.manifestUID >= meta.createdAtUID && pending.manifestUID >= meta.modifiedAtUID {
		meta.MaxTTL = pending.maxTTL
		meta.modifiedAtUID = pending.manifestUID
	}
	delete(r.pendingModifications, meta.ID)
}

func (r *CollectionRegistry) recordPendingModificationLocked(colID uint32, manifestUID uint64, maxTTL uint32) {
	if r.pendingModifications == nil {
		r.pendingModifications = make(map[uint32]pendingCollectionMod)
	}
	if prev, ok := r.pendingModifications[colID]; ok && manifestUID > 0 && prev.manifestUID > manifestUID {
		return
	}
	if len(r.pendingModifications) >= maxPendingCollectionMods {
		var victimID uint32
		var victimUID uint64
		first := true
		for id, mod := range r.pendingModifications {
			if first || mod.manifestUID < victimUID {
				victimID = id
				victimUID = mod.manifestUID
				first = false
			}
		}
		if !first {
			delete(r.pendingModifications, victimID)
		}
	}
	r.pendingModifications[colID] = pendingCollectionMod{manifestUID: manifestUID, maxTTL: maxTTL}
}

func (r *CollectionRegistry) evictOldestHalfSeenEventsLocked() {
	uids := make([]uint64, 0, len(r.seenEvents))
	for k := range r.seenEvents {
		if k.manifestUID < r.manifestUID {
			uids = append(uids, k.manifestUID)
		}
	}
	if len(uids) == 0 {
		if r.manifestUID == 0 || len(r.seenEvents) >= hardMaxSeenSystemEvents {
			target := len(r.seenEvents) / 2
			for k := range r.seenEvents {
				if len(r.seenEvents) <= target {
					break
				}
				delete(r.seenEvents, k)
			}
			r.nextSeenEventsEvictAt = min(max(maxSeenSystemEvents, len(r.seenEvents)*2), hardMaxSeenSystemEvents)
			return
		}
		next := max(r.nextSeenEventsEvictAt, maxSeenSystemEvents) * 2
		r.nextSeenEventsEvictAt = min(next, hardMaxSeenSystemEvents)
		return
	}
	slices.Sort(uids)
	uniqueUIDs := slices.Compact(uids)
	if len(uniqueUIDs) == 1 && len(r.seenEvents) < hardMaxSeenSystemEvents {
		// Only one distinct older ManifestUID exists (large single-manifest batch);
		// grow threshold instead of advancing evictedBelowManifestUID onto an active batch.
		next := max(r.nextSeenEventsEvictAt, maxSeenSystemEvents) * 2
		r.nextSeenEventsEvictAt = min(next, hardMaxSeenSystemEvents)
		return
	}
	// Evict at most the oldest half of distinct older ManifestUIDs so lagging vBuckets
	// and multi-event ManifestUIDs keep a large deduplication window.
	cutoff := uniqueUIDs[len(uniqueUIDs)/2]
	if cutoff == r.manifestUID {
		return
	}
	for k := range r.seenEvents {
		if k.manifestUID <= cutoff {
			delete(r.seenEvents, k)
		}
	}
	if cutoff > r.evictedBelowManifestUID {
		r.evictedBelowManifestUID = cutoff
	}
	if len(r.seenEvents) < maxSeenSystemEvents {
		r.nextSeenEventsEvictAt = maxSeenSystemEvents
	} else {
		r.nextSeenEventsEvictAt = min(len(r.seenEvents)+maxSeenSystemEvents/2, hardMaxSeenSystemEvents)
	}
}

func (r *CollectionRegistry) recordManifestLocked(manifestUID uint64, key systemEventKey) bool {
	if manifestUID > r.manifestUID {
		r.manifestUID = manifestUID
		r.metric.ManifestUID = manifestUID
		r.nextSeenEventsEvictAt = maxSeenSystemEvents
	}
	if manifestUID > 0 && manifestUID <= r.evictedBelowManifestUID {
		return false
	}
	if _, seen := r.seenEvents[key]; seen {
		return false
	}
	evictAt := max(r.nextSeenEventsEvictAt, maxSeenSystemEvents)
	if len(r.seenEvents) >= evictAt {
		r.evictOldestHalfSeenEventsLocked()
	}
	r.seenEvents[key] = struct{}{}
	return true
}

func (r *CollectionRegistry) shouldTombstoneCollectionCreationLocked(
	ev models.DcpCollectionCreation,
	meta CollectionMeta,
	alreadyActive bool,
) bool {
	existing, alreadyDeleted := r.deletedCollections[ev.CollectionID]
	authDeleted := alreadyDeleted && isAuthoritativeTombstone(ev.ManifestUID, r.deletedCollectionUID[ev.CollectionID])
	_, scopeDeleted := r.deletedScopes[ev.ScopeID]
	authScopeDeleted := scopeDeleted && isAuthoritativeTombstone(ev.ManifestUID, r.deletedScopeUID[ev.ScopeID])
	historicalMissing := !alreadyActive && r.isHistoricalMissingManifestLocked(ev.ManifestUID, r.evictedCollectionTombstoneMaxUID)
	if !authDeleted && !authScopeDeleted && !historicalMissing {
		if alreadyDeleted {
			delete(r.deletedCollections, ev.CollectionID)
			delete(r.deletedCollectionUID, ev.CollectionID)
		}
		return false
	}
	if !alreadyDeleted {
		authUID := ev.ManifestUID
		if authScopeDeleted {
			authUID = max(authUID, r.deletedScopeUID[ev.ScopeID])
		}
		if historicalMissing {
			authUID = max(authUID, max(r.syncedManifestUID, r.evictedCollectionTombstoneMaxUID))
		}
		r.putDeletedCollectionLocked(ev.CollectionID, meta, authUID)
		r.publishReadViewLocked()
	} else if r.healDeletedCollectionLocked(ev.CollectionID, existing, meta) {
		r.publishReadViewLocked()
	}
	return true
}

func (r *CollectionRegistry) activateCollectionLocked(scopeID, collectionID uint32, colName string) {
	switch r.mode {
	case StreamFilterModeBucket:
		r.activeCollectionIDs[collectionID] = struct{}{}
	case StreamFilterModeScope:
		if r.hasTargetScopeID && scopeID == r.targetScopeID && !r.targetScopeDeleted {
			r.activeCollectionIDs[collectionID] = struct{}{}
		}
	case StreamFilterModeCollections:
		if r.multiScope {
			for _, target := range r.scopeFilters {
				if target.hasScopeID && !target.deleted && target.scopeID == scopeID {
					if target.allCollections {
						r.activeCollectionIDs[collectionID] = struct{}{}
					} else if _, watched := target.collectionNames[colName]; watched {
						r.activeCollectionIDs[collectionID] = struct{}{}
					}
					return
				}
			}
			return
		}
		if r.hasTargetScopeID && scopeID == r.targetScopeID && !r.targetScopeDeleted {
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
		ID:           ev.CollectionID,
		Name:         colName,
		ScopeID:      ev.ScopeID,
		ScopeName:    r.knownScopeNameLocked(ev.ScopeID),
		MaxTTL:       ev.Ttl,
		createdAtUID: ev.ManifestUID,
	}

	// Couchbase never reuses CollectionIDs. Never resurrect a collection that has
	// already been deleted, belongs to a deleted scope, or predates the synced
	// manifest snapshot without existing in it.
	existingMeta, alreadyActive := r.collections[ev.CollectionID]
	if r.shouldTombstoneCollectionCreationLocked(ev, meta, alreadyActive) {
		delete(r.pendingModifications, ev.CollectionID)
		return ev, first
	}

	if !first && alreadyActive {
		// RegisterCollectionMeta caches collection metadata on the reader path before
		// ApplyCollectionCreated runs; ensure activation still happens even if the
		// manifest event key was evicted from seenEvents before the worker ran.
		prevActive := len(r.activeCollectionIDs)
		r.activateCollectionLocked(ev.ScopeID, ev.CollectionID, colName)
		if len(r.activeCollectionIDs) != prevActive {
			r.metric.ActiveCollections = len(r.activeCollectionIDs)
			r.publishReadViewLocked()
		}
		return ev, false
	}

	// Preserve a newer MaxTTL applied out-of-order between RegisterCollectionMeta and ApplyCollectionCreated.
	if alreadyActive && existingMeta.modifiedAtUID > ev.ManifestUID {
		meta.MaxTTL = existingMeta.MaxTTL
		meta.modifiedAtUID = existingMeta.modifiedAtUID
	}
	r.applyPendingModificationLocked(&meta)
	r.collections[ev.CollectionID] = meta
	delete(r.deletedCollections, ev.CollectionID)
	delete(r.deletedCollectionUID, ev.CollectionID)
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
	changed := false
	if meta, ok := r.collections[ev.CollectionID]; ok {
		scopeName = meta.ScopeName
		if scopeName == "" {
			scopeName = r.resolveScopeLocked(ev.ScopeID)
		}
		colName = meta.Name
		r.putDeletedCollectionLocked(ev.CollectionID, meta, ev.ManifestUID)
		delete(r.collections, ev.CollectionID)
		changed = true
	} else if meta, ok := r.deletedCollections[ev.CollectionID]; ok {
		if ev.ManifestUID > r.deletedCollectionUID[ev.CollectionID] {
			r.putDeletedCollectionLocked(ev.CollectionID, meta, ev.ManifestUID)
		}
		scopeName, colName = r.resolveDeletedCollectionFallback(meta.ScopeName, meta.Name, r.resolveScopeLocked(ev.ScopeID))
	} else {
		knownScope := r.knownScopeNameLocked(ev.ScopeID)
		r.putDeletedCollectionLocked(ev.CollectionID, CollectionMeta{
			ID:        ev.CollectionID,
			Name:      "",
			ScopeID:   ev.ScopeID,
			ScopeName: knownScope,
		}, ev.ManifestUID)
		changed = true
		scopeName = r.resolveScopeLocked(ev.ScopeID)
		colName = ev.CollectionName
		if colName == "" {
			colName = DefaultCollectionName
		}
	}

	delete(r.pendingModifications, ev.CollectionID)
	if _, wasActive := r.activeCollectionIDs[ev.CollectionID]; wasActive {
		delete(r.activeCollectionIDs, ev.CollectionID)
		changed = true
	}
	r.metric.ActiveCollections = len(r.activeCollectionIDs)
	if changed {
		r.publishReadViewLocked()
	}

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
		ev.ScopeName = resolveMetaScope(meta, r.scopes, r.deletedScopes, r.defaultScopeName)
		ev.CollectionName = meta.Name
	} else if meta, ok := r.deletedCollections[ev.CollectionID]; ok {
		scope := resolveMetaScope(meta, r.scopes, r.deletedScopes, r.defaultScopeName)
		ev.ScopeName, ev.CollectionName = r.resolveDeletedCollectionFallback(scope, meta.Name, r.defaultScopeName)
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
		canApplyFirst := first &&
			(ev.ManifestUID == 0 || (ev.ManifestUID >= r.syncedManifestUID && ev.ManifestUID >= meta.modifiedAtUID))
		canApplyLate := !first &&
			ev.ManifestUID > meta.modifiedAtUID && ev.ManifestUID >= r.syncedManifestUID && ev.ManifestUID > meta.createdAtUID
		if canApplyFirst || canApplyLate {
			meta.MaxTTL = ev.Ttl
			if ev.ManifestUID > meta.modifiedAtUID {
				meta.modifiedAtUID = ev.ManifestUID
			}
			r.collections[ev.CollectionID] = meta
			r.publishReadViewLocked()
		}
		ev.ScopeName = resolveMetaScope(meta, r.scopes, r.deletedScopes, r.defaultScopeName)
		ev.CollectionName = meta.Name
	} else if meta, ok := r.deletedCollections[ev.CollectionID]; ok {
		scope := resolveMetaScope(meta, r.scopes, r.deletedScopes, r.defaultScopeName)
		ev.ScopeName, ev.CollectionName = r.resolveDeletedCollectionFallback(scope, meta.Name, r.defaultScopeName)
	} else {
		if ev.ManifestUID == 0 || ev.ManifestUID >= r.syncedManifestUID {
			r.recordPendingModificationLocked(ev.CollectionID, ev.ManifestUID, ev.Ttl)
		}
		ev.ScopeName = r.defaultScopeName
	}

	return ev, first
}

func (r *CollectionRegistry) updateTargetScopeCreatedLocked(scopeID uint32, scopeName string, allowEqual bool) bool {
	if r.multiScope {
		target, ok := r.scopeFilters[scopeName]
		if !ok {
			return false
		}
		if !target.hasScopeID || target.deleted || scopeID > target.scopeID || (allowEqual && scopeID == target.scopeID) {
			target.scopeID = scopeID
			target.hasScopeID = true
			target.deleted = false
			return true
		}
		return false
	}
	if (r.mode != StreamFilterModeScope && r.mode != StreamFilterModeCollections) || scopeName != r.targetScopeName {
		return false
	}
	if !r.hasTargetScopeID || r.targetScopeDeleted || scopeID > r.targetScopeID || (allowEqual && scopeID == r.targetScopeID) {
		r.targetScopeID = scopeID
		r.hasTargetScopeID = true
		r.targetScopeDeleted = false
		return true
	}
	return false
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
	existingDeleted, alreadyDeleted := r.deletedScopes[ev.ScopeID]
	authDeleted := alreadyDeleted && isAuthoritativeTombstone(ev.ManifestUID, r.deletedScopeUID[ev.ScopeID])
	historicalMissing := !alreadyActive && r.isHistoricalMissingManifestLocked(ev.ManifestUID, r.evictedScopeTombstoneMaxUID)
	if authDeleted || historicalMissing {
		if !alreadyDeleted {
			authUID := ev.ManifestUID
			if historicalMissing {
				authUID = max(authUID, max(r.syncedManifestUID, r.evictedScopeTombstoneMaxUID))
			}
			r.putDeletedScopeLocked(ev.ScopeID, scopeName, authUID)
			r.healDeletedCollectionsScopeLocked(ev.ScopeID, scopeName)
			r.publishReadViewLocked()
		} else if existingDeleted == "" && scopeName != "" {
			r.deletedScopes[ev.ScopeID] = scopeName
			r.healDeletedCollectionsScopeLocked(ev.ScopeID, scopeName)
			r.publishReadViewLocked()
		}
		return ev, first
	}

	if !first && alreadyActive {
		healed := r.healLiveCollectionsScopeLocked(ev.ScopeID, scopeName)
		if r.updateTargetScopeCreatedLocked(ev.ScopeID, scopeName, false) {
			r.activateExistingScopeCollectionsLocked(ev.ScopeID)
			healed = true
		}
		if healed {
			r.publishReadViewLocked()
		}
		return ev, false
	}

	r.scopes[ev.ScopeID] = scopeName
	if ev.ManifestUID > r.scopeCreatedUID[ev.ScopeID] {
		r.scopeCreatedUID[ev.ScopeID] = ev.ManifestUID
	}
	delete(r.deletedScopes, ev.ScopeID)
	delete(r.deletedScopeUID, ev.ScopeID)
	r.healLiveCollectionsScopeLocked(ev.ScopeID, scopeName)
	if r.updateTargetScopeCreatedLocked(ev.ScopeID, scopeName, true) {
		r.activateExistingScopeCollectionsLocked(ev.ScopeID)
	}
	r.publishReadViewLocked()

	return ev, first
}

func (r *CollectionRegistry) activateExistingScopeCollectionsLocked(scopeID uint32) {
	for cid, meta := range r.collections {
		if meta.ScopeID == scopeID {
			r.activateCollectionLocked(scopeID, cid, meta.Name)
		}
	}
	r.metric.ActiveCollections = len(r.activeCollectionIDs)
}

func (r *CollectionRegistry) ApplyScopeDeleted(ev models.DcpScopeDeletion) (models.DcpScopeDeletion, bool) {
	if ev.DcpScopeDeletion == nil {
		return ev, false
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	changed := false
	knownName := r.knownScopeNameLocked(ev.ScopeID)
	scopeName := r.resolveScopeLocked(ev.ScopeID)
	if _, wasLive := r.scopes[ev.ScopeID]; wasLive {
		r.putDeletedScopeLocked(ev.ScopeID, knownName, ev.ManifestUID)
		delete(r.scopes, ev.ScopeID)
		delete(r.scopeCreatedUID, ev.ScopeID)
		changed = true
	} else if _, alreadyDeleted := r.deletedScopes[ev.ScopeID]; !alreadyDeleted {
		r.putDeletedScopeLocked(ev.ScopeID, knownName, ev.ManifestUID)
		changed = true
	} else if ev.ManifestUID > r.deletedScopeUID[ev.ScopeID] {
		r.putDeletedScopeLocked(ev.ScopeID, r.deletedScopes[ev.ScopeID], ev.ManifestUID)
	}

	if r.multiScope {
		for _, target := range r.scopeFilters {
			if target.hasScopeID && target.scopeID == ev.ScopeID && !target.deleted {
				target.deleted = true
				changed = true
			}
		}
	} else if (r.mode == StreamFilterModeScope || r.mode == StreamFilterModeCollections) &&
		r.hasTargetScopeID && ev.ScopeID == r.targetScopeID && !r.targetScopeDeleted {
		r.targetScopeDeleted = true
		changed = true
	}

	for cid, meta := range r.collections {
		if meta.ScopeID == ev.ScopeID {
			r.putDeletedCollectionLocked(cid, meta, ev.ManifestUID)
			delete(r.collections, cid)
			delete(r.activeCollectionIDs, cid)
			changed = true
		}
	}
	r.metric.ActiveCollections = len(r.activeCollectionIDs)
	if changed {
		r.publishReadViewLocked()
	}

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
