# Chapter 5: Stream

In the [previous chapter](04_couchbase_client__gocbcore_wrapper__.md), we saw how the **Couchbase Client** communicates directly with Couchbase via `gocbcore`. The **Stream** component (`stream/stream.go`) sits right above it and actively manages the lifecycle, event flow, checkpointing, rollback mitigation, and rebalancing of every vBucket assigned to this client instance.

## Key Responsibilities

*   **VBucket Discovery & Opening:** Queries [Membership / VBucket Discovery](09_membership___vbucket_discovery_.md) for the vBuckets assigned to this member, loads starting offsets from [Checkpoint](06_checkpoint_.md), creates a per-vBucket [Observer](08_observer_.md), and opens each DCP stream through the [Couchbase Client](04_couchbase_client__gocbcore_wrapper__.md).
*   **Event Filtering & Forwarding:**
    *   Filters out internal `go-dcp` metadata keys (`_connector:cbgo:`, `helpers.Prefix`) and Couchbase transaction metadata keys (`_txn:`, `helpers.TxnPrefix`) via `helpers.HasMetadataPrefix`. Their offsets are recorded silently with `dirty = false` (unlike DCP control events, which pass `dirty = true`), flipping to `dirty = true` only if deferred behind unacked user events or raced by a lower dirty ack on the same `VbUUID`.
    *   Handles DCP control, OSO snapshot (`InternalDcpOSOSnapshot`), and collection/scope system events (`DcpSeqNoAdvanced`, `DcpCollectionCreation`, `DcpCollectionDeletion`, `DcpCollectionFlush`, `DcpScopeCreation`, `DcpScopeDeletion`, `DcpCollectionModification`) by advancing offsets automatically, updating the live `CollectionRegistry` (so wildcard `collectionNames: ["*"]`, `scopeName: "*"`, and multi-scope `scopes` streams track newly created/dropped scopes and collections without restarts), and notifying any registered `models.SystemEventHandler` asynchronously on `systemEventDispatcher` (deduplicated by `(manifestUID, scopeID, collectionID, kind)`).
    *   Handles `gocbcore.ErrDCPStreamFilterEmpty` cleanly without crash-looping if all subscribed collections or the target scope are dropped.
    *   Wraps user events (`DcpMutation`, `DcpDeletion`, `DcpExpiration`) into a `models.ListenerContext` (`waitAndForward`) — or, when using `NewTypedDcp*` / `NewBatchDcp*`, bypasses `listen`/`waitAndForward` entirely via `handleTypedMutation` / `handleTypedDeletion` / `handleTypedExpiration` (`buildTypedEventHandlers`) with per-vBucket `offsetTable` slots, value-type `AckToken`s, and optional `models.OffsetTracker` / `models.AcknowledgerAware`.
*   **FIFO Offset Tracking & Epoch-Fenced Acknowledgements:** `pendingAckState` (`1024` fixed `vbPendingSlot`s + overflow map) tracks unacked events per vBucket (`cbgo_unacked_event_current`, `cbgo_oldest_unacked_age_seconds`) and advances checkpoints only across the **contiguous acknowledged FIFO prefix** (so out-of-order async acks never skip unacked items). Every delivery is stamped with a monotonic per-vBucket ack `epoch` (bumped on reopen/rollback, eviction, reset, and close) checked on both `ackEventWithEpoch` and offset writes; `ctx.Ack()` is idempotent. Control and metadata offsets (including `OSOSnapshotEnd`) are deferred while earlier user events on the same vBucket remain unacked, and stale-branch ordering is validated via `couchbase.OffsetOrderChecker`. During an **OSO snapshot** (`OSOSnapshotStart`..`OSOSnapshotEnd`), per-item acks hold the resumable offset at the pre-OSO seqNo until `OSOSnapshotEnd` finishes and all preceding OSO items are acked.
*   **Finite vs. Infinite Mode (and Point-in-Time `dcp.endTime`):**
    *   **`infinite` (default):** Streams continuously (`endSeqNo = math.MaxUint64`).
    *   **`finite` (`dcp.mode: finite`):** Captures each vBucket's high sequence number at open time via `offset.NewOffsetLatestSeqNoInitAt(cfg, openNow)` (pinning a single clock per load pass so future `dcp.endTime` returns `helpers.MaxIntValue` consistently). Once all assigned vBuckets finish, auto-checkpoints are saved (`checkpoint.type == "auto"` and not fenced/skipped) and `connector.Start()` exits cleanly. For a future `dcp.endTime`, `startEndTimeTimer` waits an optional rollback-mitigation grace (`min(interval, 2s)`), runs `waitForEndTimeCatchup` (including incrementally acquired vBuckets and `highestDeliveredSeqNo`), and drains `eventDispatcher` (`drainAll`).
    *   **Reopen on unexpected `StreamEnd`:** In **both** finite and infinite modes, `reopenStreamAtEpoch` retries unexpected non-terminal `StreamEnd` errors (up to `30` retries with `500ms`→`5s` exponential backoff, panicking if exhausted), pauses `50ms` on `ErrDCPStreamStateChanged`, refreshes the manifest on `ErrCollectionNotFound`/`ErrScopeNotFound`, and cleans up leaked streams with `closeStreamLegacySafe` on `ErrDocumentExists`. Failover branch invalidation triggers proactive close+reopen (`onBranchInvalidatedAt` / `resyncBranchInvalidatedAt`), with a `2s` quiet window / `200ms` close-gap on Couchbase `< 5.5.0` (MB-26363).
*   **Incremental Rebalancing, Fencing & Two-Phase Peer Release Barrier:** When membership changes or `GET`/`POST /rebalance` is invoked, `Stream.Rebalance()` runs a diff-based two-phase rebalance whenever possible — falling back to full teardown on Couchbase `< 5.5.0`, when zero vBuckets are kept, when `!canIncrementalRebalanceLocked()`, or when `MarkForceFullRebalance()` is triggered (including via the synchronous `membershipFence` bus event, which immediately invalidates in-memory checkpoints and skips saving stale pre-eviction offsets). Dynamic membership forces `rebalanceDelay = 0s`:
    1.  **Phase 1 (`releaseForRebalance`):** Blocks/purges removed vBuckets in `eventDispatcher`, closes departing streams, drains in-flight workers, discards removed vBuckets from `BatchConsumer`, flushes dirty checkpoints (only when `checkpoint.type == "auto"` and not fenced/skipped), restarts rollback mitigation for `kept` vBuckets, and publishes the released epoch via `MarkReleased` (`5s` timeout). Unchanged vBuckets stay open.
    2.  **Phase 2 (`waitForRebalanceBarrier` → `reconcileForRebalance`):** Waits on `WaitAllReleased(ctx, epoch)` bounded by `rebalanceDelay` (guarded against ABA epoch return `E2→E3→E2`), loads checkpoints under `saveLock`, restarts rollback mitigation for `desired` vBuckets, opens newly acquired vBuckets, and syncs the collection manifest before `BeforeRebalanceEnd`. Newly joining pods coordinate initial `Open()` through the same barrier.
    *   `streamLifecycle` isolates both full teardowns and **per-vBucket** incremental rebalances/reopens (`vbGen`, `reopenEpoch`, `removedVBs`, `endedVBs`, `vbCancel`, `vbLocks`, `resyncInFlight`, `resyncClosing`, `endTimeClosing`).
*   **Rollback Mitigation & Remote Reset Coordination:** Starts [Rollback Mitigation](07_rollback_mitigation_.md) automatically (disabling it at runtime for ephemeral buckets without mutating caller config), and starts the background checkpoint-reset watcher in `Open()` (stopped in `StopPermanently()`).
*   **Optional Sliding Prefetch & Sharded Workers (`dcp.prefetch.*`):** When `dcp.prefetch.enabled` is `true`, `Stream` inserts a byte-bounded `eventDispatcher` (`stream/event_dispatcher.go`, default budget `dcp.bufferSize`) sharded by `vbID % workers` (`workers` defaults to `GOMAXPROCS` clamped to `1..1024`, capped at assigned vBucket count). Data events and `DcpSeqNoAdvanced` charge at least `minPrefetchEventBytes = 256` bytes (typed mutations/deletions charge `max(len(val)+rawXattrsLen, cap(*snappyBuf))`; a single oversized event is admitted when `usedBytes == 0`), while other control events and `StreamEnd` cost `0` bytes. Idle shard rings above `4096` slots release their backing slice, and incremental rebalances use per-vBucket `blockAndPurgeVBuckets` / `drainVBuckets` / `unblockVBuckets` (returning pooled Snappy buffers) without aborting other shards.
*   **Lifecycle & Batch Hooks:** Calls `EventHandler` callbacks (`BeforeStreamStart`/`AfterStreamStart`, `BeforeStreamStop`/`AfterStreamStop`, `BeforeRebalanceStart`/`AfterRebalanceStart`/`BeforeRebalanceEnd`/`AfterRebalanceEnd`) and internal `batchLifecycleConsumer` discard/flush hooks (`BeforeRebalanceStartDiscard`, `BeforeStreamStopDiscard`, `FlushBeforeCheckpoint`, `DiscardVBuckets`, `DiscardAllBuffered`).

## Event Flow

```mermaid
sequenceDiagram
    Participant CBSrv as Couchbase Server
    Participant CBCli as Couchbase Client (gocbcore)
    Participant Obs as Observer (per vBucket)
    Participant Stream as Stream
    Participant AppCon as Your Consumer / Listener

    Note over Stream: Initiated by Dcp.Start()
    Stream->>CBCli: OpenStreamWithFilterContext(ctx, vbID, filter, offset, observer)
    CBCli->>CBSrv: DCP_STREAM_REQ
    CBSrv-->>CBCli: Stream events

    loop Event Arrival
        CBSrv-->>CBCli: Raw DCP event for vbID
        CBCli-->>Obs: Mutation / Deletion / Expiration / Control / OSO
        Note over Obs: Rollback mitigation, SkipUntil/startTime/endTime, Snappy/XATTR decode, ScopeName & CollectionName
        Obs-->>Stream: listen(ListenerArgs) or TypedEventHandlers (via optional eventDispatcher)
        alt Internal _connector:cbgo: / _txn: key or control event
            Note over Stream: Advances offset directly (dirty=false for metadata keys, dirty=true for control)
        else User event
            Stream->>AppCon: ConsumeEvent(ctx) / OnMutation..OnExpiration / BatchHandler
            AppCon->>AppCon: Process event...
            AppCon->>Stream: ctx.Ack() / return true / Ack(&tok)
            Note over Stream: Epoch-checked FIFO prefix advance, TrackOffset, marks dirty
        end
    end

    Note over Stream: Shutdown (closeLockedWithOptionsAndTerminal)
    Stream->>Stream: Abort dispatcher, BeforeStreamStop, stop RM, close observers & checkpoint ticker
    Stream->>CBCli: CloseStream(vbID)
    CBCli->>CBSrv: DCP_CLOSE_STREAM
    Stream->>Stream: CloseEnd + WaitInFlight, drain dispatcher, finalize batch, then cp.Save() (auto mode)
```

## Peeking at `stream/stream.go`

```go
// stream/stream.go (simplified legacy Consumer path)
func (s *stream) listen(args models.ListenerArgs) {
	switch v := args.Event.(type) {
	case models.DcpMutation:
		s.waitAndForward(v, args.TraceContext, v.Offset, v.VbID, v.EventTime, v.Key, args.InOSOSnapshot)
	case models.DcpDeletion:
		s.waitAndForward(v, args.TraceContext, v.Offset, v.VbID, v.EventTime, v.Key, args.InOSOSnapshot)
	case models.DcpExpiration:
		s.waitAndForward(v, args.TraceContext, v.Offset, v.VbID, v.EventTime, v.Key, args.InOSOSnapshot)
	case models.InternalDcpOSOSnapshot:
		s.handleOSOSnapshot(v)
	case models.DcpSeqNoAdvanced:
		s.setControlOrMetaOffset(v.VbID, v.Offset, true, args.InOSOSnapshot)
	case models.DcpCollectionCreation:
		s.setControlOrMetaOffset(v.VbID, v.Offset, true, args.InOSOSnapshot)
		s.handleCollectionCreated(v)
	// ... separate case arms for CollectionDeletion, CollectionFlush,
	// CollectionModification, ScopeCreation, and ScopeDeletion
	}
}
```

Inside `waitAndForward` (legacy `models.Consumer` path; `TypedConsumer` and `BatchConsumer` use `handleTypedMutation` / `handleTypedDeletion` / `handleTypedExpiration` directly):
*   If `key` matches `helpers.HasMetadataPrefix` (`_connector:cbgo:` or `_txn:`), it records the offset via `setControlOrMetaOffset(..., dirty=false, inOSOSnapshot)` and returns without invoking your consumer.
*   Otherwise it builds a `models.ListenerContext` with an idempotent epoch-fenced `Ack` closure, records processing and DCP latencies into both latest gauges (`cbgo_process_latency_ms_current`, `cbgo_dcp_latency_ms_current`) and zero-alloc fixed-bucket histograms (`cbgo_process_latency_seconds`, `cbgo_dcp_latency_seconds`) plus processed byte counters (`cbgo_processed_bytes_total`), and invokes your consumer.

## Stream Lifecycle

1.  **Initialization:** Created inside `Dcp.Start()` after metadata, vBucket discovery, and collection registry initialization (`Stream` also exposes `Abort`, `StopPermanently`, `ActiveStreamStatus`, `IsClosed`, `OldestUnackedAge`, `ResetCheckpoints`, and `MarkForceFullRebalance`).
2.  **Open:** Resolves assigned vBuckets, coordinates through the initial release barrier when joining an existing multi-member cluster, loads checkpoints (before `BeforeStreamStart()` / opening active streams), starts rollback mitigation (unless disabled or ephemeral), starts the remote checkpoint reset watcher, opens all assigned vBucket streams, and starts the auto-checkpoint schedule (plus the finite `endTime` timer when configured).
3.  **Streaming:** Processes events, tracks contiguous FIFO dirty offsets, handles failover branch resyncs, and reopens individual streams via `reopenStreamAtEpoch` if Couchbase closes them unexpectedly.
4.  **Rebalance:** Serialized across concurrent membership updates; incrementally blocks/purges and closes removed vBuckets, drains workers, discards removed batch items, commits dirty auto-checkpoints (unless fenced), marks the topology epoch released, waits for the peer release barrier (bounded by `rebalanceDelay`), and opens newly acquired vBuckets while keeping unchanged vBuckets streaming uninterrupted.
5.  **Close:** Marks lifecycle closing, aborts `eventDispatcher`, waits on `lifecycle.wg`, invokes `BeforeStreamStop`, stops rollback mitigation, closes observers, stops the checkpoint schedule, closes DCP streams, calls `CloseEnd` + `WaitInFlight`, waits for dispatcher workers, finalizes `BatchConsumer`, **then** saves dirty auto-checkpoints (unless skipped/fenced), resets `pendingAcks`, stops `systemEventDispatcher`, resets state under `saveLock`, and invokes `AfterStreamStop`.

## Conclusion

The **Stream** component ties together vBucket discovery, checkpointing, rollback mitigation, finite/infinite stream lifetimes, rebalance generation isolation, and event delivery to your consumer.

Next, let's examine how progress is persisted and resumed with **Checkpoint**.

[Chapter 6: Checkpoint](06_checkpoint_.md)
