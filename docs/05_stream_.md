# Chapter 5: Stream

In the [previous chapter](04_couchbase_client__gocbcore_wrapper__.md), we saw how the **Couchbase Client** communicates directly with Couchbase via `gocbcore`. The **Stream** component (`stream/stream.go`) sits right above it and actively manages the lifecycle, event flow, checkpointing, rollback mitigation, and rebalancing of every vBucket assigned to this client instance.

## Key Responsibilities

*   **VBucket Discovery & Opening:** Queries [Membership / VBucket Discovery](09_membership___vbucket_discovery_.md) for the vBuckets assigned to this member, loads starting offsets from [Checkpoint](06_checkpoint_.md), creates a per-vBucket [Observer](08_observer_.md), and opens each DCP stream through the [Couchbase Client](04_couchbase_client__gocbcore_wrapper__.md).
*   **Event Filtering & Forwarding:**
    *   Filters out internal `go-dcp` metadata documents (`_connector:*`) so storing checkpoints or membership documents in the same bucket as application data never leaks internal documents to your consumer (their offsets are still tracked silently so checkpoints advance cleanly).
    *   Handles DCP control and collection/scope system events (`DcpSeqNoAdvanced`, `DcpCollectionCreation`, `DcpCollectionDeletion`, `DcpCollectionFlush`, `DcpScopeCreation`, `DcpScopeDeletion`, `DcpCollectionModification`) by advancing offsets automatically, updating the live `CollectionRegistry` (so wildcard `collectionNames: ["*"]` / `scopeName: "*"` streams track newly created/dropped scopes and collections without restarts, and dropped collection IDs are pruned from active filters), and notifying any registered `models.SystemEventHandler` once per `ManifestUID`.
    *   Handles `gocbcore.ErrDCPStreamFilterEmpty` cleanly without crash-looping if all subscribed collections or the target scope are dropped.
    *   Wraps user events (`DcpMutation`, `DcpDeletion`, `DcpExpiration`) into a `models.ListenerContext` with `Ack`, `Commit`, and tracing context before calling your [Consumer / Listener](03_consumer___listener_.md) — or, when using `NewTypedDcp` / `NewTypedDcpWithLogger`, dispatches directly through the zero-allocation `TypedConsumer` path with per-vBucket `offsetTable` slots and value-type `AckToken`s.
*   **Offset Tracking & Acknowledgements:** When your consumer calls `ctx.Ack()` (or returns `true` / calls `EventAcknowledger.Ack(&tok)` on `TypedConsumer`), updates the vBucket's in-memory offset, calls `TrackOffset`, and marks the vBucket dirty for checkpointing. During an **Out-of-Sequence-Order (OSO) snapshot** (`OSOSnapshotStart`..`OSOSnapshotEnd`), per-item acks and mid-snapshot `SeqNoAdvanced` messages intentionally hold the resumable offset at the pre-OSO sequence number (`Y`) so a mid-backfill crash or disconnect never skips lower sequence numbers; once `OSOSnapshotEnd` arrives and all in-flight OSO items are acked, the offset advances atomically to the snapshot's highest sequence number (`X`).
*   **Finite vs. Infinite Mode (and Point-in-Time `dcp.endTime`):**
    *   **`infinite` (default):** Streams continuously (`endSeqNo = math.MaxUint64`). If an active stream ends unexpectedly (e.g., due to a cluster failover or rebalance), `reopenStream` retries opening it with backoff.
    *   **`finite` (`dcp.mode: finite`):** Captures each vBucket's high sequence number at open time as `endSeqNo` and tracks active open streams. Once all assigned vBuckets finish streaming up to their high sequence numbers, the stream commits checkpoints and signals completion so `connector.Start()` exits cleanly. When optional `dcp.endTime` (RFC3339) is set, events strictly after `endTime` are dropped: a historical `endTime` stops each vBucket early as soon as `endTime` is crossed, while a future `endTime` streams live until the deadline elapses.
*   **Incremental Rebalancing & Two-Phase Peer Release Barrier:** When membership changes or `GET /rebalance` is invoked, `Stream.Rebalance()` runs a diff-based two-phase rebalance whenever possible (falling back to full teardown on Couchbase `< 5.5.0` or when zero vBuckets are kept):
    1.  **Phase 1 (`releaseForRebalance`):** Closes only vBuckets leaving this member, flushes dirty checkpoints, and publishes the released topology epoch via `membership.RebalanceCoordinator.MarkReleased` (on `couchbase` and `kubernetesHa` memberships). Unchanged vBuckets remain open and continue streaming without pausing.
    2.  **Phase 2 (`waitForRebalanceBarrier` → `reconcileForRebalance`):** Waits on `WaitAllReleased(ctx, epoch)` bounded by `rebalanceDelay` (clearing in milliseconds on scale-up / strategy flips once all peers confirm release, or holding the full `rebalanceDelay` ceiling when legacy peers are active or a member departed), then loads checkpoints and opens only newly acquired vBuckets. Newly joining pods also coordinate their initial `Open()` through the same barrier before opening streams.
    *   On full-teardown rebalances, an internal `streamLifecycle` generation isolates the new streams so stale stream-end callbacks from the previous topology can never interfere with or prematurely finish newly opened streams.
*   **Rollback Mitigation Coordination:** Automatically starts [Rollback Mitigation](07_rollback_mitigation_.md) when enabled, and automatically disables it at runtime (without mutating caller config) if the bucket is **ephemeral**.
*   **Optional Sliding Prefetch & Sharded Workers (`dcp.prefetch.*`):** When `dcp.prefetch.enabled` is `true`, `Stream` inserts a byte-bounded `eventDispatcher` (`stream/event_dispatcher.go`) sharded by `vbID % workers` between the [Observer](08_observer_.md) callbacks and `ConsumeEvent` (`workers` defaults to `runtime.GOMAXPROCS(0)` clamped to `1..1024` and capped at the assigned vBucket count — set `workers >= dataNodeCount` or higher for blocking I/O sinks, and set `workers: 1` explicitly only if you need single-goroutine serialization). Returning immediately to `gocbcore` while capacity remains lets Couchbase Server stream the next `dcp.bufferSize` window in parallel with consumer processing, applies strict byte backpressure when full (total pod-wide budget, not multiplied by node count), preserves strict per-vBucket ordering across mutations/control events/`StreamEnd`, and aborts cleanly on rebalance or shutdown.
*   **Lifecycle Hooks (`EventHandler`):** Calls `BeforeStreamStart`/`AfterStreamStart`, `BeforeStreamStop`/`AfterStreamStop`, and `BeforeRebalanceStart`/`AfterRebalanceStart`/`BeforeRebalanceEnd`/`AfterRebalanceEnd`.

## Event Flow

```mermaid
sequenceDiagram
    Participant CBSrv as Couchbase Server
    Participant CBCli as Couchbase Client (gocbcore)
    Participant Obs as Observer (per vBucket)
    Participant Stream as Stream
    Participant AppCon as Your Consumer / Listener

    Note over Stream: Initiated by DcpClient.Start()
    Stream->>CBCli: OpenStream(vbID, collectionIDs, offset, observer)
    CBCli->>CBSrv: DCP_ADD_STREAM
    CBSrv-->>CBCli: Stream events

    loop Event Arrival
        CBSrv-->>CBCli: Raw DCP event for vbID
        CBCli-->>Obs: Mutation / Deletion / Expiration / Control
        Note over Obs: Rollback mitigation check, SkipUntil, attaches Offset & CollectionName
        Obs-->>Stream: listen(ListenerArgs)
        alt Internal _connector: key or control event
            Note over Stream: Advances offset directly (not sent to user)
        else User event
            Stream->>AppCon: ConsumeEvent(ctx) / listener(ctx)
            AppCon->>AppCon: Process event...
            AppCon->>Stream: ctx.Ack()
            Note over Stream: Updates vBucket offset, calls TrackOffset, marks dirty
        end
    end

    Note over Stream: Shutdown or Rebalance
    Stream->>Stream: Save checkpoints & close observers/streams
    Stream->>CBCli: CloseStream(vbID)
    CBCli->>CBSrv: DCP_CLOSE_STREAM
```

## Peeking at `stream/stream.go`

```go
// stream/stream.go (simplified)
func (s *stream) listen(args models.ListenerArgs) {
	switch v := args.Event.(type) {
	case models.DcpMutation:
		s.waitAndForward(v, args.TraceContext, v.Offset, v.VbID, v.EventTime, v.Key)
	case models.DcpDeletion:
		s.waitAndForward(v, args.TraceContext, v.Offset, v.VbID, v.EventTime, v.Key)
	case models.DcpExpiration:
		s.waitAndForward(v, args.TraceContext, v.Offset, v.VbID, v.EventTime, v.Key)
	case models.DcpSeqNoAdvanced,
		models.DcpCollectionCreation,
		models.DcpCollectionDeletion,
		models.DcpCollectionFlush,
		models.DcpScopeCreation,
		models.DcpScopeDeletion,
		models.DcpCollectionModification:
		s.setControlOrMetaOffset(v.VbID, v.Offset, true)
	}
}
```

Inside `waitAndForward`:
*   If `key` has the internal `_connector:` prefix (e.g., checkpoint or membership docs stored in the same bucket), `waitAndForward` records the offset via `setControlOrMetaOffset` and returns without invoking your consumer.
*   Otherwise it builds a `models.ListenerContext` (or invokes the zero-alloc `TypedConsumer` handler directly), records processing and DCP latencies into both latest gauges (`cbgo_process_latency_ms_current`, `cbgo_dcp_latency_ms_current`) and zero-alloc fixed-bucket histograms (`cbgo_process_latency_seconds`, `cbgo_dcp_latency_seconds`) plus processed byte counters (`cbgo_processed_bytes_total`), and invokes your consumer.

## Stream Lifecycle

1.  **Initialization:** Created inside `Dcp.Start()` after metadata, vBucket discovery, and collection IDs are resolved.
2.  **Open:** Resolves assigned vBuckets, coordinates through the initial release barrier when joining an existing multi-member cluster, loads checkpoints, starts rollback mitigation (unless disabled or ephemeral), opens all assigned vBucket streams, and starts the auto-checkpoint schedule (plus the finite `endTime` timer when configured).
3.  **Streaming:** Processes events, tracks dirty offsets, and reopens individual streams if Couchbase closes them unexpectedly (e.g., during a node failover).
4.  **Rebalance:** Serialized across concurrent membership updates; incrementally closes only removed vBuckets, commits dirty offsets, marks the topology epoch released, waits for the peer release barrier (bounded by `rebalanceDelay`), and opens only newly acquired vBuckets while keeping unchanged vBuckets streaming uninterrupted.
5.  **Close:** Stops timers/schedules and cancels any pending barrier wait, flushes pending dirty offsets, stops rollback mitigation, and closes all observers and DCP streams cleanly before tearing down membership/leader election.

## Conclusion

The **Stream** component ties together vBucket discovery, checkpointing, rollback mitigation, finite/infinite stream lifetimes, rebalance generation isolation, and event delivery to your consumer.

Next, let's examine how progress is persisted and resumed with **Checkpoint**.

[Chapter 6: Checkpoint](06_checkpoint_.md)
