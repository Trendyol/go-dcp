# Chapter 5: Stream

In the [previous chapter](04_couchbase_client__gocbcore_wrapper__.md), we saw how the **Couchbase Client** communicates directly with Couchbase via `gocbcore`. The **Stream** component (`stream/stream.go`) sits right above it and actively manages the lifecycle, event flow, checkpointing, rollback mitigation, and rebalancing of every vBucket assigned to this client instance.

## Key Responsibilities

*   **VBucket Discovery & Opening:** Queries [Membership / VBucket Discovery](09_membership___vbucket_discovery_.md) for the vBuckets assigned to this member, loads starting offsets from [Checkpoint](06_checkpoint_.md), creates a per-vBucket [Observer](08_observer_.md), and opens each DCP stream through the [Couchbase Client](04_couchbase_client__gocbcore_wrapper__.md).
*   **Event Filtering & Forwarding:**
    *   Filters out internal `go-dcp` metadata documents (`_connector:*`) so storing checkpoints or membership documents in the same bucket as application data never leaks internal documents to your consumer (their offsets are still tracked silently so checkpoints advance cleanly).
    *   Handles DCP control and collection/scope system events (`DcpSeqNoAdvanced`, `DcpCollectionCreation`, `DcpCollectionDeletion`, `DcpCollectionFlush`, `DcpScopeCreation`, `DcpScopeDeletion`, `DcpCollectionModification`) by advancing offsets automatically, updating the live `CollectionRegistry` (so wildcard `collectionNames: ["*"]` / `scopeName: "*"` streams track newly created/dropped scopes and collections without restarts, and dropped collection IDs are pruned from active filters), and notifying any registered `models.SystemEventHandler` once per `ManifestUID`.
    *   Handles `gocbcore.ErrDCPStreamFilterEmpty` cleanly without crash-looping if all subscribed collections or the target scope are dropped.
    *   Wraps user events (`DcpMutation`, `DcpDeletion`, `DcpExpiration`) into a `models.ListenerContext` with `Ack`, `Commit`, and tracing context before calling your [Consumer / Listener](03_consumer___listener_.md).
*   **Offset Tracking & Acknowledgements:** When your consumer calls `ctx.Ack()`, updates the vBucket's in-memory offset, calls `consumer.TrackOffset(vbID, offset)`, and marks the vBucket dirty for checkpointing. During an **Out-of-Sequence-Order (OSO) snapshot** (`OSOSnapshotStart`..`OSOSnapshotEnd`), per-item acks and mid-snapshot `SeqNoAdvanced` messages intentionally hold the resumable offset at the pre-OSO sequence number (`Y`) so a mid-backfill crash or disconnect never skips lower sequence numbers; once `OSOSnapshotEnd` arrives and all in-flight OSO items are acked, the offset advances atomically to the snapshot's highest sequence number (`X`).
*   **Finite vs. Infinite Mode:**
    *   **`infinite` (default):** Streams continuously (`endSeqNo = math.MaxUint64`). If an active stream ends unexpectedly (e.g., due to a cluster failover or rebalance), `reopenStream` retries opening it with backoff.
    *   **`finite` (`dcp.mode: finite`):** Captures each vBucket's high sequence number at open time as `endSeqNo` and tracks active open streams. Once all assigned vBuckets finish streaming up to their high sequence numbers, the stream commits checkpoints and signals completion so `connector.Start()` exits cleanly.
*   **Rebalance Coordination & Generation Isolation:** When membership changes or `GET /rebalance` is invoked, `Stream.Rebalance()` (respecting `rebalanceDelay`, or `0s` for `dynamic` membership) saves dirty offsets, closes active streams, advances an internal `streamLifecycle` generation so stale stream-end callbacks from the previous topology can never interfere with or prematurely finish the newly opened streams, and reopens with the updated vBucket assignment.
*   **Rollback Mitigation Coordination:** Automatically starts [Rollback Mitigation](07_rollback_mitigation_.md) when enabled, and automatically disables it at runtime (without mutating caller config) if the bucket is **ephemeral**.
*   **Optional Sliding Prefetch & Sharded Workers (`dcp.prefetch.*`):** When `dcp.prefetch.enabled` is `true`, `Stream` inserts a byte-bounded `eventDispatcher` (`stream/event_dispatcher.go`) sharded by `vbID % workers` between the [Observer](08_observer_.md) callbacks and `ConsumeEvent`. Returning immediately to `gocbcore` while capacity remains lets Couchbase Server stream the next `dcp.bufferSize` window in parallel with consumer processing, applies strict byte backpressure when full (total budget, not multiplied by node count), preserves strict per-vBucket ordering across mutations/control events/`StreamEnd`, and aborts cleanly on rebalance or shutdown.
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
*   Otherwise it builds a `models.ListenerContext` with `Commit`, `Event`, `Ack`, and `ListenerTracerComponent`, measures processing and DCP latencies for Prometheus metrics (`cbgo_process_latency_ms_current`, `cbgo_dcp_latency_ms_current`), and invokes `s.consumer.ConsumeEvent(ctx)`.

## Stream Lifecycle

1.  **Initialization:** Created inside `Dcp.Start()` after metadata, vBucket discovery, and collection IDs are resolved.
2.  **Open:** Loads checkpoints, starts rollback mitigation (unless disabled or ephemeral), opens all assigned vBucket streams, and starts the auto-checkpoint schedule.
3.  **Streaming:** Processes events, tracks dirty offsets, and reopens individual streams if Couchbase closes them unexpectedly (e.g., during a node failover).
4.  **Rebalance:** Serialized across concurrent membership updates; commits dirty offsets, tears down the current generation's streams/observers/rollback mitigation, and opens the new vBucket assignment.
5.  **Close:** Stops timers/schedules, flushes pending dirty offsets, stops rollback mitigation, and closes all observers and DCP streams cleanly.

## Conclusion

The **Stream** component ties together vBucket discovery, checkpointing, rollback mitigation, finite/infinite stream lifetimes, rebalance generation isolation, and event delivery to your consumer.

Next, let's examine how progress is persisted and resumed with **Checkpoint**.

[Chapter 6: Checkpoint](06_checkpoint_.md)
