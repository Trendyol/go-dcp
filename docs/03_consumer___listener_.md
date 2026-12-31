# Chapter 3: Consumer / Listener

In the [previous chapter](02_configuration_.md), we learned how to configure the `Dcp Client`. Once connected and streaming, `go-dcp` delivers Couchbase change events to your code through a **Listener** function or a **Consumer** implementation.

Think of the `Dcp Client` as a mail delivery service collecting changes from Couchbase DCP, and the **Consumer / Listener** as your handler that processes each piece of mail and confirms delivery.

## The Simplest Way: The `Listener` Function

A `models.Listener` is a Go function with this signature:

```go
func myListenerFunction(ctx *models.ListenerContext) {
	// Process the event
	// ...

	// Acknowledge the event so checkpointing can advance
	ctx.Ack()
}
```

## Inside `models.ListenerContext`

`models.ListenerContext` (defined in `models/listeners.go`) exposes four fields:

```go
type ListenerContext struct {
	Commit                  func()
	Event                   interface{}
	Ack                     func()
	ListenerTracerComponent tracing.ListenerTracerComponent
}
```

*   **`Event interface{}`:** The change event (`models.DcpMutation`, `models.DcpDeletion`, or `models.DcpExpiration`).
*   **`Ack func()`:** Marks this event's vBucket offset as processed and dirty so checkpointing can advance.
*   **`Commit func()`:** Immediately triggers a checkpoint save (especially useful when `checkpoint.type: manual` or after flushing an async batch).
*   **`ListenerTracerComponent`:** Tracing helper for creating child spans when distributed tracing (e.g. `otel-go-dcp`) is attached.

## Processing Events with a `Listener`

The standard pattern is a type switch over `ctx.Event`:

```go
func listener(ctx *models.ListenerContext) {
	switch event := ctx.Event.(type) {
	case models.DcpMutation:
		// Document created or updated
		logger.Log.Info(
			"mutation received",
			"id", string(event.Key),
			"collection", event.CollectionName,
			"vbID", event.VbID,
			"seqNo", event.SeqNo,
			"eventTime", event.EventTime,
			"created", event.IsCreated(),
		)

	case models.DcpDeletion:
		// Document explicitly deleted (or expired on Couchbase < 6.5.0)
		logger.Log.Info(
			"deletion received",
			"id", string(event.Key),
			"collection", event.CollectionName,
			"vbID", event.VbID,
			"seqNo", event.SeqNo,
		)

	case models.DcpExpiration:
		// Document expired by TTL (Couchbase Server >= 6.5.0)
		logger.Log.Info(
			"expiration received",
			"id", string(event.Key),
			"collection", event.CollectionName,
			"vbID", event.VbID,
			"seqNo", event.SeqNo,
		)

	default:
		logger.Log.Warn("received unknown event type")
	}

	// ALWAYS call Ack() after successfully handling the event!
	ctx.Ack()
}
```

Useful fields available on `DcpMutation`, `DcpDeletion`, and `DcpExpiration`:

*   `Key ([]byte)` — document ID.
*   `Value ([]byte)` (on `DcpMutation` and `DcpDeletion`; **not** present on `DcpExpiration`) — clean decompressed document body (nil/empty on body-less deletions, xattr-only documents, or when `dcp.config.noValue: true` key-only mode is enabled). Even when `dcp.config.includeXattrs: true`, XATTR binary framing is stripped so `Value` always contains only the body.
*   `Xattrs (map[string][]byte)` & `HasXattrs() bool` (on `models.DcpMutation` and `models.DcpDeletion`) — parsed Couchbase Extended Attributes (user and system XATTRs) when `dcp.config.includeXattrs: true`; `nil` otherwise.
*   `VbID (uint16)`, `SeqNo (uint64)`, `Cas (uint64)`, `RevNo (uint64)`, `CollectionID (uint32)`, `StreamID (uint16)`.
*   Type-specific metadata: `Flags`, `Expiry`, and `LockTime` on `DcpMutation`; `Datatype` on `DcpMutation`/`DcpDeletion` (with compressed/XATTR bits cleared after decode); `DeleteTime` on `DcpDeletion`/`DcpExpiration`.
*   `ScopeName (string)` and `CollectionName (string)` — live-resolved Couchbase scope and collection names (dynamically updated as collections/scopes are created or dropped, including with `collectionNames: ["*"]`, `scopeName: "*"`, or multi-scope `scopes`).
*   `EventTime (time.Time)` — timestamp derived from the document CAS.
*   `Offset (*models.Offset)` — embeds `*models.SnapshotMarker` (`StartSeqNo`, `EndSeqNo`), `VbUUID (gocbcore.VbUUID)`, `SeqNo`, and `LatestSeqNo`.
*   `event.IsCreated() bool` (on `models.DcpMutation`) — returns `true` when `RevNo == 1`.

> **Note on Expirations:** On Couchbase Server `6.5.0+`, `go-dcp` enables `UseExpiryOpcode` together with `memd.DcpOpenFlagIncludeDeleteTimes` so TTL expirations are delivered distinctly as `models.DcpExpiration` rather than `models.DcpDeletion`. On Couchbase Server `< 6.5.0`, expirations arrive as `models.DcpDeletion`.

## The Importance of `ctx.Ack()` (and `ctx.Commit()`)

Calling `ctx.Ack()` notifies the [Stream](05_stream_.md) that you have finished processing the event so it can advance the in-memory vBucket offset and mark that vBucket dirty for [Checkpointing](06_checkpoint_.md).

*   You do **not** have to call `ctx.Ack()` synchronously inside `listener` if your consumer batches writes asynchronously to a downstream sink — you can buffer items, flush the batch, call `item.Ack()` (even out of order: internal `pendingAckState` advances checkpoints only across the contiguous acknowledged FIFO prefix per vBucket), and then call `ctx.Commit()` / `connector.Commit()`.
*   `ctx.Ack()` is idempotent (guarded by an atomic swap), `AckToken.ConsumeWithEpoch()` is single-use via CAS, and pending acks are **epoch-fenced** per vBucket so stale acks from before a stream reopen, rollback, or checkpoint reset cannot acknowledge replayed events.
*   Events delivered inside an **OSO backfill snapshot** do not advance per-event checkpoint seqNos; the offset advances atomically once `OSOSnapshotEnd` arrives and all preceding OSO items are acked.
*   If you never call `ctx.Ack()`, the checkpoint will not advance and events will be replayed on restart (and `GET /livez` returns `503` if `healthCheck.maxAckAge` is exceeded).

## The `Consumer` Interface

When your handler manages internal state or needs offset tracking callbacks, implement `models.Consumer`:

```go
type Consumer interface {
	ConsumeEvent(ctx *ListenerContext)
	TrackOffset(vbID uint16, offset *Offset)
}
```

*   **`ConsumeEvent(ctx *models.ListenerContext)`:** Receives each event (same contract as `Listener`; still call `ctx.Ack()`).
*   **`TrackOffset(vbID uint16, offset *models.Offset)`:** Invoked whenever the stream records an updated offset (after `ctx.Ack()` or control events), allowing custom offset tracking or sink synchronization.

Register a `Consumer` with `dcp.NewExtendedDcp`:

```go
myConsumer := &MyConsumer{}

// Accepts YAML path, *config.Dcp, or config.Dcp
connector, err := dcp.NewExtendedDcp("config.yml", myConsumer)
if err != nil {
	panic(err)
}
defer connector.Close()
connector.Start()
```

## Zero-Allocation `TypedConsumer` Fast Path

For high-throughput connectors where heap allocations per DCP event matter, implement `models.TypedConsumer` and register it with `dcp.NewTypedDcp` or `dcp.NewTypedDcpWithLogger`:

```go
type TypedConsumer interface {
	OnMutation(event *MutationEvent) bool
	OnDeletion(event *DeletionEvent) bool
	OnExpiration(event *ExpirationEvent) bool
}
```

Key design details:

*   **Zero-allocation synchronous ack:** Return `true` from `OnMutation` / `OnDeletion` / `OnExpiration` to acknowledge the event immediately with `0 allocs/op` (no `ListenerContext`, `Offset` pointer, or closure allocation).
*   **Deferred async ack (`AckToken`):** Optionally implement `models.AcknowledgerAware` (`SetAcknowledger(models.EventAcknowledger)`, where `EventAcknowledger` exposes `Ack(*AckToken)` and `Commit()`). Capture `tok := event.AckToken()` (a small epoch-fenced value type with `Valid()`, `Consume()`, and `ConsumeWithEpoch()`), return `false`, and later call `ack.Ack(&tok)` (and `ack.Commit()` when needed) after flushing your batch.
*   **Reused pointers & zero-alloc XATTR iteration:** Both the `*MutationEvent` / `*DeletionEvent` / `*ExpirationEvent` **pointer itself** (stored as a reusable field on the per-vBucket `observer` or prefetch `dispatchShard`) and its borrowed slices (`Key`, `Value`, `RawXattrs()`, and slices yielded to `ForEachXattr(func(key, val []byte) bool)`) are valid only until the callback returns; copy bytes if retaining them asynchronously. `MutationEvent` and `DeletionEvent` also provide `HasXattrs()`, `RawXattrsLen()`, and `XattrsMap()`; `ExpirationEvent` has no `Value` or XATTR methods. `TypedConsumer` does not receive `ListenerTracerComponent`.
*   **Value-type offset tracking:** Optionally implement `models.OffsetTracker` (`TrackOffset(vbID uint16, offset models.EventOffset)`) for allocation-free offset notifications (`EventOffset` converts via `ToOffset()` / `EventOffsetFromOffset()`).

See [examples/typed/main.go](../examples/typed/main.go) for a complete runnable example.

## Micro-Batching with `BatchConsumer`

When writing to bulk sinks (Elasticsearch, Kafka, SQL, etc.), use `dcp.NewBatchDcp` / `dcp.NewBatchDcpWithLogger` (backed by `models.NewBatchConsumer`, returning `models.ErrNilBatchHandler` on a `nil` handler):

*   **`models.BatchConfig`:** `MaxEvents` (defaults to `1000` when `MaxEvents`, `MaxBytes`, and `FlushInterval` are all `<= 0`), `MaxBytes`, `FlushInterval`, `AutoAck`, and `OnError func(error)` (serialized under the flush lock; when `nil`, async/threshold/timer/lifecycle flush errors are logged and the batch remains unacked).
*   **Owned arena payloads:** `models.Batch` (`Items []BatchItem`, `Bytes`, `Len()`, `Ack()`, `Commit()`) copies each event's key, value, and raw XATTR bytes into a single contiguous byte arena per batch. Each `BatchItem` carries `Kind` (`BatchEventMutation` / `BatchEventDeletion` / `BatchEventExpiration`) plus `IsCreated()`, `HasXattrs()`, `ForEachXattr(...)`, and `XattrsMap()`.
*   **FIFO serialized flushing & lifecycle:** Flushes are serialized in FIFO order with a re-entrancy guard (so calling `Close()` / `Stop()` from inside a `BatchHandler` drains cleanly without self-deadlocking). `Stream` integrates directly with the unwrapped `*models.BatchConsumer` for `FlushBeforeCheckpoint()`, `DiscardVBuckets(removed)` (compacting the arena on incremental rebalance), `DiscardAllBuffered()`, `BeforeRebalanceStartDiscard()`, `BeforeStreamStopDiscard()`, `AfterStreamStop()`, and `WrapEventHandler(inner)`. `Flush()` returns the handler error directly without invoking `OnError`; `Close()` stops the ticker and flushes remaining items; `Stop()` stops the ticker and discards buffered items.

## Lifecycle Hooks with `models.EventHandler` and `models.SystemEventHandler`

If your application needs to react to stream or rebalance transitions (for example, flushing buffers before a rebalance stops streams), implement `models.EventHandler` (or embed `models.EmptyEventHandler`; default is `models.DefaultEventHandler`) and register it with `connector.SetEventHandler(handler)` before `connector.Start()`:

*   `BeforeRebalanceStart()` / `AfterRebalanceStart()`
*   `BeforeRebalanceEnd()` / `AfterRebalanceEnd()`
*   `BeforeStreamStart()` / `AfterStreamStart()`
*   `BeforeStreamStop()` / `AfterStreamStop()`

If your application needs to react to Couchbase scope or collection schema changes (for example, truncating or dropping a downstream index/table on collection drop/flush, or observing collection TTL changes), embed `models.EmptySystemEventHandler` (default is `models.DefaultSystemEventHandler`) and register it with `connector.SetSystemEventHandler(handler)` before `connector.Start()`:

*   `OnCollectionCreated(models.DcpCollectionCreation)`
*   `OnCollectionDeleted(models.DcpCollectionDeletion)`
*   `OnCollectionFlushed(models.DcpCollectionFlush)`
*   `OnCollectionModified(models.DcpCollectionModification)`
*   `OnScopeCreated(models.DcpScopeCreation)`
*   `OnScopeDeleted(models.DcpScopeDeletion)`

Each callback is deduplicated by `(manifestUID, scopeID, collectionID, kind)` across all vBuckets and invoked serially on a dedicated dispatcher goroutine (no `ctx.Ack()` needed; checkpoint offsets advance automatically).

## How Event Delivery Flows Internally

```mermaid
sequenceDiagram
    Participant CBSrv as Couchbase Server
    Participant CBCli as Couchbase Client (gocbcore)
    Participant Obs as Observer (per vBucket)
    Participant Disp as eventDispatcher (optional prefetch)
    Participant Stream as Stream Manager
    Participant App as Your Consumer / Listener

    CBSrv-->>CBCli: Send DCP Event (Mutation / Deletion / Expiration)
    CBCli-->>Obs: Callback on per-vBucket Observer
    Note over Obs: Rollback mitigation, SkipUntil/startTime/endTime filter, Snappy/XATTR decode, ScopeName & CollectionName
    alt dcp.prefetch.enabled == true
        Obs-->>Disp: Enqueue byte-bounded event (vbID % workers)
        Disp-->>Stream: Ordered per-vBucket dispatch
    else Direct delivery
        Obs-->>Stream: ListenerArgs (legacy) or TypedEventHandlers (typed/batch)
    end
    Note over Stream: Filters internal _connector:cbgo: and _txn: keys
    Stream->>App: ConsumeEvent(ctx) / OnMutation..OnExpiration / BatchHandler
    App->>App: Process event...
    App->>Stream: ctx.Ack() / return true / Ack(&tok) / batch.Ack()
    Note over Stream: Epoch-checked FIFO contiguous-prefix advance, TrackOffset, mark dirty
```

When `dcp.prefetch.enabled: true`, `stream.eventDispatcher` enforces a pod-wide byte cap (`minPrefetchEventBytes = 256` floor on data events and `DcpSeqNoAdvanced`, accounting for payload, raw XATTRs, and pooled Snappy buffer capacity; other control events and `StreamEnd` cost `0` bytes to prevent deadlocks), shards workers by `vbID % workers` (preserving strict per-vBucket ordering across shards), supports per-vBucket purge/drain on incremental rebalance, and shrinks idle shard rings above `4096` slots.

## Listener vs. Consumer vs. TypedConsumer vs. BatchConsumer: Quick Comparison

| Feature          | `Listener` (`func(*models.ListenerContext)`) | `Consumer` (`models.Consumer`)                          | `TypedConsumer` (`models.TypedConsumer`)                                  | `BatchConsumer` (`models.BatchHandler`)                                   |
| :--------------- | :------------------------------------------- | :------------------------------------------------------ | :------------------------------------------------------------------------ | :------------------------------------------------------------------------ |
| **Constructor**  | `dcp.NewDcp` / `dcp.NewDcpWithLogger`        | `dcp.NewExtendedDcp`                                    | `dcp.NewTypedDcp` / `dcp.NewTypedDcpWithLogger`                           | `dcp.NewBatchDcp` / `dcp.NewBatchDcpWithLogger`                           |
| **Simplicity**   | Single callback function                     | Struct type implementing two methods                    | Typed callbacks (`OnMutation` / `OnDeletion` / `OnExpiration`)            | Single `func(*models.Batch) error` callback                               |
| **Allocations**  | Standard (`ListenerContext` + boxed event)   | Standard (`ListenerContext` + boxed event)              | Zero-allocation hot path (reused value-embedded structs & `ForEachXattr`) | One contiguous arena slice per flushed batch (owned copies)               |
| **Ack / Commit** | `ctx.Ack()` / `ctx.Commit()`                 | `ctx.Ack()` / `ctx.Commit()` + `TrackOffset(vbID, off)` | Return `true` (sync) or `ev.AckToken()` + `EventAcknowledger` (async)     | `batch.Ack()` / `batch.Commit()` or `AutoAck: true`                       |

## Parallel mapping

Inside a `BatchHandler`, use the configured limit with zero or pass an explicit worker count:

```go
keys := models.MapBatch(batch, 0, func(_ int, item *models.BatchItem) string {
    return string(item.Key)
})
```

Results follow input order. `batch.ForEachParallel(0, fn)` can fill your own indexed slices.
Callbacks may overlap for the same key. Keep inputs read-only and shared state synchronized.
Perform ordered writes, acknowledgment and lifecycle operations after workers return.
Worker panics propagate to the caller after all workers exit. `batch.View()` preserves the
limit and copies item headers with Ack and Commit detached; payload bytes remain shared.

## Conclusion

In this chapter, you learned how `go-dcp` delivers events to your `Listener`, `Consumer`, zero-allocation `TypedConsumer`, or micro-batching `BatchConsumer`, how optional `dcp.prefetch.*` worker sharding fits in, how epoch-fenced FIFO acks drive checkpointing, and how `EventHandler` and `SystemEventHandler` hook into stream, rebalance, and schema lifecycles.

Next, let's look at how `go-dcp` communicates with Couchbase under the hood.

[Chapter 4: Couchbase Client (gocbcore wrapper)](04_couchbase_client__gocbcore_wrapper__.md)
