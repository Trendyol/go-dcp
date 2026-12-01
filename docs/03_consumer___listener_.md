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
*   `Value ([]byte)` — clean decompressed document body (on mutations; nil/empty on deletions, xattr-only documents, or when `dcp.config.noValue: true` key-only mode is enabled). Even when `dcp.config.includeXattrs: true`, XATTR binary framing is stripped so `Value` always contains only the body.
*   `Xattrs (map[string][]byte)` & `HasXattrs() bool` (on `models.DcpMutation` and `models.DcpDeletion`) — parsed Couchbase Extended Attributes (user and system XATTRs) when `dcp.config.includeXattrs: true`; `nil` otherwise.
*   `VbID (uint16)`, `SeqNo (uint64)`, `Cas (uint64)`, `RevNo (uint64)`.
*   `ScopeName (string)` and `CollectionName (string)` — live-resolved Couchbase scope and collection names (dynamically updated as collections/scopes are created or dropped, even when streaming with `collectionNames: ["*"]` or `scopeName: "*"`).
*   `EventTime (time.Time)` — timestamp derived from the document CAS.
*   `Offset (*models.Offset)` — snapshot marker, `VbUUID`, `SeqNo`, and `LatestSeqNo`.
*   `event.IsCreated() bool` (on `models.DcpMutation`) — returns `true` when `RevNo == 1`.

> **Note on Expirations:** On Couchbase Server `6.5.0+`, `go-dcp` enables `UseExpiryOpcode` together with `memd.DcpOpenFlagIncludeDeleteTimes` so TTL expirations are delivered distinctly as `models.DcpExpiration` rather than `models.DcpDeletion`. On Couchbase Server `< 6.5.0`, expirations arrive as `models.DcpDeletion`.

## The Importance of `ctx.Ack()` (and `ctx.Commit()`)

Calling `ctx.Ack()` notifies the [Stream](05_stream_.md) that you have finished processing the event so it can advance the in-memory vBucket offset and mark that vBucket dirty for [Checkpointing](06_checkpoint_.md).

*   You do **not** have to call `ctx.Ack()` synchronously inside `listener` if your consumer batches writes asynchronously to a downstream sink — you can buffer `*models.ListenerContext` items, flush the batch, call `item.Ack()` for each item in order, and then call `ctx.Commit()` / `connector.Commit()`.
*   If you never call `ctx.Ack()`, the checkpoint will not advance and events will be replayed on restart.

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
*   **Deferred async ack (`AckToken`):** Optionally implement `models.AcknowledgerAware` (`SetAcknowledger(models.EventAcknowledger)`) to receive an acknowledger handle. Capture `tok := event.AckToken()` (a small value type), return `false`, and later call `ack.Ack(&tok)` (and `ack.Commit()` when needed) after flushing your batch.
*   **Borrowed slices & zero-alloc XATTR iteration:** `event.Key`, `event.Value`, and slices yielded to `event.ForEachXattr(func(key, val []byte) bool)` are borrowed and valid only until the callback returns; copy bytes if retaining them asynchronously.
*   **Value-type offset tracking:** Optionally implement `models.OffsetTracker` (`TrackOffset(vbID uint16, offset models.EventOffset)`) for allocation-free offset notifications.

See [examples/typed/main.go](../examples/typed/main.go) for a complete runnable example.

## Lifecycle Hooks with `models.EventHandler` and `models.SystemEventHandler`

If your application needs to react to stream or rebalance transitions (for example, flushing buffers before a rebalance stops streams), implement `models.EventHandler` and register it with `connector.SetEventHandler(handler)` before `connector.Start()`:

*   `BeforeRebalanceStart()` / `AfterRebalanceStart()`
*   `BeforeRebalanceEnd()` / `AfterRebalanceEnd()`
*   `BeforeStreamStart()` / `AfterStreamStart()`
*   `BeforeStreamStop()` / `AfterStreamStop()`

If your application needs to react to Couchbase scope or collection schema changes (for example, truncating or dropping a downstream index/table on collection drop/flush, or observing collection TTL changes), embed `models.EmptySystemEventHandler` and register it with `connector.SetSystemEventHandler(handler)` before `connector.Start()`:

*   `OnCollectionCreated(models.DcpCollectionCreation)`
*   `OnCollectionDeleted(models.DcpCollectionDeletion)`
*   `OnCollectionFlushed(models.DcpCollectionFlush)`
*   `OnCollectionModified(models.DcpCollectionModification)`
*   `OnScopeCreated(models.DcpScopeCreation)`
*   `OnScopeDeleted(models.DcpScopeDeletion)`

Each callback is deduplicated once per `ManifestUID` across all vBuckets and invoked serially on a dedicated dispatcher goroutine (no `ctx.Ack()` needed; checkpoint offsets advance automatically).

## How Event Delivery Flows Internally

```mermaid
sequenceDiagram
    Participant CBSrv as Couchbase Server
    Participant CBCli as Couchbase Client (gocbcore)
    Participant Obs as Observer (per vBucket)
    Participant Stream as Stream Manager
    Participant App as Your Consumer / Listener

    CBSrv-->>CBCli: Send DCP Event (Mutation / Deletion / Expiration)
    CBCli-->>Obs: Callback on per-vBucket Observer
    Note over Obs: Rollback mitigation check, SkipUntil filter, wraps with Offset & CollectionName
    Obs-->>Stream: Deliver ListenerArgs
    Note over Stream: Filters internal _connector: metadata keys, creates ListenerContext
    Stream->>App: Call ConsumeEvent(ctx) / listener(ctx)
    App->>App: Process event...
    App->>Stream: Call ctx.Ack()
    Note over Stream: Advances vBucket offset, invokes TrackOffset, marks vBucket dirty
```

## Listener vs. Consumer vs. TypedConsumer: Quick Comparison

| Feature          | `Listener` Function (`func(*models.ListenerContext)`) | `Consumer` Interface (`models.Consumer`)                | `TypedConsumer` (`models.TypedConsumer`)                                |
| :--------------- | :---------------------------------------------------- | :------------------------------------------------------ | :---------------------------------------------------------------------- |
| **Constructor**  | `dcp.NewDcp` / `dcp.NewDcpWithLogger`                 | `dcp.NewExtendedDcp`                                    | `dcp.NewTypedDcp` / `dcp.NewTypedDcpWithLogger`                         |
| **Simplicity**   | Single callback function                              | Struct type implementing two methods                    | Typed callbacks (`OnMutation` / `OnDeletion` / `OnExpiration`)          |
| **Allocations**  | Standard (`ListenerContext` + boxed event)            | Standard (`ListenerContext` + boxed event)              | Zero-allocation hot path (stack-embedded events & `ForEachXattr`)       |
| **Ack / Commit** | `ctx.Ack()` / `ctx.Commit()`                          | `ctx.Ack()` / `ctx.Commit()` + `TrackOffset(vbID, off)` | Return `true` (sync) or `ev.AckToken()` + `EventAcknowledger` (async)   |

## Conclusion

In this chapter, you learned how `go-dcp` delivers events to your `Listener`, `Consumer`, or zero-allocation `TypedConsumer`, what fields event structs expose, how `ctx.Ack()` / `AckToken` drive checkpointing, and how `EventHandler` and `SystemEventHandler` hook into stream, rebalance, and schema lifecycles.

Next, let's look at how `go-dcp` communicates with Couchbase under the hood.

[Chapter 4: Couchbase Client (gocbcore wrapper)](04_couchbase_client__gocbcore_wrapper__.md)
