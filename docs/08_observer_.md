# Chapter 8: Observer

In the [previous chapter](07_rollback_mitigation_.md), we saw how **Rollback Mitigation** monitors cluster persistence and coordinates with per-vBucket observers. Now let's look directly at the **Observer** (`couchbase/observer.go`) — the first-level callback handler that receives raw DCP events from `gocbcore` for a single vBucket.

Think of the `Observer` as a dedicated quality-control and prep station on each vBucket's processing line:

1.  Receives raw `gocbcore` DCP callbacks (`SnapshotMarker`, `Mutation`, `Deletion`, `Expiration`, `SeqNoAdvanced`, collection/scope events, `OSOSnapshot`, and `End`).
2.  Applies per-vBucket gating: checks shutdown state, waits for rollback mitigation persistence (`waitRollbackMitigation`), applies optional catchup filtering (`needCatchup`), enforces `dcp.listener.skipUntil` and `checkpoint.startTime` seek filtering (advancing checkpoints silently past skipped history when `checkpoint.autoReset: timestamp`), and enforces finite-mode `dcp.endTime` bounds (dropping post-`endTime` events and invoking `EndTimeReachedHandler` to close the vBucket early).
3.  Verifies snapshot boundaries (`IsInSnapshotMarker`), tracks **Out-of-Sequence-Order (OSO) snapshots** (`OSOSnapshotStart` / `OSOSnapshotEnd`) — allowing out-of-order backfill items without a preceding `SnapshotMarker`, recording the maximum seen sequence number (`X`) across items and trailing `SeqNoAdvanced` events, and emitting the finalized resumable offset `[X, X]` only on `OSOSnapshotEnd` — decodes Snappy/XATTR framing via `decodeDcpPayload` (`couchbase/xattr.go`) — decompressing first if `DatatypeFlagCompressed` is set and splitting `Xattrs` from clean document body `Value` if `DatatypeFlagXattrs` is set (zero-alloc fast path when neither flag is set, and body omitted on the wire when `dcp.config.noValue: true`) — and delivers either boxed `models.ListenerArgs` or zero-allocation stack-allocated `TypedEventHandlers` (`MutationEvent` / `DeletionEvent` / `ExpirationEvent` with pooled Snappy buffers when prefetch is enabled) to the [Stream](05_stream_.md).
4.  Optionally opens a tracing span and forwards `models.ListenerArgs` to the [Stream](05_stream_.md).
5.  Maintains lock-free atomic event counters (`TotalMutations`, `TotalDeletions`, `TotalExpirations`) exposed via Prometheus metrics.

## Using the Observer (Indirectly)

You do not construct or implement `Observer` directly — the [Stream](05_stream_.md) creates one `Observer` per assigned vBucket during `Open()` and passes it to `client.OpenStream(...)`.

## Inside `couchbase/observer.go`

```go
// couchbase/observer.go (simplified)
type Observer interface {
	SnapshotMarker(marker models.DcpSnapshotMarker)
	Mutation(mutation gocbcore.DcpMutation)
	Deletion(deletion gocbcore.DcpDeletion)
	Expiration(expiration gocbcore.DcpExpiration)
	End(dcpEnd models.DcpStreamEnd, err error)
	CreateCollection(creation gocbcore.DcpCollectionCreation)
	DeleteCollection(deletion gocbcore.DcpCollectionDeletion)
	FlushCollection(flush gocbcore.DcpCollectionFlush)
	CreateScope(creation gocbcore.DcpScopeCreation)
	DeleteScope(deletion gocbcore.DcpScopeDeletion)
	ModifyCollection(modification gocbcore.DcpCollectionModification)
	OSOSnapshot(snapshot gocbcore.DcpOSOSnapshot)
	SeqNoAdvanced(advanced gocbcore.DcpSeqNoAdvanced)

	GetMetrics() *ObserverMetric
	GetPersistSeqNo() gocbcore.SeqNo
	SetPersistSeqNo(gocbcore.SeqNo)
	SetCatchup(seqNo gocbcore.SeqNo)
	SetVbUUID(vbUUID gocbcore.VbUUID)
	Close()
	CloseEnd()
}
```

In addition, the concrete `observer` implements `SetPersistSeqNoWithUUID(vbUUID, persistSeqNo)` and `retireFailoverAncestors(ancestors)` for failover branch tracking with [Rollback Mitigation](07_rollback_mitigation_.md).

### Key State and Synchronization

To stay race-free while `gocbcore` stream goroutines, rollback mitigation pollers, Prometheus scrapes, and shutdown/rebalance routines access the observer concurrently:

*   `totalMutations`, `totalDeletions`, `totalExpirations`: `atomic.Uint64` counters read by `GetMetrics()`.
*   `vbUUID`: `atomic.Uint64` updated when `OpenStream` returns the active failover entry.
*   `closed`, `endClosed`: `atomic.Bool` flags plus `closeCh` (closed via `sync.Once`) to immediately wake any blocked `waitRollbackMitigation` call during close or rebalance.
*   `persistMu` + `persistNotifyCh`: Protects `persistSeqNo`, `persistVbUUID`, `branchInvalidated`, and `retiredVbUUIDs`.
*   `catchupMu`: Protects `catchupSeqNo` and `isCatchupNeed`.

### Event Processing Pipeline

```mermaid
sequenceDiagram
    Participant CBSrv as Couchbase Server
    Participant CBCli as Couchbase Client
    Participant Obs as Observer (per vBucket)
    Participant RM as Rollback Mitigation
    Participant Stream as Stream Manager
    Participant AppCon as Your Consumer / Listener

    CBSrv-->>CBCli: Raw DCP Event
    CBCli-->>Obs: Mutation / Deletion / Expiration

    Obs->>Obs: canForward(seqNo, isControl)
    opt Rollback mitigation enabled
        Obs->>Obs: waitRollbackMitigation(seqNo)
        Note over Obs: Waits on persistNotifyCh until seqNo <= persistSeqNo (or branch invalidated / closed)
    end
    Obs->>Obs: Check SkipUntil & IsInSnapshotMarker(seqNo)
    Obs->>Obs: Wrap with Offset, CollectionName & EventTime
    Obs->>Stream: listener(ListenerArgs)
    Obs->>Obs: Increment atomic counter (Mutations / Deletions / Expirations)

    Stream->>AppCon: ConsumeEvent(ctx)
    AppCon->>Stream: ctx.Ack()

    opt Rollback Mitigation polling
        RM->>CBCli: ObserveVb()
        CBCli-->>RM: (VbUUID, PersistSeqNo)
        RM->>Obs: SetPersistSeqNoWithUUID(vbUUID, minPersistSeqNo)
    end
```

## Observer Metrics

Each observer exposes per-vBucket counters via `GetMetrics()`:

```go
type ObserverMetric struct {
	TotalMutations   float64
	TotalDeletions   float64
	TotalExpirations float64
}
```

The Prometheus collector scrapes every active observer to emit `cbgo_mutation_total`, `cbgo_deletion_total`, `cbgo_expiration_total`, and `cbgo_persist_seq_no_current` labeled by `vbId`.

## Observer vs. Consumer / Listener

| Feature          | Observer (Internal)                                               | Consumer / Listener / TypedConsumer (User-Defined)                        |
| :--------------- | :---------------------------------------------------------------- | :------------------------------------------------------------------------ |
| **Implemented By** | `go-dcp` library (`couchbase/observer.go`)                      | Your application code                                                     |
| **Scope**        | One instance per assigned vBucket stream                          | One instance/function for the client                                      |
| **Input**        | Raw `gocbcore` DCP callbacks                                      | `models.ListenerContext` or typed `MutationEvent`/`DeletionEvent`/`ExpirationEvent` |
| **Role**         | Persistence gating, filtering, decoding, wrapping, per-vBucket stats | Business logic + `ctx.Ack()` / `AckToken` / `Commit()`                    |

## Conclusion

The **Observer** bridges raw `gocbcore` per-vBucket DCP callbacks and the `Stream` layer, handling persistence gating, `SkipUntil` / `startTime` / `endTime` filtering, Snappy/XATTR decoding, zero-allocation typed event dispatch, snapshot verification, failover branch tracking, and per-vBucket metrics.

Next, let's see how multiple `go-dcp` instances divide vBuckets across a group using **Membership / VBucket Discovery**.

[Chapter 9: Membership / VBucket Discovery](09_membership___vbucket_discovery_.md)
