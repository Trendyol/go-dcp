# Chapter 8: Observer

In the [previous chapter](07_rollback_mitigation_.md), we saw how **Rollback Mitigation** monitors cluster persistence and coordinates with per-vBucket observers. Now let's look directly at the **Observer** (`couchbase/observer.go`) — the first-level callback handler that receives raw DCP events from `gocbcore` for a single vBucket.

Think of the `Observer` as a dedicated quality-control and prep station on each vBucket's processing line:

1.  Receives raw `gocbcore` DCP callbacks (`SnapshotMarker`, `Mutation`, `Deletion`, `Expiration`, `SeqNoAdvanced`, collection/scope events, `OSOSnapshot`, and `End`).
2.  Applies per-vBucket gating: checks shutdown state, waits for rollback mitigation persistence (`waitRollbackMitigation(seqNo, expectedGen)`), applies optional catchup filtering (`needCatchup` — filtering `seqNo <= catchupSeqNo` per item inside OSO), enforces `dcp.listener.skipUntil` (drops without synthesizing `DcpSeqNoAdvanced` outside OSO) and `checkpoint.startTime` seek filtering (synthesizes `DcpSeqNoAdvanced` outside OSO when `currentSnapshot != nil`), and enforces finite-mode `dcp.endTime` bounds (dropping post-`endTime` events and invoking `EndTimeReachedHandlerSetter` callback — deferred until `OSOSnapshotEnd` inside OSO so earlier out-of-order items are still delivered).
3.  Verifies snapshot boundaries (`IsInSnapshotMarker` — mismatch invalidates the branch, zeroes `persistSeqNoAtomic`, and invokes `branchInvalidatedHandler` to force reopen instead of panicking), tracks **Out-of-Sequence-Order (OSO) snapshots** (`OSOSnapshotStart` / `OSOSnapshotEnd`, clamping `maxSeq` to `osoMinSkippedSeqNo - 1` if `endTime` skipped items, emitting `nil` offset when `maxSeq == 0`, waiting for persistence on `maxSeq`, and resetting on normal `SnapshotMarker`), handles `SeqNoAdvanced` (preserving `[StartSeqNo, EndSeqNo]` when inside an open snapshot), immediately registers `CreateCollection`/`CreateScope` metadata in `collectionRegistry`, decodes Snappy/XATTR framing (`couchbase/xattr.go`, `32 MiB` decoded cap, MB-74199 uncompressed XATTR-only fallback, empty compressed payload handling; decode errors log and forward raw `value`/`datatype` with `nil` XATTRs), and delivers either legacy `models.ListenerArgs` (using a `64`-entry `*models.Offset` slab) or zero-allocation `TypedEventHandlers` (`reusableMutation` / `reusableDeletion` / `reusableExpiration` fields reused inside the `observer` struct, cleared after callback, with `decodeDcpPayloadZeroCopy`, per-observer `snappyBuf` ≤ `256 KiB` or 5-class pooled Snappy buffers `512 B`–`256 KiB` when prefetch is enabled). `Expiration` has no value/datatype and skips Snappy/XATTR decode.
4.  Optionally opens a `go-dcp-observer` tracing span (on both legacy and typed paths; `TraceContext` is forwarded on the legacy path) and delivers events to the [Stream](05_stream_.md).
5.  Maintains lock-free atomic event counters (`TotalMutations`, `TotalDeletions`, `TotalExpirations`) exposed via Prometheus metrics.

## Using the Observer (Indirectly)

You do not construct or implement `Observer` directly — the [Stream](05_stream_.md) creates one `Observer` per assigned vBucket during `Open()` and for newly acquired vBuckets during incremental rebalance, then passes it to `client.OpenStream*`.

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
	OSOSnapshot(snapshot models.DcpOSOSnapshot)
	SeqNoAdvanced(advanced gocbcore.DcpSeqNoAdvanced)

	Close()
	CloseEnd()
	GetMetrics() *ObserverMetric
	GetPersistSeqNo() gocbcore.SeqNo
	SetPersistSeqNo(gocbcore.SeqNo)
	SetCatchup(seqNo gocbcore.SeqNo)
	SetVbUUID(vbUUID gocbcore.VbUUID)
}
```

In addition, the concrete `observer` implements `SetPersistSeqNoWithUUID`, `retireFailoverAncestors`, `SetCollectionRegistry`, `OnStreamOpen`, `SetFailoverLog`, optional exported extension interfaces (`ObserverMetricBaseSetter`, `StreamOpenHandlerSetter`, `BranchInvalidationHandlerSetter`, `EndTimeReachedHandlerSetter`, `BranchInvalidationChecker`, `OffsetOrderChecker`, `InFlightWaiter`, `TypedEventHandlersSetter`), and internal `streamAttemptBinder` / `attemptStreamObserver` generation fencing to drop late callbacks and stale `End` events from superseded open attempts.

### Key State and Synchronization

To stay race-free while `gocbcore` stream goroutines, rollback mitigation pollers, Prometheus scrapes, and shutdown/rebalance routines access the observer concurrently:

*   `totalMutations`, `totalDeletions`, `totalExpirations`: `atomic.Uint64` counters read by `GetMetrics()`.
*   `vbUUID`, `latestSeqNo`: `atomic.Uint64` updated on stream open; `failoverLog` (`atomic.Pointer[[]gocbcore.FailoverEntry]`) for lock-free branch/offset checks.
*   `closed`, `endClosed`, `endTimeReached`: `atomic.Bool` flags plus `closeCh` (closed via `sync.Once`) to immediately wake any blocked `waitRollbackMitigation` call during close or rebalance.
*   `persistMu` (`sync.RWMutex`) + `persistNotifyCh`: Protects `persistSeqNo`, `persistVbUUID`, `branchInvalidated`, `retiredVbUUIDs`, `streamGen`, and handler callbacks, paired with lock-free atomics `persistSeqNoAtomic`, `branchInvalidatedAtomic`, and `streamGenAtomic`.
*   `catchupMu` + `isCatchupNeed` (`atomic.Bool`): `isCatchupNeed` is checked lock-free on the fast path; `catchupMu` guards `catchupSeqNo` transitions.
*   `eventMu` (`sync.Mutex`): Serializes event callbacks, `currentSnapshot`, OSO state, and reusable typed event structs, and backs `WaitInFlight()`.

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
    CBCli-->>Obs: Mutation / Deletion / Expiration (via attemptStreamObserver)

    Obs->>Obs: enterEventAt(seqNo, isControl, expectedGen)
    opt Rollback mitigation enabled
        Obs->>Obs: waitRollbackMitigation(seqNo, expectedGen)
        Note over Obs: Waits before eventMu until seqNo <= persistSeqNo (or branch invalidated / endTime / closed)
    end
    Obs->>Obs: syncEventGenLocked, needCatchup, skipUntil/startTime/endTime, IsInSnapshotMarker
    Obs->>Obs: Decode Snappy/XATTR, attach Offset, ScopeName, CollectionName & CAS EventTime
    Obs->>Stream: ListenerArgs or TypedEventHandlers (direct or via eventDispatcher)
    Obs->>Obs: Increment atomic counter (Mutations / Deletions / Expirations)

    Stream->>AppCon: ConsumeEvent(ctx) / OnMutation..OnExpiration
    AppCon->>Stream: ctx.Ack() / return true / Ack(&tok)

    opt Rollback Mitigation polling
        RM->>CBCli: agent.ObserveVb()
        CBCli-->>RM: (VbUUID, PersistSeqNo)
        RM->>Stream: PersistSeqNoValueDispatcher(vbID, vbUUID, minPersistSeqNo)
        Stream->>Obs: SetPersistSeqNoWithUUID(vbUUID, minPersistSeqNo)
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
