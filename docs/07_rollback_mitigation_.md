# Chapter 7: Rollback Mitigation

In the [previous chapter](06_checkpoint_.md), we learned how **Checkpointing** persists acknowledged sequence numbers so `go-dcp` can resume accurately across restarts.

In a distributed Couchbase cluster, however, an ungraceful node failure (hard failover) can promote a replica that had not yet received every in-memory mutation from the failed active node. When that replica becomes active, those unpersisted mutations are discarded — a **vBucket rollback**.

`go-dcp` protects your application against rollbacks using **two complementary mechanisms**:

1.  **Proactive Rollback Mitigation (`couchbase/rollback_mitigation.go` + `couchbase/observer.go`):** Holds incoming DCP events in the per-vBucket `Observer` until Couchbase confirms they have been persisted to disk across the active node and all configured replicas (`ObserveVb`), preventing your consumer from seeing unpersisted mutations that could later be rolled back.
2.  **Reactive DCP Rollback Recovery (`couchbase/client.go`):** If a stream opens with a checkpoint whose `VbUUID`/`SeqNo` has still diverged from the server (for example, after a hard failover while the consumer was offline, or when rollback mitigation is disabled), `OpenStream` handles `gocbcore.DCPRollbackError` automatically using failover logs and resumes cleanly from the server's rollback point without losing data on the new branch.

## Configuration

Rollback mitigation is **enabled by default** (`rollbackMitigation.disabled: false`) and is configured as a **top-level** section in `config.yml`:

```yaml
rollbackMitigation:
  disabled: false          # Enabled by default; set true to disable
  interval: 1s             # How often to poll ObserveVb across active & replicas (default: 1s)
  configWatchInterval: 10s # How often to watch for cluster topology changes (default: 10s)
```

*   **`disabled` (`false` by default):** Set to `true` if you prefer lower event latency over waiting for cluster persistence, or if your downstream system is idempotent and tolerates rollback replays.
*   **`interval` (`1s` by default):** Polling interval for `ObserveVb` queries on assigned vBuckets.
*   **`configWatchInterval` (`10s` by default):** Polling interval for detecting Couchbase cluster topology changes (failovers/rebalances).
*   **Ephemeral buckets:** Because ephemeral buckets do not persist documents to disk, `go-dcp` **automatically disables rollback mitigation at runtime** for ephemeral buckets (without mutating your `config.Dcp` struct) so streams never block waiting for disk persistence.

## How Proactive Rollback Mitigation Works

```mermaid
sequenceDiagram
    Participant RM as Rollback Mitigation
    Participant CBCli as Couchbase Client
    Participant CBSrv as Couchbase Cluster
    Participant Obs as Observer (per vBucket)
    Participant Stream as Stream / Consumer

    Note over RM: Started by Stream.Open() (guarded by startOnce) when enabled & bucket is not ephemeral
    RM->>CBCli: agent.WaitForConfigSnapshot(connectionTimeout)
    CBCli->>CBSrv: Fetch initial cluster config
    CBSrv-->>CBCli: Config snapshot (vBucket map & replica count)
    RM->>RM: reconfigureWithSnapshot(snapshot)

    loop Every configWatchInterval (default 10s) or event-driven trigger (250ms cooldown)
        RM->>CBCli: GetAgentConfigSnapshot() (fallback: GetDcpAgentConfigSnapshot)
        opt BucketUUID change or newer (revEpoch, revID)
            RM->>RM: reconfigureWithSnapshot(snapshot)
        end
    end

    loop Every interval (default 1s) via startObserveWithRefresh
        RM->>CBCli: agent.ObserveVb(vbID, replicaIndex, vbUUID) (async per-server sweeps, 5s deadline)
        CBCli->>CBSrv: ObserveVb
        CBSrv-->>CBCli: Result (VbUUID, PersistSeqNo)
        RM->>RM: Compute minimum PersistSeqNo across active + replicas
        RM->>Stream: PersistSeqNoValueDispatcher(vbID, vbUUID, minPersistSeqNo)
        Stream->>Obs: SetPersistSeqNoWithUUID(vbUUID, minPersistSeqNo)
    end

    CBSrv-->>Obs: Incoming DCP event (seqNo = N)
    Note over Obs: waitRollbackMitigation(seqNo, expectedGen) blocks until N <= persistSeqNo
    Obs-->>Stream: Forward event once persisted across cluster
```

### Step-by-Step Internals

1.  **Cluster Topology Watching (`configWatch` & `reconfigureWithSnapshot`):** Calls `client.GetAgentConfigSnapshot()` first (falling back to `GetDcpAgentConfigSnapshot()` only if unavailable and no snapshot is cached yet) and compares `BucketUUID` first, then `(revEpoch, revID)`. Also triggers immediately via `triggerConfigWatch()` (coalesced with a `250ms` cooldown) on `ErrUnambiguousTimeout`, `ErrInvalidReplica`, `ErrInvalidServer`, sweep `context.DeadlineExceeded`, active `VbUUID` change, or `result.DidFailover`. When pipeline server addresses can be extracted and `isTopologyUnchanged` holds, the observe loop keeps running uninterrupted; on actual changes, `applyTopology` preserves cached `(vbUUID, seqNo)` for unchanged `(vbID, replicaIdx)` server addresses and preserves `vbUUIDMap`, refreshing failover logs only for vBuckets whose active node changed.
2.  **Async Multi-Replica Persistence Polling (`startObserveWithRefresh`):** Runs non-blocking per-server sweeps (`launchObserveSweepAsync`, skipping `serverBusy` nodes so a blackholed KV node does not stall healthy servers) with rotating cursors, `observeOp` pooling, `activeGroupID` stale-callback filtering, concurrency caps (`128` total / `32` per server for observe; `64` total / `16` per server for failover logs), and `5s` observe / `5.25s` sweep / `5s` failover-log timeouts (retrying missing failover logs every `5s`). Dispatches via zero-alloc `PersistSeqNoValueDispatcher` (registered via `PersistSeqNoValueDispatcherSetter`, falling back to `models.PersistSeqNoDispatcher`) whenever `updated || dispatchUUID != 0` so reopened observers heal on the next tick. On `VbUUID` mismatch across replicas, `getMinSeqNoAndVbUUID` returns `(0, 0)`, and when the active (`replica == 0`) fails over (`vbUUID != result.VbUUID || result.DidFailover`) with `minVbUUID == 0`, it immediately dispatches `(result.VbUUID, 0)` so stale observer branches invalidate without waiting for lagging replicas. Only `replica == 0` updates `vbUUIDMap`.
3.  **Observer Gatekeeping (`waitRollbackMitigation(seqNo, expectedGen)`):** Before forwarding a DCP event, the vBucket's `Observer` checks `seqNo <= persistSeqNo`. If not yet persisted, it waits on `persistNotifyCh` / a retry timer (`max(interval / 5, 1ms)`) and exits immediately on close, `endTimeReached`, `branchInvalidated`, or `streamGen` change.
4.  **Failover Branch Protection (`SetPersistSeqNoWithUUID` & `streamAttemptBinder`):**
    *   If a failover promotes a new branch (`vbUUID != streamVbUUID`), `Observer` marks the old branch invalidated, wakes `waitRollbackMitigation`, and invokes `branchInvalidatedHandler(vbID, streamGen)` so `Stream` proactively closes and reopens the vBucket instead of stalling `gocbcore`.
    *   When `OpenStream` binds an attempt on the concrete `*observer`, `applyStreamOpenForAttempt` atomically sets the failover log and retires ancestor `VbUUID`s (`entries[1:]`; custom observers fall back to `retireFailoverAncestors`) so delayed `ObserveVb` callbacks from older epochs cannot invalidate the new stream.

## How Reactive DCP Rollback Recovery Works

Even with rollback mitigation disabled or during offline hard failovers, `couchbase/client.go` recovers automatically when Couchbase rejects `OpenStream` with `gocbcore.DCPRollbackError`:

1.  Couchbase returns the highest valid `rollbackSeqNo` on the new active branch (`cbgo_stream_rollback_total` increments).
2.  `openStreamWithRollback` calls `GetFailOverLogsWithContext(vbID)` (`1m` timeout) and uses `selectRollbackVbUUID` to pick the matching `VbUUID` entry for `rollbackSeqNo` (falling back to `VbUUID = 0, SeqNo = 0` if the failover log is truncated).
3.  In finite mode (`latestSeqNo != helpers.MaxIntValue`), fetches server high seqNos via `singleflight`-coalesced `getRollbackSeqNosCoalesced` (`5s` timeout) and clamps `attemptLatestSeqNo = max(effectiveSeqNo, min(latestSeqNo, serverSeq))`.
4.  Reopens the stream at `(targetUUID, effectiveSeqNo)` with `snapStart = effectiveSeqNo, snapEnd = effectiveSeqNo`, retrying nested rollbacks up to `maxRollbackAttempts = 5`.
5.  `stream.onStreamOpenAt` resets `pendingAcks` for that vBucket, resets the in-memory offset to `(VbUUID, SeqNo, [SeqNo, SeqNo], latestSeqNo)`, marks it **dirty**, calls `TrackOffset`, and resumes delivering documents on the active branch.

## Conclusion

Rollback mitigation is enabled out of the box (`rollbackMitigation.disabled: false`) to prevent consumers from observing unpersisted mutations, auto-disables cleanly on ephemeral buckets, and works alongside automatic failover-log DCP rollback recovery in `OpenStream` so your stream keeps moving without deadlocks or lost data through cluster failovers.

Next, let's take a closer look at the per-vBucket **Observer**.

[Chapter 8: Observer](08_observer_.md)
