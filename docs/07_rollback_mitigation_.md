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

    Note over RM: Started by Stream.Open() when enabled and bucket is not ephemeral
    RM->>CBCli: WaitForConfigSnapshot()
    CBCli->>CBSrv: Fetch initial cluster config
    CBSrv-->>CBCli: Config snapshot (vBucket map & replica count)
    RM->>RM: reconfigure() — allocates per-vBucket replica tracking

    loop Every configWatchInterval (default 10s)
        RM->>CBCli: GetDcpAgentConfigSnapshot()
        opt Newer RevEpoch / RevID detected
            RM->>RM: reconfigure()
        end
    end

    loop Every interval (default 1s)
        RM->>CBCli: ObserveVb(vbID, replicaIndex, vbUUID) for active & replicas
        CBCli->>CBSrv: ObserveVb
        CBSrv-->>CBCli: Result (VbUUID, PersistSeqNo)
        RM->>RM: Compute minimum PersistSeqNo across active + replicas
        RM->>Obs: SetPersistSeqNoWithUUID(vbUUID, minPersistSeqNo)
    end

    CBSrv-->>Obs: Incoming DCP event (seqNo = N)
    Note over Obs: waitRollbackMitigation(N) blocks until N <= persistSeqNo
    Obs-->>Stream: Forward event once persisted across cluster
```

### Step-by-Step Internals

1.  **Cluster Topology Watching (`configWatch`):** Periodically compares the DCP agent config snapshot's `(RevEpoch, RevID)`. Whenever a failover or cluster rebalance changes the vBucket map or replica count, `reconfigure()` stops the current observe loop, rebuilds the per-vBucket replica table, and starts a new observe generation.
2.  **Multi-Replica Persistence Polling (`observe`):** On every `interval`, queries `ObserveVb` on the active node (`replica = 0`) and each replica (`1..numReplicas`). When any replica's `VbUUID` or `PersistSeqNo` updates, computes `minSeqNo` — the lowest `PersistSeqNo` across all non-absent replicas (with matching `VbUUID`s) — and dispatches `&models.PersistSeqNo{VbID, VbUUID, SeqNo}` to the stream.
3.  **Observer Gatekeeping (`waitRollbackMitigation`):** Before forwarding a DCP event with sequence number `seqNo`, the vBucket's `Observer` checks `seqNo <= persistSeqNo`. If not yet persisted, it waits on `persistNotifyCh` / a short retry timer (`interval / 5`) or exits immediately if the observer closes.
4.  **Failover Branch Protection (`SetPersistSeqNoWithUUID` & `retireFailoverAncestors`):**
    *   If a failover promotes a new branch (`vbUUID != streamVbUUID`), `Observer` marks the old branch invalidated and wakes `waitRollbackMitigation` so buffered events from the superseded branch are dropped cleanly instead of deadlocking `gocbcore`'s DCP queue.
    *   When a stream opens or reopens, `OpenStream` retires ancestor `VbUUID`s from the returned failover log so delayed `ObserveVb` callbacks from older epochs can never invalidate the newly opened stream.

## How Reactive DCP Rollback Recovery Works

Even with rollback mitigation disabled or during offline hard failovers, `couchbase/client.go` recovers automatically when Couchbase rejects `OpenStream` with `gocbcore.DCPRollbackError`:

1.  Couchbase returns the highest valid `rollbackSeqNo` on the new active branch.
2.  `openStreamWithRollback` calls `GetFailOverLogs(vbID)` and uses `selectRollbackVbUUID` to pick the matching `VbUUID` entry for `rollbackSeqNo` (falling back to `VbUUID = 0, SeqNo = 0` if the failover log is truncated).
3.  Reopens the stream at `(targetUUID, effectiveSeqNo)` with `snapStart = effectiveSeqNo, snapEnd = effectiveSeqNo`, retrying nested rollbacks if needed.
4.  Updates the observer's active `VbUUID` and resumes delivering all documents on the active branch with zero data loss.

## Conclusion

Rollback mitigation is enabled out of the box (`rollbackMitigation.disabled: false`) to prevent consumers from observing unpersisted mutations, auto-disables cleanly on ephemeral buckets, and works alongside automatic failover-log DCP rollback recovery in `OpenStream` so your stream keeps moving without deadlocks or lost data through cluster failovers.

Next, let's take a closer look at the per-vBucket **Observer**.

[Chapter 8: Observer](08_observer_.md)
