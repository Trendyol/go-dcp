# Chapter 6: Checkpoint

In the [previous chapter](05_stream_.md), we learned how the **Stream** component delivers events to your consumer and records acknowledgements when you call `ctx.Ack()`.

If your application restarts or scales out/in, **Checkpointing** (`stream/checkpoint.go`) ensures `go-dcp` resumes each vBucket right from where you left off instead of replaying from sequence number 0 or losing events that arrived while offline.

## What Information Does a Checkpoint Store?

For every vBucket, `models.CheckpointDocument` stores:

*   **`bucketUuid` (`BucketUUID`):** The UUID of the Couchbase bucket when the checkpoint was saved. If the bucket is flushed or recreated (which changes its `BucketUUID`), `go-dcp` detects the mismatch on load and resets the checkpoint cleanly instead of failing.
*   **`checkpoint.vbuuid` (`VbUUID`):** The vBucket failover branch UUID.
*   **`checkpoint.seqno` (`SeqNo`):** The last acknowledged sequence number for that vBucket.
*   **`checkpoint.snapshot` (`startSeqno` / `endSeqno`, fields `StartSeqNo`, `EndSeqNo`):** The snapshot boundaries associated with `SeqNo`.
*   **`resetEpoch` (`ResetEpoch`, `omitempty`):** Winning reserved reset epoch stamped by coordinated checkpoint resets for stale-writer and pre-clear fencing (plus a runtime-only `Corrupted bool` flag, not serialized to JSON).

## Metadata Storage Backends

Checkpoint storage is configured at the **top-level `metadata` section** of your YAML config (separate from `checkpoint`), supporting three built-in backends plus custom implementations via `connector.SetMetadata(...)`:

1.  **`couchbase` (Default, Recommended for production & multi-instance groups):**
    Stores each vBucket checkpoint in Couchbase Extended Attributes (XATTR path `"cbgo"`) under keys formatted as `_connector:cbgo:<groupName>:checkpoint:<vbID>`. Can store metadata in the same bucket or a dedicated bucket/cluster. Concurrent KV ops are bounded by `metadata.config.maxConcurrency` (default `64` via `errgroup.SetLimit`), and saves implement `metadata.DirtyOnlyMetadata` so `Checkpoint.Save()` allocates and writes documents **only for dirty vBuckets**. Tracks per-vBucket CAS (`casByVB`): absent vBuckets use `SubdocDocFlagAddDoc` (with legacy KV fallback to `addDocument` + CAS-guarded `upsertXattrs`), and existing vBuckets use CAS-guarded `upsertXattrs`. Concurrent modifications return `metadata.ErrCheckpointFenced` and wake reset/reload handling (`onSaveFenced`). The cluster-wide reset control document `_connector:cbgo:<groupName>:reset` is stored as a **regular JSON document body** (not XATTR) mutated with CAS retries (`16` retries, exponential backoff starting at `5ms`).
2.  **`file`:**
    Persists checkpoints to a single local JSON file specified by `metadata.config.fileName` (does not implement `DirtyOnlyMetadata`). Resolves symlinks (including relative and dangling symlinks, up to `40` hops) so writes target the linked file without replacing the symlink, coordinates access with an in-process mutex plus a cross-process Unix advisory `flock` on `<resolvedTarget>.lock` (`0600`, no-op on `!unix`) for `Save`/`Update`/`Clear`, creates parent directories with `0700`, and writes atomically (`.dcp-checkpoint-*.tmp` → `0600` → indented JSON → `fsync` → `os.Rename` → `syncDir`). Exposes `LoadAll()` and atomic `Update(fn)` for partial resets while preserving untouched entries; `Clear` removes the whole file. Unparseable JSON or JSON `null` returns `metadata.ErrCorruptedCheckpoint`, while `nil`/incomplete per-vBucket entries load as empty docs marked `Corrupted: true`. Suitable for single-instance deployments.
3.  **`noop`:**
    In-memory no-op backend implementing `DirtyOnlyMetadata` (`SupportsDirtyOnlySave() == true`) that never persists checkpoints across restarts (useful for stateless consumers or testing).

You can also set `metadata.readOnly: true` to wrap the backend in `readMetadata` (`IsReadOnly() == true`, `SupportsDirtyOnlySave() == true`, `ContextMetadata`), loading existing checkpoints without writing updates and rejecting resets with `ErrReadOnlyMetadata`. When the underlying backend implements `ResetStateReader`, `readMetadata` still exposes it so read-only pods observe cluster-wide checkpoint resets.

### Example: Couchbase Metadata (`config.yml`)

```yaml
checkpoint:
  type: auto                         # "auto" or "manual" (default: auto)
  autoReset: earliest                # "earliest", "latest", "timestamp", or "offsets" when no checkpoint exists (default: earliest)
  # startTime: "2026-01-01T00:00:00Z" # Required when autoReset is "timestamp" (RFC3339)
  # initialOffsets:                   # Required when autoReset is "offsets"
  #   0:
  #     seqNo: 100
  #     vbUUID: 0                     # Optional; auto-resolved from failover logs if omitted
  interval: 1m                       # Auto-save interval (default: 1m)
  timeout: 1m                        # Timeout for metadata load/save/clear operations (default: 1m)
  rollbackToZeroWhenCorrupted: false # Roll all assigned vBuckets back to 0 and repair storage if any checkpoint is corrupted (default: false)

metadata:
  type: couchbase
  readOnly: false
  config:
    bucket: dcp-test-metadata  # Defaults to bucketName if omitted
    scope: _default            # Defaults to _default
    collection: _default       # Defaults to _default
    # Optional separate cluster / tuning settings:
    # hosts: "meta-cb1:8091,meta-cb2:8091"
    # username: "meta-user"
    # password: "meta-password"
    # connectionBufferSize: "512kb"
    # maxQueueSize: "2048"
    # maxConcurrency: "64"
    # connectionTimeout: "1m"
    # secureConnection: "false"
    # rootCAPath: "/path/to/ca.pem"
```

### Example: File Metadata (`config.yml`)

```yaml
checkpoint:
  type: auto
  autoReset: earliest
  interval: 1m

metadata:
  type: file
  config:
    fileName: /var/lib/go-dcp/checkpoint.json
```

### Example: Noop Metadata (`config.yml`)

```yaml
metadata:
  type: noop
```

## Saving Progress (`auto` vs `manual`)

When your consumer calls `ctx.Ack()`:

1.  The `Stream` updates the in-memory offset for `vbID` and marks `vbID` as dirty.
2.  Persistence happens according to `checkpoint.type`:
    *   **`auto` (default):** A background ticker runs every `checkpoint.interval`, snapshots monotonic per-vBucket `dirtyGen` counters under `saveLock` (skipping if the checkpoint was invalidated by fencing), attaches the current `BucketUUID` and `doc.ResetEpoch`, calls `metadata.Save(...)`, records `CheckpointMetric`, and unmarks only those vBuckets whose `dirtyGen` / offset has not advanced while the save was in-flight (`unmarkSavedOffsets`) — preventing lost checkpoints under concurrent writes.
    *   **`manual`:** No background timer runs. Your application controls exact commit points by calling `ctx.Commit()` or `connector.Commit()` (for instance, right after flushing an async batch to a downstream database).

Automatic checkpoint flushing during rebalances and graceful shutdowns (`Close()`) runs **only when `checkpoint.type == "auto"`** and has not been skipped by `MarkForceFullRebalance()` or a checkpoint reset pause (`manual` mode leaves commit timing entirely to caller `Commit()` calls).

```mermaid
sequenceDiagram
    Participant AppCon as Your Consumer / Listener
    Participant Stream as Stream
    Participant Checkpoint as Checkpoint
    Participant Metadata as Metadata Backend

    AppCon->>Stream: ctx.Ack()
    Note over Stream: Updates vBucket offset, marks vbID dirty

    alt checkpoint.type == auto (every checkpoint.interval) OR manual Commit()
        Checkpoint->>Stream: GetOffsets()
        Stream-->>Checkpoint: offsets, dirtyOffsets, anyDirtyOffset
        opt Dirty offsets exist
            Checkpoint->>Metadata: Save(checkpointDump, dirtyOffsets, bucketUUID)
            Metadata-->>Checkpoint: OK
            Checkpoint->>Stream: unmarkSavedOffsets(savedOffsets)
            Note over Stream: Keeps vbID dirty if newer ack arrived during Save
        end
    end
```

## Loading Progress, `autoReset`, and Recovery

When `Stream.Open()` starts, `Checkpoint.Load()` runs automatically:

1.  Loads the group's reset control state via `LoadResetState` when supported (up to 3 attempts with `100ms`/`200ms` backoff).
2.  Loads saved `CheckpointDocument`s for all assigned `vbIds` via `ContextMetadata.LoadContext` (falling back to `Metadata.Load`, bounded by `checkpoint.timeout`), and discards stale pre-clear documents whose `doc.ResetEpoch < clearEpoch` (`applyResetStateOnLoad`).
3.  Fetches current server high sequence numbers via `GetVBucketSeqNosWithContext(false)` (bounded by `checkpoint.timeout`).
4.  Validates each vBucket checkpoint (concurrently prefetching failover logs with a `32`-worker semaphore when multiple vBuckets need one):
    *   **Missing document or `BucketUUID` mismatch** (e.g., bucket flushed or recreated): Resets to an empty checkpoint document (`VbUUID: 0, SeqNo: 0`).
    *   **Corrupted checkpoint with `rollbackToZeroWhenCorrupted: false` (default):** Fails/panics with `metadata.ErrCorruptedCheckpoint` — covering both storage-level parse errors and per-vBucket structural corruption (`doc.Corrupted`, `StartSeqNo > EndSeqNo`, `SeqNo > 0 && VbUUID == 0`, `SeqNo < StartSeqNo`, or `SeqNo > EndSeqNo`).
    *   **Empty checkpoint + `checkpoint.autoReset: latest`:** Fetches the vBucket's failover log and initializes the starting offset to `(failOverLogs[0].VbUUID, currentSeqNo)`, erroring if `vbUUID == 0 && currentSeqNo > 0`, and marks the vBucket dirty whenever `currentSeqNo != 0 || vbUUID != 0`.
    *   **Empty checkpoint + `checkpoint.autoReset: earliest` (default):** Starts from `SeqNo: 0`.
    *   **Empty checkpoint + `checkpoint.autoReset: timestamp`:** Starts from `SeqNo: 0` and configures the observer to skip events earlier than `checkpoint.startTime` while still advancing checkpoints so subsequent restarts do not rescan skipped history.
    *   **Empty checkpoint + `checkpoint.autoReset: offsets`:** Seeds each configured vBucket from `checkpoint.initialOffsets[vbID]` (`seqNo`, optional `vbUUID`, `startSeqNo`, `endSeqNo`; omitted vBuckets start at `{0, 0}` clean; `endSeqNo == 0 && seqNo > 0` defaults snapshot to `[seqNo, seqNo]`; clamps `LatestSeqNo >= spec.SeqNo`). Missing `vbUUID` for `seqNo > 0` is resolved from failover logs, and entries with `seqNo != 0 || vbUUID != 0` are marked dirty.
    *   **Saved `SeqNo > currentSeqNo`** (e.g., after a hard failover on the server): Logs a warning and defers to Couchbase DCP rollback during `OpenStream` (also clamping `LatestSeqNo >= SeqNo` in finite mode so Couchbase performs rollback cleanly instead of rejecting with `ENGINE_ERANGE`).
    *   **`checkpoint.rollbackToZeroWhenCorrupted: true`:** If any assigned vBucket checkpoint is corrupted (`ErrCorruptedCheckpoint`, missing fields, `BucketUUID` mismatch, `SeqNo > currentSeqNo`, invalid snapshot bounds, or `SeqNo > 0` with `VbUUID == 0`), increments `cbgo_checkpoint_corrupted_reset_total`, rolls **all** assigned vBuckets back to `SeqNo: 0` (resolving active `VbUUID`s via `32` workers when `autoReset` is `latest`/`offsets`, and merging kept vBuckets under `saveLock` on full-state backends), and persists clean zero checkpoints so restarts do not loop. Transient network/I/O errors still fail rather than rolling back.

```mermaid
sequenceDiagram
    Participant Stream as Stream
    Participant Checkpoint as Checkpoint
    Participant Metadata as Metadata Backend
    Participant CBCli as Couchbase Client

    Stream->>Checkpoint: Load()
    opt ResetStateReader supported
        Checkpoint->>Metadata: LoadResetState(ctx)
    end
    Checkpoint->>Metadata: LoadContext(ctx, vbIds, bucketUUID)
    Metadata-->>Checkpoint: Saved CheckpointDocuments
    Checkpoint->>CBCli: GetVBucketSeqNosWithContext(ctx, false)
    CBCli-->>Checkpoint: Current high seqNos
    Note over Checkpoint: applyResetStateOnLoad, failover-log prefetch (32 workers), validate / autoReset / rollbackAllToZero
    Checkpoint-->>Stream: Starting offsets & dirty map
    Stream->>CBCli: OpenStreamWithFilterContext(ctx, vbID, filter, offset, observer)
```

## Coordinated Checkpoint Reset & Dual Epoch Namespaces

`go-dcp` supports programmatic and HTTP resets (`dcp.ResetCheckpoints`, `stream.ResetCheckpoints`, `(*stream).ResetCheckpoints`, and `POST /checkpoints/reset`) across four modes (`clear`, `earliest`, `latest`, `offsets`). In `models.CheckpointResetRequest`, `VBuckets` and `AllVBuckets` are mutually exclusive (live resets default to the pod's assigned vBuckets; offline resets default to all vBuckets). Invalid requests return `stream.ErrInvalidCheckpointReset`, and read-only metadata returns `stream.ErrReadOnlyMetadata`.

On `couchbase` metadata, `_connector:cbgo:<groupName>:reset` (`models.CheckpointResetState`) maintains **two distinct epoch namespaces** plus `NextEpoch` and a `Generation` UUID (detecting deleted/recreated/replaced control docs even if `Epoch` restarts at `1`):

1.  **Notification namespace (`Epoch`, `AllEpoch`, `VBuckets`):** Monotonic `publishEpoch = max(reservedEpoch, state.Epoch+1)` so peer pods detect reload triggers even when concurrent resets finish out of order.
2.  **Winning reserved namespace (`ReservedAllEpoch`, `ReservedVBuckets`, `ClearAllEpoch`, `ClearVBuckets`):** Matches `CheckpointDocument.ResetEpoch` stored in KV for per-vBucket supersession fencing and discarding stale pre-clear documents on load (legacy control docs backfill automatically on first partial reset).

Resets execute in three phases: `ReserveResetEpoch` → `SaveResetWithOutcome` / `ClearWithOutcome` (per-vBucket CAS loop rejecting writes if `existing.ResetEpoch > reservedEpoch`) → `PublishResetOutcome` (under `context.WithoutCancel`, capped at `5s` when the caller context is canceled, and skipped if zero vBuckets were attempted or succeeded). Live pods pause via `closeLockedForReset` (without flushing stale offsets), reload, and reopen (with panic recovery and retry via `reopenRetryLoop`). Remote peers run `resetWatchLoop` (`2s` default poll, `5s` read cap, `100ms` fast poll up to `10` times when `NextEpoch > localEpoch` or `Generation` changes, and `500ms`→`8s` exponential backoff on stale CAS).

## Custom Metadata Implementations

You can implement `metadata.Metadata` and pass it via `connector.SetMetadata(customMetadata)` before `connector.Start()`:

```go
// metadata/metadata.go
type Metadata interface {
	Save(state map[uint16]*models.CheckpointDocument, dirtyOffsets map[uint16]bool, bucketUUID string) error
	Load(vbIds []uint16, bucketUUID string) (*wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument], bool, error)
	Clear(vbIds []uint16) error
}

// Optional interface: return true if Save only inspects dirty vBuckets,
// allowing Checkpoint.Save() to allocate CheckpointDocuments for dirty vBuckets only.
type DirtyOnlyMetadata interface {
	SupportsDirtyOnlySave() bool
}
```

Additional optional interfaces and sentinel errors in `metadata/metadata.go` include `ContextMetadata`, `ContextResetMetadata`, `OutcomeResetMetadata`, `ResetOutcomePublisher`, `ResetStateReader`, `ResetCoordinator`, `ResetMutationResult`, `ErrCorruptedCheckpoint`, and `ErrCheckpointFenced`.

## Conclusion

Checkpointing provides durable, restart-safe progress tracking with bounded-concurrency dirty-only `couchbase`, atomic `file`, `noop`, or custom backends, automatic `BucketUUID` reset on bucket flush, `earliest`/`latest`/`timestamp`/`offsets` bootstrap modes, and race-free dirty offset tracking.

Next, let's look at how `go-dcp` protects your consumer from Couchbase vBucket rollbacks during node failovers.

[Chapter 7: Rollback Mitigation](07_rollback_mitigation_.md)
