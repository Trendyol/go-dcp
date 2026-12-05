# Chapter 6: Checkpoint

In the [previous chapter](05_stream_.md), we learned how the **Stream** component delivers events to your consumer and records acknowledgements when you call `ctx.Ack()`.

If your application restarts or scales out/in, **Checkpointing** (`stream/checkpoint.go`) ensures `go-dcp` resumes each vBucket right from where you left off instead of replaying from sequence number 0 or losing events that arrived while offline.

## What Information Does a Checkpoint Store?

For every vBucket, `models.CheckpointDocument` stores:

*   **`bucketUuid` (`BucketUUID`):** The UUID of the Couchbase bucket when the checkpoint was saved. If the bucket is flushed or recreated (which changes its `BucketUUID`), `go-dcp` detects the mismatch on load and resets the checkpoint cleanly instead of failing.
*   **`checkpoint.vbuuid` (`VbUUID`):** The vBucket failover branch UUID.
*   **`checkpoint.seqno` (`SeqNo`):** The last acknowledged sequence number for that vBucket.
*   **`checkpoint.snapshot` (`StartSeqNo`, `EndSeqNo`):** The snapshot boundaries associated with `SeqNo`.

## Metadata Storage Backends

Checkpoint storage is configured at the **top-level `metadata` section** of your YAML config (separate from `checkpoint`), supporting three built-in backends plus custom implementations via `connector.SetMetadata(...)`:

1.  **`couchbase` (Default, Recommended for production & multi-instance groups):**
    Stores each vBucket checkpoint in Couchbase Extended Attributes (Xattrs) under keys formatted as `_connector:cbgo:<groupName>:checkpoint:<vbID>`. Can store metadata in the same bucket or a dedicated bucket/cluster. Concurrent KV ops are bounded by `metadata.config.maxConcurrency` (default `64` via `errgroup.SetLimit`), and saves implement `metadata.DirtyOnlyMetadata` so `Checkpoint.Save()` allocates and writes documents **only for dirty vBuckets**.
2.  **`file`:**
    Persists checkpoints to a single local JSON file specified by `metadata.config.fileName`. Writes are atomic (temp file in the same directory -> `0600` permissions -> `fsync` -> `os.Rename`) so a crash mid-write never corrupts the checkpoint file. Suitable for single-instance deployments.
3.  **`noop`:**
    In-memory no-op backend that never persists checkpoints across restarts (useful for stateless consumers or testing).

You can also set `metadata.readOnly: true` to load existing checkpoints without writing updates back (useful for debugging or dry runs).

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
    *   **`auto` (default):** A background ticker runs every `checkpoint.interval`, collects all dirty vBucket offsets, saves them via `metadata.Save(...)`, and unmarks only those vBuckets whose offset has not advanced further while the save was in-flight (`unmarkSavedOffsets`) — preventing lost checkpoints under concurrent writes.
    *   **`manual`:** No background timer runs. Your application controls exact commit points by calling `ctx.Commit()` or `connector.Commit()` (for instance, right after flushing an async batch to a downstream database).

In both modes, `go-dcp` also flushes dirty offsets cleanly during rebalances and graceful shutdowns (`Close()`).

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

1.  Loads saved `CheckpointDocument`s for all assigned `vbIds` from the configured `Metadata` backend.
2.  Fetches current server high sequence numbers via `client.GetVBucketSeqNos(false)`.
3.  Validates each vBucket checkpoint:
    *   **Corrupted or missing document:** Replaced with an empty checkpoint document (`VbUUID: 0, SeqNo: 0`).
    *   **`BucketUUID` mismatch** (e.g., bucket was flushed or recreated): Logs a warning and resets to an empty checkpoint document.
    *   **Empty checkpoint + `checkpoint.autoReset: latest`:** Fetches the vBucket's failover log and initializes the starting offset to the server's current `SeqNo` (and `failOverLogs[0].VbUUID`), marking non-zero seqNos dirty so they get persisted.
    *   **Empty checkpoint + `checkpoint.autoReset: earliest` (default):** Starts from `SeqNo: 0`.
    *   **Empty checkpoint + `checkpoint.autoReset: timestamp`:** Starts from `SeqNo: 0` and configures the observer to skip events earlier than `checkpoint.startTime` while still advancing checkpoints so subsequent restarts do not rescan skipped history.
    *   **Empty checkpoint + `checkpoint.autoReset: offsets`:** Seeds each vBucket from `checkpoint.initialOffsets[vbID]` (`seqNo`, optional `vbUUID`, `startSeqNo`, `endSeqNo`); if `vbUUID` is omitted for a non-zero `seqNo`, it is automatically resolved from Couchbase failover logs, and initial offsets are marked dirty so they persist.
    *   **Saved `SeqNo > currentSeqNo`** (e.g., after a hard failover on the server): Logs a warning and defers to Couchbase DCP rollback during `OpenStream` (also clamping `LatestSeqNo >= SeqNo` in finite mode so Couchbase performs rollback cleanly instead of rejecting with `ENGINE_ERANGE`).
    *   **`checkpoint.rollbackToZeroWhenCorrupted: true`:** If any assigned vBucket checkpoint is corrupted (unparseable JSON, missing fields, `BucketUUID` mismatch, `SeqNo > currentSeqNo`, invalid snapshot bounds, or `SeqNo > 0` with `VbUUID == 0`), rolls **all** assigned vBuckets back to `SeqNo: 0` (even when `autoReset: latest`) and persists clean zero checkpoints to repair storage so subsequent restarts do not re-trigger rollback loops. Transient network/I/O load errors still fail rather than rolling back.

```mermaid
sequenceDiagram
    Participant Stream as Stream
    Participant Checkpoint as Checkpoint
    Participant Metadata as Metadata Backend
    Participant CBCli as Couchbase Client

    Stream->>Checkpoint: Load()
    Checkpoint->>Metadata: Load(vbIds, bucketUUID)
    Metadata-->>Checkpoint: Saved CheckpointDocuments
    Checkpoint->>CBCli: GetVBucketSeqNos(false)
    CBCli-->>Checkpoint: Current high seqNos
    Note over Checkpoint: Validates BucketUUID, applies autoReset (earliest/latest/timestamp/offsets), handles seqNo > latest
    Checkpoint-->>Stream: Starting offsets & dirty map
    Stream->>CBCli: OpenStream(vbID, collectionIDs, offset, observer)
```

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
	SaveDirtyOnly() bool
}
```

## Conclusion

Checkpointing provides durable, restart-safe progress tracking with bounded-concurrency dirty-only `couchbase`, atomic `file`, `noop`, or custom backends, automatic `BucketUUID` reset on bucket flush, `earliest`/`latest`/`timestamp`/`offsets` bootstrap modes, and race-free dirty offset tracking.

Next, let's look at how `go-dcp` protects your consumer from Couchbase vBucket rollbacks during node failovers.

[Chapter 7: Rollback Mitigation](07_rollback_mitigation_.md)
