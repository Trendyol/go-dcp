# Go Dcp [![Go Reference](https://pkg.go.dev/badge/github.com/Trendyol/go-dcp.svg)](https://pkg.go.dev/github.com/Trendyol/go-dcp) [![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/Trendyol/go-dcp/badges/coverage.json)](https://github.com/Trendyol/go-dcp/actions/workflows/ci.yml) [![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/Trendyol/go-dcp/badge)](https://scorecard.dev/viewer/?uri=github.com/Trendyol/go-dcp)

This repository contains a Go implementation of a Couchbase Database Change Protocol (DCP) client. You can find a chapter-by-chapter architecture guide in our [docs](docs/index.md).

### Contents

* [Why?](#why)
* [Example](#example)
* [Usage](#usage)
* [Configuration](#configuration)
  * [Bucket, Scope, and Collection Filtering](#bucket-scope-and-collection-filtering)
* [Environment Variables](#environment-variables)
* [Monitoring](#monitoring)
* [Internal Connector Storage](#internal-connector-storage)
* [Compatibility](#compatibility)
* [Breaking Changes](#breaking-changes)
* [Examples](#examples)
* [Testing](#testing)

### Why?

+ Our main goal is to build a DCP client for fast, stateful systems. We already use this repository in the connectors below:
    + [Elastic Connector](https://github.com/Trendyol/go-dcp-elasticsearch)
    + [Kafka Connector](https://github.com/Trendyol/go-dcp-kafka)
    + [Couchbase Connector](https://github.com/Trendyol/go-dcp-couchbase)
    + [SQL Connector](https://github.com/Trendyol/go-dcp-sql)
    + [MongoDB Connector](https://github.com/Trendyol/go-dcp-mongodb)
    + [Cassandra Connector](https://github.com/Trendyol/go-dcp-cassandra)
    + [Redis Connector](https://github.com/Trendyol/go-dcp-redis)
    + [BigQuery Connector](https://github.com/Trendyol/go-dcp-bq)

### Example

```go
package main

import (
  "github.com/Trendyol/go-dcp"
  "github.com/Trendyol/go-dcp/logger"
  "github.com/Trendyol/go-dcp/models"
)

func listener(ctx *models.ListenerContext) {
  switch event := ctx.Event.(type) {
  case models.DcpMutation:
    logger.Log.Info(
      "document mutated",
      "vbID", event.VbID,
      "eventTime", event.EventTime.UnixMilli(),
      "id", string(event.Key),
      "valueLength", len(event.Value),
      "created", event.IsCreated(),
    )
  case models.DcpDeletion:
    logger.Log.Info(
      "document deleted",
      "vbID", event.VbID,
      "eventTime", event.EventTime.UnixMilli(),
      "id", string(event.Key),
    )
  case models.DcpExpiration:
    logger.Log.Info(
      "document expired",
      "vbID", event.VbID,
      "eventTime", event.EventTime.UnixMilli(),
      "id", string(event.Key),
    )
  }

  ctx.Ack()
}

func main() {
  connector, err := dcp.NewDcp("config.yml", listener)
  if err != nil {
    panic(err)
  }

  defer connector.Close()

  connector.Start()
}
```

### Usage

```sh
go get github.com/Trendyol/go-dcp
```

You can construct a client with:
- `dcp.NewDcp(cfg, listener)` — accepts a YAML file path (`string`), `*config.Dcp`, or `config.Dcp` with a `models.Listener` callback (deep-copies struct configs via `Clone()`).
- `dcp.NewDcpWithLogger(cfg, listener, slogLogger)` — validates inputs first, then installs a custom standard library `*slog.Logger` (also bridging `gocbcore` logs) before creating the client.
- `dcp.NewExtendedDcp(cfg, consumer)` — uses a full `models.Consumer` (`ConsumeEvent` + `TrackOffset`). You can wrap a plain `models.Listener` with `dcp.NewSimpleConsumer(listener)`.
- `dcp.NewTypedDcp(cfg, typedConsumer)` — zero-allocation fast path accepting `models.TypedConsumer` (`OnMutation`, `OnDeletion`, `OnExpiration` with reusable value-embedded event structs, zero-alloc `ForEachXattr`, and optional `models.AcknowledgerAware` / `models.OffsetTracker` for deferred epoch-fenced `AckToken` acks).
- `dcp.NewTypedDcpWithLogger(cfg, typedConsumer, slogLogger)` — validates inputs, installs a custom `*slog.Logger`, and creates a typed client.
- `dcp.NewBatchDcp(cfg, batchCfg, batchHandler)` / `dcp.NewBatchDcpWithLogger(...)` — opt-in micro-batch wrapper backed by `models.BatchConsumer` (arena-copied owned payloads, FIFO flush by `MaxEvents`, `MaxBytes`, `FlushInterval`, rebalance, checkpoint, and stream stop, plus `batch.Ack()` / `batch.Commit()` or `AutoAck`).
- `dcp.ResetCheckpoints(ctx, cfg, req)` — programmatic offline checkpoint reset helper supporting `clear`, `earliest`, `latest`, and `offsets`. On `file`/`noop` metadata it skips dialing Couchbase for `clear`, `earliest` (unless `checkpoint.autoReset` is `latest`/`offsets`), and explicit-vBucket `offsets` with resolved `vbUUID`s (`vbUUID > 0` or `seqNo == 0`); on `couchbase` metadata it also reserves and publishes dual reset epochs so live pods converge automatically. Returns `stream.ErrReadOnlyMetadata` when `metadata.readOnly` is `true`.

> Configuration setters (`SetMetadata`, `SetMetricCollectors`, `SetEventHandler`, `SetSystemEventHandler`, `dcp.SetStorage`) must be called before `Start()`; calls after `Start()` or `Close()` are ignored with a warning. `SetMetricCollectors` appends across calls.

#### Zero-Allocation `TypedConsumer` Example

```go
type myConsumer struct{}

func (myConsumer) OnMutation(ev *models.MutationEvent) bool {
  // Borrowed slices (ev.Key, ev.Value, ForEachXattr) are valid until OnMutation returns.
  return true // return true for synchronous 0-alloc ack, or capture ev.AckToken() and return false
}
func (myConsumer) OnDeletion(ev *models.DeletionEvent) bool     { return true }
func (myConsumer) OnExpiration(ev *models.ExpirationEvent) bool { return true }

connector, err := dcp.NewTypedDcpWithLogger("config.yml", myConsumer{}, slog.Default())
```

See [examples/typed/main.go](examples/typed/main.go) for a complete runnable example.

### Configuration

| Variable                                 |       Type        | Required |  Default   | Description                                                                                                                                                                                                                                   |
|------------------------------------------|:-----------------:|:--------:|:----------:|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `hosts`                                  |     []string      |   yes    |     -      | Couchbase hosts, e.g. `localhost:8091`.                                                                                                                                                                                                       |
| `username`                               |      string       |   yes    |     -      | Couchbase username.                                                                                                                                                                                                                           |
| `password`                               |      string       |   yes    |     -      | Couchbase password.                                                                                                                                                                                                                           |
| `bucketName`                             |      string       |   yes    |     -      | Source Couchbase DCP bucket (one bucket per instance; see [Bucket, Scope, and Collection Filtering](#bucket-scope-and-collection-filtering)).                                                                                                 |
| `dcp.group.name`                         |      string       |   yes    |     -      | DCP consumer group name used for membership coordination and checkpoint keys.                                                                                                                                                                 |
| `scopeName`                              |      string       |    no    |  _default  | Single scope name, or `"*"` to stream all scopes and collections dynamically. Cannot be set when `scopes` is used (see [filtering rules](#bucket-scope-and-collection-filtering)).                                                            |
| `collectionNames`                        |     []string      |    no    |  _default  | Collection names inside `scopeName`, or `["*"]` for all existing and future collections in that scope (defaults to `["*"]` when `scopeName: "*"`). Cannot be set when `scopes` is used.                                                      |
| `scopes`                                 |  []ScopeFilter    |    no    |  *not set  | Multi-scope subscription list (`[{name, collections}]`). Cannot be combined with `scopeName` or `collectionNames`. See [Bucket, Scope, and Collection Filtering](#bucket-scope-and-collection-filtering) for examples and rules.              |
| `connectionBufferSize`                   |   uint, string    |    no    |   512kb    | Source bucket TCP connection buffer size (`x Node Count`, max `1 GiB`). Check this if you get OOM killed.                                                                                                                                      |
| `maxQueueSize`                           |        int        |    no    |    2048    | Maximum number of KV requests that can be queued waiting to be sent to a node. Check this if you get queue overflowed or queue full.                                                                                                          |
| `connectionTimeout`                      |   time.Duration   |    no    |     1m     | Couchbase connection timeout.                                                                                                                                                                                                                 |
| `maxIdemponentCallAttempts`              |        int        |    no    |     1      | Maximum attempts for idempotent Couchbase management HTTP calls (values `<= 0` default to `1`).                                                                                                                                               |
| `secureConnection`                       |       bool        |    no    |   false    | Enable TLS connection to Couchbase. Also auto-enabled for `couchbases://`, `https://`, `ns_server://`, or schemeless default TLS ports (`18091`, `11207`).                                                                                    |
| `rootCAPath`                             |      string       |    no    |  *not set  | Optional path to root CA PEM file (supports `os.ExpandEnv` variables). Uses system root CAs when omitted.                                                                                                                                     |
| `debug`                                  |       bool        |    no    |   false    | Enables debug API endpoints (`/states/offset`, `/states/followers`, `/states/lag`, `POST /checkpoints/reset`, `/debug/pprof/*`).                                                                                                              |
| `dcp.bufferSize`                         |   uint, string    |    no    |    4mb     | DCP internal queue buffer size (`x Node Count`, max `1 GiB`). Accepts integer bytes or size strings like `4mb` or `16mb`. Check this if you get OOM killed.                                                                                   |
| `dcp.prefetch.enabled`                   |       bool        |    no    |   false    | Enables a byte-bounded sliding prefetch buffer between `gocbcore` and your consumer so Couchbase can stream the next window while your consumer processes the current one.                                                                    |
| `dcp.prefetch.bufferSize`                |   uint, string    |    no    | `dcp.bufferSize` | Total byte capacity shared across the prefetch buffer (max `1 GiB`, not multiplied by data node count; `gocbcore` already allocates `dcp.bufferSize` per data node) when `dcp.prefetch.enabled` is `true`. Applies backpressure to DCP once full. |
| `dcp.prefetch.workers`                   |        int        |    no    | `GOMAXPROCS` | Number of per-vBucket sharded worker goroutines (`vbID % workers`, validated `0..1024`; `0` defaults to `GOMAXPROCS` clamped to `1..1024`, capped at assigned vBucket count) when `dcp.prefetch.enabled` is `true`. Preserves strict per-vBucket event ordering. Recommend `>= dataNodeCount` (higher for blocking I/O sinks); set `1` explicitly only if you need single-goroutine global ordering. |
| `dcp.mode`                               |      string       |    no    |  infinite  | Set `finite` to stream existing events up to the current high sequence numbers (or `dcp.endTime`) and exit automatically; set `infinite` to stream continuously.                                                                               |
| `dcp.endTime`                            |     time.Time     |    no    |  *not set  | Optional point-in-time upper bound for `dcp.mode: finite` (RFC3339, must be non-zero and `>= checkpoint.startTime` / `dcp.listener.skipUntil`). Drops events strictly after `endTime`; historical `endTime` stops each vBucket early once crossed, while a future `endTime` streams live until the deadline elapses. |
| `dcp.connectionBufferSize`               |   uint, string    |    no    |    1mb     | DCP TCP connection buffer size (`x Node Count`, max `1 GiB`). Check this if you get OOM killed.                                                                                                                                               |
| `dcp.connectionTimeout`                  |   time.Duration   |    no    |     1m     | DCP connection timeout.                                                                                                                                                                                                                       |
| `dcp.maxQueueSize`                       |        int        |    no    |    2048    | Maximum number of DCP requests that can be queued waiting to be sent to a node.                                                                                                                                                               |
| `dcp.listener.skipUntil`                 |     time.Time     |    no    |  *not set  | Skip events whose timestamp is earlier than this time.                                                                                                                                                                                        |
| `dcp.group.membership.type`              |      string       |    no    | couchbase  | DCP membership type: `couchbase`, `kubernetesHa`, `kubernetesStatefulSet`, `static`, or `dynamic`.                                                                                                                                            |
| `dcp.group.membership.assignmentStrategy`|      string       |    no    |   range    | vBucket partitioning strategy: `range` (contiguous chunks, default) or `consistent` (identity-based Rendezvous/HRW hashing on `couchbase` & `kubernetesHa` with 0% survivor churn on any pod crash/rollover; Jump Consistent Hash on `static`/`kubernetesStatefulSet`/`dynamic`). Combined with incremental diff-based rebalancing and a two-phase peer release barrier (`rebalanceDelay` acts as the safety ceiling). Mixed-version `couchbase`/`kubernetesHa` rolling upgrades automatically negotiate `range` until all live pods enable `consistent`. |
| `dcp.group.membership.memberNumber`      |        int        |    no    |     1      | 1-based member index (`1 <= memberNumber <= totalMembers`). Used when membership is `static`.                                                                                                                                                 |
| `dcp.group.membership.totalMembers`      |        int        |    no    |     1      | Total members (`1..4096`). Used when membership is `static` or `kubernetesStatefulSet`.                                                                                                                                                       |
| `dcp.group.membership.rebalanceDelay`    |   time.Duration   |    no    |     5s     | Delay before applying a detected rebalance. Ignored (forced to `0s`) when membership is `dynamic`.                                                                                                                                            |
| `dcp.group.membership.config`            | map[string]string |    no    |  *not set  | Key-values for `couchbase` membership: `expirySeconds` (`120`), `heartbeatInterval` (`5s`), `heartbeatToleranceDuration` (`15s`), `monitorInterval` (`10s`), `watchInterval` (`1s`), `timeout` (`10s`).                                       |
| `dcp.config.disableChangeStreams`        |       bool        |    no    |   false    | Set `true` to disable [change history](https://docs.couchbase.com/server/current/learn/data/change-history.html) streams on Couchbase Server 7.2.0+ Magma buckets.                                                                            |
| `dcp.config.includeXattrs`               |       bool        |    no    |   false    | Set `true` to include Couchbase Extended Attributes (XATTRs) on `DcpMutation` and `DcpDeletion` events (`event.Xattrs`). XATTR framing is automatically stripped so `event.Value` always holds only the clean document body.                  |
| `dcp.config.noValue`                     |       bool        |    no    |   false    | Set `true` to open DCP streams with `memd.DcpOpenFlagNoValue` (key-only mode), omitting document bodies on the wire for cache invalidation or key-index connectors.                                                                           |
| `dcp.config.disableCompression`          |       bool        |    no    |   false    | Set `true` to disable Snappy wire compression on the DCP connection (enabled by default). Both compressed and uncompressed packets are decoded cleanly across XATTR and non-XATTR modes.                                                      |
| `dcp.config.enableOSOBackfill`           |       bool        |    no    |   false    | Set `true` to negotiate Out-of-Sequence-Order (OSO) backfills (`enable_out_of_order_snapshots=true_with_seqno_advanced`) on Couchbase Server 7.1.0+ persistent buckets. Speeds up initial backfills of small collections; items arrive out of seqNo order and checkpoints only advance once each OSO snapshot completes. |
| `dcp.config.priority`                    |      string       |    no    |    low     | DCP stream priority requested from Couchbase: `low`, `medium`, or `high`. Maps to gocbcore `DcpAgentPriority` (`set_priority` DCP control).                                                                                                   |
| `leaderElection.enabled`                 |       bool        |    no    |   false    | Set `true` for `kubernetesHa` membership.                                                                                                                                                                                                     |
| `leaderElection.type`                    |      string       |    no    | kubernetes | Leader election implementation (`kubernetes`).                                                                                                                                                                                                |
| `leaderElection.config`                  | map[string]string |    no    |  *not set  | Key-values for `kubernetes` leader election: `leaseLockName` (required), `leaseLockNamespace` (required), `leaseDuration` (`8s`), `renewDeadline` (`5s`), `retryPeriod` (`1s`). Requires `leaseDuration > renewDeadline + retryPeriod`, `renewDeadline > 1.2 * retryPeriod`, and `leaseDuration < math.MaxInt32` seconds. |
| `leaderElection.rpc.port`                |        int        |    no    |    8081    | gRPC bi-directional stream port used by leader/follower service discovery in `kubernetesHa` membership (`0` defaults to `8081`; must differ from `api.port` when both are enabled).                                                           |
| `leaderElection.rpc.tls.enabled`         |       bool        |    no    |   false    | Enable TLS (`MinVersion: TLS 1.2`, hot-reloads rotated PEM files from disk) on the leader/follower gRPC bi-directional stream.                                                                                                                |
| `leaderElection.rpc.tls.certPath`        |      string       |    no    |  *not set  | PEM certificate path for the gRPC server (and for client authentication in mTLS when set). Required when `leaderElection.rpc.tls.enabled` is `true`.                                                                                          |
| `leaderElection.rpc.tls.keyPath`         |      string       |    no    |  *not set  | PEM private key path matching `certPath`. Required when `leaderElection.rpc.tls.enabled` is `true`.                                                                                                                                           |
| `leaderElection.rpc.tls.caPath`          |      string       |    no    |  *not set  | CA PEM bundle path for verifying the leader certificate on clients and follower client certificates when `clientAuth` is `true`. **Required** when `clientAuth` is `true`; optional otherwise.                                                |
| `leaderElection.rpc.tls.serverName`      |      string       |    no    |  *not set  | Optional TLS server name override (SNI / SAN verification when dialing pods by IP).                                                                                                                                                           |
| `leaderElection.rpc.tls.clientAuth`      |       bool        |    no    |   false    | Require and verify client certificates (mutual TLS / mTLS) on the gRPC server.                                                                                                                                                                |
| `leaderElection.rpc.tls.insecureSkipVerify` |    bool        |    no    |   false    | Skip server certificate verification on the gRPC client (development/testing only).                                                                                                                                                           |
| `checkpoint.type`                        |      string       |    no    |    auto    | Checkpoint commit mode: `auto` (periodic background saves) or `manual` (via `ctx.Commit()` / `connector.Commit()`).                                                                                                                           |
| `checkpoint.autoReset`                   |      string       |    no    |  earliest  | Starting position when no checkpoint exists for a vBucket: `earliest` (seqNo 0), `latest` (current high seqNo), `timestamp` (seeks past events before `checkpoint.startTime` while advancing checkpoints), or `offsets` (seeds from `checkpoint.initialOffsets`). |
| `checkpoint.startTime`                   |     time.Time     |    no    |  *not set  | Required when `checkpoint.autoReset` is `timestamp` (RFC3339). Events earlier than `startTime` are skipped while advancing vBucket checkpoints so restarts do not rescan skipped history.                                                      |
| `checkpoint.initialOffsets`              | map[uint16]CheckpointOffset | no | *not set | Required when `checkpoint.autoReset` is `offsets`. Per-vBucket starting coordinates (`seqNo`, optional `vbUUID`, `startSeqNo`, `endSeqNo`); omitted `vbUUID` is resolved from Couchbase failover logs automatically.                         |
| `checkpoint.interval`                    |   time.Duration   |    no    |     1m     | Auto-checkpoint flush interval.                                                                                                                                                                                                               |
| `checkpoint.timeout`                     |   time.Duration   |    no    |     1m     | Timeout for loading, saving, and clearing checkpoints in Couchbase metadata.                                                                                                                                                                  |
| `checkpoint.rollbackToZeroWhenCorrupted` |       bool        |    no    |   false    | When `true`, if any assigned vBucket checkpoint is corrupted (unparseable JSON, missing fields, `BucketUUID` mismatch, invalid snapshot range, `seqNo > 0` with `vbUUID == 0`, or `seqNo > latestSeqNo`), rolls all assigned vBuckets back to seqNo `0` and persists clean zero checkpoints. |
| `healthCheck.disabled`                   |       bool        |    no    |   false    | Disable periodic background Couchbase connection health checks (`GET /livez`, `GET /readyz`, and `GET /status` remain available while `api.disabled` is `false`).                                                                            |
| `healthCheck.interval`                   |   time.Duration   |    no    |     1m     | Periodic Couchbase connection health check interval.                                                                                                                                                                                          |
| `healthCheck.timeout`                    |   time.Duration   |    no    |     1m     | Couchbase connection health check timeout.                                                                                                                                                                                                    |
| `healthCheck.maxAckAge`                  |   time.Duration   |    no    |     0      | Optional consumer stall watchdog threshold. When `> 0`, fails `GET /livez` (as well as `/readyz` and `/status`) with `503` if the oldest unacked event age exceeds this duration (`0` disables the liveness check while keeping `cbgo_oldest_unacked_age_seconds` active). |
| `rollbackMitigation.disabled`            |       bool        |    no    |   false    | Disable proactive persisted-seqNo rollback mitigation. Automatically disabled at runtime for ephemeral buckets.                                                                                                                               |
| `rollbackMitigation.interval`            |   time.Duration   |    no    |     1s     | Persisted sequence number (`ObserveVb`) polling interval.                                                                                                                                                                                     |
| `rollbackMitigation.configWatchInterval` |   time.Duration   |    no    |    10s     | Cluster topology config watch interval for rollback mitigation.                                                                                                                                                                               |
| `metadata.type`                          |      string       |    no    | couchbase  | Metadata storage backend: `couchbase`, `file`, or `noop`. Couchbase metadata bounds concurrent KV ops and materializes only dirty vBuckets during saves.                                                                                      |
| `metadata.readOnly`                      |       bool        |    no    |   false    | Wraps metadata in a read-only adapter so checkpoints are loaded but never written (useful for debugging).                                                                                                                                     |
| `metadata.config`                        | map[string]string |    no    |  *not set  | For `couchbase`: `hosts`, `username`, `password`, `bucket`, `scope`, `collection`, `maxQueueSize` (`2048`), `maxConcurrency` (`64`), `connectionBufferSize` (`512kb` x Node Count), `connectionTimeout` (`1m`), `secureConnection`, `rootCAPath`. For `file`: `fileName`. |
| `storage.disabled`                       |       bool        |    no    |   false    | Disable internal connector state storage (`dcp.GetStorage` returns `storage.ErrDisabled` on operations and skips storage metrics).                                                                                                                                            |
| `storage.readOnly`                       |       bool        |    no    |   false    | Put internal connector state storage in read-only mode (`ErrReadOnly` on writes; reads/watches still allowed). When `storage.target` resolves to Couchbase metadata and `metadata.type` is `couchbase`, `metadata.readOnly: true` also makes storage read-only.             |
| `storage.target`                         |      string       |    no    |    auto    | Target bucket for connector state storage (`auto`: reuses `metadata` KV agent if configured, otherwise `source` KV agent; `metadata`: requires Couchbase metadata/membership; `source`: forces the existing source bucket connection). Always reuses an existing connection. |
| `storage.scope`                          |      string       |    no    |  *not set  | Optional scope override for connector state storage (no whitespace, control chars, or `"*"`; defaults to metadata scope for `metadata` target, or `_default` for `source` target).                                                                                           |
| `storage.collection`                     |      string       |    no    |  *not set  | Optional collection override for connector state storage (required and must be non-default whenever the resolved `storage.scope` is non-default; no whitespace, control chars, or `"*"`).                                                                                      |
| `storage.defaultWatchInterval`           |   time.Duration   |    no    |     1s     | Default KV CAS polling interval for `storage.Storage.Watch` (jittered `±20%` via `crypto/rand`; floored at `50ms`).                                                                                                                                                         |
| `storage.maxValueSizeBytes`              |        int        |    no    |   65536    | Maximum value byte size per connector state document (`0` defaults to `64 KiB`; max `1048576` / `1 MiB`).                                                                                                                                                                   |
| `storage.maxWatchers`                    |        int        |    no    |     32     | Maximum concurrent KV key watchers per `go-dcp` instance (`0` defaults to `32`; max `256`).                                                                                                                                                                                 |
| `api.disabled`                           |       bool        |    no    |   false    | Disable the HTTP API server (metrics, health, rebalance, membership, and debug endpoints).                                                                                                                                                    |
| `api.bindAddress`                        |      string       |    no    |  `""`      | Optional IP/hostname bind address for the HTTP API listener (default `""` listens on `:<port>`). Rejects whitespace and control characters.                                                                                                   |
| `api.port`                               |        int        |    no    |    8080    | HTTP API listen port (`0..65535`; `0` defaults to `8080` via `ApplyDefaults*`). Multiple `go-dcp` instances in the same process sharing the same `(api.bindAddress, api.port)` share a single HTTP server. Must differ from `leaderElection.rpc.port` when both are enabled. |
| `api.authToken`                          |      string       |    no    |  *not set  | Optional Bearer token required (`Authorization: Bearer <token>`, constant-time check) on operational and debug routes (`/rebalance`, `/membership/info`, `/checkpoints/reset`, `/states/*`, `/debug/pprof/*`). Probes (`/livez`, `/readyz`, `/status`) and `metric.path` remain unprotected. Redacted in logs. |
| `metric.path`                            |      string       |    no    |  /metrics  | Prometheus metrics endpoint path. Rejects `:*+?#`, whitespace, and reserved API routes (`/status`, `/livez`, `/readyz`, `/rebalance`, `/states/*`, `/checkpoints/reset`, `/membership/info`, `/debug/pprof*`).                                |
| `metric.labels`                          | map[string]string |    no    |  *not set  | Optional custom Prometheus constant labels attached to every metric of this instance (valid Prometheus label names, valid UTF-8 values, cannot start with `__` or be `le`/`quantile`). Merged with default `bucket` and `group` labels without overwriting existing variable labels. |
| `logging.level`                          |      string       |    no    |    info    | Logging level (`trace`, `debug`, `info`, `warn`/`warning`, `error`) using standard library `log/slog` JSON output. Ignored if a custom `*slog.Logger` is installed via `NewDcpWithLogger`, `NewTypedDcpWithLogger`, `NewBatchDcpWithLogger`, or `logger.Set`. |

> **Cross-field validation & secret redaction:** `kubernetesHa` requires `leaderElection.enabled: true`; `leaderElection.enabled: true` cannot be combined with `dcp.group.membership.type: couchbase`; `dynamic` membership requires `api.disabled: false`; and `api.port` (when `> 0`) must differ from `leaderElection.rpc.port` when both are enabled. Startup logs, `Dcp.LogValue()`/`String()`, and `CouchbaseMetadata.LogValue()`/`String()` automatically redact `password`, `api.authToken`, URL credentials/tokens (`config.SanitizeURLCredentials`, `config.SanitizeHostListString`), and sensitive config map keys.

#### Bucket, Scope, and Collection Filtering

Every `go-dcp` instance always streams from **one** bucket (`bucketName`, required). To stream multiple buckets in the same process, create one `go-dcp` instance per bucket (they automatically share the HTTP server and `/metrics` port; see [examples/multi](examples/multi)).

Choose **exactly one** filtering style per instance — **never mix `scopes` with `scopeName` or `collectionNames`**:

- **Style A (`scopeName` + `collectionNames`):** default/single scope, or the whole bucket (`scopeName: "*"`).
- **Style B (`scopes`):** subscribing to two or more scopes (each with explicit collections or `["*"]`) on a single DCP stream.

##### Quick Reference & Valid Examples

| Goal | Config | DCP Filter Mode | Future Collections / Scopes |
| --- | --- | --- | --- |
| Default collection only | `bucketName: app` *(omit scope/collection fields)* | `Collections` (`_default._default`) | No |
| Specific collections in 1 scope | `scopeName: shop`, `collectionNames: [orders, items]` | `Collections` | No |
| All collections in 1 scope | `scopeName: shop`, `collectionNames: ["*"]` | `Scope` (server-side `ScopeID`) | Yes (inside `shop`, dynamically) |
| Entire bucket (all scopes & collections) | `scopeName: "*"` *(omit `collectionNames` or set `["*"]`)* | `Bucket` (unfiltered) | Yes (all scopes & collections) |
| Multiple scopes in 1 bucket | `scopes: [{name: shop, collections: [orders]}, {name: users, collections: ["*"]}]` | `Collections` (merged `CollectionIDs`) | Wildcard scope entries pick up new collections on manifest refresh/reopen |

```yaml
# 1) Default (_default._default) — omitting scopeName, collectionNames, and scopes
bucketName: app

# 2) Explicit collections in a single scope
bucketName: app
scopeName: shop
collectionNames:
  - orders
  - invoices

# 3) All existing and future collections in a single scope
bucketName: app
scopeName: shop
collectionNames:
  - "*"

# 4) Entire bucket (all existing and future scopes & collections)
# Note: collectionNames automatically defaults to ["*"] here.
bucketName: app
scopeName: "*"

# 5) Multiple scopes on one DCP stream (DO NOT also set scopeName or collectionNames)
bucketName: app
scopes:
  - name: shop
    collections:
      - orders
      - invoices
  - name: users
    collections:
      - "*"
```

*(A single-entry `scopes` list is also valid and uses the exact same `Bucket`, `Scope`, or `Collections` DCP filter mode as Style A.)*

##### Invalid Combinations (Rejected at Startup)

`Validate()` fails before opening DCP streams for any of these misconfigurations:

| Invalid Config | Why It Fails | How to Fix |
| --- | --- | --- |
| `scopes: [...]` **and** `scopeName: _default` (or `collectionNames: [...]`) | `scopes` cannot be combined with `scopeName` or `collectionNames` (even default values). | Remove `scopeName` and `collectionNames` when using `scopes`. |
| `scopeName: "*"` **and** `collectionNames: [orders]` | Cannot filter an explicit collection name across all scopes. | Omit `collectionNames` (or use `["*"]`), or list each scope explicitly under `scopes`. |
| `scopes: [{name: "*", collections: ["*"]}, {name: shop, collections: [orders]}]` | Wildcard scope `"*"` cannot be combined with explicit scopes. | Use only `scopeName: "*"` (or a single `name: "*"` entry). |
| `scopes: [{name: "*", collections: [orders]}]` | Wildcard scope `"*"` only allows `collections: ["*"]`. | Change `collections` to `["*"]`, or name the scope explicitly. |
| Duplicate `name` entries inside `scopes` | Each scope may appear only once. | Merge the collections into a single `scopes` entry. |
| Empty `scopes[i].name`, empty `scopes[i].collections`, or blank `""` entry | Every `scopes` entry requires a non-empty scope name and at least one collection name (or `"*"`). | Provide explicit collection names or `["*"]`. |

##### Important Caveats & Common Pitfalls

- **Always quote `"*"` in YAML:** An unquoted `*` is a YAML alias token and fails YAML parsing.
- **Wildcard absorbs sibling names:** `["*", "orders"]` subscribes to all collections in that scope (same as `["*"]`).
- **Missing scopes/collections fail fast at startup:** Every explicitly configured scope and collection must already exist in the bucket manifest when `go-dcp` starts. If a subscribed scope or collection is dropped later at runtime, it is pruned cleanly without crashing.
- **Go struct configs with `Scopes`:** Leave `ScopeName` as `""` and `CollectionNames` as `nil` when setting `Scopes` — pre-filling `ScopeName: "_default"` fails validation.
- **Checkpoints are separate from `scopeName`/`scopes`:** When using `metadata.type: couchbase`, `metadata.config.bucket` defaults to `bucketName`, while `metadata.config.scope` and `metadata.config.collection` **always** default to `_default` (they do not inherit `scopeName`/`collectionNames`/`scopes` and cannot use `"*"`).
- **Adding scopes/collections to an existing `dcp.group.name`:** Checkpoints are stored per vBucket, not per scope or collection. If you expand `collectionNames` or `scopes` on an existing consumer group, DCP resumes from the saved vBucket sequence numbers — older documents in the newly added collection will **not** be backfilled unless you switch to a new `dcp.group.name` or reset checkpoints via `POST /checkpoints/reset` / `dcp.ResetCheckpoints`.
- **Identifying source scope/collection in consumers:** Inspect `event.ScopeName` and `event.CollectionName` on both legacy (`models.DcpMutation` / `DcpDeletion` / `DcpExpiration`) and typed (`models.MutationEvent` / `DeletionEvent` / `ExpirationEvent`) events.

### Environment Variables

1. **Direct membership overrides** (always overwrite the corresponding config fields):

| Variable                                    | Type |       Corresponding Config        | Description                                                             |
|---------------------------------------------|:----:|:---------------------------------:|-------------------------------------------------------------------------|
| `GO_DCP__DCP_GROUP_MEMBERSHIP_MEMBERNUMBER` | int  | dcp.group.membership.memberNumber | Overrides member number without editing config files or redeploying.    |
| `GO_DCP__DCP_GROUP_MEMBERSHIP_TOTALMEMBERS` | int  | dcp.group.membership.totalMembers | Overrides total member count without editing config files or redeploying. |

2. **YAML placeholder expansion:** When loading configuration from a YAML file path, scalar values containing `${ENV_VAR}` are expanded when the variable is set (`os.LookupEnv`; unset placeholders remain verbatim). Quoted strings, null literals (`~`/`null`/`Null`/`NULL`), and values containing `\n`, `\r`, or `#` stay `!!str`.
3. **CA path expansion:** `rootCAPath` expands environment variables via `os.ExpandEnv` for both YAML and Go struct configs.
4. **Kubernetes pod identity:** `POD_NAME` (used by `kubernetesStatefulSet` and `kubernetesHa`), `POD_NAMESPACE` (used by `kubernetesHa`, falling back to the in-cluster service account namespace then `"default"`), and `POD_IP` (used by `kubernetesHa` before falling back to the Kubernetes Pod API).

### Monitoring

The client exposes an HTTP API (enabled by default on `:8080`) with operational endpoints and Prometheus metrics.

### API

| Endpoint                | Description                                                                                                                | Debug Mode | Condition / Body                                             |
|-------------------------|----------------------------------------------------------------------------------------------------------------------------|:----------:|--------------------------------------------------------------|
| `GET /livez`            | Local in-process liveness check (no external Couchbase ping); returns `200 OK` (`OK`) while the API/stream are alive, or `503 Service Unavailable` when shutting down, permanently closed, or `healthCheck.maxAckAge` is exceeded. Recommended for Kubernetes `livenessProbe`. |            | Always registered when `api.disabled` is `false` (unauthenticated) |
| `GET /readyz`           | Runs liveness checks (shutdown, closed, `healthCheck.maxAckAge`), verifies the stream is open and active DCP streams match assigned vBuckets (in infinite mode), and checks Couchbase KV reachability (cached KV-only ping with `2s` TTL/timeout). Recommended for Kubernetes `readinessProbe`. |            | Always registered when `api.disabled` is `false` (unauthenticated) |
| `GET /status`           | Runs liveness checks (including `healthCheck.maxAckAge`), performs a cached KV-only Couchbase ping (`2s` TTL/timeout), and in infinite mode when open verifies active DCP streams match assigned vBuckets (skipped while closed during startup/rebalance and in finite mode); returns `200 OK` (`OK`) or `503 Service Unavailable`. |            | Always registered when `api.disabled` is `false` (unauthenticated) |
| `GET` / `POST /rebalance` | Triggers a vBucket rebalance operation on the active stream (`503 Service Unavailable` while shutting down).             |            | Protected by `api.authToken` when configured                 |
| `GET /states/offset`    | Returns the current in-memory offsets for each assigned vBucket (keyed by `instanceID` when multiple instances match).     |     x      | Protected by `api.authToken` when configured                 |
| `GET /states/followers` | Returns the list of follower clients when leader-election service discovery (`kubernetesHa`) is enabled (keyed by `instanceID` when multiple instances match). |     x      | Protected by `api.authToken` when configured                 |
| `GET /states/lag`       | Returns a JSON snapshot of `open`, active/expected streams, `totalLag`, `unackedEvents`, `oldestUnackedAgeSeconds`, and per-vBucket `vBuckets` (`seqNo`/`highSeqNo`/`lag`). High seqNos use a `3s` timeout, `2s` TTL cache, and `singleflight` (`503` on fetch error). |     x      | Protected by `api.authToken` when configured                 |
| `POST /checkpoints/reset` | Strictly decoded (`DisallowUnknownFields`, no trailing tokens) checkpoint reset (`clear`, `earliest`, `latest`, or `offsets`) without flushing stale offsets; timeout `max(30s, checkpoint.timeout)`. On `couchbase` metadata, coordinates cluster-wide across all pods via CAS fencing and dual reset epochs (`_connector:cbgo:<group>:reset`). Returns `409 Conflict` if a reset is already in flight (`501` if unsupported, `503` while shutting down/on failure). Requires `?group=`, `?bucket=`, or `?instance=` when multiple debug instances share a server. |     x      | Body: `{"mode":"earliest","allVBuckets":true}` (or `"vBuckets":[0,1]` / `"offsets":{...}`) |
| `GET /debug/pprof/*`    | [Fiber Pprof](https://docs.gofiber.io/api/middleware/pprof/) profiling endpoints. On shared servers, authorizes against every debug instance's `api.authToken` (ignoring query filters). |     x      | Protected by `api.authToken` when configured                 |
| `PUT /membership/info`  | Strictly decoded (`DisallowUnknownFields`, no trailing tokens) update of `memberNumber`/`totalMembers` (`1 <= memberNumber <= totalMembers <= 4096`), triggering rebalance if changed. |            | Active when `dcp.group.membership.type` is `dynamic`; body: `{"memberNumber": 1, "totalMembers": 3}` |

Prometheus metrics are exposed at `metric.path` (default `/metrics`, unauthenticated, OpenMetrics-enabled, concurrent gather with panic recovery). When multiple `go-dcp` instances run in the same Go process on the same `(api.bindAddress, api.port)`, they share a single HTTP server (staying up until the last instance shuts down). Each instance's `cbgo_*` and custom `SetMetricCollectors` metrics are automatically tagged with `bucket` (`bucketName`), `group` (`dcp.group.name`), and any custom `metric.labels` (with automatic `dcp_instance` disambiguation if two instances share identical labels). Multi-instance operational endpoints (`/livez`, `/readyz`, `/status`, `/rebalance`, `/states/offset`, `/states/followers`, `/states/lag`, `/checkpoints/reset`, `/membership/info`) support optional `?group=`, `?bucket=`, and `?instance=` query filters (`404` when no instance matches, or `401 Unauthorized` with `WWW-Authenticate: Bearer` on protected routes if any instance sets `api.authToken`). Multi-instance `/status` and `/readyz` checks execute concurrently across matched instances.

### Exposed Metrics

In addition to Go runtime, process, `fiberprometheus` HTTP metrics, and process-global `prometheus.DefaultGatherer` metrics (e.g., `promauto.New*`, gathered once per scrape with duplicate family names from the base registry or active instances skipped), every `cbgo_*` metric below (and custom collectors passed via `SetMetricCollectors`) automatically carries `bucket` and `group` labels when configured, plus any custom `metric.labels` (never overwriting existing variable labels). Lag gauges are omitted on a scrape if the cached high-seqNo fetch (`3s` timeout, `2s` TTL, `singleflight`) fails; under `consistent` assignment, `cbgo_vbucket_range_start_current` / `cbgo_vbucket_range_end_current` report the min/max assigned vBucket ID (`0` when empty).

| Metric Name                            | Description                                             | Labels                                        | Value Type |
|----------------------------------------|---------------------------------------------------------|-----------------------------------------------|------------|
| `cbgo_mutation_total`                  | Total number of mutations on a specific vBucket         | `vbId`: vBucket ID                            | Counter    |
| `cbgo_deletion_total`                  | Total number of deletions on a specific vBucket         | `vbId`: vBucket ID                            | Counter    |
| `cbgo_expiration_total`                | Total number of expirations on a specific vBucket       | `vbId`: vBucket ID                            | Counter    |
| `cbgo_agent_queue_current`             | Current number of queued items in an agent pipeline     | `address`: node address, `is_dcp`: `true`/`false` | Gauge  |
| `cbgo_agent_queue_max`                 | Maximum queue capacity of an agent pipeline             | `address`: node address, `is_dcp`: `true`/`false` | Gauge  |
| `cbgo_stream_rollback_total`           | Total DCP stream rollbacks encountered on `OpenStream`  | N/A                                           | Counter    |
| `cbgo_seq_no_current`                  | Current acknowledged sequence number on a vBucket       | `vbId`: vBucket ID                            | Gauge      |
| `cbgo_start_seq_no_current`            | Current snapshot start sequence number on a vBucket     | `vbId`: vBucket ID                            | Gauge      |
| `cbgo_end_seq_no_current`              | Current snapshot end sequence number on a vBucket       | `vbId`: vBucket ID                            | Gauge      |
| `cbgo_persist_seq_no_current`          | Minimum persisted sequence number observed on a vBucket | `vbId`: vBucket ID                            | Gauge      |
| `cbgo_lag_current`                     | Current sequence number lag on a vBucket                | `vbId`: vBucket ID                            | Gauge      |
| `cbgo_total_lag_current`               | Sum of sequence number lag across assigned vBuckets     | N/A                                           | Gauge      |
| `cbgo_process_latency_ms_current`      | Latest consumer event processing latency in ms          | N/A                                           | Gauge      |
| `cbgo_dcp_latency_ms_current`          | Latest consumed DCP message latency in ms               | N/A                                           | Gauge      |
| `cbgo_process_latency_seconds`         | Histogram of consumer event processing latency (s)      | N/A                                           | Histogram  |
| `cbgo_dcp_latency_seconds`             | Histogram of end-to-end DCP delivery latency (s)        | N/A                                           | Histogram  |
| `cbgo_processed_bytes_total`           | Total processed key and payload bytes by event type     | `type`: `mutation`/`deletion`/`expiration`    | Counter    |
| `cbgo_rebalance_current`               | Total number of completed rebalances                    | N/A                                           | Counter    |
| `cbgo_rebalancing_current`             | Whether a rebalance is currently in progress (`1`/`0`)  | N/A                                           | Gauge      |
| `cbgo_rebalance_duration_ms_current`   | Duration of the last completed rebalance in ms          | N/A                                           | Gauge      |
| `cbgo_unacked_event_current`           | Current number of delivered events awaiting `Ack()`     | N/A                                           | Gauge      |
| `cbgo_oldest_unacked_age_seconds`      | Age in seconds of the oldest unacked delivered event    | N/A                                           | Gauge      |
| `cbgo_stream_end_total`                | Total organic DCP stream end events by reason           | `reason`: `ok`/`closed`/`filter_empty`/`error` | Counter   |
| `cbgo_oso_snapshot_total`              | Total completed OSO backfill snapshots                  | N/A                                           | Counter    |
| `cbgo_prefetch_queue_events_current`   | Current number of events queued in the prefetch buffer  | N/A                                           | Gauge      |
| `cbgo_prefetch_queue_bytes_current`    | Current number of bytes held in the prefetch buffer     | N/A                                           | Gauge      |
| `cbgo_prefetch_queue_bytes_max`        | Configured maximum byte capacity of the prefetch buffer | N/A                                           | Gauge      |
| `cbgo_active_stream_current`           | Current number of active vBucket streams                | N/A                                           | Gauge      |
| `cbgo_total_members_current`           | Total number of members in the consumer group           | N/A                                           | Gauge      |
| `cbgo_member_number_current`           | 1-based member number of this instance                  | N/A                                           | Gauge      |
| `cbgo_membership_type_current`         | Active membership type (value is always `1`)            | `type`: membership type                       | Gauge      |
| `cbgo_vbucket_assignment_strategy_current` | Effective negotiated vBucket assignment strategy (`1`) | `strategy`: `consistent`/`range`              | Gauge      |
| `cbgo_vbucket_count_current`           | Total number of vBuckets in the bucket                  | N/A                                           | Gauge      |
| `cbgo_assigned_vbucket_count_current`  | Number of vBuckets assigned to this member              | N/A                                           | Gauge      |
| `cbgo_vbucket_range_start_current`     | First vBucket ID in this member's assigned range        | N/A                                           | Gauge      |
| `cbgo_vbucket_range_end_current`       | Last vBucket ID in this member's assigned range         | N/A                                           | Gauge      |
| `cbgo_membership_dead_pruned_total`    | Total dead member entries pruned (Couchbase membership) | N/A                                           | Counter    |
| `cbgo_membership_self_reregister_total`| Total self re-registrations after eviction/missing doc  | N/A                                           | Counter    |
| `cbgo_membership_error_total`          | Total Couchbase membership operation errors by op       | `op`: `heartbeat`/`monitor`/`prune`/`register`| Counter    |
| `cbgo_offset_write_current`            | Number of dirty vBucket offsets written in last commit  | N/A                                           | Gauge      |
| `cbgo_offset_write_latency_ms_current` | Latency of the last checkpoint write attempt in ms      | N/A                                           | Gauge      |
| `cbgo_checkpoint_save_total`           | Total checkpoint save attempts by status                | `status`: `success`/`error`                   | Counter    |
| `cbgo_checkpoint_corrupted_reset_total`| Total corrupted checkpoint resets to seqNo 0            | N/A                                           | Counter    |
| `cbgo_collection_event_total`          | Cluster-deduplicated scope & collection lifecycle event counts | `type`: `collection_created`/`deleted`/`flushed`/`modified`, `scope_created`/`deleted` | Counter    |
| `cbgo_collection_manifest_uid_current` | Latest observed Couchbase collection manifest UID              | N/A                                             | Gauge      |
| `cbgo_active_collection_count_current` | Current number of active tracked collections                   | N/A                                             | Gauge      |
| `cbgo_storage_operations_total`        | Total internal connector storage operations by op and status   | `op` (`get`/`create`/`set`/`update`/`delete`/`watch_poll`), `status` (`success`/`error`) | Counter |
| `cbgo_storage_operation_duration_seconds_total` | Cumulative duration of internal connector storage operations (s) | `op` (`get`/`create`/`set`/`update`/`delete`/`watch_poll`) | Counter |
| `cbgo_storage_active_watchers`         | Current number of active connector storage KV key watchers     | N/A                                             | Gauge      |

### Internal Connector Storage

Connectors can persist and watch shared coordination state across pods (e.g., last merge timestamps or distributed leases) using `dcp.GetStorage(client)` and `github.com/Trendyol/go-dcp/storage` with **zero extra bucket connections**. Documents are stored under `_connector:cbgo:_state:<encodedGroup>:<n.namespace-or-_>:<key>` (max 250 bytes, non-empty `[A-Za-z0-9._-]` namespace/key segments, and no whitespace/control characters in `dcp.group.name`), which DCP ignores in `observer` before time filtering, decoding, and metric counting.

```go
store, _ := dcp.GetStorage(client).Namespace("bigquery")
watcher, _ := store.Watch(ctx, "merge_state", storage.WithEmitInitial(true))
defer watcher.Close()

// Atomic CAS read-modify-write with native Couchbase TTL:
_, _, _ = storage.UpdateJSON(ctx, store, "merge_state", func(cur mergeState, _ bool) (mergeState, bool, error) {
    cur.LastMergeAt = time.Now().UTC()
    return cur, true, nil
}, storage.WithTTL(24*time.Hour))

// Or acquire a TTL-bounded distributed lease with monotonic FencingToken across pods:
leases := storage.NewLeaseManager(store)
handle, acquired, _ := leases.TryAcquire(ctx, "merge_lock", podID, time.Minute)
if acquired {
    defer leases.Release(ctx, handle)
}
```

Use `storage.NewMemoryStorage()` and `dcp.SetStorage(client, mem)` (call before `Start()`) in connector unit tests without Couchbase.

### Compatibility

| Go DCP Version | Minimum Couchbase Server Version |
|----------------|----------------------------------|
| `x < 1.1.16`   | 6.5.x                            |
| `x >= 1.1.16`  | 5.x.x                            |

- **Go & SDK:** Requires Go `1.26.0` (`toolchain go1.26.11` in `go.mod`; `Dockerfile` builds with `golang:1.27.4-alpine` into `alpine:3.24` running as non-root `65532:65532`) and uses `github.com/couchbase/gocbcore/v10` `v10.10.1`.
- **CI-tested Couchbase Server matrix:** Full suite (`master` / schedule) covers `5.0.1`, `5.1.3`, `5.5.6`, `6.0.5`, `6.5.2`, `6.6.6`, `7.0.5`, `7.1.6`, `7.2.5`, `7.6.5`, `7.6.11`, and `8.0.3` (PR subset: `5.0.1`, `6.5.2`, `7.6.5`, `7.6.11`, `8.0.3`).
- On Couchbase Server `< 5.5.0`, rebalances automatically fall back to full-teardown mode (incremental diff-based rebalancing is enabled on `5.5.0+`).
- On Couchbase Server `6.5.0+`, `go-dcp` automatically enables `UseExpiryOpcode` and `memd.DcpOpenFlagIncludeDeleteTimes` so expired documents arrive as `models.DcpExpiration` (and deletions carry delete timestamps). Older servers emit expirations as `models.DcpDeletion`.
- On Couchbase Server `7.1.0+` persistent buckets, `dcp.config.enableOSOBackfill: true` negotiates Out-of-Sequence-Order backfill snapshots (skipped with a warning on older servers or ephemeral buckets).
- On Couchbase Server `7.2.0+` with Magma buckets, DCP change streams are enabled by default unless `dcp.config.disableChangeStreams: true`.

## Breaking Changes

| Date taking effect | Version | Change | How to check |
|--------------------|---------|--------|--------------|
| December 14, 2023  | v1.1.19 | `dcp.config.[DisableExpiryOpcode, DisableStreamEndByClient, EnableChangeStreams]` removed | Review your configs |
| —                  | v1.2.16, v1.2.17 | Retracted in `go.mod` | Upgrade to the latest `1.x` release |
| December 6, 2026   | v1.4.2  | Default buffer sizes lowered (`connectionBufferSize: 512kb`, `dcp.bufferSize: 4mb`, `dcp.connectionBufferSize: 1mb`, `1 GiB` cap); strict JSON decoding on `PUT /membership/info` & `POST /checkpoints/reset`; tighter `leaderElection.config` checks (`leaseDuration > renewDeadline + retryPeriod`, `renewDeadline > 1.2 * retryPeriod`); `leaderElection.rpc.tls.caPath` required when `clientAuth: true`; inbound gRPC `RebalanceRequest` disabled by default (`servicediscovery.WithAllowInboundRebalance`) | Run `Validate()` and check API/RPC callers |

### Examples

- [simple single-instance example](examples/simple/main.go)
- [zero-allocation `TypedConsumer` + `log/slog` example](examples/typed/main.go)
- [multiple go-dcp instances sharing `/metrics` example](examples/multi/main.go)
- [couchbase membership config](examples/simple/config.yml) - thanks to [@onursak](https://github.com/onursak)
- [kubernetes default config](examples/simple/config_k8s_default.yml) and [Kubernetes manifests](examples/simple/kubernetes)
- [kubernetesStatefulSet membership config](examples/simple/config_k8s_stateful_set.yml)
- [kubernetesHa membership config](examples/simple/config_k8s_leader_election.yml)
- [static membership config](examples/simple/config_static.yml)
- [dynamic membership config](examples/simple/config_dynamic.yml)
- [noop metadata config](examples/simple/config_noop.yml)

### Testing

- **Unit tests, coverage, & linting** (`golangci-lint v2.15.0`, `goreleaser v2.8.2`):
  ```sh
  make init      # install golangci-lint@v2.15.0 and fieldalignment@v0.53.0
  make test      # unit tests with race detector
  make coverage  # unit tests with coverage report
  make lint      # run golangci-lint on root module (use `make linter` for fieldalignment + --fix)
  ```
  CI also runs `golangci-lint` on `./test/k8s` (`--build-tags=k8s_integration`) and `test/integration`, checks `golangci-lint fmt --config=.golangci.yml --diff`, and validates `.goreleaser.yml` with `goreleaser check`.
- **Live 3-node Couchbase integration tests** (stop/resume, finite mode, dynamic/couchbase membership incl. file metadata, manual API & topology rebalance, rollback, hard & graceful failover, collections/scope system events, deletions/expirations, XATTRs/Snappy compression, OSO backfill, Magma change history, ephemeral buckets, live/offline checkpoint reset, typed/batch consumers, HTTP ops + `?instance=` filtering):
  ```sh
  make create-cluster version=8.0.3 hosts_path=/tmp/cb_hosts.txt
  cd test/integration && CB_REQUIRE_CLUSTER=true CB_HOSTS="$(paste -sd, /tmp/cb_hosts.txt)" go test -v -race -count=1 -timeout=20m -run "^(TestCouchbase|TestIntegration_)" .
  make delete-cluster && rm -f /tmp/cb_hosts.txt
  ```
  Override cluster targets with `CB_HOSTS`, `CB_USERNAME`, `CB_PASSWORD`, `CB_VERSION`, and `CB_LOG_LEVEL`. Helper scripts in `scripts/` (`create_cluster.sh`, `delete_cluster.sh`, `cluster.sh`) support custom node counts, memory limits, subnets, ports, and `--skip-travel-sample`. When `CB_REQUIRE_CLUSTER` is unset and no cluster is reachable, integration tests skip cleanly.
- **Single-node throughput test (testcontainers, default `CB_VERSION=8.0.3`):**
  ```sh
  cd test/integration && CB_VERSION=8.0.3 go test -v -count=1 -timeout=10m -run "^TestDcp$" .
  ```
- **Kubernetes HA (`kubernetesHa` + gRPC bidi/mTLS) `kind` integration tests (`kind v0.27.0`):**
  ```sh
  kind create cluster --name go-dcp-ha --kubeconfig /tmp/kind-kubeconfig --wait 120s
  docker build -f test/k8s/Dockerfile -t go-dcp-k8s-ha-test:local .
  kind load docker-image go-dcp-k8s-ha-test:local --name go-dcp-ha
  KUBECONFIG=/tmp/kind-kubeconfig K8S_REQUIRE_CLUSTER=true K8S_HA_IMAGE=go-dcp-k8s-ha-test:local go test -v -race -tags=k8s_integration -count=1 -timeout=10m -run "^TestK8sIntegration_KubernetesHA_" ./test/k8s
  kind delete cluster --name go-dcp-ha && rm -f /tmp/kind-kubeconfig
  ```
- **Kubernetes Couchbase membership `kind` integration tests:**
  ```sh
  bash scripts/create_cluster.sh --version 8.0.3 --total-node 1 --memory-as-mb 768 --skip-travel-sample --hosts-path /tmp/cb_hosts.txt
  kind create cluster --name go-dcp-cb-membership --kubeconfig /tmp/kind-cb-kubeconfig --wait 120s
  docker network connect couchbase go-dcp-cb-membership-control-plane
  docker build -f test/k8s/Dockerfile -t go-dcp-k8s-ha-test:local .
  kind load docker-image go-dcp-k8s-ha-test:local --name go-dcp-cb-membership
  KUBECONFIG=/tmp/kind-cb-kubeconfig K8S_REQUIRE_CLUSTER=true CB_REQUIRE_CLUSTER=true CB_HOSTS="$(paste -sd, /tmp/cb_hosts.txt)" K8S_HA_IMAGE=go-dcp-k8s-ha-test:local go test -v -race -tags=k8s_integration -count=1 -timeout=15m -run "^TestK8sIntegration_CouchbaseMembership$" ./test/k8s
  kind delete cluster --name go-dcp-cb-membership && rm -f /tmp/kind-cb-kubeconfig /tmp/cb_hosts.txt && make delete-cluster
  ```
  *(Note: `test/k8s` Couchbase membership tests read `CB_USER` / `CB_PASS`, whereas `test/integration` reads `CB_USERNAME` / `CB_PASSWORD`.)*

## Parallel mapping inside a batch

```yaml
dcp:
  batch:
    parallel:
      enabled: true
      workers: 0
```

Disabled by default. Zero selects `GOMAXPROCS` (1 to 1024); one runs sequentially.
`NewBatchDcp` still delivers one whole batch at a time. Use `models.MapBatch(batch, 0, fn)`
inside your handler for ordered results. Callbacks must be concurrency-safe and independent,
even for events with the same key. See [batch mapping](docs/03_consumer___listener_.md#parallel-mapping).

## Grafana Metric Dashboard

[Grafana & Prometheus Example](examples/grafana)

## Distributed Tracing

[otel-go-dcp](https://github.com/Trendyol/otel-go-dcp)
