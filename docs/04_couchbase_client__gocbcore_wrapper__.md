# Chapter 4: Couchbase Client (gocbcore wrapper)

In the [previous chapter](03_consumer___listener_.md), we explored the **Consumer / Listener** that processes events in your application. Now let's look at the component that speaks directly to your Couchbase cluster over the network: the **Couchbase Client (`couchbase/client.go`)**.

Think of the `Dcp Client` as the captain of a ship and your Consumer as the crew unloading cargo. The **Couchbase Client** is the ship's engine and communications system — a focused wrapper around Couchbase's official low-level Go SDK, **`gocbcore/v10`**.

## Why `gocbcore`?

`gocbcore` is the low-level Go library that Couchbase's high-level `gocb` SDK is built on. It speaks the binary memcached/DCP protocol directly, manages KV connection pools and cluster config polling (CCCP/HTTP), and exposes the raw DCP APIs needed for high-throughput change streaming.

`go-dcp` wraps `gocbcore` in `couchbase.Client` to centralize connection setup, DCP feature negotiation, asynchronous callback handling, rollback recovery, and queue metrics.

## Core Responsibilities

The `couchbase` package handles:

*   **Connections (`Connect`, `DcpConnect` / `DcpConnectWithOptions`, `Close`, `DcpClose`):**
    *   `Connect()` creates a `gocbcore.Agent` for the source bucket (`agent`, compression enabled), plus a separate metadata `gocbcore.Agent` (`metaAgent`) whenever Couchbase metadata/membership points to a different bucket, hosts, credentials, or TLS configuration (`metaAgent` is `nil` when neither Couchbase metadata nor membership is used). When Couchbase metadata reuses `agent`, `connectionBufferSize` and `connectionTimeout` are promoted to `max(source, metadata)`. Concurrent `Connect()`/`Close()` and `DcpConnect()`/`DcpClose()` races are guarded by `connectEpoch` / `dcpConnectEpoch` (returning `gocbcore.ErrShutdown` and preventing double `agent.Close()` panics).
    *   `DcpConnectWithOptions(DcpConnectOptions{UseExpiryOpcode, UseChangeStreams, UseOSOBackfill})` (or `DcpConnect`) creates the `gocbcore.DCPAgent` named `<groupName>_<uuid>` with `memd.DcpOpenFlagProducer`, Snappy wire compression (`!dcp.config.disableCompression`, always keeping `DisableDecompression = false` because `gocbcore` only auto-decompresses `CmdGetClusterConfig` / `StatusNotMyVBucket`), collection support, configured buffer/queue sizes, and `dcp.config.priority` (`low` / `medium` / `high`).
*   **DCP Feature Negotiation (automatic by Couchbase Server version & config):**
    *   **Expirations (`>= 6.5.0`):** Enables `DCPConfig.UseExpiryOpcode = true` **and** passes `memd.DcpOpenFlagIncludeDeleteTimes` on `CreateDcpAgent` (`resolveDcpOpenFlags`). Couchbase Server `6.5+` requires both flags to emit distinct `DCP_EXPIRATION` events (and delete times) instead of downgrading expirations to `DCP_DELETION`.
    *   **Extended Attributes (`dcp.config.includeXattrs: true`):** Passes `memd.DcpOpenFlagIncludeXattrs` on `CreateDcpAgent`. When Couchbase sends packets with `DatatypeFlagCompressed` and/or `DatatypeFlagXattrs`, decompression always runs on the full combined `[xattr_section || body]` payload first (with a `32 MiB` decoded-size guard and MB-74199 uncompressed XATTR-only fallback) before parsing XATTR entries and stripping the XATTR prefix from `event.Value`.
    *   **Key-Only Mode (`dcp.config.noValue: true`):** Passes `memd.DcpOpenFlagNoValue` on `CreateDcpAgent` (`resolveDcpOpenFlags`) so Couchbase omits document bodies on the wire, reducing network bandwidth and CPU for cache-invalidation or key-indexing connectors.
    *   **Change Streams (`>= 7.2.0` + Magma):** Enables `DCPConfig.UseChangeStreams = true` for Magma buckets unless `dcp.config.disableChangeStreams: true`.
    *   **OSO Backfill (`>= 7.1.0` + persistent bucket + `dcp.config.enableOSOBackfill: true`):** Enables `DCPConfig.UseOSOBackfill = true` (which sends DCP control `enable_out_of_order_snapshots=true_with_seqno_advanced` via `DcpConnectWithOptions`). Automatically skipped with a warning on `< 7.1.0` or ephemeral buckets.
*   **Stream Control & Automatic Rollback Recovery (`OpenStream`, `OpenStreamWithFilterContext`, `CloseStream`):**
    *   Opens per-vBucket DCP streams (`60s` timeout, `dcpFlagIgnorePurgedTombstones` `0x80`, `ManifestUID: 0` when collections are supported) supporting `Bucket`, `Scope`, and `Collections` `StreamFilterMode`s (returning `gocbcore.ErrDCPStreamFilterEmpty` on deleted scope / empty IDs). Rejects empty failover logs, fences canceled/timed-out attempts via `streamAttemptBinder` (issuing a `2s` best-effort `CloseStreamWithContext`), and invokes `SetFailoverLog` / `OnStreamOpen` on open. `CloseStream` uses a `60s` timeout.
    *   If Couchbase returns `gocbcore.DCPRollbackError`, `openStreamWithRollback` fetches the vBucket's failover log (`GetFailOverLogsWithContext`), increments `streamRollbacks`, selects the matching `VbUUID` (`SelectVbUUIDForSeqNo` / `selectRollbackVbUUID`, falling back to `(0, 0)` if truncated), clamps `attemptLatestSeqNo` in finite mode via a `singleflight`-coalesced `GetVBucketSeqNosWithContext` (`5s`), and retries nested rollbacks up to `maxRollbackAttempts = 5`.
    *   On successful open, atomically updates the `Observer`'s active `VbUUID` and retires ancestor `VbUUID`s from the returned failover log.
*   **Cluster Inspection & Health:**
    *   `PingKVWithContext(ctx)` checks KV (`MemdService`) endpoints only and is preferred by both background `HealthCheck` and HTTP `GET /readyz` / `GET /status` probes (intentionally omitting `pingOp.Cancel()` to avoid a `gocbcore` cancellation race); `Ping()` / `PingWithContext(ctx)` ping KV + management endpoints (`Ping()` is used by `httpClient.Connect()`).
    *   `GetVBucketSeqNos` / `GetVBucketSeqNosWithContext` (`60s` total / `10s` per-attempt timeout, concurrency `32`, `100ms..2s` backoff, verifies per-collection completeness and triggers a one-time manifest sync on `ErrCollectionNotFound`/`ErrScopeNotFound`), `GetFailOverLogs` (`60s` timeout, `50ms..500ms` backoff), `GetNumVBuckets()` (DCP fallback to KV; panics on error), `GetCollectionIDs(scope, collections)`, `GetAgentConfigSnapshot()`, `GetDcpAgentConfigSnapshot()`, and `GetAgentQueues()` (reflects immutable pipeline `address` and `maxItems`, always setting `Current: 0` to avoid racing `gocbcore`'s unexported mutex).
*   **TLS & Safe Logging:** Supports optional `rootCAPath` (`os.ExpandEnv`, defaults to system root CAs), SRV records, IPv6-safe host resolution, auto-TLS for `couchbases://`, `https://`, `ns_server://` (`NoTLSSeedNode = true`), and schemeless `:18091`/`:11207`, and masks credentials in host URLs before logging (`CreateAgent`, `CreateSecurityConfig`, `CreateTLSRootCaProvider`).

## Connection Lifecycle with Dcp Client

Connections are established during `dcp.NewDcp(...)` so connection or authentication errors are returned immediately before `Start()` is called:

```mermaid
sequenceDiagram
    Participant App as Your Application
    Participant DcpClient as Dcp Client
    Participant CBCli as Couchbase Client (gocbcore)
    Participant HTTP as Couchbase HTTP Client
    Participant CBSrv as Couchbase Server

    App->>DcpClient: NewDcp(cfg, listener)
    DcpClient->>CBCli: NewClient(config)
    DcpClient->>CBCli: Connect()
    CBCli->>CBSrv: Connect KV agent (+ Meta agent if distinct)
    DcpClient->>HTTP: Connect() (Ping), GetVersion() & GetBucketInfo()
    HTTP->>CBSrv: REST /pools & /pools/default/buckets/<bucket>
    CBSrv-->>HTTP: Version & BucketInfo (e.g. magma, ephemeral)
    DcpClient->>CBCli: DcpConnectWithOptions(DcpConnectOptions{...})
    CBCli->>CBSrv: DCP_OPEN (IncludeDeleteTimes / IncludeXattrs / NoValue)
    CBSrv-->>CBCli: DCP Agent Ready
    DcpClient-->>App: Return Dcp instance

    App->>DcpClient: Start()
    Note over DcpClient: Stream opens per-vBucket DCP streams via CBCli.OpenStream()

    App->>DcpClient: Close()
    DcpClient->>CBCli: DcpClose() & Close()
    CBCli->>CBSrv: Close connections
```

## Key Methods in `couchbase/client.go`

```go
type Client interface {
	Connect() error
	DcpConnect(useExpiryOpcode bool, useChangeStreams bool) error
	Close()
	DcpClose()

	Ping() (*models.PingResult, error)
	GetAgent() *gocbcore.Agent
	GetMetaAgent() *gocbcore.Agent
	GetAgentConfigSnapshot() (*gocbcore.ConfigSnapshot, error)
	GetDcpAgentConfigSnapshot() (*gocbcore.ConfigSnapshot, error)
	GetNumVBuckets() int

	GetVBucketSeqNos(awareCollection bool) (*wrapper.ConcurrentSwissMap[uint16, uint64], error)
	GetFailOverLogs(vbID uint16) ([]gocbcore.FailoverEntry, error)
	OpenStream(vbID uint16, collectionIDs map[uint32]string, offset *models.Offset, observer Observer) error
	CloseStream(vbID uint16) error

	GetCollectionIDs(scopeName string, collectionNames []string) (map[uint32]string, error)
	GetAgentQueues() []*models.AgentQueue
}
```

The concrete client also implements optional extension interfaces (`DcpConnectOptionsClient`, `ManifestClient`, `FilteredStreamClient`, `ContextStreamClient`, `ContextFilteredStreamClient`, `ContextCloseStreamClient`, `FailoverLogContextClient`, `VBucketSeqNosContextClient`, `CollectionRegistryAware`, and `ClientMetricProvider` exposing `ClientMetric{StreamRollbacks}`), and interacts with optional observer hooks `StreamOpenAware` and `FailoverLogAware`.

Supporting files in `couchbase/`:

*   `async_op.go`: Context-aware helper (`AsyncOp`) for awaiting `gocbcore` callback operations and cancelling pending ops on timeout.
*   `doc_op.go`: KV and sub-document helpers (`defaultDocOpTimeout = 30s`): `CreateDocument` (`Set`), `AddDocument` / `AddDocumentWithCas` (`Add`), `UpdateDocument`, `ReplaceDocumentWithCas`, `DeleteDocument` / `DeleteDocumentWithCas`, `AddXattrsWithCas`, `UpsertXattrs` / `UpsertXattrsWithCas`, `GetXattrs` / `GetXattrsWithCas`, `Get`, `CreatePath`, `DeletePath`, and `DeletePathsWithCas` (up to `16` subdoc paths atomically under CAS).
*   `metadata.go`: Couchbase XATTR checkpoint storage with CAS fencing, dual-epoch cluster-wide reset coordination, bounded concurrency (`metadata.config.maxConcurrency`, default `64`), and dirty-only saves (`metadata.DirtyOnlyMetadata`).
*   `membership.go`: Couchbase cluster membership coordination, monotonic heartbeats, local monotonic `peerSeen` liveness, fencing, strategy negotiation, and two-phase `releasedEpoch` rebalance barrier.
*   `collection_registry.go`: Dynamic single- and multi-scope manifest tracking (`atomic.Pointer[collectionReadView]`), bounded tombstone/pending-modification caches (`4096`), bounded system-event deduplication (`4096`, hard cap `65536`), `SyncManifest`, and `GetMetric()`.
*   `xattr.go`: Snappy decompression (`32 MiB` decoded limit, MB-74199 uncompressed XATTR-only fallback, empty compressed payload handling), XATTR frame parsing (`decodeDcpPayload` with interned common keys and `decodeDcpPayloadZeroCopy`), and 5-class size-bucketed Snappy `sync.Pool` (`512 B`, `4 KiB`, `16 KiB`, `64 KiB`, `256 KiB`: `AcquireSnappyBuffer`, `AcquireSnappyBufferForSize`, `ReleaseSnappyBuffer`). Zero-alloc XATTR iteration (`forEachRawXattr`) lives in `models/typed_consumer.go`.
*   `http_client.go`: `fasthttp` management REST client (`16 MiB` response body cap, dual-stack dial with `connectionTimeout`, `DisablePathNormalizing`, management endpoint validation, HTTPS + TLS ≥ 1.2 enforcement for Basic Auth when TLS is required, raw/percent-decoded `bucketName` traversal validation, and `maxIdemponentCallAttempts`, default `1`).
*   `healthcheck.go`: Idempotent periodic background ping monitor (`healthCheck.interval` / `healthCheck.timeout`, `maxRetries = 5` at `1s`), preferring `PingKVWithContext` and supporting `SetFailureHandler(func(error))` (panicking if unset).
*   `version.go`: Semantic version parsing and comparison (`SrvVer550`, `SrvVer650`, `SrvVer710`, `SrvVer720`).

## Conclusion

The **Couchbase Client** encapsulates all low-level `gocbcore` interactions — KV/metadata/DCP connections, version-aware DCP feature negotiation (including `DcpOpenFlagIncludeDeleteTimes` for expirations), automatic DCP rollback recovery, and cluster queries.

Next, let's see how the **Stream** component manages per-vBucket streams and routes events to your consumer.

[Chapter 5: Stream](05_stream_.md)
