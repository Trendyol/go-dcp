# Chapter 4: Couchbase Client (gocbcore wrapper)

In the [previous chapter](03_consumer___listener_.md), we explored the **Consumer / Listener** that processes events in your application. Now let's look at the component that speaks directly to your Couchbase cluster over the network: the **Couchbase Client (`couchbase/client.go`)**.

Think of the `Dcp Client` as the captain of a ship and your Consumer as the crew unloading cargo. The **Couchbase Client** is the ship's engine and communications system — a focused wrapper around Couchbase's official low-level Go SDK, **`gocbcore/v10`**.

## Why `gocbcore`?

`gocbcore` is the low-level Go library that Couchbase's high-level `gocb` SDK is built on. It speaks the binary memcached/DCP protocol directly, manages KV connection pools and cluster config polling (CCCP/HTTP), and exposes the raw DCP APIs needed for high-throughput change streaming.

`go-dcp` wraps `gocbcore` in `couchbase.Client` to centralize connection setup, DCP feature negotiation, asynchronous callback handling, rollback recovery, and queue metrics.

## Core Responsibilities

The `couchbase` package handles:

*   **Connections (`Connect`, `DcpConnect` / `DcpConnectWithOptions`, `Close`, `DcpClose`):**
    *   `Connect()` creates a `gocbcore.Agent` for the source bucket (`agent`), plus a separate metadata `gocbcore.Agent` (`metaAgent`) whenever Couchbase metadata/membership points to a different bucket, hosts, credentials, or TLS configuration. When metadata uses the same cluster/bucket/credentials, `metaAgent` reuses `agent` to avoid duplicate connections.
    *   `DcpConnectWithOptions(DcpConnectOptions{UseExpiryOpcode, UseChangeStreams, UseOSOBackfill})` (or `DcpConnect`) creates the `gocbcore.DCPAgent` with Snappy wire compression (`!dcp.config.disableCompression`), collection support, configured buffer/queue sizes, and `dcp.config.priority` (`low` / `medium` / `high`).
*   **DCP Feature Negotiation (automatic by Couchbase Server version & config):**
    *   **Expirations (`>= 6.5.0`):** Enables `DCPConfig.UseExpiryOpcode = true` **and** passes `memd.DcpOpenFlagIncludeDeleteTimes` on `CreateDcpAgent` (`resolveDcpOpenFlags`). Couchbase Server `6.5+` requires both flags to emit distinct `DCP_EXPIRATION` events (and delete times) instead of downgrading expirations to `DCP_DELETION`.
    *   **Extended Attributes (`dcp.config.includeXattrs: true`):** Passes `memd.DcpOpenFlagIncludeXattrs` on `CreateDcpAgent`. When Couchbase sends packets with `DatatypeFlagCompressed` and/or `DatatypeFlagXattrs`, decompression always runs on the full combined `[xattr_section || body]` payload first before parsing XATTR entries and stripping the XATTR prefix from `event.Value`.
    *   **Key-Only Mode (`dcp.config.noValue: true`):** Passes `memd.DcpOpenFlagNoValue` on `CreateDcpAgent` (`resolveDcpOpenFlags`) so Couchbase omits document bodies on the wire, reducing network bandwidth and CPU for cache-invalidation or key-indexing connectors.
    *   **Change Streams (`>= 7.2.0` + Magma):** Enables `DCPConfig.UseChangeStreams = true` for Magma buckets unless `dcp.config.disableChangeStreams: true`.
    *   **OSO Backfill (`>= 7.1.0` + persistent bucket + `dcp.config.enableOSOBackfill: true`):** Enables `DCPConfig.UseOSOBackfill = true` (which sends DCP control `enable_out_of_order_snapshots=true_with_seqno_advanced` via `DcpConnectWithOptions`). Automatically skipped with a warning on `< 7.1.0` or ephemeral buckets.
*   **Stream Control & Automatic Rollback Recovery (`OpenStream`, `CloseStream`):**
    *   Opens per-vBucket DCP streams with collection filter options when collections are supported.
    *   If Couchbase returns `gocbcore.DCPRollbackError`, `openStreamWithRollback` automatically fetches the vBucket's failover log (`GetFailOverLogs`), selects the matching `VbUUID` for the server's rollback sequence number (`selectRollbackVbUUID`, falling back to `(0, 0)` if the failover table is truncated), and retries (including nested rollbacks up to `maxRollbackAttempts`).
    *   On successful open, retires ancestor `VbUUID`s from the returned failover log on the `Observer` and updates its active `VbUUID`.
*   **Cluster Inspection & Health:**
    *   `Ping()` checks KV and management endpoints (used by background `HealthCheck`); `PingKVWithContext()` checks KV endpoints only (used by HTTP `GET /readyz` and `GET /status` probes).
    *   `GetVBucketSeqNos(awareCollection)`, `GetFailOverLogs(vbID)`, `GetNumVBuckets()`, `GetCollectionIDs(scope, collections)`, `GetAgentConfigSnapshot()`, `GetDcpAgentConfigSnapshot()`, and `GetAgentQueues()` (for Prometheus queue gauges).
*   **TLS & Safe Logging:** Supports `secureConnection` + `rootCAPath` (with IPv6-safe host resolution) and masks credentials embedded in host URLs before logging.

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
    DcpClient->>HTTP: GetVersion() & GetBucketInfo()
    HTTP->>CBSrv: REST /pools & /pools/default/buckets/<bucket>
    CBSrv-->>HTTP: Version & BucketInfo (e.g. magma, ephemeral)
    DcpClient->>CBCli: DcpConnectWithOptions(expiryOpcode, changeStreams, osoBackfill)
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

The concrete client also implements optional extension interfaces (`DcpConnectOptionsClient`, `ManifestClient`, `FilteredStreamClient`, `ContextStreamClient`, `ContextFilteredStreamClient`, `ContextCloseStreamClient`, `FailoverLogContextClient`, `CollectionRegistryAware`, and `ClientMetricProvider`).

Supporting files in `couchbase/`:

*   `async_op.go`: Context-aware helper (`AsyncOp`) for awaiting `gocbcore` callback operations and cancelling pending ops on timeout.
*   `doc_op.go`: KV and sub-document helpers (`CreateDocument`, `UpdateDocument`, `DeleteDocument`, `UpsertXattrs`, `GetXattrs`, `Get`, `CreatePath`, `DeletePath`) used by Couchbase metadata and membership.
*   `metadata.go`: Couchbase XATTR checkpoint storage with bounded concurrency (`metadata.config.maxConcurrency`, default `64`) and dirty-only saves (`metadata.DirtyOnlyMetadata`).
*   `membership.go`: Couchbase cluster membership coordination, strategy negotiation, and two-phase `releasedEpoch` rebalance barrier.
*   `collection_registry.go`: Dynamic scope/collection manifest tracking for wildcard subscriptions and deduplicated system events.
*   `xattr.go`: Snappy decompression and XATTR binary frame parsing/iteration.
*   `http_client.go`: Management REST client for fetching cluster version and bucket metadata (respects `maxIdemponentCallAttempts`, default `1`).
*   `healthcheck.go`: Periodic background ping monitor (`healthCheck.interval` / `healthCheck.timeout`).
*   `version.go`: Semantic version parsing and comparison (`SrvVer650`, `SrvVer710`, `SrvVer720`, etc.).

## Conclusion

The **Couchbase Client** encapsulates all low-level `gocbcore` interactions — KV/metadata/DCP connections, version-aware DCP feature negotiation (including `DcpOpenFlagIncludeDeleteTimes` for expirations), automatic DCP rollback recovery, and cluster queries.

Next, let's see how the **Stream** component manages per-vBucket streams and routes events to your consumer.

[Chapter 5: Stream](05_stream_.md)
