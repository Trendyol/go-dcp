# Chapter 1: Dcp Client

Welcome to the `go-dcp` tutorial! In this first chapter, we'll meet the central piece of the `go-dcp` library: the **Dcp Client**.

Think of the Dcp Client as the **control panel** or **orchestrator** for your connection to Couchbase's Database Change Protocol (DCP). It's the main thing you'll interact with to tell `go-dcp` what you want to do.

But why do we need this "control panel"?

Couchbase DCP is a powerful way to get a real-time stream of every change happening in your database (documents being added, modified, deleted, or expired). Setting this up involves several steps: connecting securely, negotiating DCP features for your Couchbase server version, figuring out which vBuckets you need to listen to, keeping track of where you stopped receiving events (so you can resume later), and managing the connection lifecycle itself.

Doing all this manually can be complicated. The `go-dcp` library simplifies this by providing the `Dcp Client`. It handles all the complex details behind the scenes, letting you focus on what you want to *do* with the change events you receive.

## How to Use the Dcp Client

Getting started with the `Dcp Client` requires two things:

1.  **Configuration:** Details about how to connect to your Couchbase cluster (hosts, username, password, bucket name, etc.), supplied either as a YAML file path (`string`) or directly as a `config.Dcp` / `*config.Dcp` struct.
2.  **A Listener Function (or Consumer):** Your Go code that will be called every time `go-dcp` receives a change event (a mutation, deletion, or expiration) from Couchbase.

Here's the minimal Go code to create and start the Dcp Client:

```go
package main

import (
	"github.com/Trendyol/go-dcp"
	"github.com/Trendyol/go-dcp/logger" // Structured logging (log/slog)
	"github.com/Trendyol/go-dcp/models" // Event types
)

// This function will be called for each change event
func listener(ctx *models.ListenerContext) {
	switch event := ctx.Event.(type) {
	case models.DcpMutation:
		logger.Log.Info("mutation received", "id", string(event.Key))
	case models.DcpDeletion:
		logger.Log.Info("deletion received", "id", string(event.Key))
	case models.DcpExpiration:
		logger.Log.Info("expiration received", "id", string(event.Key))
	}

	// Acknowledge the event so checkpointing can advance
	ctx.Ack()
}

func main() {
	// 1. Create the Dcp Client (loads config, validates it, and connects to Couchbase)
	connector, err := dcp.NewDcp("config.yml", listener)
	if err != nil {
		panic(err)
	}

	// 2. Ensure the client is closed when main exits
	defer connector.Close()

	// 3. Start the DCP stream (blocks until stopped or finished in finite mode)
	connector.Start()
}
```

### Constructors and Client Methods

`go-dcp` provides seven client constructors plus two exported helpers:

*   `dcp.NewDcp(cfg, listener)` — accepts a YAML file path (`string`), `*config.Dcp`, or `config.Dcp` and a `models.Listener` function.
*   `dcp.NewDcpWithLogger(cfg, listener, slogLogger)` — validates the callback and configuration first (`ApplyDefaultsWithoutLoggingErr` + `Validate`), then installs a custom standard library `*slog.Logger` (also bridging `gocbcore` logs; `nil` falls back to `slog.Default()`) before creating the client.
*   `dcp.NewExtendedDcp(cfg, consumer)` — accepts a full `models.Consumer` implementation (`ConsumeEvent` + `TrackOffset`). Wrap a plain `models.Listener` with `dcp.NewSimpleConsumer(listener)`.
*   `dcp.NewTypedDcp(cfg, typedConsumer)` — zero-allocation fast path accepting `models.TypedConsumer` (`OnMutation`, `OnDeletion`, `OnExpiration` with reusable value-embedded event structs, zero-alloc `ForEachXattr`, and optional `models.AcknowledgerAware` / `models.OffsetTracker` for deferred epoch-fenced `AckToken` acks).
*   `dcp.NewTypedDcpWithLogger(cfg, typedConsumer, slogLogger)` — validates inputs, installs a custom `*slog.Logger`, and creates a typed client.
*   `dcp.NewBatchDcp(cfg, batchCfg, handler)` — micro-batch wrapper backed by `models.BatchConsumer` (arena-copied owned payloads, FIFO flush by `MaxEvents`, `MaxBytes`, `FlushInterval`, rebalance, checkpoint, and stream stop).
*   `dcp.NewBatchDcpWithLogger(cfg, batchCfg, handler, slogLogger)` — validates inputs, installs a custom `*slog.Logger`, and creates a micro-batch client.
*   `dcp.ResetCheckpoints(ctx, cfg, req)` — offline checkpoint reset helper (`clear`, `earliest`, `latest`, `offsets`). Skips dialing Couchbase on `file`/`noop` metadata when no cluster metadata lookup is required; returns `stream.ErrReadOnlyMetadata` when `metadata.readOnly` is `true`.

Struct config inputs are deep-copied via `Clone()` on construction, and `GetConfig()` also returns a cloned `*config.Dcp`.

The returned `dcp.Dcp` interface provides lifecycle and extension hooks:

```go
type Dcp interface {
	WaitUntilReady() chan struct{}
	Start()
	Close()
	Commit()
	GetClient() couchbase.Client
	GetConfig() *config.Dcp
	GetVersion() *couchbase.Version
	SetMetadata(metadata metadata.Metadata)
	SetMetricCollectors(collectors ...prometheus.Collector)
	SetEventHandler(handler models.EventHandler)
	SetSystemEventHandler(handler models.SystemEventHandler)
}
```

*   `WaitUntilReady()` returns a channel that is closed after `st.Open()` finishes, async membership subscription and pending-membership reconciliation complete, and background `HealthCheck` starts — or early when `Close()` is called.
*   `Commit()` flushes dirty acknowledged offsets immediately (useful with `checkpoint.type: manual` or before shutdown).
*   `SetMetadata(...)`, `SetMetricCollectors(...)`, `SetEventHandler(...)`, and `SetSystemEventHandler(...)` plug in custom checkpoint storage, extra Prometheus collectors (appended across calls), rebalance/stream lifecycle hooks, or cluster-deduplicated scope/collection schema event hooks. They must be called before `Start()`; calls after `Start()` or `Close()` are ignored with a warning. Passing `nil` resets to `models.DefaultEventHandler` (re-wrapped by `batchConsumer.WrapEventHandler` for `NewBatchDcp*`) or `models.DefaultSystemEventHandler`.
*   `Start()` ignores repeat calls, panics on fatal startup errors (such as missing explicitly configured scopes/collections or invalid metadata type), and blocks until interrupted by `SIGINT`/`SIGTERM`/`SIGABRT`, consecutive background `HealthCheck` failures trigger graceful shutdown, `Close()` is called, or `dcp.mode: finite` finishes draining all assigned vBuckets (or reaches `dcp.endTime`).
*   `Close()` is idempotent, cancels any in-flight `st.Open()`, blocks until shutdown finishes (`<-closedCh`), and tears down components in order: stops `HealthCheck`, calls `st.Abort()`, shuts down the HTTP `API`, closes streams (flushing auto-checkpoints unless fenced/skipped), stops `BatchConsumer` (if used), closes leader election/service discovery and `VBucketDiscovery`, waits for async EventBus handlers, calls `DcpClose()`/`Close()` on the Couchbase client, and unregisters Prometheus collectors.
*   **Distributed tracing (`tracing/`):** Register a custom tracer once before `Start()` via `tracing.RegisterRequestTracer(tracer)` (replaces `*tracing.NoopTracer`, rejects `nil`). `Start()` initializes `tracing.NewTracerComponent()`, with zero-overhead `IsNoop()` fast paths and `ListenerTracerComponent` propagation on legacy consumer events.

## Behind the Scenes

When you call `dcp.NewDcp` and then `connector.Start()`, the `Dcp Client` orchestrates startup and streaming as follows:

```mermaid
sequenceDiagram
    Participant App as Your Application
    Participant DcpClient as Dcp Client
    Participant CBCli as Couchbase Client (gocbcore)
    Participant Stream as Stream Manager
    Participant CBSrv as Couchbase Server

    App->>DcpClient: NewDcp("config.yml", listener)
    Note over DcpClient: Clones struct / expands YAML, applies defaults & validates
    DcpClient->>CBCli: Connect()
    CBCli->>CBSrv: Establish KV / Metadata connections
    CBSrv-->>CBCli: Connected
    DcpClient->>CBSrv: httpClient.Connect(), GetVersion() & GetBucketInfo() (HTTP)
    DcpClient->>CBCli: DcpConnectWithOptions(DcpConnectOptions{...})
    CBCli->>CBSrv: Establish DCP connection (flags: deleteTimes, xattrs, noValue)
    CBSrv-->>CBCli: DCP Ready
    DcpClient-->>App: Return Dcp instance

    App->>DcpClient: Start()
    Note over DcpClient: Init Tracer, CollectionRegistry, Metadata, VBucketDiscovery, LeaderElection, API & sync fence listeners
    DcpClient->>Stream: NewStream(...) & Open()
    Stream->>CBCli: OpenStreamWithFilterContext for assigned vBuckets
    CBCli->>CBSrv: DCP_STREAM_REQ
    CBSrv-->>CBCli: Stream events
    Note over DcpClient: Subscribe async membership changes, reconcile pending, start HealthCheck, close readyCh

    loop Event Stream
        CBSrv-->>CBCli: Send Event (Mutation, Deletion, Expiration)
        CBCli-->>Stream: Deliver via per-vBucket Observer
        Stream->>App: Call listener(ctx)
        App->>Stream: ctx.Ack()
        Note over Stream: Advances contiguous FIFO offset & marks dirty
    end

    App->>DcpClient: Close() (or SIGINT/SIGTERM/SIGABRT, healthCheck failure, or finite completion)
    Note over DcpClient: Stop HealthCheck, st.Abort(), shutdown API
    DcpClient->>Stream: Stop streams & flush auto-checkpoints (unless fenced)
    Note over DcpClient: Stop BatchConsumer, LeaderElection, VBucketDiscovery & bus.WaitAsync()
    DcpClient->>CBCli: DcpClose() & Close()
    CBCli->>CBSrv: Close connections
    Note over DcpClient: Unregister metric collectors
    DcpClient-->>App: Return from Start()
```

As you can see, the `Dcp Client` is the conductor of this orchestra. It coordinates:

*   A wrapper around Couchbase's low-level Go client ([Couchbase Client](04_couchbase_client__gocbcore_wrapper__.md)) to handle network communication, DCP feature negotiation, and protocol details.
*   A [Stream](05_stream_.md) manager to open, reopen, rebalance, and close per-vBucket streams.
*   A [Checkpoint](06_checkpoint_.md) system to persist acknowledged offsets so streams resume reliably after restarts.
*   A [Rollback Mitigation](07_rollback_mitigation_.md) monitor to guard against unpersisted mutations being rolled back during failovers.
*   [Membership / VBucket Discovery](09_membership___vbucket_discovery_.md) to partition vBuckets across multiple running instances.
*   An optional HTTP [API](10_api_.md) exposing health checks, Prometheus metrics, and operational controls.

## Conclusion

In this chapter, you learned that the `Dcp Client` is the main entry point for `go-dcp`. `NewDcp` loads and validates configuration and connects to Couchbase; `Start()` wires up metadata, membership, health checks, API, and vBucket streams to deliver events to your listener; and `Close()` tears everything down cleanly.

Next, let's dive into how configuration works in detail.

[Chapter 2: Configuration](02_configuration_.md)
