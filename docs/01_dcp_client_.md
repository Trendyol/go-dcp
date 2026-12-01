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

`go-dcp` provides five constructors:

*   `dcp.NewDcp(cfg, listener)` — accepts a YAML file path (`string`), `*config.Dcp`, or `config.Dcp` and a `models.Listener` function.
*   `dcp.NewDcpWithLogger(cfg, listener, slogLogger)` — installs a custom standard library `*slog.Logger` (also bridging `gocbcore` logs) before creating the client.
*   `dcp.NewExtendedDcp(cfg, consumer)` — accepts a full `models.Consumer` implementation (`ConsumeEvent` + `TrackOffset`).
*   `dcp.NewTypedDcp(cfg, typedConsumer)` — zero-allocation fast path accepting `models.TypedConsumer` (`OnMutation`, `OnDeletion`, `OnExpiration` with value-embedded events, zero-alloc `ForEachXattr`, and optional `models.AcknowledgerAware` / `models.OffsetTracker`).
*   `dcp.NewTypedDcpWithLogger(cfg, typedConsumer, slogLogger)` — combines `NewTypedDcp` with a custom standard library `*slog.Logger`.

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

*   `WaitUntilReady()` returns a channel that is closed once metadata, membership, API, health checks, and initial stream opening have started.
*   `Commit()` flushes dirty acknowledged offsets immediately (useful with `checkpoint.type: manual` or before shutdown).
*   `SetMetadata(...)`, `SetMetricCollectors(...)`, `SetEventHandler(...)`, and `SetSystemEventHandler(...)` let you plug in custom checkpoint storage, extra Prometheus collectors, rebalance/stream lifecycle hooks, or cluster-deduplicated scope/collection schema event hooks before calling `Start()`.
*   `Start()` blocks until interrupted by `SIGINT`/`SIGTERM`, explicitly stopped via `Close()`, or automatically completed when `dcp.mode: finite` finishes draining all assigned vBuckets (or reaches `dcp.endTime`).
*   `Close()` is idempotent and cleanly shuts down streams and flushes checkpoints before closing membership/leader election, stopping rollback mitigation/healthcheck/API, and closing Couchbase connections.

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
    Note over DcpClient: Loads YAML / struct, applies defaults & validates
    DcpClient->>CBCli: Connect()
    CBCli->>CBSrv: Establish KV / Metadata connections
    CBSrv-->>CBCli: Connected
    DcpClient->>CBSrv: Fetch cluster version & bucket info (HTTP)
    DcpClient->>CBCli: DcpConnectWithOptions(expiryOpcode, changeStreams, osoBackfill)
    CBCli->>CBSrv: Establish DCP connection (flags: deleteTimes, xattrs, noValue)
    CBSrv-->>CBCli: DCP Ready
    DcpClient-->>App: Return Dcp instance

    App->>DcpClient: Start()
    Note over DcpClient: Init Metadata, Membership/VBucketDiscovery, HealthCheck, API
    DcpClient->>Stream: NewStream(...) & Open()
    Stream->>CBCli: OpenStream for assigned vBuckets
    CBCli->>CBSrv: DCP_ADD_STREAM
    CBSrv-->>CBCli: Stream events

    loop Event Stream
        CBSrv-->>CBCli: Send Event (Mutation, Deletion, Expiration)
        CBCli-->>Stream: Deliver via per-vBucket Observer
        Stream->>App: Call listener(ctx)
        App->>Stream: ctx.Ack()
        Note over Stream: Marks vBucket offset dirty for checkpointing
    end

    App->>DcpClient: Close() (or SIGINT/SIGTERM, or finite completion)
    DcpClient->>Stream: Close Streams & flush checkpoints
    DcpClient->>CBCli: DcpClose() & Close()
    CBCli->>CBSrv: Close connections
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
