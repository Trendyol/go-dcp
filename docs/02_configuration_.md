# Chapter 2: Configuration

In the [previous chapter](01_dcp_client_.md), we introduced the **Dcp Client** as the central orchestrator for `go-dcp`.

The **Configuration** (`config.Dcp`) is the blueprint that tells the `Dcp Client`:

*   **Where** the Couchbase cluster lives and how to authenticate (`hosts`, `username`, `password`, `secureConnection`, `rootCAPath`).
*   **Which** data to consume (`bucketName`, `scopeName`, `collectionNames`).
*   **How** to stream (`dcp.mode`, `dcp.bufferSize`, `dcp.config.priority`, `dcp.config.disableChangeStreams`, `dcp.listener.skipUntil`).
*   **How** to persist progress (`checkpoint.*`, `metadata.*`).
*   **How** multiple instances divide vBuckets (`dcp.group.*`, `leaderElection.*`).
*   **How** to handle reliability, health, monitoring, and logs (`rollbackMitigation.*`, `healthCheck.*`, `api.*`, `metric.*`, `logging.*`, `debug`).

## Providing Configuration

All `go-dcp` constructors — `dcp.NewDcp`, `dcp.NewDcpWithLogger`, `dcp.NewExtendedDcp`, `dcp.NewTypedDcp`, and `dcp.NewTypedDcpWithLogger` — accept `cfg any` in any of three forms:

1.  **YAML File Path (`string`):** e.g. `dcp.NewDcp("config.yml", listener)`. Supports `${ENV_VAR}` placeholder substitution inside YAML scalar values.
2.  **Go Struct (`*config.Dcp` or `config.Dcp`):** e.g. `dcp.NewDcp(cfg, listener)` — useful when building config programmatically.
3.  **Environment Variable Overrides:** Specific `GO_DCP__*` variables override membership member counts on top of the file or struct.

## Configuration Overview

| Area                    | Key Config Paths                                                                                       |
| :---------------------- | :----------------------------------------------------------------------------------------------------- |
| **Connection**          | `hosts`, `username`, `password`, `connectionTimeout`, `connectionBufferSize`, `maxQueueSize`, `maxIdemponentCallAttempts`, `secureConnection`, `rootCAPath` |
| **Data Filtering**      | `bucketName`, `scopeName`, `collectionNames`, `dcp.listener.skipUntil`                                 |
| **DCP Stream Settings** | `dcp.mode` (`infinite`/`finite`), `dcp.endTime`, `dcp.bufferSize`, `dcp.prefetch.*` (`enabled`, `bufferSize`, `workers`), `dcp.connectionBufferSize`, `dcp.connectionTimeout`, `dcp.maxQueueSize`, `dcp.config.priority` (`low`/`medium`/`high`), `dcp.config.disableChangeStreams`, `dcp.config.includeXattrs`, `dcp.config.noValue`, `dcp.config.disableCompression`, `dcp.config.enableOSOBackfill` |
| **Checkpointing**       | `checkpoint.type` (`auto`/`manual`), `checkpoint.autoReset` (`earliest`/`latest`/`timestamp`/`offsets`), `checkpoint.startTime`, `checkpoint.initialOffsets`, `checkpoint.interval`, `checkpoint.timeout`, `checkpoint.rollbackToZeroWhenCorrupted` |
| **Metadata Storage**    | `metadata.type` (`couchbase`/`file`/`noop`), `metadata.readOnly`, `metadata.config` (incl. `maxConcurrency`) |
| **Membership / Group**  | `dcp.group.name`, `dcp.group.membership.type`, `assignmentStrategy` (`consistent`/`range`), `memberNumber`, `totalMembers`, `rebalanceDelay`, `config`, `leaderElection.*` (incl. `rpc.tls.*`) |
| **Rollback Mitigation** | `rollbackMitigation.disabled`, `rollbackMitigation.interval`, `rollbackMitigation.configWatchInterval` |
| **Health Checks**       | `healthCheck.disabled`, `healthCheck.interval`, `healthCheck.timeout`                                  |
| **API & Metrics**       | `api.disabled`, `api.port`, `metric.path`, `metric.labels`, `debug`                                    |
| **Logging**             | `logging.level` (`trace`, `debug`, `info`, `warn`, `error`)                                            |

See the full configuration table and defaults in the [README](../README.md#configuration).

## Using a Configuration File (YAML)

Here is a minimal `config.yml`:

```yaml
# examples/simple/config.yml
hosts:
  - localhost:8091
maxIdemponentCallAttempts: 1
username: user
password: ${COUCHBASE_PASSWORD} # Expanded from environment if set
bucketName: dcp-test
logging:
  level: info
dcp:
  group:
    name: groupName
```

Pass the file path directly to `dcp.NewDcp`:

```go
connector, err := dcp.NewDcp("config.yml", listener)
if err != nil {
	panic(err)
}
defer connector.Close()
connector.Start()
```

When loading from YAML, `go-dcp` expands `${ENV_VAR}` placeholders in scalar YAML nodes before decoding into `config.Dcp`. Unquoted simple scalars (such as integers, booleans, or durations) still decode into their typed Go fields, while quoted values, null literals, or multiline values are safely preserved as strings.

## Using a Go Struct

You pass a `*config.Dcp` (or `config.Dcp`) directly to the same `dcp.NewDcp` (or `dcp.NewExtendedDcp`) constructor:

```go
package main

import (
	"time"

	"github.com/Trendyol/go-dcp"
	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/models"
)

func listener(ctx *models.ListenerContext) {
	switch event := ctx.Event.(type) {
	case models.DcpMutation:
		logger.Log.Info("mutation", "id", string(event.Key))
	case models.DcpDeletion:
		logger.Log.Info("deletion", "id", string(event.Key))
	case models.DcpExpiration:
		logger.Log.Info("expiration", "id", string(event.Key))
	}
	ctx.Ack()
}

func main() {
	cfg := &config.Dcp{
		Hosts:      []string{"localhost:8091"},
		Username:   "user",
		Password:   "123456",
		BucketName: "dcp-test",
		Logging: config.Logging{
			Level: logger.INFO,
		},
		Dcp: config.ExternalDcp{
			Mode: config.DcpModeInfinite,
			Group: config.DCPGroup{
				Name: "myGoStructGroup",
			},
			ConnectionTimeout: time.Minute,
		},
		Checkpoint: config.Checkpoint{
			Type:     "auto",
			Interval: time.Minute,
		},
	}

	connector, err := dcp.NewDcp(cfg, listener)
	if err != nil {
		panic(err)
	}

	defer connector.Close()
	connector.Start()
}
```

## Environment Variables

`go-dcp` supports environment variables in three specific ways:

1.  **Direct membership overrides (always overwrite file/struct values):**
    *   `GO_DCP__DCP_GROUP_MEMBERSHIP_MEMBERNUMBER` — overrides `dcp.group.membership.memberNumber`
    *   `GO_DCP__DCP_GROUP_MEMBERSHIP_TOTALMEMBERS` — overrides `dcp.group.membership.totalMembers`
2.  **YAML `${ENV_VAR}` expansion:** Any scalar in a YAML config file can reference environment variables via `${VAR_NAME}`.
3.  **Kubernetes identity variables:** `POD_NAME` (read by `kubernetesStatefulSet` and `kubernetesHa`) and `POD_NAMESPACE` (read by `kubernetesHa`).

## Defaults, Validation, and Secret Redaction

Inside `dcp.NewDcp` / `dcp.NewExtendedDcp`, configuration goes through a strict initialization pipeline:

```mermaid
sequenceDiagram
    Participant App as Your Application
    Participant DcpClient as Dcp Client
    Participant Config as config.Dcp
    Participant Env as Environment

    alt YAML file path
        App->>DcpClient: NewDcp("config.yml", listener)
        DcpClient->>Env: Expand ${ENV_VAR} in YAML scalar nodes
        DcpClient->>Config: Decode YAML into config.Dcp
    else Go struct
        App->>DcpClient: NewDcp(cfgStruct, listener)
    end

    DcpClient->>Config: ApplyDefaults()
    Config->>Env: Check GO_DCP__DCP_GROUP_MEMBERSHIP_* overrides
    DcpClient->>Config: Validate()
    Note over DcpClient: Checks memberNumber, totalMembers (1..4096), API & RPC ports (0..65535)
    Note over DcpClient: Logs effective config with passwords, host credentials & secret keys masked (*****)
    DcpClient-->>App: Connects to Couchbase and returns Dcp instance
```

Key behaviors to note:

*   **Defaults (`ApplyDefaults`):** Missing fields receive safe defaults — e.g. `connectionBufferSize: 512kb`, `metadata.type: couchbase` (`maxConcurrency: 64`, `connectionBufferSize: 512kb`), `dcp.group.membership.type: couchbase`, `dcp.group.membership.assignmentStrategy: consistent`, `dcp.group.membership.rebalanceDelay: 5s`, `api.disabled: false` (port `8080`), `rollbackMitigation.disabled: false` (`interval: 1s`, `configWatchInterval: 10s`), `checkpoint.type: auto` (`interval: 1m`, `autoReset: earliest`), `dcp.bufferSize: 4mb`, `dcp.connectionBufferSize: 1mb`, `dcp.config.priority: low`, `logging.level: info`.
*   **Validation (`Validate`):** Returns an error before connecting if `totalMembers` is outside `1..4096`, `memberNumber` is outside `1..totalMembers`, `assignmentStrategy` is invalid, `checkpoint.autoReset` / `startTime` / `initialOffsets` or `dcp.endTime` bounds are invalid, `dcp.prefetch.*` / `leaderElection.rpc.tls.*` / `metric.labels` are misconfigured, or `api.port` / `leaderElection.rpc.port` is outside `0..65535`.
*   **Safe logging:** When printing the active configuration at startup, `go-dcp` masks `password`, any credentials embedded in `hosts` URLs, and sensitive keys (`password`, `secret`, `token`, `apiKey`, `credential`, `private_key`, `auth`, etc.) inside `metadata.config`, `dcp.group.membership.config`, and `leaderElection.config`.
*   **Custom logging:** `go-dcp` uses Go's standard library `log/slog`. If you install a custom `*slog.Logger` with `dcp.NewDcpWithLogger`, `dcp.NewTypedDcpWithLogger`, or `logger.Set`, `logging.level` will not overwrite your logger.

## Conclusion

In this chapter, you learned how `go-dcp` loads configuration from YAML files (with `${ENV_VAR}` expansion) or Go structs via `dcp.NewDcp` / `dcp.NewExtendedDcp`, applies defaults and `GO_DCP__*` membership overrides, validates bounds, and redacts secrets when logging.

Next, let's look at how your application processes incoming DCP events using the **Consumer / Listener**.

[Chapter 3: Consumer / Listener](03_consumer___listener_.md)
