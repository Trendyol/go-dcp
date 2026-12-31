# Chapter 2: Configuration

In the [previous chapter](01_dcp_client_.md), we introduced the **Dcp Client** as the central orchestrator for `go-dcp`.

The **Configuration** (`config.Dcp`) is the blueprint that tells the `Dcp Client`:

*   **Where** the Couchbase cluster lives and how to authenticate (`hosts`, `username`, `password`, `secureConnection`, `rootCAPath`).
*   **Which** data to consume (`bucketName`, `scopeName`, `collectionNames`, or multi-scope `scopes`).
*   **How** to stream (`dcp.mode`, `dcp.endTime`, `dcp.bufferSize`, `dcp.prefetch.*`, `dcp.config.*`, `dcp.listener.skipUntil`).
*   **How** to persist progress (`checkpoint.*`, `metadata.*`).
*   **How** multiple instances divide vBuckets (`dcp.group.*`, `leaderElection.*`).
*   **How** to handle reliability, health, monitoring, and logs (`rollbackMitigation.*`, `healthCheck.*`, `api.*`, `metric.*`, `logging.*`, `debug`).

## Providing Configuration

All `go-dcp` constructors — `dcp.NewDcp`, `dcp.NewDcpWithLogger`, `dcp.NewExtendedDcp`, `dcp.NewTypedDcp`, `dcp.NewTypedDcpWithLogger`, `dcp.NewBatchDcp`, and `dcp.NewBatchDcpWithLogger` (as well as `dcp.ResetCheckpoints`) — accept `cfg any` in any of three forms:

1.  **YAML File Path (`string`):** e.g. `dcp.NewDcp("config.yml", listener)`. Supports `${ENV_VAR}` placeholder substitution inside YAML scalar values.
2.  **Go Struct (`*config.Dcp` or `config.Dcp`):** e.g. `dcp.NewDcp(cfg, listener)` — useful when building config programmatically.
3.  **Environment Variable Overrides:** Specific `GO_DCP__*` variables override membership member counts on top of the file or struct.

## Configuration Overview

| Area                    | Key Config Paths                                                                                       |
| :---------------------- | :----------------------------------------------------------------------------------------------------- |
| **Connection**          | `hosts`, `username`, `password`, `connectionTimeout`, `connectionBufferSize`, `maxQueueSize`, `maxIdemponentCallAttempts`, `secureConnection`, `rootCAPath` |
| **Data Filtering**      | `bucketName`, `scopeName`, `collectionNames`, `scopes` (`[]ScopeFilter`: `name`, `collections`), `dcp.listener.skipUntil` |
| **DCP Stream Settings** | `dcp.mode` (`infinite`/`finite`), `dcp.endTime`, `dcp.bufferSize`, `dcp.prefetch.*` (`enabled`, `bufferSize`, `workers`), `dcp.connectionBufferSize`, `dcp.connectionTimeout`, `dcp.maxQueueSize`, `dcp.config.priority` (`low`/`medium`/`high`), `dcp.config.disableChangeStreams`, `dcp.config.includeXattrs`, `dcp.config.noValue`, `dcp.config.disableCompression`, `dcp.config.enableOSOBackfill` |
| **Checkpointing**       | `checkpoint.type` (`auto`/`manual`), `checkpoint.autoReset` (`earliest`/`latest`/`timestamp`/`offsets`), `checkpoint.startTime`, `checkpoint.initialOffsets` (`CheckpointOffset`: `vbUUID`, `seqNo`, `startSeqNo`, `endSeqNo`), `checkpoint.interval`, `checkpoint.timeout`, `checkpoint.rollbackToZeroWhenCorrupted` |
| **Metadata Storage**    | `metadata.type` (`couchbase`/`file`/`noop`), `metadata.readOnly`, `metadata.config` (`couchbase`: `hosts`, `username`, `password`, `bucket`, `scope`, `collection`, `maxQueueSize`, `maxConcurrency`, `connectionBufferSize`, `connectionTimeout`, `secureConnection`, `rootCAPath`; `file`: `fileName`) |
| **Membership / Group**  | `dcp.group.name`, `dcp.group.membership.*` (`type`, `assignmentStrategy`, `memberNumber`, `totalMembers`, `rebalanceDelay`, `config`: `expirySeconds`, `heartbeatInterval`, `heartbeatToleranceDuration`, `monitorInterval`, `watchInterval`, `timeout`), `leaderElection.*` (`enabled`, `type`, `config`: `leaseLockName`, `leaseLockNamespace`, `leaseDuration`, `renewDeadline`, `retryPeriod`, `rpc.port`, `rpc.tls.*`: `enabled`, `certPath`, `keyPath`, `caPath`, `serverName`, `clientAuth`, `insecureSkipVerify`) |
| **Rollback Mitigation** | `rollbackMitigation.disabled`, `rollbackMitigation.interval`, `rollbackMitigation.configWatchInterval` |
| **Health Checks**       | `healthCheck.disabled`, `healthCheck.interval`, `healthCheck.timeout`, `healthCheck.maxAckAge`         |
| **API & Metrics**       | `api.disabled`, `api.bindAddress`, `api.port`, `api.authToken`, `metric.path`, `metric.labels`, `debug` |
| **Logging**             | `logging.level` (`trace`, `debug`, `info`, `warn`/`warning`, `error`)                                  |

See the full configuration table and defaults in the [README](../README.md#configuration).

## Using a Configuration File (YAML)

Here is a minimal `config.yml`:

```yaml
# config.yml (adapted from examples/simple/config.yml using an env placeholder for password)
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

When loading from YAML, `go-dcp` expands `${ENV_VAR}` placeholders in scalar YAML nodes when the variable is set (`os.LookupEnv`; unset placeholders remain verbatim). Unquoted simple scalars (such as integers, booleans, or durations) still decode into their typed Go fields, while quoted values, null literals (`~`, `null`, `Null`, `NULL`), and values containing `\n`, `\r`, or `#` are safely forced to `!!str`.

## Using a Go Struct

You pass a `*config.Dcp` (or `config.Dcp`) directly to any `dcp.New*` constructor (such as `dcp.NewDcp`, `dcp.NewExtendedDcp`, `dcp.NewTypedDcp`, or `dcp.NewBatchDcp`):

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

`go-dcp` supports environment variables in four specific ways:

1.  **Direct membership overrides (always overwrite file/struct values):**
    *   `GO_DCP__DCP_GROUP_MEMBERSHIP_MEMBERNUMBER` — overrides `dcp.group.membership.memberNumber`
    *   `GO_DCP__DCP_GROUP_MEMBERSHIP_TOTALMEMBERS` — overrides `dcp.group.membership.totalMembers`
    *   Non-integer values return an error from `ApplyDefaultsWithoutLoggingErr()` (used by constructors) and panic in `ApplyDefaults()` / `ApplyDefaultsWithoutLogging()`.
2.  **YAML `${ENV_VAR}` expansion:** Any scalar in a YAML config file can reference set environment variables via `${VAR_NAME}` (`os.LookupEnv`).
3.  **CA path expansion:** `rootCAPath` expands environment variables via `os.ExpandEnv` for both YAML and Go struct configs.
4.  **Kubernetes identity variables:** `POD_NAME` (read by `kubernetesStatefulSet` and `kubernetesHa`), `POD_NAMESPACE` (read by `kubernetesHa`, falling back to the service account namespace then `"default"`), and `POD_IP` (read by `kubernetesHa` first to avoid a Kubernetes Pod `GET` call).

## Defaults, Validation, and Secret Redaction

Inside `go-dcp` constructors and `dcp.ResetCheckpoints`, configuration goes through a strict initialization pipeline:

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
        DcpClient->>Config: Clone()
    end

    DcpClient->>Config: ApplyDefaultsWithoutLoggingErr()
    Config->>Env: Check GO_DCP__DCP_GROUP_MEMBERSHIP_* overrides
    DcpClient->>Config: Validate()
    DcpClient->>Config: ApplyLogging()
    Note over DcpClient: Logs effective config with password, api.authToken, URL credentials & secret keys masked (*****)
    DcpClient-->>App: Connects to Couchbase and returns Dcp instance
```

Key behaviors to note:

*   **Defaults (`ApplyDefaultsWithoutLoggingErr` / `ApplyDefaults` / `ApplyDefaultsWithoutLogging`):** Missing fields receive safe defaults — e.g. `scopeName: _default`, `collectionNames: [_default]` (`["*"]` when `scopeName: "*"`, skipped when `scopes` is set), `connectionBufferSize: 512kb`, `connectionTimeout: 1m`, `maxQueueSize: 2048`, `maxIdemponentCallAttempts: 1` (applied by `NewHTTPClient`), `metadata.type: couchbase` (`scope: _default`, `collection: _default`, `maxQueueSize: 2048`, `maxConcurrency: 64`, `connectionBufferSize: 512kb`, `connectionTimeout: 1m`), `dcp.group.membership.type: couchbase` (`assignmentStrategy: range`, `memberNumber: 1`, `totalMembers: 1`, `rebalanceDelay: 5s`, `expirySeconds: 120`, `heartbeatInterval: 5s`, `heartbeatToleranceDuration: 15s`, `monitorInterval: 10s`, `watchInterval: 1s`, `timeout: 10s`), `leaderElection.type: kubernetes` (`rpc.port: 8081`, `leaseDuration: 8s`, `renewDeadline: 5s`, `retryPeriod: 1s`), `api.disabled: false` (`port: 8080`), `metric.path: /metrics`, `rollbackMitigation.disabled: false` (`interval: 1s`, `configWatchInterval: 10s`), `checkpoint.type: auto` (`interval: 1m`, `timeout: 1m`, `autoReset: earliest`), `dcp.bufferSize: 4mb`, `dcp.connectionBufferSize: 1mb`, `dcp.connectionTimeout: 1m`, `dcp.maxQueueSize: 2048`, `dcp.prefetch.bufferSize` (inherits `dcp.bufferSize` when enabled), and `dcp.prefetch.workers` (`DefaultPrefetchWorkers()` = `GOMAXPROCS` clamped to `1..1024`). Empty `dcp.mode` behaves as `infinite` (`IsDcpModeFinite()`), empty `dcp.config.priority` resolves to `low` (`GetDcpAgentPriority()`), and `ApplyLogging()` sets `logging.level: info` only when no custom logger or prior `logger.InitDefaultLogger` level is installed. Helper methods `EffectiveAssignmentStrategy()` and `HasMultiScopes()` expose resolved filter/partition settings.
*   **Validation (`Validate`):** Returns an error before connecting on:
    *   Bounds & caps: `totalMembers` outside `1..4096` (`MaxTotalMembers`), `memberNumber` outside `1..totalMembers`, `dcp.prefetch.workers` outside `0..1024` (`MaxPrefetchWorkers`), buffer sizes `<= 0` or `> 1 GiB` (`connectionBufferSize`, `dcp.bufferSize`, `dcp.connectionBufferSize`, and enabled `dcp.prefetch.bufferSize`; `metadata.config.connectionBufferSize` checks `> 0`), `api.port` / `leaderElection.rpc.port` outside `0..65535`, `healthCheck.maxAckAge < 0`, or `heartbeatInterval + heartbeatToleranceDuration` `int64` overflow.
    *   Cross-field compatibility: `kubernetesHa` requires `leaderElection.enabled: true`; `leaderElection.enabled: true` forbids `membership.type: couchbase`; `dynamic` requires `api.disabled: false`; `api.port` (when `> 0`) must differ from `leaderElection.rpc.port` when both are enabled.
    *   Enums & required keys: `dcp.mode`, `checkpoint.type`, `checkpoint.autoReset` (`timestamp` requires `startTime`; `offsets` requires non-empty valid `initialOffsets`), `metadata.type` (`file` requires `metadata.config.fileName`), `dcp.group.membership.type`, `assignmentStrategy`, `leaderElection.type` (`kubernetes`), and `logging.level`.
    *   `dcp.endTime`: must be non-zero, only in `dcp.mode: finite`, and `>= checkpoint.startTime` and `>= dcp.listener.skipUntil`.
    *   `leaderElection.config` & TLS: non-empty `leaseLockName`/`leaseLockNamespace`, positive durations with `leaseDuration < math.MaxInt32 * time.Second`, `leaseDuration > renewDeadline + retryPeriod`, `renewDeadline > 1.2 * retryPeriod`; `certPath` and `keyPath` required when `rpc.tls.enabled: true`, `caPath` required when `clientAuth: true`.
    *   HTTP/Metrics/Filtering: `api.bindAddress` rejects whitespace/control chars; `metric.path` rejects `:*+?#`, whitespace, and reserved API routes; `metric.labels` validates Prometheus label syntax, UTF-8 values, and rejects `__*`, `le`, `quantile`; `bucketName`/`dcp.group.name` must be valid UTF-8; `scopes` is mutually exclusive with `scopeName`/`collectionNames`, requires unique non-empty scope/collection names, and forbids mixing `"*"` scope with explicit scopes or collections.
*   **Safe logging & redaction helpers:** Startup logs, `(Dcp).LogValue()`/`String()` (exposing `apiAuthEnabled`), and `(CouchbaseMetadata).LogValue()`/`String()` automatically mask `password`, `api.authToken`, credentials/tokens in `hosts` URLs (`config.SanitizeURLCredentials` — handling unencoded `/`/`?`/`#` in passwords, sensitive query/fragment keys including percent-encoded keys/values, `ns_server://`, and raw/encoded embedded URLs up to depth `4`), comma-delimited `metadata.config.hosts` lists (`config.SanitizeHostListString`), and sensitive config map keys (`config.IsSensitiveKey`: `password`, `passwd`, `pwd`, `passphrase`, `secret`, `token`, `authtoken`, `apikey`, `api_key`, `api-key`, `credential`, `private_key`, `privatekey`, `private-key`, `auth`, plus any map value containing `://` with `@`, `?`, or `#`).
*   **Custom logging:** `go-dcp` uses Go's standard library `log/slog`. If you install a custom `*slog.Logger` with `dcp.NewDcpWithLogger`, `dcp.NewTypedDcpWithLogger`, `dcp.NewBatchDcpWithLogger`, or `logger.Set`, `logging.level` will not overwrite your logger.

## Batch mapping

`dcp.batch.parallel.enabled` defaults to false. When enabled, `dcp.batch.parallel.workers`
accepts 0 (automatic, based on GOMAXPROCS) through 1024. One selects sequential execution.
`models.BatchConfig.Workers` overrides these settings when positive. Direct `NewBatchConsumer`
users configure `Workers` explicitly. Prefetch and sink request concurrency are independent.

## Conclusion

In this chapter, you learned how `go-dcp` loads configuration from YAML files (with `${ENV_VAR}` expansion) or Go structs across all `dcp.New*` constructors and `dcp.ResetCheckpoints`, clones struct configs, applies defaults and `GO_DCP__*` membership overrides, validates bounds and cross-field rules, and redacts secrets when logging.

Next, let's look at how your application processes incoming DCP events using the **Consumer / Listener**.

[Chapter 3: Consumer / Listener](03_consumer___listener_.md)
