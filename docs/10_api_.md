# Chapter 10: API

Welcome to the final chapter of the `go-dcp` tutorial! Once your client is running, the built-in **API** (`api/api.go`) provides HTTP endpoints for health checks, Prometheus metrics, manual rebalancing, dynamic membership control, and debug inspection.

## Enabling and Configuring the API

The HTTP API is **enabled by default** (`api.disabled: false`) on port `8080`. Configure it under `api` and `metric` in `config.yml`:

```yaml
api:
  disabled: false   # Enabled by default; set true to turn off the HTTP server
  bindAddress: ""   # Optional bind IP/hostname (default "" listens on :<port>; no whitespace/control chars)
  port: 8080        # Listen port (0..65535; 0 defaults to 8080 via ApplyDefaults*); shared by (bindAddress, port)
  authToken: ""     # Optional Bearer token for operational & debug routes (redacted in logs)

metric:
  path: /metrics    # Prometheus scrape path (default: /metrics)
  labels: {}        # Optional custom constant labels merged with default `bucket` and `group` labels

debug: false        # Set true to enable /states/offset, /states/followers, /states/lag, POST /checkpoints/reset, and /debug/pprof/*
```

## Authentication (`api.authToken`)

When `api.authToken` is non-empty, `authMiddleware` requires `Authorization: Bearer <token>` (case-insensitive `"Bearer "` prefix, validated with `subtle.ConstantTimeCompare`), returning `401 Unauthorized` with `WWW-Authenticate: Bearer` on failure. Request paths are canonicalized (`path.Clean`, trailing-slash trim, lowercase) before matching:

*   **Protected routes:** `GET`/`POST /rebalance`, `PUT /membership/info`, `POST /checkpoints/reset`, `GET /states/offset`, `GET /states/followers`, `GET /states/lag`, and `/debug/pprof` / `/debug/pprof/*`.
*   **Unprotected routes:** `GET /livez`, `GET /readyz`, `GET /status`, and `GET <metric.path>` (for Kubernetes probes and Prometheus scrapers).
*   **Multi-instance rules:** Process-wide `/debug/pprof*` authorizes against **every** debug instance on the shared server (ignoring query filters). Other protected routes require matching **every** targeted instance's non-empty token; if `0` instances match the route/filter and *any* co-hosted instance configures `authToken`, unauthenticated requests still receive `401` (preventing route/instance probing).

## Endpoints

*(On a shared Fiber server, optional routes are mounted unconditionally and return `404 Not Found` when no matching debug/dynamic instance exists, or `401 Unauthorized` if auth is enabled.)*

1.  **`GET /livez`** *(recommended for Kubernetes `livenessProbe`, unauthenticated)*
    *   Purely local in-process check (`checkLiveness()`) with **no** external Couchbase network ping, avoiding cascading pod restarts during Couchbase blips or failovers.
    *   Returns `200 OK` (`OK`) while the instance is running, or `503 Service Unavailable` when shutting down, the stream is permanently closed, or `healthCheck.maxAckAge > 0` and the oldest unacked delivered event exceeds that threshold. Always available when `api.disabled` is `false` (independent of `healthCheck.disabled`).

2.  **`GET /readyz`** *(recommended for Kubernetes `readinessProbe`, unauthenticated)*
    *   Calls `checkLiveness()` first (returning `503` when shutting down, closed, or `healthCheck.maxAckAge` is exceeded), requires the DCP stream to be open (returns `503` during startup, rebalance barrier waits, checkpoint loading, and full rebalance close/reopen), atomically verifies active DCP streams match assigned vBuckets in `infinite` mode (skipped in `finite` mode), and checks Couchbase KV (`MemdService`) connectivity via a `singleflight`-deduplicated, `2s`-TTL cached ping (`PingKVWithContext`, falling back to `PingWithContext`/`Ping`; `2s` timeout, or `healthCheck.timeout` if shorter).

3.  **`GET /status`** *(backward-compatible combined status endpoint, unauthenticated)*
    *   Calls `checkLiveness()` (including `healthCheck.maxAckAge`), runs the same `singleflight`-deduplicated, `2s`-TTL cached KV-only Couchbase ping, and in `infinite` mode while the stream is open atomically verifies active DCP streams match assigned vBuckets (skipped while closed during startup/rebalances and in `finite` mode).
    *   Returns `200 OK` (`OK`) when healthy, or `503 Service Unavailable` if unhealthy (prefixed with `<instanceID>: ` when multiple instances are queried).

4.  **`GET /rebalance` & `POST /rebalance`**
    *   Triggers `stream.Rebalance()` on the active stream.
    *   Returns `200 OK` (`OK`) when triggered, `rebalance skipped, stream is not open` if the stream is closed, or `503 Service Unavailable` (`server is shutting down`) during shutdown.

5.  **`PUT /membership/info`** *(active when `dcp.group.membership.type` is `dynamic`)*
    *   Strictly decoded (`DisallowUnknownFields`, rejects trailing tokens) JSON `{"memberNumber": 1, "totalMembers": 3}`.
    *   Validates `1 <= memberNumber <= totalMembers <= 4096`; returns `400 Bad Request` on malformed/unknown-field JSON or out-of-range values.
    *   If the membership changed, publishes the update on the event bus and triggers an immediate rebalance (`rebalanceDelay` is `0s` for `dynamic` membership).

6.  **`GET /metrics`** *(path configurable via `metric.path`, unauthenticated)*
    *   Exposes Prometheus and **OpenMetrics** exposition (`EnableOpenMetrics: true`, `promhttp.ContinueOnError`, concurrent per-instance gather with panic recovery), including Go runtime and process collectors, `fiberprometheus` HTTP metrics, all `cbgo_*` metrics, and any custom collectors registered via `connector.SetMetricCollectors(...)`. Distinct `metric.path` values per co-hosted instance are reference-counted and matched case-insensitively.
    *   Every `go-dcp` instance's metrics are automatically labeled with `bucket` (`bucketName`), `group` (`dcp.group.name`), and any custom `metric.labels` (never overwriting existing variable labels).

7.  **`GET /states/offset`** *(active when `debug: true`)*
    *   Returns the current in-memory offsets (`map[uint16]*models.Offset`) for assigned vBuckets as JSON (keyed by `instanceID` when multiple instances match, or `offset could not get, stream is not open` if the stream is closed):

    ```json
    {
      "512": {
        "StartSeqNo": 12000,
        "EndSeqNo": 13000,
        "VbUUID": 9876543210,
        "SeqNo": 12345,
        "LatestSeqNo": 18446744073709551615
      }
    }
    ```

8.  **`GET /states/followers`** *(active when `debug: true`)*
    *   Returns the list of discovered followers when leader-election service discovery (`kubernetesHa` / `leaderElection.enabled: true`) is active (keyed by `instanceID` for multi-instance queries); otherwise returns `service discovery is not enabled`.

9.  **`GET /states/lag`** *(active when `debug: true`)*
    *   Returns a structured JSON `LagSnapshot` with `open`, `activeStreams`, `expectedStreams`, `totalLag`, `unackedEvents`, `oldestUnackedAgeSeconds`, and per-vBucket `vBuckets` (`vbID`, `vbUUID`, `seqNo`, `highSeqNo`, `lag`). High seqNos use a **`3s` timeout**, **`2s` TTL cache**, and `singleflight`, returning `503` on fetch failure. Multi-instance requests run concurrently and return a map keyed by `instanceID`.

10. **`POST /checkpoints/reset`** *(active when `debug: true`)*
    *   Strictly decoded (`DisallowUnknownFields`, rejects trailing tokens) JSON `{"mode": "clear"|"earliest"|"latest"|"offsets", "vBuckets": [0, 1], "allVBuckets": false, "offsets": {"0": {"seqNo": 100, "vbUUID": 12345, "startSeqNo": 0, "endSeqNo": 0}}}` with operation timeout `max(30s, checkpoint.timeout)`.
    *   Omitting `vBuckets` with `allVBuckets: false` resets the local pod's assigned vBuckets; setting `allVBuckets: true` (or explicit `vBuckets`/`offsets` owned by other pods) coordinates **cluster-wide** on `metadata.type: couchbase` via per-vBucket CAS fencing and dual reset epochs (`_connector:cbgo:<group>:reset`, polled every `2s` with `100ms` fast poll and woken on CAS fencing). Returns JSON with `mode`, `bucketUUID`, `vBuckets`, `resetEpoch`, `resetCount`, and `reopened`. Preserves untouched vBuckets on full-state `file` metadata. Returns `400 Bad Request` on invalid input or `metadata.readOnly: true`, **`409 Conflict`** if a reset is already in flight, **`501 Not Implemented`** if unsupported, and **`503 Service Unavailable`** while shutting down or on backend failure. Requires `?group=`, `?bucket=`, or `?instance=` when multiple debug instances share a server.

11. **`GET /debug/pprof/*`** *(active when `debug: true`)*
    *   Standard Go `pprof` profiling endpoints exposed via Fiber's `pprof` middleware.

## Prometheus Metrics Highlights

The `metric/collector.go` collector exposes per-vBucket and instance-level metrics, including:

*   **Event counters (per `vbId`):** `cbgo_mutation_total`, `cbgo_deletion_total`, `cbgo_expiration_total`
*   **Sequence numbers & lag (per `vbId` + total):** `cbgo_seq_no_current`, `cbgo_start_seq_no_current`, `cbgo_end_seq_no_current`, `cbgo_persist_seq_no_current`, `cbgo_lag_current`, `cbgo_total_lag_current`
*   **Agent queues & rollbacks:** `cbgo_agent_queue_current`, `cbgo_agent_queue_max` (`address`, `is_dcp`), `cbgo_stream_rollback_total`
*   **Latency, throughput & stream state:** `cbgo_process_latency_ms_current`, `cbgo_dcp_latency_ms_current`, `cbgo_process_latency_seconds` (histogram), `cbgo_dcp_latency_seconds` (histogram), `cbgo_processed_bytes_total` (`type` label), `cbgo_rebalance_current`, `cbgo_rebalancing_current`, `cbgo_rebalance_duration_ms_current`, `cbgo_active_stream_current`, `cbgo_unacked_event_current`, `cbgo_oldest_unacked_age_seconds`, `cbgo_stream_end_total` (`reason` label), `cbgo_oso_snapshot_total`, `cbgo_prefetch_queue_events_current`, `cbgo_prefetch_queue_bytes_current`, `cbgo_prefetch_queue_bytes_max`
*   **Membership & vBucket assignment:** `cbgo_total_members_current`, `cbgo_member_number_current`, `cbgo_membership_type_current` (`type` label, value `1`), `cbgo_vbucket_assignment_strategy_current` (`strategy` label, value `1`), `cbgo_vbucket_count_current`, `cbgo_assigned_vbucket_count_current`, `cbgo_vbucket_range_start_current`, `cbgo_vbucket_range_end_current`, `cbgo_membership_dead_pruned_total`, `cbgo_membership_self_reregister_total`, `cbgo_membership_error_total` (`op` label)
*   **Checkpointing:** `cbgo_offset_write_current`, `cbgo_offset_write_latency_ms_current`, `cbgo_checkpoint_save_total` (`status` label), `cbgo_checkpoint_corrupted_reset_total`
*   **Collections & scopes:** `cbgo_collection_event_total` (`type` label), `cbgo_collection_manifest_uid_current`, `cbgo_active_collection_count_current`

See the complete metric reference in the [README](../README.md#exposed-metrics), a multi-instance shared `/metrics` example in [`examples/multi`](../examples/multi), and a ready-to-run Prometheus + Grafana stack in [`examples/grafana`](../examples/grafana).

## Exposing metrics through an existing server

In embedded applications, set `cfg.API.Disabled = true` and assign your
application's Prometheus registerer to `cfg.Metric.Registerer` before creating
the DCP instance:

```go
cfg.API.Disabled = true
cfg.Metric.Registerer = prometheus.DefaultRegisterer
```

The application's handler, for example `promhttp.Handler()` for the default
registry, then serves both application and DCP metrics. Collectors passed through
`SetMetricCollectors` are registered there too. go-dcp unregisters its own
collectors when it closes. The registerer is a Go-only option and is ignored in
YAML. Use `prometheus.WrapRegistererWith` to attach labels in this mode;
the built-in server's automatic instance labels do not apply. If multiple
instances share the same registry, use distinct label values for each instance.

## How the API Works Internally

The API is built on [Fiber v2](https://gofiber.io/) with production defaults (`ReadTimeout: 10s`, `WriteTimeout: 10s`, `IdleTimeout: 30s`, `BodyLimit: 1MB`, `recover` panic-recovery middleware, and graceful shutdown with a 5s timeout).

Multiple `go-dcp` instances running inside the same Go process with the same **`(api.bindAddress, api.port)`** automatically share a single reference-counted Fiber server and composite Prometheus gatherer (`api/shared_server.go`; calling `api.NewAPI` directly with `port <= 0` creates an unshared server, while `dcp.New*` defaults `0` → `8080`). Each instance keeps its own isolated `prometheus.Registry` wrapped with its distinguishing labels (`bucket`, `group`, custom `metric.labels`, and an automatic `dcp_instance` fallback if two instances still collide — excluding built-in variable labels from duplicate fingerprinting), while Go runtime, process, and HTTP server metrics are registered once on the shared base registry. When one instance shuts down, only its collectors and endpoints are detached; the shared HTTP server stays up until the last instance shuts down. Multi-instance operational endpoints (`/livez`, `/readyz`, `/status`, `/rebalance`, `/states/offset`, `/states/followers`, `/states/lag`, `/checkpoints/reset`, `/membership/info`) accept optional `?group=`, `?bucket=`, and `?instance=` query parameters (`instanceID` is `bucket/group`, `group`, `bucket`, or `default`, with `#2`/`#3` collision suffixes; unmatched filters return `404`). Multi-instance `/status` and `/readyz` checks execute concurrently across matched instances.

```mermaid
sequenceDiagram
    Participant Client as Caller / Probe / Prometheus
    Participant API as API Component (Fiber)
    Participant CBCli as Couchbase Client
    Participant Stream as Stream Manager
    Participant Metrics as Metric Collector

    alt GET /livez
        Client->>API: GET /livez
        API->>API: checkLiveness() (shutdown, closed, maxAckAge)
        API-->>Client: 200 OK / 503
    else GET /readyz or GET /status
        Client->>API: GET /readyz or GET /status
        API->>API: checkLiveness() (+ checkActiveStreams on /readyz)
        API->>CBCli: PingKVWithContext() (singleflight + 2s TTL cache)
        CBCli-->>API: OK or error
        API-->>Client: 200 OK / 503 unhealthy
    else GET /metrics
        Client->>API: GET /metrics
        API->>Metrics: Concurrent Collect() with panic recovery
        Metrics->>Stream: GetObservers(), GetOffsets(), GetMetric(), GetCheckpointMetric(), GetCollectionMetric()
        Metrics->>CBCli: GetAgentQueues(), GetMetric(), GetVBucketSeqNosWithContext(true) (3s timeout, 2s cache, singleflight)
        Metrics-->>API: Prometheus / OpenMetrics exposition
        API-->>Client: 200 OK (text/plain or application/openmetrics-text)
    end
```

## Conclusion

The built-in HTTP **API** gives you zero-boilerplate operational visibility (health probes, Prometheus/OpenMetrics metrics, lag inspection, profiling, offset/follower inspection), optional Bearer authentication (`api.authToken`), and runtime control (`GET`/`POST /rebalance`, `POST /checkpoints/reset`, `PUT /membership/info`) out of the box.

This concludes the `go-dcp` tutorial. For full configuration tables, examples, and testing instructions, see the project [README](../README.md).
