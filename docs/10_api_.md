# Chapter 10: API

Welcome to the final chapter of the `go-dcp` tutorial! Once your client is running, the built-in **API** (`api/api.go`) provides HTTP endpoints for health checks, Prometheus metrics, manual rebalancing, dynamic membership control, and debug inspection.

## Enabling and Configuring the API

The HTTP API is **enabled by default** (`api.disabled: false`) on port `8080`. Configure it under `api` and `metric` in `config.yml`:

```yaml
api:
  disabled: false # Enabled by default; set true to turn off the HTTP server
  port: 8080      # Listen port (0..65535, default: 8080); instances on the same port share one HTTP server

metric:
  path: /metrics  # Prometheus scrape path (default: /metrics)
  labels: {}      # Optional custom constant labels merged with default `bucket` and `group` labels

debug: false      # Set true to expose /states/offset, /states/followers, and /debug/pprof/*
```

## Endpoints

1.  **`GET /livez`** *(recommended for Kubernetes `livenessProbe`)*
    *   Purely local in-process check with **no** external Couchbase network ping, avoiding cascading pod restarts during Couchbase blips or failovers.
    *   Returns `200 OK` (`OK`) while the instance is running, or `503 Service Unavailable` when shutting down, the stream is permanently closed, or `healthCheck.maxAckAge > 0` and the oldest unacked delivered event exceeds that threshold. Always registered when `api.disabled` is `false` (independent of `healthCheck.disabled`).

2.  **`GET /readyz`** *(recommended for Kubernetes `readinessProbe`)*
    *   Requires the DCP stream to be open (returns `503` during initial startup, rebalance barrier waits, checkpoint loading, and full rebalance close/reopen), atomically verifies active DCP streams match assigned vBuckets in `infinite` mode (skipped in `finite` mode where streams complete naturally), and checks Couchbase KV (`MemdService`) connectivity via a `singleflight`-deduplicated, `2s`-TTL cached ping (`2s` timeout, or `healthCheck.timeout` if shorter).
    *   Always registered when `api.disabled` is `false` (independent of `healthCheck.disabled`).

3.  **`GET /status`** *(backward-compatible combined status endpoint)*
    *   Runs the same `singleflight`-deduplicated, `2s`-TTL cached KV-only Couchbase ping (`PingKVWithContext`) and, in `infinite` mode while the stream is open, atomically verifies active DCP streams match assigned vBuckets (skipped while closed during startup/rebalances and in `finite` mode).
    *   Returns `200 OK` with body `OK` when healthy, or `503 Service Unavailable` if shutting down, permanently closed, KV ping fails (`unhealthy`), or fewer than the assigned vBucket streams are active. Always registered when `api.disabled` is `false` (independent of `healthCheck.disabled`).

4.  **`GET /rebalance`**
    *   Triggers `stream.Rebalance()` on the active stream.
    *   Returns `200 OK` (`OK`) when triggered, or `rebalance skipped, stream is not open` if the stream is not currently open.

5.  **`PUT /membership/info`** *(registered only when `dcp.group.membership.type` is `dynamic`)*
    *   Accepts JSON `{"memberNumber": 1, "totalMembers": 3}`.
    *   Validates `1 <= memberNumber <= totalMembers <= 4096`; returns `400 Bad Request` on malformed JSON or out-of-range values.
    *   If the membership changed, publishes the update on the event bus and triggers an immediate rebalance (`rebalanceDelay` is `0s` for `dynamic` membership).

6.  **`GET /metrics`** *(path configurable via `metric.path`)*
    *   Exposes Prometheus metrics in standard exposition format (Go runtime and process collectors, HTTP metrics, all `cbgo_*` metrics, and any custom collectors registered via `connector.SetMetricCollectors(...)`).
    *   Every `go-dcp` instance's metrics are automatically labeled with `bucket` (`bucketName`), `group` (`dcp.group.name`), and any custom `metric.labels`. When multiple `go-dcp` instances run in the same process on the same `api.port`, all of their metrics are served together on the shared `/metrics` endpoint with their labels separating each instance.

7.  **`GET /states/offset`** *(registered only when `debug: true`)*
    *   Returns the current in-memory offsets (`map[uint16]*models.Offset`) for assigned vBuckets as JSON (or `offset could not get, stream is not open` if the stream is closed):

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

8.  **`GET /states/followers`** *(registered only when `debug: true`)*
    *   Returns the list of discovered followers when leader-election service discovery (`kubernetesHa` / `leaderElection.enabled: true`) is active; otherwise returns `service discovery is not enabled`.

9.  **`GET /states/lag`** *(registered only when `debug: true`)*
    *   Returns a structured JSON `LagSnapshot` with `open`, `activeStreams`, `expectedStreams`, `totalLag`, `unackedEvents`, `oldestUnackedAgeSeconds`, and per-vBucket `vbID`, `vbUUID`, `seqNo`, `highSeqNo`, and `lag` (high seqNos fetched via `singleflight` with a `3s` timeout). Multi-instance requests run concurrently across matched instances.

10. **`POST /checkpoints/reset`** *(registered only when `debug: true`)*
    *   Accepts JSON `{"mode": "clear"|"earliest"|"latest"|"offsets", "vBuckets": [0, 1], "allVBuckets": false, "offsets": {"0": {"seqNo": 100, "vbUUID": 12345}}}`.
    *   Omitting `vBuckets` with `allVBuckets: false` resets the local pod's assigned vBuckets; setting `allVBuckets: true` (or explicit `vBuckets`/`offsets` owned by other pods) coordinates **cluster-wide** on `metadata.type: couchbase` via per-vBucket CAS fencing and a per-group control document (`_connector:cbgo:<group>:reset`, polled every `2s` and woken immediately on CAS fencing). Only pods whose assigned vBuckets intersect the reset pause (without flushing stale offsets), reload, and reopen; returns `resetEpoch` in the JSON response. Preserves untouched vBuckets on full-state `file` metadata and existing checkpoint JSON format (`resetEpoch` uses `omitempty`). Rejects `metadata.readOnly: true` (`400 Bad Request`) and requires `?group=` or `?bucket=` when multiple debug instances share a port.

11. **`GET /debug/pprof/*`** *(registered only when `debug: true`)*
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

## How the API Works Internally

The API is built on [Fiber v2](https://gofiber.io/) with production defaults (`ReadTimeout: 10s`, `WriteTimeout: 10s`, `IdleTimeout: 30s`, `BodyLimit: 1MB`, `recover` panic-recovery middleware, and graceful shutdown with a 5s timeout).

Multiple `go-dcp` instances running inside the same Go process on the same `api.port` automatically share a single reference-counted Fiber server and composite Prometheus gatherer (`api/shared_server.go`). Each instance keeps its own isolated `prometheus.Registry` wrapped with its distinguishing labels (`bucket`, `group`, custom `metric.labels`, and an automatic `dcp_instance` fallback if two instances still collide), while Go runtime, process, and HTTP server metrics are registered once on the shared base registry. When one instance shuts down, only its collectors and endpoints are detached; the shared HTTP server remains up until the last instance on that port shuts down. Multi-instance operational endpoints (`/livez`, `/readyz`, `/status`, `/rebalance`, `/states/offset`, `/states/followers`, `/states/lag`, `/checkpoints/reset`, `/membership/info`) also accept optional `?group=` and `?bucket=` query parameters to target a specific instance. Multi-instance `/status` and `/readyz` checks execute concurrently across matched instances.

```mermaid
sequenceDiagram
    Participant Client as Caller / Probe / Prometheus
    Participant API as API Component (Fiber)
    Participant CBCli as Couchbase Client
    Participant Stream as Stream Manager
    Participant Metrics as Metric Collector

    alt GET /livez
        Client->>API: GET /livez
        API-->>Client: 200 OK / 503 (local process & stream liveness only)
    else GET /readyz or GET /status
        Client->>API: GET /readyz or GET /status
        API->>CBCli: PingKVWithContext() (singleflight + 2s TTL cache)
        CBCli-->>API: OK or error
        API-->>Client: 200 OK / 503 unhealthy
    else GET /metrics
        Client->>API: GET /metrics
        API->>Metrics: Collect()
        Metrics->>Stream: GetObservers(), GetOffsets(), GetMetric(), GetCheckpointMetric()
        Metrics->>CBCli: GetAgentQueues(), GetVBucketSeqNos(true) (deduplicated via singleflight)
        Metrics-->>API: Prometheus exposition
        API-->>Client: 200 OK (text/plain)
    end
```

## Conclusion

The built-in HTTP **API** gives you zero-boilerplate operational visibility (health probes, Prometheus metrics, profiling, offset/follower inspection) and runtime control (`GET /rebalance`, `PUT /membership/info`) out of the box.

This concludes the `go-dcp` tutorial. For full configuration tables, examples, and testing instructions, see the project [README](../README.md).
