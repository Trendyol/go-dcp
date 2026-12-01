# Chapter 9: Membership / VBucket Discovery

In the [previous chapter](08_observer_.md), we explored how each vBucket stream is managed by its own `Observer`. When processing a busy Couchbase bucket, you will often run **multiple instances** of your `go-dcp` application in parallel.

**Membership / VBucket Discovery** coordinates those instances so that:

1.  Every instance knows the current group size (`TotalMembers`) and its 1-based slot (`MemberNumber`).
2.  All vBuckets (typically `0..1023`) are partitioned deterministically across active members with no gaps and no overlap.
3.  When members join, leave, or are reassigned, active instances automatically rebalance their assigned vBuckets.

## How VBucket Partitioning Works

Given `vBucketNumber` (e.g., `1024`) and `(MemberNumber, TotalMembers)`:

`stream/vbucket_discovery.go` divides `[0, 1, ..., vBucketNumber-1]` into `TotalMembers` contiguous chunks via `helpers.ChunkSlice`, and assigns chunk `MemberNumber - 1` to this instance:

*   1 member: Member #1 gets `0..1023`
*   2 members: Member #1 gets `0..511`, Member #2 gets `512..1023`
*   4 members: `0..255`, `256..511`, `512..767`, `768..1023`

## Membership Types

Configure membership under `dcp.group.membership` (defaults to `type: couchbase` if omitted). All instances sharing workload **must** use the same `dcp.group.name`.

### 1. `couchbase` (Default)

Instances coordinate dynamically using a **single** Couchbase metadata document (`_connector:cbgo:<group>:instance:members`) updated with atomic sub-document operations (`couchbase/membership.go`). Each instance writes and refreshes its entry via sub-document `DictSet`, watches the document CAS at `watchInterval` (auto-defaulting to `min(monitorInterval, 1s)`) with a CAS-skip fast path, prunes expired peers via lock-free sub-document deletes (avoiding CAS storms across concurrent heartbeats and peers), and deregisters itself cleanly on `Close()` after stream checkpoints are flushed. Requires Couchbase metadata connectivity (note: checkpoints themselves can still use `couchbase`, `file`, or `noop` metadata).

```yaml
dcp:
  group:
    name: auto-scaling-group
    membership:
      type: couchbase
      rebalanceDelay: 5s
      config:
        expirySeconds: "120"              # Retained for config compatibility (default: 120)
        heartbeatInterval: "5s"           # Heartbeat update interval (default: 5s)
        heartbeatToleranceDuration: "15s" # Grace period before dead member eviction (default: 15s)
        monitorInterval: "10s"            # Full safety-belt poll interval (default: 10s)
        watchInterval: "1s"               # Fast index CAS watch interval (default: 1s, capped by monitorInterval)
        timeout: "10s"                    # KV timeout for membership ops (default: 10s)

metadata:
  type: couchbase
  config:
    bucket: my-metadata-bucket
    scope: _default
    collection: _default
```

### 2. `static`

Fixed assignment for single-instance deployments, testing, or externally templated configs. You specify `memberNumber` and `totalMembers` (which can also be overridden at runtime via `GO_DCP__DCP_GROUP_MEMBERSHIP_MEMBERNUMBER` and `GO_DCP__DCP_GROUP_MEMBERSHIP_TOTALMEMBERS`). No dynamic discovery occurs.

```yaml
dcp:
  group:
    name: static-group
    membership:
      type: static
      totalMembers: 2
      memberNumber: 1
```

### 3. `dynamic`

External controller mode (`membership/dynamic_membership.go`). The client receives its `(memberNumber, totalMembers)` assignment via the HTTP API endpoint `PUT /membership/info` (see [Chapter 10: API](10_api_.md)). `rebalanceDelay` is automatically set to `0s` for immediate rebalancing when an update arrives.

```yaml
dcp:
  group:
    name: dynamic-group
    membership:
      type: dynamic
api:
  disabled: false
  port: 8080
```

### 4. `kubernetesStatefulSet`

Designed for Kubernetes StatefulSets (`kubernetes/stateful_set_membership.go`). Reads `POD_NAME` (falling back to `os.Hostname()`), parses the trailing pod ordinal (`<name>-<ordinal>`), computes `memberNumber = ordinal + 1`, and uses the configured `totalMembers` (or `GO_DCP__DCP_GROUP_MEMBERSHIP_TOTALMEMBERS`).

```yaml
dcp:
  group:
    name: my-statefulset-group
    membership:
      type: kubernetesStatefulSet
      totalMembers: 3
```

### 5. `kubernetesHa`

High-availability Kubernetes coordination (`kubernetes/ha_membership.go`, `kubernetes/leader_elector.go`, `servicediscovery/`). Uses Kubernetes `Lease` leader election together with an internal gRPC bi-directional streaming service discovery server (`leaderElection.rpc.port`, default `8081`, with optional TLS/mTLS via `leaderElection.rpc.tls`) so followers register over a persistent bi-directional stream and the elected leader pushes heartbeat pings and membership rebalance updates back over the same stream. Reads `POD_NAME` and `POD_NAMESPACE` (falling back to hostname and in-cluster namespace).

```yaml
dcp:
  group:
    name: k8s-ha-group
    membership:
      type: kubernetesHa

leaderElection:
  enabled: true
  type: kubernetes
  rpc:
    port: 8081
    tls:
      enabled: false
      certPath: /etc/dcp/tls/tls.crt
      keyPath: /etc/dcp/tls/tls.key
      caPath: /etc/dcp/tls/ca.crt
      serverName: go-dcp.default.svc.cluster.local
      clientAuth: false
  config:
    leaseLockName: group-name-lock   # Required
    leaseLockNamespace: default      # Required
    leaseDuration: "8s"              # Default: 8s (must be > renewDeadline)
    renewDeadline: "5s"              # Default: 5s (must be > retryPeriod)
    retryPeriod: "1s"                # Default: 1s
```

## How VBucket Discovery & Rebalancing Work Internally

```mermaid
sequenceDiagram
    Participant DcpClient as Dcp Client
    Participant VbDiscovery as VBucket Discovery
    Participant Membership as Membership Impl
    Participant Bus as EventBus
    Participant Stream as Stream

    DcpClient->>VbDiscovery: NewVBucketDiscovery(client, config, vBuckets, bus)
    VbDiscovery->>Membership: Create selected Membership (couchbase, static, dynamic, k8s...)

    DcpClient->>Stream: Open()
    Stream->>VbDiscovery: Get()
    VbDiscovery->>Membership: GetInfo()
    Membership-->>VbDiscovery: Model{MemberNumber, TotalMembers}
    Note over VbDiscovery: Chunks [0..vBuckets-1] into TotalMembers slices & updates metrics
    VbDiscovery-->>Stream: Assigned vbIDs
    Stream->>Stream: Load checkpoints & open streams for assigned vbIDs

    opt Membership changes (scale out/in or PUT /membership/info)
        Membership->>Bus: Publish(MembershipChanged, newModel)
        Bus-->>DcpClient: membershipChangedListener(newModel)
        DcpClient->>Stream: Rebalance()
        Note over Stream: Waits rebalanceDelay, saves dirty offsets, closes old stream generation, opens new vbIDs
    end
```

Key implementation details:

*   **`Membership` interface (`membership/membership.go`):** Exposes `GetInfo() *Model` and `Close()`.
*   **`VBucketDiscovery` (`stream/vbucket_discovery.go`):** Calls `membership.GetInfo()`, slices the vBucket list, and updates Prometheus discovery metrics (`cbgo_total_members_current`, `cbgo_member_number_current`, `cbgo_membership_type_current`, `cbgo_vbucket_count_current`, `cbgo_assigned_vbucket_count_current`, `cbgo_vbucket_range_start_current`, `cbgo_vbucket_range_end_current`) plus Couchbase membership health counters (`cbgo_membership_dead_pruned_total`, `cbgo_membership_self_reregister_total`, `cbgo_membership_error_total`).
*   **Safe rebalancing (`stream/stream.go`):** When `Rebalance()` runs, `go-dcp` flushes dirty checkpoints, shuts down the previous stream generation (invalidating stale stream-end callbacks via `streamLifecycle`), queries `vBucketDiscovery.Get()` for the new slice, loads checkpoints for the newly assigned vBuckets, and opens the new streams.

## Conclusion

**Membership / VBucket Discovery** lets you scale `go-dcp` horizontally across static, externally orchestrated (`dynamic`), Couchbase-coordinated (`couchbase`), or Kubernetes-native (`kubernetesStatefulSet`, `kubernetesHa`) deployments with automatic vBucket partitioning and rebalancing.

In the final chapter, let's look at the built-in HTTP **API** and Prometheus metrics.

[Chapter 10: API](10_api_.md)
