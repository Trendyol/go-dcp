# Chapter 9: Membership / VBucket Discovery

In the [previous chapter](08_observer_.md), we explored how each vBucket stream is managed by its own `Observer`. When processing a busy Couchbase bucket, you will often run **multiple instances** of your `go-dcp` application in parallel.

**Membership / VBucket Discovery** coordinates those instances so that:

1.  Every instance knows the current group size (`TotalMembers`) and its 1-based slot (`MemberNumber`).
2.  All vBuckets (typically `0..1023`) are partitioned deterministically across active members with no gaps and no overlap.
3.  When members join, leave, or are reassigned, active instances automatically rebalance their assigned vBuckets.

## How VBucket Partitioning Works

`stream/vbucket_discovery.go` supports two partitioning strategies via `dcp.group.membership.assignmentStrategy`:

1.  **`consistent` (Default):**
    *   **Identity-based Rendezvous Hashing (HRW) on `couchbase` & `kubernetesHa`:** When the membership provider publishes stable `MemberIDs`, each vBucket is hashed against every active member ID via `xxhash64` (`assignVBucketsHRW`) and assigned to the highest-scoring member. Adding, removing, or crashing **any** member (including Member #1 / the elected leader) moves only that member's `~1/N` share — surviving members keep **100%** of their open vBuckets with zero churn.
    *   **Jump Consistent Hash on `static`, `kubernetesStatefulSet`, and `dynamic`:** When only `(MemberNumber, TotalMembers)` are available, vBuckets are assigned via Lamping & Veach's jump consistent hash (`assignVBucketsConsistent`), moving only `~1/(N+1)` vBuckets on scale-up/down.
2.  **`range`:**
    Divides `[0, 1, ..., vBucketNumber-1]` into `TotalMembers` contiguous chunks via `helpers.ChunkSlice` and assigns chunk `MemberNumber - 1` (e.g. for 4 members: `0..255`, `256..511`, `512..767`, `768..1023`).

### Rolling-Upgrade Negotiation (`range` ↔ `consistent`)

On coordinated memberships (`couchbase` and `kubernetesHa`), pods automatically negotiate a single cluster-wide assignment strategy so rolling upgrades and rollbacks never overlap or drop vBuckets:

*   **`couchbase`:** Each instance writes its configured `assignmentStrategy` into its entry inside `_connector:cbgo:<group>:instance:members`. If **any** live peer reports a strategy other than `consistent` (including `""` from older pods without the field), all pods negotiate `range`; once all live pods advertise `consistent`, the cluster transitions together to HRW `consistent`.
*   **`kubernetesHa`:** Followers advertise `assignment_strategy` in `RegisterRequest`, and the leader negotiates `consistent` only when the leader and all registered followers advertise `consistent` (broadcasting `(member_ids, epoch, assignment_strategy)` in `RebalanceRequest`). If an older leader omits `assignment_strategy`, new followers automatically fall back to `range`.
*   **`static` / `kubernetesStatefulSet` / `dynamic`:** These modes have no peer-to-peer coordination. Pin `assignmentStrategy: range` during rolling upgrades from older versions, or recreate pods together when changing strategies.

### Two-Phase Peer Release Barrier (`membership.RebalanceCoordinator`)

On `couchbase` and `kubernetesHa`, incremental rebalancing uses an internal release-before-acquire barrier bounded by `rebalanceDelay`:

*   **`couchbase`:** Each instance updates its `<uuid>.releasedEpoch` sub-document field after Phase 1 closes removed vBuckets and flushes checkpoints; `WaitAllReleased` wakes on document CAS changes (with a `200ms` poll ceiling).
*   **`kubernetesHa`:** Followers send one-way `MESSAGE_KIND_RELEASED_REPORT(epoch)` notifications to the leader over the existing gRPC bidi stream, and the leader broadcasts `MESSAGE_KIND_BARRIER_READY(epoch)` once the leader and all live followers confirm release.
*   **Safety rules:** On scale-up and strategy flips (where all previous members remain active), the barrier clears in milliseconds instead of waiting the full `rebalanceDelay`. Whenever any legacy peer (`""`) is present or a member departed (`HasDepartedMember`), peers hold the full `rebalanceDelay` ceiling before acquiring the departed member's vBuckets.

## Membership Types

Configure membership under `dcp.group.membership` (defaults to `type: couchbase` if omitted). All instances sharing workload **must** use the same `dcp.group.name`.

### 1. `couchbase` (Default)

Instances coordinate dynamically using a **single** Couchbase metadata document (`_connector:cbgo:<group>:instance:members`) updated with atomic sub-document operations (`couchbase/membership.go`). Each instance writes its entry (including `assignmentStrategy` and `releasedEpoch`) via sub-document `DictSet`, watches the document CAS at `watchInterval` (auto-defaulting to `min(monitorInterval, 1s)`) with a CAS-skip fast path, negotiates `consistent` vs `range` across all live entries, coordinates two-phase release barriers via `<uuid>.releasedEpoch`, prunes expired peers via lock-free sub-document deletes (avoiding CAS storms across concurrent heartbeats and peers), and deregisters itself cleanly on `Close()` after stream checkpoints are flushed. Requires Couchbase metadata connectivity (note: checkpoints themselves can still use `couchbase`, `file`, or `noop` metadata).

```yaml
dcp:
  group:
    name: auto-scaling-group
    membership:
      type: couchbase
      assignmentStrategy: consistent      # "consistent" (default: HRW) or "range"
      rebalanceDelay: 5s                  # Max barrier wait / safety ceiling on departure or legacy peers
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

High-availability Kubernetes coordination (`kubernetes/ha_membership.go`, `kubernetes/leader_elector.go`, `servicediscovery/`). Uses Kubernetes `Lease` leader election together with an internal gRPC bi-directional streaming service discovery server (`leaderElection.rpc.port`, default `8081`, with optional TLS/mTLS via `leaderElection.rpc.tls`) so followers register over a persistent bi-directional stream (advertising their `assignment_strategy`), the elected leader negotiates strategy, computes the topology `epoch`, and pushes `(member_number, total_members, member_ids, epoch, assignment_strategy)` plus `BARRIER_READY` notifications back over the same stream while followers report `RELEASED_REPORT(epoch)`. Reads `POD_NAME` and `POD_NAMESPACE` (falling back to hostname and in-cluster namespace).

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
    Membership-->>VbDiscovery: Model{MemberNumber, TotalMembers, MemberID, MemberIDs, Epoch, AssignmentStrategy}
    Note over VbDiscovery: Computes HRW / Jump Consistent Hash / Range partition & updates metrics
    VbDiscovery-->>Stream: Assigned vbIDs
    Stream->>Stream: Coordinate initial release barrier (when joining multi-member cluster), load checkpoints & open streams

    opt Membership changes (scale out/in, strategy flip, or PUT /membership/info)
        Membership->>Bus: Publish(MembershipChanged, newModel)
        Bus-->>DcpClient: membershipChangedListener(newModel)
        DcpClient->>Stream: Rebalance()
        Note over Stream: Phase 1: close removed vBs, flush checkpoints, MarkReleased(epoch)
        Note over Stream: Phase 2: WaitAllReleased(epoch) bounded by rebalanceDelay, then open added vBs (unchanged vBs stay open)
    end
```

Key implementation details:

*   **`Membership` & `RebalanceCoordinator` interfaces (`membership/membership.go`):** `Membership` exposes `GetInfo() *Model` and `Close()`. `couchbase` and `kubernetesHa` (`servicediscovery`) additionally implement `RebalanceCoordinator` (`MarkReleased(ctx, epoch)` / `WaitAllReleased(ctx, epoch)`).
*   **`VBucketDiscovery` (`stream/vbucket_discovery.go`):** Calls `membership.GetInfo()`, computes the HRW / Jump Consistent Hash / Range vBucket set, and updates Prometheus discovery metrics (`cbgo_total_members_current`, `cbgo_member_number_current`, `cbgo_membership_type_current`, `cbgo_vbucket_assignment_strategy_current`, `cbgo_vbucket_count_current`, `cbgo_assigned_vbucket_count_current`, `cbgo_vbucket_range_start_current`, `cbgo_vbucket_range_end_current`) plus Couchbase membership health counters (`cbgo_membership_dead_pruned_total`, `cbgo_membership_self_reregister_total`, `cbgo_membership_error_total`).
*   **Safe incremental rebalancing (`stream/stream.go`):** When `Rebalance()` runs, `go-dcp` diffs current vs desired vBuckets, closes only departing vBuckets, flushes dirty checkpoints, marks `releasedEpoch`, waits for peers to release (bounded by `rebalanceDelay`), and opens only newly acquired vBuckets while keeping unchanged vBuckets streaming with zero pause. On full-teardown rebalances (e.g., Couchbase `< 5.5.0` or 0 kept vBuckets), `streamLifecycle` generation isolation prevents stale stream-end callbacks from interfering with the new streams.

## Conclusion

**Membership / VBucket Discovery** lets you scale `go-dcp` horizontally across static, externally orchestrated (`dynamic`), Couchbase-coordinated (`couchbase`), or Kubernetes-native (`kubernetesStatefulSet`, `kubernetesHa`) deployments with identity-based consistent vBucket partitioning, rolling-upgrade negotiation, and two-phase incremental rebalancing.

In the final chapter, let's look at the built-in HTTP **API** and Prometheus metrics.

[Chapter 10: API](10_api_.md)
