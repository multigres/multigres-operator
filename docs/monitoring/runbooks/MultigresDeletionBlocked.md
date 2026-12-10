# MultigresDeletionBlocked

## Meaning

A child marked for graceful deletion has not reported `ReadyForDeletion` within 15 minutes. The parent publishes `multigres_operator_deletion_wait_start_timestamp_seconds` for each child it is waiting on:

| `kind` | `parent` | Waits for |
|:---|:---|:---|
| `Cell` | MultigresCluster | A Cell removed from the cluster spec |
| `TableGroup` | MultigresCluster | A TableGroup removed from the cluster spec |
| `Shard` | TableGroup | A Shard removed from the TableGroup, which must drain all its pods first |

The value is the child's `multigres.com/pending-deletion` time. The series is removed when the child reports `ReadyForDeletion`, the mark is cleared, or Kubernetes deletion begins.

The threshold matches the operator's own escalation. After 15 minutes the parent sets `DeletionBlocked=True` and emits a Warning `DeletionBlocked` event naming the overdue children. When no child is overdue, the condition is removed and a Normal `DeletionUnblocked` event follows.

The series is published from the operator, so it disappears while the operator is down. An operator outage does not fire this alert.

## Impact

The removed Cell, TableGroup, or Shard keeps running and keeps its resources. The spec change that removed it has not finished. A blocked TableGroup also blocks its parent MultigresCluster from deleting it, so waits can stack up the chain.

## Investigation

```bash
# Every deletion wait in the namespace and its age, in seconds
# time() - multigres_operator_deletion_wait_start_timestamp_seconds{namespace="<namespace>", kind!="Pod"}

# Which children the parent reports as overdue
kubectl get multigrescluster,tablegroup -n <namespace> \
  -o jsonpath='{range .items[*]}{.kind}/{.metadata.name}{" "}{.status.conditions[?(@.type=="DeletionBlocked")].message}{"\n"}{end}'
kubectl get events -n <namespace> --field-selector reason=DeletionBlocked

# The child's own state
kubectl describe <cell|tablegroup|shard> <child-name> -n <namespace>

# For a Shard: drains still in flight and drains that timed out
# time() - multigres_operator_deletion_wait_start_timestamp_seconds{namespace="<namespace>", kind="Pod", parent="<shard-name>"}
kubectl get events -n <namespace> --field-selector reason=DrainTimeout,involvedObject.name=<shard-name>

# Is the child or its namespace paused?
kubectl get <cell|tablegroup|shard> <child-name> -n <namespace> --show-labels
kubectl get namespace <namespace> --show-labels

# Operator errors for the child
kubectl logs -n multigres-operator deploy/multigres-operator-controller-manager --since=30m | grep -i <child-name>
```

## Remediation

1. **Shard with a drain stuck.** A Shard reports `ReadyForDeletion` only after every pool pod has drained. If a `kind="Pod"` series for the Shard is old, follow [MultigresDrainStuck](MultigresDrainStuck.md) first. Pending-deletion drains need the topology server, so check the TopoServer and the Shard's `TopologyError` events.
2. **TableGroup waiting on its Shards.** A TableGroup is ready only when all its Shards are. Look at the `kind="Shard"` series with the TableGroup as `parent`, and work on the oldest Shard.
3. **Cell.** A Cell is ready once its managed local TopoServer, if it has one, is deleted. Its `ReadyForDeletion` condition says `LocalTopoServerDeleting` while it waits. Check that TopoServer for a finalizer or a stuck deletion. A Cell without a local TopoServer is ready on its next reconcile, so a blocked one means the Cell controller is not reconciling it. Check for a pause label and for reconcile errors.
4. **Child or namespace paused.** A `multigres.com/reconcile=disabled` label stops the child from progressing. Remove it when the pause is over.
5. **Cell removed by mistake.** Put the Cell back in the MultigresCluster spec. The cluster clears the mark, the wait ends, and the condition clears with a `DeletionUnblocked` event. TableGroups and Shards cannot be cancelled this way once marked.
