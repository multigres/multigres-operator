# MultigresDrainStuck

## Meaning

A pool Pod has been draining for more than 15 minutes. The Shard publishes `multigres_operator_deletion_wait_start_timestamp_seconds{kind="Pod"}` for each Pod with a drain in flight, with `parent` set to the Shard and `name` set to the Pod. The value is the drain's `drain.multigres.com/requested-at` time, and the series is removed when the drain ends or the Pod is gone.

The operator forces a drain to end after five minutes (see [MultigresDrainTimeout](MultigresDrainTimeout.md)). A drain this old means the drain state machine is not running for this Shard at all, so neither a clean drain nor the timeout can happen.

The series is published from the operator, so it disappears while the operator is down. An operator outage does not fire this alert.

## Impact

The scale-down, rolling update, or shard retirement that requested the drain cannot finish. While a drain is in flight the operator starts no other drain on the shard, so later rollouts and scale-downs wait too.

If the Shard is pending deletion, it cannot report `ReadyForDeletion`. Its TableGroup then raises `DeletionBlocked` and [MultigresDeletionBlocked](MultigresDeletionBlocked.md) fires as well.

## Investigation

```bash
# Age of every drain in the namespace, in seconds
# time() - multigres_operator_deletion_wait_start_timestamp_seconds{namespace="<namespace>", kind="Pod"}

# Drain annotations on the Pod
kubectl get pod <pod-name> -n <namespace> \
  -o jsonpath='{.metadata.annotations.drain\.multigres\.com/state}{" "}{.metadata.annotations.drain\.multigres\.com/requested-at}{"\n"}'

# Is the Shard paused?
kubectl get shard <shard-resource-name> -n <namespace> --show-labels
kubectl get namespace <namespace> --show-labels

# Shard conditions and recent events. No DrainTimeout event after five minutes confirms the state machine is not running
kubectl describe shard <shard-resource-name> -n <namespace>
kubectl get events -n <namespace> --field-selector involvedObject.name=<shard-resource-name>

# Parent waiting on the Shard, if it is being retired
kubectl get tablegroup -n <namespace> -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.status.conditions[?(@.type=="DeletionBlocked")].message}{"\n"}{end}'

# Shard controller errors
kubectl logs -n multigres-operator deploy/multigres-operator-controller-manager --since=30m | grep -i -e <shard-resource-name> -e drain -e topo

# Topology server health
kubectl get toposerver -n <namespace>
kubectl get pods -n <namespace> -l app.kubernetes.io/component=toposerver
```

## Remediation

1. **Shard or namespace paused.** A `multigres.com/reconcile=disabled` label on the Shard or its namespace stops the drain state machine. Remove the label when the pause is over. The series is kept on purpose while paused, so a paused drain still alerts.
2. **Topology server unreachable.** The shard controller advances drains, and applies the timeout, only after it connects to the topology server. Fix the TopoServer first. The drain then finishes or times out on the next reconcile.
3. **Shard reconcile failing earlier.** An error before the data-plane step (status update, config, pg_hba) also stops drains. Fix the error in the operator logs. `MultigresClusterReconcileErrors` usually fires too.
4. **Pod patch rejected.** If the logs show the drain-state patch failing, check RBAC and any admission webhook that touches Pods.
5. **Stuck in `requested`.** Nothing has run yet. Causes 1 to 3 are the likely ones. If the desired state changed back, the operator cancels the drain on its next pass.
6. **Stuck in `draining` or `acknowledged`.** The drain started and then stopped advancing. Causes 2 to 4 are the likely ones. These drains cannot be cancelled. Once the cause is fixed, they finish or time out. In that case follow [MultigresDrainTimeout](MultigresDrainTimeout.md) for the cleanup checks.
