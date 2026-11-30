# MultigresDrainTimeout

## Meaning

The five-minute rate of `multigres_operator_drain_operations_total{result="timeout"}` has stayed above zero for 10 minutes. Each time the drain state machine successfully forces a Pod to `ready-for-deletion` after a five-minute timeout, the operator records a Warning `DrainTimeout` event on the Shard and increments the counter once. The event includes the Pod name, drain state, and start time.

## Impact

Pods targeted for removal during scale-down, rolling updates, or shard retirement became eligible for deletion without a clean drain. Stuck drains can delay these workflows and leave stale entries in the topology server.

## Investigation

```bash
# See which pods timed out and in which state
kubectl get events -n <namespace> --field-selector reason=DrainTimeout,involvedObject.name=<shard-resource-name>

# Inspect drain annotations if the Pod still exists
kubectl describe pod <pod-name-from-event> -n <namespace>

# Check shard controller logs for drain errors
kubectl logs -n multigres-operator deploy/multigres-operator-controller-manager --tail=200 | grep -i drain

# Check topology server connectivity
kubectl get toposerver -n <namespace>
kubectl describe toposerver <toposerver-name> -n <namespace>

# Check etcd pod health (if using managed etcd)
kubectl get pods -n <namespace> -l app.kubernetes.io/component=toposerver

# Check the Shard status for pool details
kubectl describe shard <shard-resource-name> -n <namespace>
```

## Remediation

1. **Topology server unreachable** — If the etcd cluster is unhealthy, drain cannot complete because it needs to unregister the pod from topology. Fix the TopoServer first.
2. **Stuck in `requested` state** — The shard controller's data-plane reconciliation may be failing. Check operator logs for errors in `reconcileDataPlane`.
3. **Stuck in `draining` state** — The sync standby removal may have failed. Check if the primary pod is healthy and accepting RPC calls.
4. **Stuck in `acknowledged` state** — The verification step may be failing. Check if `pg_stat_replication` on the primary still lists the drained standby.
