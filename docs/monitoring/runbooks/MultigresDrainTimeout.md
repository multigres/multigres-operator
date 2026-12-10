# MultigresDrainTimeout

## Meaning

At least one pool-pod drain timed out on the Shard in the last 15 minutes. This includes the Shard's first timeout. When a drain has not finished five minutes after it was requested, the operator forces the Pod to `ready-for-deletion`, records a Warning `DrainTimeout` event on the Shard, and increments `multigres_operator_drain_operations_total{result="timeout"}` once. The event names the Pod, the drain state it was in, and when the drain was requested.

The alert also fires when the timeout series first appears, for example after the operator pod is replaced. It resolves 15 minutes after the last timeout.

## Impact

The Pod is already gone or about to be deleted. It left without a clean drain, so the cleanup a drain normally finishes may be missing:

- The pooler may still be registered in the topology server.
- The primary may still list the Pod in `synchronous_standby_names`. Until that is fixed, commits that wait for that standby can stall.

A drain that is still running and has not been forced is a different problem. See [MultigresDrainStuck](MultigresDrainStuck.md).

## Investigation

```bash
# Which pods timed out, the state they were in, and when the drain began
kubectl get events -n <namespace> --field-selector reason=DrainTimeout,involvedObject.name=<shard-resource-name>

# Pods the Shard still reads from topology. A pod listed here that no longer exists is a stale entry
kubectl get shard <shard-resource-name> -n <namespace> -o jsonpath='{.status.podRoles}'
kubectl get pods -n <namespace> -l multigres.com/shard=<shard-name>

# On the primary (role PRIMARY in podRoles), check the sync standby list and connected standbys
kubectl exec -n <namespace> <primary-pod> -c postgres -- \
  psql -U postgres -d postgres -c 'SHOW synchronous_standby_names' \
  -c 'SELECT application_name, state, sync_state FROM pg_stat_replication'

# Why the drain stalled. Look at operator logs around the requested time from the event
kubectl logs -n multigres-operator deploy/multigres-operator-controller-manager --since=1h | grep -i -e drain -e topo

# Topology server health
kubectl get toposerver -n <namespace>
kubectl get pods -n <namespace> -l app.kubernetes.io/component=toposerver

# Shard conditions and events
kubectl describe shard <shard-resource-name> -n <namespace>
```

## Remediation

1. **Stale topology entry.** If `status.podRoles` still names the removed Pod after a few reconciles, the pooler was not unregistered. Make sure the topology server is healthy, then remove the stale pooler entry with your Multigres admin tooling.
2. **Stale sync standby.** If `synchronous_standby_names` on the primary still names the removed Pod, check that multiorch is running and healthy for the shard. It owns sync standby membership and should drop the missing standby. Escalate if the entry stays and commits are waiting.
3. **Find why the drain stalled.** A drain advances only while the shard controller reaches the data plane. Check the common causes in the order below:
   - **Topology server down.** The shard controller cannot advance drains without it. Fix the TopoServer first.
   - **Operator down or restarting.** Drains requested before an outage time out as soon as the operator returns. Check the operator pod's restarts and logs.
   - **Primary unhealthy.** Check that the shard had a Ready primary while the drain ran, and look for a failover around the requested time. See `MultigresShardPoolDegraded`.
4. **Repeated timeouts on the same shard.** Treat these as a persistent fault in one of the causes above rather than a one-off. Fix it before starting more scale-downs or rolling updates.
