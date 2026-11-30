package monitoring

import (
	"maps"
	"strconv"
	"sync"
	"time"
)

// SetClusterInfo sets the info-style gauge for a MultigresCluster.
// Old phase/initialized/mode labels are automatically cleaned up via DeletePartialMatch.
func SetClusterInfo(name, namespace, phase, mode string, initialized bool) {
	clusterInfo.DeletePartialMatch(map[string]string{
		"name":      name,
		"namespace": namespace,
	})
	clusterInfo.WithLabelValues(name, namespace, phase, strconv.FormatBool(initialized), mode).
		Set(1)
}

// SetClusterTopology sets the cell and shard count gauges for a cluster.
func SetClusterTopology(cluster, namespace string, cells, shards int) {
	clusterCellsTotal.WithLabelValues(cluster, namespace).Set(float64(cells))
	clusterShardsTotal.WithLabelValues(cluster, namespace).Set(float64(shards))
}

// ForgetCluster deletes all cluster-level series for a deleted MultigresCluster.
func ForgetCluster(name, namespace string) {
	clusterInfo.DeletePartialMatch(map[string]string{"name": name, "namespace": namespace})
	match := map[string]string{"cluster": name, "namespace": namespace}
	clusterCellsTotal.DeletePartialMatch(match)
	clusterShardsTotal.DeletePartialMatch(match)

	deletionWaitsMu.Lock()
	defer deletionWaitsMu.Unlock()
	deletionWaitStart.DeletePartialMatch(match)
	for scope, children := range deletionWaitChildren {
		if scope.namespace != namespace {
			continue
		}
		maps.DeleteFunc(children, func(child deletionWaitChild, _ struct{}) bool {
			return child.cluster == name
		})
		if len(children) == 0 {
			delete(deletionWaitChildren, scope)
		}
	}
}

// WaitKind is the kind of child in a deletion wait.
type WaitKind string

const (
	WaitKindCell       WaitKind = "Cell"
	WaitKindTableGroup WaitKind = "TableGroup"
	WaitKindShard      WaitKind = "Shard"
	WaitKindPod        WaitKind = "Pod"
)

// DeletionWait is one child its parent is waiting on before deleting it.
type DeletionWait struct {
	Cluster string
	Name    string
	Since   time.Time
}

type deletionWaitScope struct {
	parent, namespace string
	kind              WaitKind
}

type deletionWaitChild struct {
	cluster, name string
}

var (
	deletionWaitsMu      sync.Mutex
	deletionWaitChildren = make(map[deletionWaitScope]map[deletionWaitChild]struct{})
)

// ReplaceDeletionWaits publishes the start of every wait parent has on
// children of kind, and drops that scope's series for waits that ended.
// Waits with a zero Since are skipped.
func ReplaceDeletionWaits(parent, namespace string, kind WaitKind, waits []DeletionWait) {
	scope := deletionWaitScope{parent: parent, namespace: namespace, kind: kind}
	current := make(map[deletionWaitChild]struct{}, len(waits))
	deletionWaitsMu.Lock()
	defer deletionWaitsMu.Unlock()
	for _, w := range waits {
		if w.Since.IsZero() {
			continue
		}
		current[deletionWaitChild{cluster: w.Cluster, name: w.Name}] = struct{}{}
		deletionWaitStart.WithLabelValues(w.Cluster, namespace, parent, string(kind), w.Name).
			Set(float64(w.Since.Unix()))
	}
	for child := range deletionWaitChildren[scope] {
		if _, stillWaiting := current[child]; !stillWaiting {
			deletionWaitStart.DeleteLabelValues(
				child.cluster,
				namespace,
				parent,
				string(kind),
				child.name,
			)
		}
	}
	if len(current) == 0 {
		delete(deletionWaitChildren, scope)
		return
	}
	deletionWaitChildren[scope] = current
}

// ForgetTableGroup deletes the Shard waits a deleted TableGroup published.
func ForgetTableGroup(name, namespace string) {
	ReplaceDeletionWaits(name, namespace, WaitKindShard, nil)
}

// SetCellGatewayReplicas sets the desired and ready gateway replica gauges for a Cell.
func SetCellGatewayReplicas(cell, namespace string, desired, ready int32) {
	cellGatewayReplicas.WithLabelValues(cell, namespace, "desired").Set(float64(desired))
	cellGatewayReplicas.WithLabelValues(cell, namespace, "ready").Set(float64(ready))
}

// SetShardPoolReplicas sets the desired and ready replica gauges for a shard pool.
func SetShardPoolReplicas(cluster, shard, pool, cell, namespace string, desired, ready int32) {
	shardPoolReplicas.WithLabelValues(cluster, shard, pool, cell, namespace, "desired").
		Set(float64(desired))
	shardPoolReplicas.WithLabelValues(cluster, shard, pool, cell, namespace, "ready").
		Set(float64(ready))
}

// SetPoolPodsDrifted sets the count of pods with spec-hash mismatch in a pool/cell.
func SetPoolPodsDrifted(cluster, shard, pool, cell, namespace string, count int) {
	poolPodsDrifted.WithLabelValues(cluster, shard, pool, cell, namespace).Set(float64(count))
}

// PoolPodsStuck is the stuck-pod count for one pool/cell of a shard.
type PoolPodsStuck struct {
	Pool, Cell string
	Count      int32
}

// ReplaceShardPoolPodsStuck publishes the stuck-pod gauge for every pool/cell
// of a shard and drops series for pool/cell combinations no longer present.
func ReplaceShardPoolPodsStuck(cluster, shard, namespace string, samples []PoolPodsStuck) {
	ForgetShardPoolPodsStuck(shard, namespace)
	for _, s := range samples {
		poolPodsStuck.WithLabelValues(cluster, shard, s.Pool, s.Cell, namespace).
			Set(float64(s.Count))
	}
}

// ForgetShardPoolPodsStuck deletes every stuck-pod series of a shard.
func ForgetShardPoolPodsStuck(shard, namespace string) {
	poolPodsStuck.DeletePartialMatch(map[string]string{
		"shard":     shard,
		"namespace": namespace,
	})
}

// SetTopoServerReplicas sets the desired and ready replica gauges for a TopoServer.
func SetTopoServerReplicas(name, namespace string, desired, ready int32) {
	toposerverReplicas.WithLabelValues(name, namespace, "desired").Set(float64(desired))
	toposerverReplicas.WithLabelValues(name, namespace, "ready").Set(float64(ready))
}

// RecordWebhookRequest records a webhook admission request's result and duration.
func RecordWebhookRequest(operation, resource string, err error, duration time.Duration) {
	result := "success"
	if err != nil {
		result = "error"
	}
	webhookRequestTotal.WithLabelValues(operation, resource, result).Inc()
	webhookRequestDuration.WithLabelValues(operation, resource).Observe(duration.Seconds())
}

// SetLastBackupAge sets the age of the most recent completed backup for a shard.
func SetLastBackupAge(cluster, shard, namespace string, age time.Duration) {
	lastBackupAgeSeconds.WithLabelValues(cluster, shard, namespace).Set(age.Seconds())
}

// IncrementDrainOperations increments the counter for drain operations.
func IncrementDrainOperations(cluster, shard, result string) {
	drainOperationsTotal.WithLabelValues(cluster, shard, result).Inc()
}

// SetRollingUpdateInProgress sets whether a rolling update is currently in progress for a pool.
func SetRollingUpdateInProgress(cluster, shard, pool, cell, namespace string, inProgress bool) {
	val := 0.0
	if inProgress {
		val = 1.0
	}
	rollingUpdateInProgress.WithLabelValues(cluster, shard, pool, cell, namespace).Set(val)
}

// SetShardPostureInconsistent records posture and topology disagreement.
func SetShardPostureInconsistent(cluster, shard, namespace string, inconsistent bool) {
	val := 0.0
	if inconsistent {
		val = 1.0
	}
	shardPostureInconsistent.WithLabelValues(cluster, shard, namespace).Set(val)
}

// SetShardHasPrimary records whether any pod of the Shard holds the PRIMARY role.
func SetShardHasPrimary(cluster, shard, namespace string, hasPrimary bool) {
	val := 0.0
	if hasPrimary {
		val = 1.0
	}
	shardHasPrimary.WithLabelValues(cluster, shard, namespace).Set(val)
}

// ForgetShard deletes every per-shard series for a Shard that no longer exists,
// so gauges such as rolling_update_in_progress do not stay stuck at their last
// value. It matches on shard and namespace only because the NotFound path has
// no cluster label.
func ForgetShard(shard, namespace string) {
	match := map[string]string{"shard": shard, "namespace": namespace}
	shardPoolReplicas.DeletePartialMatch(match)
	poolPodsDrifted.DeletePartialMatch(match)
	lastBackupAgeSeconds.DeletePartialMatch(match)
	rollingUpdateInProgress.DeletePartialMatch(match)
	shardPostureInconsistent.DeletePartialMatch(match)
	shardHasPrimary.DeletePartialMatch(match)
	poolPodsStuck.DeletePartialMatch(match)
	ReplaceDeletionWaits(shard, namespace, WaitKindPod, nil)
}
