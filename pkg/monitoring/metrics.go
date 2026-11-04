package monitoring

import (
	"github.com/prometheus/client_golang/prometheus"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// Domain-specific metric collectors.
//
// These complement the generic controller-runtime metrics (reconcile counts,
// durations, work queue depth, etc.) with operator-specific state that the
// framework cannot know about.
var (
	clusterInfo = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "multigres_operator_cluster_info",
			Help: "Info-style metric for MultigresCluster discovery and phase tracking. Always 1. The mode label is \"lite\" or \"distributed\".",
		},
		[]string{"name", "namespace", "phase", "initialized", "mode"},
	)

	clusterCellsTotal = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "multigres_operator_cluster_cells_total",
			Help: "Number of cells in a MultigresCluster.",
		},
		[]string{"cluster", "namespace"},
	)

	clusterShardsTotal = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "multigres_operator_cluster_shards_total",
			Help: "Number of shards in a MultigresCluster.",
		},
		[]string{"cluster", "namespace"},
	)

	cellGatewayReplicas = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "multigres_operator_cell_gateway_replicas",
			Help: "Multigateway replica counts for a Cell.",
		},
		[]string{"cell", "namespace", "state"},
	)

	shardPoolReplicas = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "multigres_operator_shard_pool_replicas",
			Help: "Pool replica counts for a Shard.",
		},
		[]string{"cluster", "shard", "pool", "cell", "namespace", "state"},
	)

	poolPodsDrifted = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "multigres_operator_pool_pods_drifted",
			Help: "Number of pool pods with spec-hash mismatch requiring rolling update.",
		},
		[]string{"cluster", "shard", "pool", "cell", "namespace"},
	)

	poolPodsStuck = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "multigres_operator_pool_pods_stuck",
			Help: "Number of pool pods in the cell that are not Ready while at least one Ready, schedulable node matches the pod's node selector and required node affinity.",
		},
		[]string{"cluster", "shard", "pool", "cell", "namespace"},
	)

	shardStartupBlocked = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "multigres_operator_shard_startup_blocked_pods",
		Help: "Number of pool Pods with overdue pgBackRest startup in the shard.",
	}, []string{"shard", "namespace"})

	toposerverReplicas = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "multigres_operator_toposerver_replicas",
			Help: "TopoServer replica counts.",
		},
		[]string{"name", "namespace", "state"},
	)

	webhookRequestTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "multigres_operator_webhook_request_total",
			Help: "Total number of webhook admission requests.",
		},
		[]string{"operation", "resource", "result"},
	)

	webhookRequestDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "multigres_operator_webhook_request_duration_seconds",
			Help:    "Latency of webhook admission handling in seconds.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"operation", "resource"},
	)

	lastBackupAgeSeconds = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "multigres_operator_last_backup_age_seconds",
			Help: "Age of the most recent completed backup in seconds.",
		},
		[]string{"cluster", "shard", "namespace"},
	)

	drainOperationsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "multigres_operator_drain_operations_total",
			Help: "Total number of graceful pod drain operations.",
		},
		[]string{"cluster", "shard", "result"},
	)

	rollingUpdateInProgress = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "multigres_operator_rolling_update_in_progress",
			Help: "Indicates if a rolling update is currently in progress for a pool.",
		},
		[]string{"cluster", "shard", "pool", "cell", "namespace"},
	)

	reconcileErrorsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "multigres_operator_reconcile_errors_total",
			Help: "Total number of reconcile errors, keyed by the object that failed to reconcile.",
		},
		[]string{"controller", "name", "namespace"},
	)

	shardPostureInconsistent = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "multigres_operator_shard_posture_inconsistent",
			Help: "Indicates if the observed postgres postures disagree with topology roles for a Shard (possible split brain).",
		},
		[]string{"cluster", "shard", "namespace"},
	)

	shardHasPrimary = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "multigres_operator_shard_has_primary",
			Help: "1 if any pod of the Shard holds the PRIMARY role, 0 if none does.",
		},
		[]string{"cluster", "shard", "namespace"},
	)
)

func init() {
	metrics.Registry.MustRegister(
		clusterInfo,
		clusterCellsTotal,
		clusterShardsTotal,
		cellGatewayReplicas,
		shardPoolReplicas,
		poolPodsDrifted,
		poolPodsStuck,
		shardStartupBlocked,
		toposerverReplicas,
		webhookRequestTotal,
		webhookRequestDuration,
		lastBackupAgeSeconds,
		drainOperationsTotal,
		rollingUpdateInProgress,
		reconcileErrorsTotal,
		shardPostureInconsistent,
		shardHasPrimary,
	)
}

// Collectors returns all registered metric collectors. This is useful for
// testing that metrics are properly registered.
func Collectors() []prometheus.Collector {
	return []prometheus.Collector{
		clusterInfo,
		clusterCellsTotal,
		clusterShardsTotal,
		cellGatewayReplicas,
		shardPoolReplicas,
		poolPodsDrifted,
		poolPodsStuck,
		shardStartupBlocked,
		toposerverReplicas,
		webhookRequestTotal,
		webhookRequestDuration,
		lastBackupAgeSeconds,
		drainOperationsTotal,
		rollingUpdateInProgress,
		reconcileErrorsTotal,
		shardPostureInconsistent,
		shardHasPrimary,
	}
}

// RecordReconcileError increments the per-object reconcile error counter.
// It is a no-op when err is nil, so callers can defer it unconditionally
// over a named error return value. Conflict errors are excluded: they
// indicate a concurrent update and are expected during normal operation,
// not a reconcile failure.
func RecordReconcileError(err error, controller, name, namespace string) {
	if err == nil || apierrors.IsConflict(err) {
		return
	}
	reconcileErrorsTotal.WithLabelValues(controller, name, namespace).Inc()
}
