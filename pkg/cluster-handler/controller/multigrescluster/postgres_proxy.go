package multigrescluster

import (
	"context"
	"errors"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/ownership"
)

// conditionPostgresProxyConfigured is False while spec.postgresProxy cannot be
// applied. It is removed once the configuration resolves again.
const conditionPostgresProxyConfigured = "PostgresProxyConfigured"

// reasonTrustedCIDRsMissing explains a False conditionPostgresProxyConfigured.
const reasonTrustedCIDRsMissing = "TrustedCIDRsMissing"

// errTLSOffloadWithoutTrustedCIDRs stops a cluster from rolling gateways that
// would refuse to start: multigateway requires trusted proxy CIDRs for TLS
// offload.
var errTLSOffloadWithoutTrustedCIDRs = errors.New(
	"spec.postgresProxy.tlsOffload requires trusted CIDRs: set spec.postgresProxy.trustedCIDRs " +
		"or start the operator with --default-postgres-proxy-trusted-cidrs; " +
		"running gateways keep their previous trusted CIDRs until then",
)

// resolvePostgresProxy fills spec.postgresProxy.trustedCIDRs in memory from the
// operator's default when the cluster lists none, so the Cells and TableGroups
// built in this pass carry the effective ranges. Explicit CIDRs always win.
// Nothing is written into the spec, so changing the default reaches every
// cluster on its next reconcile.
func (r *MultigresClusterReconciler) resolvePostgresProxy(
	cluster *multigresv1alpha1.MultigresCluster,
) error {
	proxy := cluster.Spec.PostgresProxy.WithDefaultTrustedCIDRs(r.DefaultPostgresProxyTrustedCIDRs)
	if proxy.TLSOffloadEnabled() && len(proxy.TrustedCIDRs) == 0 {
		return errTLSOffloadWithoutTrustedCIDRs
	}
	cluster.Spec.PostgresProxy = proxy
	meta.RemoveStatusCondition(&cluster.Status.Conditions, conditionPostgresProxyConfigured)
	return nil
}

// markPostgresProxyFailed records why spec.postgresProxy cannot be applied.
// Reconcile stops before the children are rebuilt, so without this the cluster
// would keep reporting the phase of its last successful pass while its
// gateways run the previous trusted CIDRs. Status write failures are logged;
// reconciliation retries the original error.
func (r *MultigresClusterReconciler) markPostgresProxyFailed(
	ctx context.Context,
	cluster *multigresv1alpha1.MultigresCluster,
	cause error,
	logger interface{ Error(error, string, ...any) },
) {
	meta.SetStatusCondition(&cluster.Status.Conditions, metav1.Condition{
		Type:               conditionPostgresProxyConfigured,
		Status:             metav1.ConditionFalse,
		Reason:             reasonTrustedCIDRsMissing,
		Message:            cause.Error(),
		ObservedGeneration: cluster.Generation,
		LastTransitionTime: metav1.Now(),
	})
	cluster.Status.Phase = multigresv1alpha1.PhaseDegraded
	cluster.Status.Message = cause.Error()

	// The same whole-status apply as markTopologyFailed and updateStatus.
	if err := ownership.ApplyStatus(
		ctx,
		r.Client,
		statusApplyObject(cluster),
		ownership.ManagerCluster,
	); err != nil {
		logger.Error(err, "Failed to persist PostgreSQL proxy failure to status")
	}
}
