package multigrescluster

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/ownership"
	"github.com/multigres/multigres-operator/pkg/resolver"
)

// conditionPostgresProxyConfigured is False while spec.postgresProxy cannot be
// applied. It is removed once the configuration resolves again.
const conditionPostgresProxyConfigured = "PostgresProxyConfigured"

// reasonTrustedCIDRsMissing explains a False conditionPostgresProxyConfigured.
const reasonTrustedCIDRsMissing = "TrustedCIDRsMissing"

// resolvePostgresProxy fills spec.postgresProxy.trustedCIDRs in memory from the
// operator's default when the cluster lists none, so the Cells and TableGroups
// built in this pass carry the effective ranges. Explicit CIDRs always win.
// Nothing is written into the spec, so changing the default reaches every
// cluster on its next reconcile.
func (r *MultigresClusterReconciler) resolvePostgresProxy(
	cluster *multigresv1alpha1.MultigresCluster,
) error {
	proxy := cluster.Spec.PostgresProxy
	if err := resolver.ValidatePostgresProxyTLSOffload(
		proxy, r.DefaultPostgresProxyTrustedCIDRs,
	); err != nil {
		return err
	}
	cluster.Spec.PostgresProxy = proxy.WithDefaultTrustedCIDRs(r.DefaultPostgresProxyTrustedCIDRs)
	meta.RemoveStatusCondition(&cluster.Status.Conditions, conditionPostgresProxyConfigured)
	return nil
}

// markPostgresProxyFailed persists the configuration failure and emits a warning
// when it first observes it for the current generation.
func (r *MultigresClusterReconciler) markPostgresProxyFailed(
	ctx context.Context,
	cluster *multigresv1alpha1.MultigresCluster,
	cause error,
) error {
	message := cause.Error()
	changed := meta.SetStatusCondition(&cluster.Status.Conditions, metav1.Condition{
		Type:               conditionPostgresProxyConfigured,
		Status:             metav1.ConditionFalse,
		Reason:             reasonTrustedCIDRsMissing,
		Message:            message,
		ObservedGeneration: cluster.Generation,
		LastTransitionTime: metav1.Now(),
	})
	if !changed && cluster.Status.Phase == multigresv1alpha1.PhaseDegraded &&
		cluster.Status.Message == message {
		return nil
	}
	cluster.Status.Phase = multigresv1alpha1.PhaseDegraded
	cluster.Status.Message = message

	if err := ownership.ApplyStatus(
		ctx,
		r.Client,
		statusApplyObject(cluster),
		ownership.ManagerCluster,
	); err != nil {
		return fmt.Errorf("failed to persist PostgreSQL proxy failure to status: %w", err)
	}
	if changed {
		r.Recorder.Event(cluster, "Warning", "FailedApply", message)
	}
	return nil
}
