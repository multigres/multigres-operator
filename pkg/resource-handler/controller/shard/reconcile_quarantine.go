package shard

import (
	"context"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/multigres/multigres/go/common/topoclient"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/data-handler/topo"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
)

// reconcileQuarantineRemediation reports quarantined poolers without deleting
// their pods or data PVCs. Quarantine is a lifecycle signal, not a promotion
// fence: it can coexist with PRIMARY, and an already recruited pooler can still
// receive Promote after becoming cohort-ineligible. Neither rereading roles nor
// using Kubernetes delete preconditions prevents an election between the check
// and the delete. Until a promotion fence is available, retain both objects.
func (r *ShardReconciler) reconcileQuarantineRemediation(
	ctx context.Context,
	store topoclient.Store,
	shard *multigresv1alpha1.Shard,
) error {
	logger := log.FromContext(ctx)

	lbls := map[string]string{
		metadata.LabelMultigresCluster:    shard.Labels[metadata.LabelMultigresCluster],
		metadata.LabelMultigresDatabase:   string(shard.Spec.DatabaseName),
		metadata.LabelMultigresTableGroup: string(shard.Spec.TableGroupName),
		metadata.LabelMultigresShard:      string(shard.Spec.ShardName),
		metadata.LabelAppComponent:        PoolComponentName,
	}

	podList := &corev1.PodList{}
	inNamespace := client.InNamespace(shard.Namespace)
	matchingLabels := client.MatchingLabels(lbls)
	if err := r.List(ctx, podList, inNamespace, matchingLabels); err != nil {
		return fmt.Errorf("failed to list pods for quarantine remediation: %w", err)
	}

	podNames := make([]string, len(podList.Items))
	for i := range podList.Items {
		podNames[i] = podList.Items[i].Name
	}

	quarantined, err := topo.GetQuarantinedPods(ctx, store, shard, podNames)
	if err != nil {
		// Topology hiccup: skip this cycle and retry on the next reconcile rather
		// than failing the whole data-plane phase.
		logger.Error(err, "Failed to list quarantined poolers; skipping remediation this cycle")
		return nil
	}
	if len(quarantined) == 0 {
		return nil
	}

	for _, q := range quarantined {
		reason := q.Reason
		if reason == "" {
			reason = "unspecified"
		}
		r.Recorder.Eventf(
			shard,
			"Warning",
			"QuarantineRemediationBlocked",
			"Quarantined pod %s needs supervised recovery (reason: %s). The operator will not replace the pod or its data PVC, even with a healthy backup.",
			q.PodName,
			reason,
		)
	}
	return nil
}

// quarantineOnlyPoolWait checks desired slots as well as existing pods. A
// quarantined pod accounts for its own readiness deficit, never a missing
// sibling, an unrelated terminating pod, or a separate readiness failure.
func (r *ShardReconciler) quarantineOnlyPoolWait(
	ctx context.Context,
	shard *multigresv1alpha1.Shard,
) (bool, error) {
	if len(shard.Status.QuarantinedPods) == 0 {
		return false, nil
	}
	pods, err := r.listDisruptionPods(ctx, shard)
	if err != nil {
		return false, err
	}
	present := make(map[string]bool, len(pods.Items))
	for i := range pods.Items {
		pod := &pods.Items[i]
		if slices.Contains(shard.Status.QuarantinedPods, pod.Name) &&
			pod.DeletionTimestamp.IsZero() {
			present[pod.Name] = true
			continue
		}
		if !pod.DeletionTimestamp.IsZero() || !isPodReady(pod) ||
			pod.Annotations[metadata.AnnotationDrainState] != "" {
			return false, nil
		}
		present[pod.Name] = true
	}
	for poolName, pool := range shard.Spec.Pools {
		for _, cell := range pool.Cells {
			for ordinal := range int(poolReplicas(pool)) {
				if !present[BuildPoolPodName(shard, string(poolName), string(cell), ordinal)] {
					return false, nil
				}
			}
		}
	}
	return true, nil
}
