package shard

import (
	"context"
	"maps"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/multigres/multigres-operator/pkg/ownership"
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
	shard *multigresv1alpha1.Shard,
	quarantined []topo.QuarantinedPod,
) error {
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

func poolPodLabels(shard *multigresv1alpha1.Shard) map[string]string {
	return map[string]string{
		metadata.LabelMultigresCluster:    shard.Labels[metadata.LabelMultigresCluster],
		metadata.LabelMultigresDatabase:   string(shard.Spec.DatabaseName),
		metadata.LabelMultigresTableGroup: string(shard.Spec.TableGroupName),
		metadata.LabelMultigresShard:      string(shard.Spec.ShardName),
		metadata.LabelAppComponent:        PoolComponentName,
	}
}

// quarantineOnlyPoolWait checks desired slots as well as existing pods. A
// quarantined pod accounts for its own readiness deficit, never a missing
// sibling, an unrelated terminating pod, or a separate readiness failure.
func (r *ShardReconciler) quarantineOnlyPoolWait(
	ctx context.Context,
	shard *multigresv1alpha1.Shard,
) (bool, error) {
	if len(shard.Status.QuarantinedPods) == 0 && len(shard.Status.QuarantineHeldPods) == 0 {
		return false, nil
	}
	pods := &corev1.PodList{}
	if err := r.List(
		ctx,
		pods,
		client.InNamespace(shard.Namespace),
		client.MatchingLabels(poolPodLabels(shard)),
	); err != nil {
		return false, err
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if quarantineHeldPod(shard, pod) && pod.DeletionTimestamp.IsZero() {
			continue
		}
		if !pod.DeletionTimestamp.IsZero() || !isPodReady(pod) ||
			pod.Annotations[metadata.AnnotationDrainState] != "" {
			return false, nil
		}
	}
	return len(missingDesiredPods(shard, pods.Items)) == 0, nil
}

// reconcilePodRoles queries the topology for pooler status and updates
// shard.Status.PodRoles. Pod names are resolved by matching topology entries
// to actual managed Kubernetes pods via PodMatchesPooler.
func (r *ShardReconciler) reconcilePodRoles(
	ctx context.Context,
	store topoclient.Store,
	shard *multigresv1alpha1.Shard,
) []topo.QuarantinedPod {
	logger := log.FromContext(ctx)

	// List managed pool pods for this shard (same pattern as
	// reconcilePoolerPrune). Scoped to pool pods: only they can ever match a
	// topology pooler entry, and a shard's multiorch pod carries the same four
	// identity labels but is never one.
	podList := &corev1.PodList{}
	if err := r.List(ctx, podList,
		client.InNamespace(shard.Namespace),
		client.MatchingLabels(poolPodLabels(shard)),
	); err != nil {
		logger.Error(err, "Failed to list pods for role reconciliation")
		return nil
	}

	podNames := make([]string, len(podList.Items))
	for i := range podList.Items {
		podNames[i] = podList.Items[i].Name
	}

	statusBase := shard.DeepCopy()
	poolerStatus := topo.GetPoolerStatus(ctx, store, shard, podNames)

	if shard.Status.PodRoles == nil {
		shard.Status.PodRoles = make(map[string]string)
	}
	rolesChanged := false

	for podName, role := range poolerStatus.Roles {
		if !poolerStatus.QuerySuccess &&
			(shard.Status.PodRoles[podName] == "PRIMARY" || shard.Status.PodRoles[podName] == "QUARANTINED") {
			continue
		}
		if shard.Status.PodRoles[podName] != role {
			shard.Status.PodRoles[podName] = role
			rolesChanged = true
		}
	}

	// Prune entries for poolers that no longer exist in the topology.
	if poolerStatus.QuerySuccess {
		for podName := range shard.Status.PodRoles {
			if _, exists := poolerStatus.Roles[podName]; !exists {
				delete(shard.Status.PodRoles, podName)
				rolesChanged = true
			}
		}
	}

	quarantined := make(map[string]bool)
	if !poolerStatus.QuerySuccess {
		for _, name := range shard.Status.QuarantinedPods {
			quarantined[name] = true
		}
		for name, role := range shard.Status.PodRoles {
			if role == "QUARANTINED" {
				quarantined[name] = true
			}
		}
	}
	for name := range poolerStatus.Quarantined {
		quarantined[name] = true
	}
	names := slices.Sorted(maps.Keys(quarantined))
	if !slices.Equal(names, shard.Status.QuarantinedPods) {
		shard.Status.QuarantinedPods = names
		rolesChanged = true
	}

	held := make(map[string]string)
	for i := range podList.Items {
		pod := &podList.Items[i]
		if pod.UID != "" &&
			(quarantined[pod.Name] || shard.Status.QuarantineHeldPods[pod.Name] == string(pod.UID)) {
			held[pod.Name] = string(pod.UID)
		}
		// A destination-only observation cannot disprove a source observation.
		if held[pod.Name] != "" {
			address, root, ok := poolerTopologyArgs(pod)
			if ok &&
				(address != shard.Spec.GlobalTopoServer.Address || root != shard.Spec.GlobalTopoServer.RootPath) {
				if slices.Contains(statusBase.Status.QuarantinedPods, pod.Name) {
					quarantined[pod.Name] = true
				}
				if statusBase.Status.PodRoles[pod.Name] == "PRIMARY" {
					shard.Status.PodRoles[pod.Name] = "PRIMARY"
				}
			}
		}
	}
	shard.Status.QuarantinedPods = slices.Sorted(maps.Keys(quarantined))
	if !maps.Equal(held, shard.Status.QuarantineHeldPods) {
		shard.Status.QuarantineHeldPods = held
		rolesChanged = true
	}
	rolesChanged = rolesChanged ||
		!slices.Equal(shard.Status.QuarantinedPods, statusBase.Status.QuarantinedPods)

	if rolesChanged {
		if err := r.Status().Patch(
			ctx,
			shard,
			client.MergeFrom(statusBase),
			client.FieldOwner(ownership.ManagerShard),
		); err != nil {
			logger.Error(err, "Failed to update shard pod roles")
		}
	}
	var observed []topo.QuarantinedPod
	for _, name := range slices.Sorted(maps.Keys(poolerStatus.Quarantined)) {
		observed = append(
			observed,
			topo.QuarantinedPod{PodName: name, Reason: poolerStatus.Quarantined[name]},
		)
	}
	return observed
}
