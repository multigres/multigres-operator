package shard

import (
	"context"
	"errors"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/monitoring"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
	"github.com/multigres/multigres-operator/pkg/util/status"
)

// foreignPodGoneRequeue is how often a foreign shard that waits for its pod to be
// gone is looked at again, when a pod event does not do it first.
const foreignPodGoneRequeue = 2 * time.Second

// reconcileForeign reconciles a foreign shard after the prelude every shard runs.
// A foreign shard fronts an external PostgreSQL with one pooler pod; see
// BuildForeignPoolerPod. Nothing else of Reconcile runs for it: no secrets or
// ConfigMaps of a PostgreSQL, multiorch, PodDisruptionBudget, headless
// Service, rollout, drain, quarantine or data-plane phase. The pooler
// registers itself in topology, and the database record already exists from
// the default tablegroup.
func (r *ShardReconciler) reconcileForeign(
	ctx context.Context,
	shard *multigresv1alpha1.Shard,
) (ctrl.Result, error) {
	ctx, span := monitoring.StartChildSpan(ctx, "Shard.ReconcileForeign")
	defer span.End()

	if shard.Annotations[multigresv1alpha1.AnnotationPendingDeletion] != "" {
		return r.handleForeignPendingDeletion(ctx, shard)
	}

	poolName, cellName, poolSpec, err := foreignPool(shard)
	if err == nil && multigresv1alpha1.TableGroupIDOf(shard) == 0 {
		// The pooler of a non-default tablegroup refuses to start without its
		// catalog id, so a pod without one would only crash-loop.
		err = fmt.Errorf("foreign shard %s has no tablegroup id (annotation %s)",
			shard.Name, multigresv1alpha1.AnnotationTableGroupID)
	}
	if err != nil {
		monitoring.RecordSpanError(span, err)
		r.Recorder.Eventf(shard, "Warning", "ConfigError", "%v", err)
		if serr := r.reportForeignConfigError(ctx, shard, err); serr != nil {
			return ctrl.Result{}, errors.Join(err, serr)
		}
		return ctrl.Result{}, err
	}

	waiting, err := r.ensureForeignPod(ctx, shard, poolName, cellName, poolSpec)
	if err != nil {
		monitoring.RecordSpanError(span, err)
		r.Recorder.Eventf(
			shard,
			"Warning",
			"FailedApply",
			"Failed to reconcile the pooler pod: %v",
			err,
		)
		return ctrl.Result{}, err
	}
	if err := r.updateForeignStatus(ctx, shard, cellName); err != nil {
		monitoring.RecordSpanError(span, err)
		r.Recorder.Eventf(shard, "Warning", "StatusError", "Failed to update status: %v", err)
		return ctrl.Result{}, err
	}
	if waiting {
		return ctrl.Result{RequeueAfter: foreignPodGoneRequeue}, nil
	}
	return ctrl.Result{}, nil
}

// ensureForeignPod keeps exactly one pooler pod for the shard's foreign
// tablegroup, and never two at once. Multigres does not enforce that: a second
// pooler for the same tablegroup would register beside the first, and both
// would serve. So the pod is replaced, never surged. A pod whose spec differs,
// that is in a terminal phase, or that is not the one the shard names now is
// deleted, and the replacement is created only when no pod of the shard is
// left, terminating ones included. A pod stuck terminating on a lost node
// therefore holds the replacement back, which is the safe side of that failure.
//
// It reports whether a pod still holds the replacement back. The caller then
// requeues: a pod that matches the shard's labels but is not owned by it (an
// orphan) does not requeue the shard when it is gone.
//
// There is no drain or disruption check: the pod is the shard's only pooler,
// so there is no cohort to protect.
func (r *ShardReconciler) ensureForeignPod(
	ctx context.Context,
	shard *multigresv1alpha1.Shard,
	poolName, cellName string,
	poolSpec multigresv1alpha1.PoolSpec,
) (waiting bool, err error) {
	logger := log.FromContext(ctx)

	desired, err := BuildForeignPoolerPod(shard, poolName, cellName, poolSpec, r.Scheme)
	if err != nil {
		return false, fmt.Errorf("failed to build the pooler pod: %w", err)
	}

	// An uncached read: a stale cache must not show an empty list while a pod
	// of another name is still running.
	pods := &corev1.PodList{}
	if err := r.disruptionReader().List(ctx, pods,
		client.InNamespace(shard.Namespace),
		client.MatchingLabels(foreignPoolerSelector(shard)),
	); err != nil {
		return false, fmt.Errorf("failed to list the shard's pooler pods: %w", err)
	}

	for i := range pods.Items {
		pod := &pods.Items[i]
		if !pod.DeletionTimestamp.IsZero() {
			// Replaced once it is gone.
			waiting = true
			continue
		}
		reason := ""
		switch {
		case pod.Name != desired.Name:
			reason = "replace a pod the shard no longer names"
		case pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded:
			reason = "replace a terminal pod"
		case pod.Annotations[metadata.AnnotationSpecHash] !=
			desired.Annotations[metadata.AnnotationSpecHash]:
			reason = "apply a spec change"
		}
		if reason == "" {
			continue
		}
		logger.Info("Deleting the foreign pooler pod",
			"reason", reason, "pod", pod.Name,
			"currentHash", pod.Annotations[metadata.AnnotationSpecHash],
			"desiredHash", desired.Annotations[metadata.AnnotationSpecHash])
		if err := r.Delete(ctx, pod, client.Preconditions{UID: &pod.UID}); err != nil &&
			!apierrors.IsNotFound(err) {
			return false, fmt.Errorf("failed to delete pod %s: %w", pod.Name, err)
		}
		r.Recorder.Eventf(shard, "Normal", "PodReplaced", "Deleted pod %s to %s", pod.Name, reason)
		waiting = true
	}

	if len(pods.Items) > 0 {
		// The desired pod runs, or a pod is still on its way out.
		return waiting, nil
	}
	if err := r.Create(ctx, desired); err != nil && !apierrors.IsAlreadyExists(err) {
		return false, fmt.Errorf("failed to create pod %s: %w", desired.Name, err)
	}
	logger.Info("Created the foreign pooler pod", "pod", desired.Name)
	r.Recorder.Eventf(shard, "Normal", "PodCreated", "Created pod %s", desired.Name)
	return false, nil
}

// handleForeignPendingDeletion deletes the pod of a shard that left the spec and
// reports it ready for deletion once the pod is gone. There is nothing to
// drain: the pooler holds no data, and it sets itself not serving when it gets
// SIGTERM.
func (r *ShardReconciler) handleForeignPendingDeletion(
	ctx context.Context,
	shard *multigresv1alpha1.Shard,
) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	pods := &corev1.PodList{}
	if err := r.disruptionReader().List(ctx, pods,
		client.InNamespace(shard.Namespace),
		client.MatchingLabels(foreignPoolerSelector(shard)),
	); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to list pods for pending deletion: %w", err)
	}

	waiting := false
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.DeletionTimestamp.IsZero() {
			if err := r.Delete(ctx, pod); err != nil && !apierrors.IsNotFound(err) {
				return ctrl.Result{}, fmt.Errorf("failed to delete pod %s: %w", pod.Name, err)
			}
			waiting = true
			continue
		}
		// A pod stuck terminating (a dead kubelet) must not hold the shard,
		// and the database record it belongs to, forever.
		if time.Since(pod.DeletionTimestamp.Time) < terminatingTimeout {
			waiting = true
			continue
		}
		logger.Info("Pod stuck terminating, treating as gone",
			"pod", pod.Name, "terminatingSince", pod.DeletionTimestamp.Time)
		r.Recorder.Eventf(shard, "Warning", "StuckTerminating",
			"Pod %s has been terminating for >%s, treating as gone", pod.Name, terminatingTimeout)
	}
	if waiting {
		return ctrl.Result{RequeueAfter: foreignPodGoneRequeue}, nil
	}
	return r.markReadyForDeletion(ctx, shard)
}

// reportForeignConfigError marks a foreign shard that cannot have a pod
// Degraded, with the reason, so the TableGroup and cluster show it. A pod that
// already runs is left alone.
func (r *ShardReconciler) reportForeignConfigError(
	ctx context.Context,
	shard *multigresv1alpha1.Shard,
	cause error,
) error {
	oldPhase := shard.Status.Phase
	shard.Status.Phase = multigresv1alpha1.PhaseDegraded
	shard.Status.Message = "Cannot run the pooler pod: " + cause.Error()
	shard.Status.ObservedGeneration = shard.Generation
	return r.patchStatus(ctx, shard, oldPhase)
}

// updateForeignStatus reports the pod as a pool of one, so PoolsReady,
// ReadyReplicas and Phase roll up through the TableGroup as they do for any
// other shard. Ready means the pooler process is up and accepting calls, which
// is all the pod's readiness says: whether the external database is reachable
// is the pooler's own report, in topology, and is what CREATE TABLEGROUP
// waits on.
func (r *ShardReconciler) updateForeignStatus(
	ctx context.Context,
	shard *multigresv1alpha1.Shard,
	cellName string,
) error {
	oldPhase := shard.Status.Phase

	var pod *corev1.Pod
	existing := &corev1.Pod{}
	name := BuildForeignPoolerPodName(shard, cellName)
	if err := r.Get(
		ctx,
		client.ObjectKey{Namespace: shard.Namespace, Name: name},
		existing,
	); err != nil {
		if !apierrors.IsNotFound(err) {
			return fmt.Errorf("failed to get pod %s for status: %w", name, err)
		}
	} else if existing.DeletionTimestamp.IsZero() &&
		existing.Status.Phase != corev1.PodFailed &&
		existing.Status.Phase != corev1.PodSucceeded {
		pod = existing
	}

	var readyPods int32
	if isPodReady(pod) {
		readyPods = 1
	}
	shard.Status.Cells = []multigresv1alpha1.CellName{multigresv1alpha1.CellName(cellName)}
	shard.Status.PoolsReady = readyPods == 1
	shard.Status.ReadyReplicas = readyPods
	shard.Status.OrchReady = false
	r.setConditions(shard, 1, readyPods)

	switch {
	case pod != nil && status.IsCrashLooping(pod):
		shard.Status.Phase = multigresv1alpha1.PhaseDegraded
		shard.Status.Message = "The pooler pod is crash-looping"
	case shard.Status.PoolsReady:
		shard.Status.Phase = multigresv1alpha1.PhaseHealthy
		shard.Status.Message = "Ready"
	default:
		shard.Status.Phase = multigresv1alpha1.PhaseProgressing
		shard.Status.Message = "Waiting for the pooler pod to become ready"
	}
	shard.Status.ObservedGeneration = shard.Generation
	return r.patchStatus(ctx, shard, oldPhase)
}
