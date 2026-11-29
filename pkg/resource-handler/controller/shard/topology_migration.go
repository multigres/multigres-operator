package shard

import (
	"context"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	toolscache "k8s.io/client-go/tools/cache"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/source"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/features"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
)

// holdTopologyMigration runs before changing multiorch or reconciling drains,
// including existing drains. We have no fence on a previous topology. A
// replica there can still be promoted after a role read, and a missing record,
// unreachable endpoint or false Pod readiness gate cannot rule out a primary.
// Wait for a relevant Pod or Shard change rather than retrying topology reads.
func (r *ShardReconciler) holdTopologyMigration(
	ctx context.Context, shard *multigresv1alpha1.Shard,
) (bool, error) {
	pods, err := r.listDisruptionPods(ctx, shard)
	if err != nil {
		return false, fmt.Errorf("check pool pods for topology migration: %w", err)
	}
	var oldPod *corev1.Pod
	for i := range pods.Items {
		pod := &pods.Items[i]
		// The drain and cleanup selectors include label matches without an
		// owner reference. A foreign pod must not be adopted or disrupted.
		if (!trackedPoolPod(pod, shard) || podUsesDifferentTopology(pod, shard.Spec.GlobalTopoServer)) &&
			(oldPod == nil || pod.Name < oldPod.Name) {
			oldPod = pod
		}
	}
	if oldPod == nil {
		return r.validateDrainOrigins(ctx, shard, pods.Items)
	}

	message := fmt.Sprintf(
		"Pool pod %s may still be or become primary on a different global topology. "+
			"Restore the previous topology configuration, or fence the old serving and promotion paths "+
			"and retire the old pool pods in a supervised cutover.",
		oldPod.Name,
	)
	if !trackedPoolPod(oldPod, shard) {
		message = fmt.Sprintf(
			"Pool pod %s matches this Shard but lacks verified management identity. "+
				"Verify its identity and serving state and resolve the ownership conflict before proceeding.",
			oldPod.Name,
		)
	}
	changed := meta.SetStatusCondition(&shard.Status.Conditions, metav1.Condition{
		Type:               "RollingUpdate",
		Status:             metav1.ConditionTrue,
		Reason:             multigresv1alpha1.ReasonTopologyMigrationBlocked,
		Message:            message,
		ObservedGeneration: shard.Generation,
	})
	availabilityChanged := meta.SetStatusCondition(&shard.Status.Conditions, metav1.Condition{
		Type:               "Available",
		Status:             metav1.ConditionFalse,
		Reason:             multigresv1alpha1.ReasonTopologyMigrationBlocked,
		Message:            message,
		ObservedGeneration: shard.Generation,
	})
	if changed && r.Recorder != nil {
		r.Recorder.Event(
			shard,
			corev1.EventTypeWarning,
			multigresv1alpha1.ReasonTopologyMigrationBlocked,
			message,
		)
	}
	oldPhase := shard.Status.Phase
	if !changed && !availabilityChanged && oldPhase == multigresv1alpha1.PhaseProgressing &&
		shard.Status.Message == message &&
		shard.Status.ObservedGeneration == shard.Generation {
		return true, nil
	}
	shard.Status.Phase = multigresv1alpha1.PhaseProgressing
	shard.Status.Message = message
	shard.Status.ObservedGeneration = shard.Generation
	return true, r.patchStatus(ctx, shard, oldPhase)
}

// validateDrainOrigins rejects unproven intent before either drain consumer
// runs. The Shard generation changes on a topology change and on rollback;
// neither erasing status nor returning to the same endpoint restores an old
// plan. A matching origin is only a provenance check, not a safety or desired
// state verdict for the current render.
func (r *ShardReconciler) validateDrainOrigins(
	ctx context.Context, shard *multigresv1alpha1.Shard, pods []corev1.Pod,
) (bool, error) {
	live := make(map[string]*corev1.Pod, len(pods))
	reset := false
	verifiedShard := false
	for i := range pods {
		pod := &pods[i]
		live[pod.Name] = pod
		if !hasDrainIntent(pod) {
			continue
		}
		if !verifiedShard {
			fresh := &multigresv1alpha1.Shard{}
			if err := r.disruptionReader().
				Get(ctx, client.ObjectKeyFromObject(shard), fresh); err != nil {
				return true, client.IgnoreNotFound(err)
			}
			if fresh.UID != shard.UID || fresh.Generation != shard.Generation {
				return true, nil // Wait for the Shard watch to deliver the new revision.
			}
			verifiedShard = true
		}
		if pod.Annotations[metadata.AnnotationDrainOrigin] == drainOrigin(shard, pod) {
			continue
		}
		// The uncached Pod's ownership and topology were checked by the
		// caller. Do not erase a new intent or touch a replaced Pod.
		patch := client.MergeFromWithOptions(pod.DeepCopy(), client.MergeFromWithOptimisticLock{})
		delete(pod.Annotations, metadata.AnnotationDrainState)
		delete(pod.Annotations, metadata.AnnotationDrainRequestedAt)
		delete(pod.Annotations, metadata.AnnotationDrainOrigin)
		if err := r.Patch(ctx, pod, patch); err != nil {
			if errors.IsNotFound(err) {
				delete(live, pod.Name)
				continue
			}
			return true, fmt.Errorf("reset drain intent on pool pod %s: %w", pod.Name, err)
		}
		reset = true
	}
	if reset {
		return true, nil // Reconcile again on the Pod events, not a timer.
	}

	// Downstream drain consumers use the cache. A stale ready-for-deletion
	// annotation (even on a removed Pod) must not reach either consumer.
	cached := &corev1.PodList{}
	if err := r.List(
		ctx,
		cached,
		client.InNamespace(shard.Namespace),
		poolPodSelector(shard),
	); err != nil {
		return true, fmt.Errorf("check cached pool pods before consuming drain intent: %w", err)
	}
	for i := range cached.Items {
		pod := &cached.Items[i]
		if !trackedPoolPod(pod, shard) ||
			podUsesDifferentTopology(pod, shard.Spec.GlobalTopoServer) {
			return true, nil
		}
		if !hasDrainIntent(pod) {
			continue
		}
		fresh := live[pod.Name]
		if fresh == nil || fresh.UID != pod.UID ||
			fresh.Annotations[metadata.AnnotationDrainOrigin] != pod.Annotations[metadata.AnnotationDrainOrigin] ||
			fresh.Annotations[metadata.AnnotationDrainRequestedAt] != pod.Annotations[metadata.AnnotationDrainRequestedAt] ||
			fresh.Annotations[metadata.AnnotationDrainState] != pod.Annotations[metadata.AnnotationDrainState] {
			return true, nil
		}
	}
	return false, nil
}

func trackedPoolPod(pod client.Object, shard *multigresv1alpha1.Shard) bool {
	return metav1.IsControlledBy(pod, shard) &&
		pod.GetLabels()[metadata.LabelAppManagedBy] == metadata.ManagedByMultigres
}

func hasDrainIntent(pod *corev1.Pod) bool {
	return pod.Annotations[metadata.AnnotationDrainState] != "" ||
		pod.Annotations[metadata.AnnotationDrainRequestedAt] != "" ||
		pod.Annotations[metadata.AnnotationDrainOrigin] != ""
}

// poolPodIdentitySource delays the first reconcile until the metadata LIST
// has synced, so a blocker cannot vanish between a live read and watch setup.
type poolPodIdentitySource struct{ source.Informer }

var _ source.SyncingSource = (*poolPodIdentitySource)(nil)

func (s *poolPodIdentitySource) WaitForSync(ctx context.Context) error {
	if !toolscache.WaitForCacheSync(ctx.Done(), s.Informer.Informer.HasSynced) {
		return fmt.Errorf("sync pool Pod identity watch: %w", ctx.Err())
	}
	return nil
}

const poolPodIdentityIndex = "shard.poolPodIdentity"

func shardPoolPodIdentity(obj client.Object) []string {
	shard := obj.(*multigresv1alpha1.Shard)
	if shard.Spec.Mode == multigresv1alpha1.ModeLite {
		return nil
	}
	return []string{poolPodIdentity(poolPodSelector(shard))}
}

func poolPodIdentity(labels map[string]string) string {
	// Label values cannot contain '/'. The namespace is scoped by the cache.
	return strings.Join([]string{
		labels[metadata.LabelMultigresCluster], labels[metadata.LabelMultigresDatabase],
		labels[metadata.LabelMultigresTableGroup], labels[metadata.LabelMultigresShard],
	}, "/")
}

// poolPodIdentityChanged handles label-based blockers not delivered by Owns.
// Status-only traffic cannot change the topology args or the match.
func poolPodIdentityChanged() predicate.Predicate {
	return predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
		oldLabels, newLabels := e.ObjectOld.GetLabels(), e.ObjectNew.GetLabels()
		return oldLabels[metadata.LabelAppComponent] != newLabels[metadata.LabelAppComponent] ||
			poolPodIdentity(oldLabels) != poolPodIdentity(newLabels) ||
			oldLabels[metadata.LabelAppManagedBy] != newLabels[metadata.LabelAppManagedBy] ||
			oldLabels[features.ReconcileLabel] != newLabels[features.ReconcileLabel] ||
			!equality.Semantic.DeepEqual(metav1.GetControllerOfNoCopy(e.ObjectOld),
				metav1.GetControllerOfNoCopy(e.ObjectNew))
	}}
}

func (r *ShardReconciler) enqueuePoolPodIdentity(
	ctx context.Context,
	obj client.Object,
) []ctrl.Request {
	labels := obj.GetLabels()
	if _, hasCluster := labels[metadata.LabelMultigresCluster]; !hasCluster ||
		labels[metadata.LabelAppComponent] != PoolComponentName {
		return nil
	}
	namespaceOnly := &metav1.PartialObjectMetadata{
		ObjectMeta: metav1.ObjectMeta{Namespace: obj.GetNamespace()},
	}
	if gated, err := r.Gate.Gated(ctx, r.Client, namespaceOnly); gated || err != nil {
		if err != nil {
			log.FromContext(ctx).
				Error(err, "Failed to check namespace gate for pool Pod", "pod", obj.GetName())
		}
		return nil
	}
	shards := &multigresv1alpha1.ShardList{}
	if err := r.List(
		ctx,
		shards,
		client.InNamespace(obj.GetNamespace()),
		client.MatchingFields{poolPodIdentityIndex: poolPodIdentity(labels)},
	); err != nil {
		log.FromContext(ctx).
			Error(err, "Failed to find Shard for pool Pod event", "pod", obj.GetName())
		return nil
	}
	var requests []ctrl.Request
	for i := range shards.Items {
		shard := &shards.Items[i]
		if !trackedPoolPod(obj, shard) || labels[features.ReconcileLabel] == features.Disabled {
			requests = append(
				requests,
				ctrl.Request{NamespacedName: client.ObjectKeyFromObject(shard)},
			)
		}
	}
	return requests
}

// podUsesDifferentTopology compares the multipooler's immutable startup args,
// not readiness, registration or drain state. Missing or unrecognized HA
// layout is not evidence of a match. Lite never enters the HA gate.
func podUsesDifferentTopology(pod *corev1.Pod, topo multigresv1alpha1.GlobalTopoServerRef) bool {
	found := false
	for _, container := range slices.Concat(pod.Spec.Containers, pod.Spec.InitContainers) {
		if container.Name != multipoolerContainerName {
			continue
		}
		var address, root string
		var haveAddress, haveRoot bool
		for _, arg := range container.Args {
			if value, ok := strings.CutPrefix(arg, topoGlobalAddressFlag); ok {
				address, haveAddress = value, true
			} else if value, ok := strings.CutPrefix(arg, topoGlobalRootFlag); ok {
				root, haveRoot = value, true
			}
		}
		// Incomplete configuration cannot establish that this pooler uses
		// the active topology either.
		if !haveAddress || !haveRoot || address != topo.Address || root != topo.RootPath {
			return true
		}
		found = true
	}
	return !found
}
