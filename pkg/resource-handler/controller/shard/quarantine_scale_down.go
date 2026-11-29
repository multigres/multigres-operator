package shard

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/multigres/multigres/go/common/topoclient"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/data-handler/topo"
	"github.com/multigres/multigres-operator/pkg/ownership"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
	pvcutil "github.com/multigres/multigres-operator/pkg/util/pvc"
)

var errQuarantineHold = errors.New("quarantine clearance requires supervision")

// retainScaleDownClaim withdraws a claim from GC if the live pod is now held.
// First verify that the same pod still exists; do not reclaim someone else's PVC.
func (r *ShardReconciler) retainScaleDownClaim(
	ctx context.Context,
	shard *multigresv1alpha1.Shard,
	pod *corev1.Pod,
) error {
	index, ok := resolvePodIndex(pod.Name)
	if !ok {
		return nil
	}
	fresh := &corev1.Pod{}
	if err := r.disruptionReader().Get(ctx, client.ObjectKeyFromObject(pod), fresh); err != nil {
		return client.IgnoreNotFound(err)
	}
	if fresh.UID != pod.UID {
		return nil
	}
	claim := &corev1.PersistentVolumeClaim{}
	name := BuildPoolDataPVCName(
		shard,
		fresh.Labels[metadata.LabelMultigresPool],
		fresh.Labels[metadata.LabelMultigresCell],
		index,
	)
	if err := r.disruptionReader().
		Get(ctx, client.ObjectKey{Namespace: fresh.Namespace, Name: name}, claim); err != nil {
		return client.IgnoreNotFound(err)
	}
	if !pvcutil.HasOrphanLabel(claim) || pvcutil.IsTerminating(claim) {
		return nil
	}
	return pvcutil.ClearOrphan(ctx, log.FromContext(ctx), r.Client, claim)
}

func quarantinedPod(shard *multigresv1alpha1.Shard, name string) bool {
	return shard.Status.PodRoles[name] == "QUARANTINED" ||
		slices.Contains(shard.Status.QuarantinedPods, name)
}

// quarantineHeldPod protects both current quarantine and a previously observed
// quarantine of this incarnation, even if the runtime clears its lifecycle.
func quarantineHeldPod(shard *multigresv1alpha1.Shard, pod *corev1.Pod) bool {
	return quarantinedPod(shard, pod.Name) ||
		(pod.UID != "" && shard.Status.QuarantineHeldPods[pod.Name] == string(pod.UID))
}

// quarantineClearTarget is a lifecycle veto, not a promotion fence. The Pod
// version conditions the eventual write, but topology is not part of that write.
func (r *ShardReconciler) quarantineClearTarget(
	ctx context.Context,
	store topoclient.Store,
	shard *multigresv1alpha1.Shard,
	pod *corev1.Pod,
) (*corev1.Pod, error) {
	if quarantineHeldPod(shard, pod) {
		return nil, errQuarantineHold
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	latest := &multigresv1alpha1.Shard{}
	fresh := &corev1.Pod{}
	if err := r.disruptionReader().Get(ctx, client.ObjectKeyFromObject(shard), latest); err != nil {
		return nil, fmt.Errorf("get Shard for quarantine clearance: %w", err)
	}
	if latest.UID != shard.UID || latest.Generation != shard.Generation ||
		!latest.DeletionTimestamp.IsZero() {
		return nil, fmt.Errorf("shard changed during quarantine clearance")
	}
	if err := r.disruptionReader().Get(ctx, client.ObjectKeyFromObject(pod), fresh); err != nil {
		return nil, fmt.Errorf("get Pod for quarantine clearance: %w", err)
	}
	if fresh.UID != pod.UID ||
		fresh.Annotations[metadata.AnnotationDrainState] != pod.Annotations[metadata.AnnotationDrainState] {
		return nil, fmt.Errorf("pod %s or its drain changed during quarantine clearance", pod.Name)
	}
	if quarantineHeldPod(latest, fresh) {
		return nil, errQuarantineHold
	}

	cells := topo.CollectCells(latest)
	for _, cell := range append(slices.Clone(latest.Status.Cells), multigresv1alpha1.CellName(fresh.Labels[metadata.LabelMultigresCell])) {
		if cell != "" && !slices.Contains(cells, string(cell)) {
			cells = append(cells, string(cell))
		}
	}
	ref := latest.Spec.GlobalTopoServer
	address, root, hasClaim := poolerTopologyArgs(fresh)
	if hasClaim && (address != ref.Address || root != ref.RootPath) {
		source := trustedSource(latest, address, root)
		if source == nil {
			if !allowSupervisedTopology(latest, address, root) {
				if err := r.persistTopologyClearance(ctx, shard, latest); err != nil {
					return nil, err
				}
				return nil, errQuarantineHold
			}
			if err := r.persistTopologyClearance(ctx, shard, latest); err != nil {
				return nil, err
			}
		} else {
			id, err := r.topologyStoreID(ctx, latest, source.Ref)
			if err != nil {
				return nil, fmt.Errorf(
					"verify trusted source topology for Pod %s: %w",
					pod.Name,
					err,
				)
			}
			if id != source.StoreID {
				noteTopologyClearance(
					latest,
					metav1.ConditionFalse,
					"SourceIdentityChanged",
					fmt.Sprintf(
						"Backend identity changed at trusted source %s. Restore the previous topology or retire its Pods under supervision.",
						source.Ref.Address,
					),
				)
				if err := r.persistTopologyClearance(ctx, shard, latest); err != nil {
					return nil, err
				}
				return nil, errQuarantineHold
			}
			old := latest.DeepCopy()
			old.Spec.GlobalTopoServer = source.Ref
			oldStore, err := r.topoStore(ctx, old)
			if err != nil {
				return nil, fmt.Errorf("open trusted source topology: %w", err)
			}
			if oldStore == nil {
				return nil, fmt.Errorf("trusted source topology unavailable")
			}
			defer func() { _ = oldStore.Close() }()
			if err := r.observeQuarantineVeto(
				ctx,
				oldStore,
				shard,
				latest,
				fresh,
				cells,
			); err != nil {
				return nil, err
			}
		}
	} else if current := latest.Status.CurrentTopology; current != nil && current.Ref == ref {
		id, err := r.topologyStoreID(ctx, latest, ref)
		if err != nil {
			return nil, fmt.Errorf("verify configured topology identity: %w", err)
		}
		if id != current.StoreID {
			noteTopologyClearance(
				latest,
				metav1.ConditionFalse,
				"SourceIdentityChanged",
				fmt.Sprintf(
					"Backend identity changed at %s without a topology reference change. Retire the old Pods under supervision.",
					ref.Address,
				),
			)
			if err := r.persistTopologyClearance(ctx, shard, latest); err != nil {
				return nil, err
			}
			return nil, errQuarantineHold
		}
	}

	if store == nil {
		var err error
		store, err = r.topoStore(ctx, latest)
		if err != nil {
			return nil, fmt.Errorf("open configured topology for quarantine clearance: %w", err)
		}
		if store == nil {
			return nil, fmt.Errorf("configured topology unavailable")
		}
		defer func() { _ = store.Close() }()
	}
	if err := r.observeQuarantineVeto(ctx, store, shard, latest, fresh, cells); err != nil {
		return nil, err
	}
	return fresh, nil
}

func (r *ShardReconciler) persistTopologyClearance(
	ctx context.Context,
	dst, src *multigresv1alpha1.Shard,
) error {
	if condition := meta.FindStatusCondition(
		src.Status.Conditions,
		conditionQuarantineTopology,
	); condition != nil {
		meta.SetStatusCondition(&dst.Status.Conditions, *condition)
		return r.patchStatus(ctx, dst, dst.Status.Phase)
	}
	return nil
}

func (r *ShardReconciler) observeQuarantineVeto(ctx context.Context, store topoclient.Store,
	shard, latest *multigresv1alpha1.Shard, pod *corev1.Pod, cells []string,
) error {
	quarantined, primary := false, false
	var readErr error
	for _, cell := range cells {
		poolers, err := store.GetMultipoolersByCell(ctx, cell, topo.ShardFilter(latest))
		if err != nil {
			readErr = errors.Join(
				readErr,
				fmt.Errorf("read quarantine lifecycle in cell %q: %w", cell, err),
			)
			continue
		}
		for _, pooler := range poolers {
			if topo.PodMatchesPooler(pod.Name, pooler) {
				primary = primary || topo.IsPrimaryPooler(pooler.Multipooler)
				quarantined = quarantined || topo.IsQuarantinedPooler(pooler.Multipooler)
			}
		}
	}
	if !quarantined {
		return readErr
	}
	base := latest.DeepCopy()
	if latest.Status.QuarantineHeldPods == nil {
		latest.Status.QuarantineHeldPods = make(map[string]string)
	}
	latest.Status.QuarantineHeldPods[pod.Name] = string(pod.UID)
	if !slices.Contains(latest.Status.QuarantinedPods, pod.Name) {
		latest.Status.QuarantinedPods = append(latest.Status.QuarantinedPods, pod.Name)
		slices.Sort(latest.Status.QuarantinedPods)
	}
	if primary {
		if latest.Status.PodRoles == nil {
			latest.Status.PodRoles = make(map[string]string)
		}
		latest.Status.PodRoles[pod.Name] = "PRIMARY"
	}
	if err := r.Status().
		Patch(ctx, latest, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}), client.FieldOwner(ownership.ManagerShard)); err != nil {
		return fmt.Errorf("record quarantine hold for Pod %s: %w", pod.Name, err)
	}
	shard.Status.QuarantineHeldPods = maps.Clone(latest.Status.QuarantineHeldPods)
	shard.Status.QuarantinedPods = slices.Clone(latest.Status.QuarantinedPods)
	if primary {
		if shard.Status.PodRoles == nil {
			shard.Status.PodRoles = make(map[string]string)
		}
		shard.Status.PodRoles[pod.Name] = "PRIMARY"
	}
	if r.Recorder != nil {
		r.Recorder.Eventf(
			shard,
			"Warning",
			"QuarantineRemediationBlocked",
			"Quarantined pod %s needs supervised recovery; retaining the pod and its data PVC.",
			pod.Name,
		)
	}
	return errQuarantineHold
}
