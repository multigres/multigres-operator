package shard

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/multigres/multigres/go/common/topoclient"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/data-handler/topo"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
	pvcutil "github.com/multigres/multigres-operator/pkg/util/pvc"
)

var errQuarantineHold = errors.New("quarantine status is positive or unverified")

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

// quarantineClearTarget checks only the new quarantine veto. Whether an
// ordinary drain has sufficient role, cohort or rollout evidence is decided
// by the existing drain protocol, not by this lifecycle check.
func (r *ShardReconciler) quarantineClearTarget(
	ctx context.Context,
	store topoclient.Store,
	shard *multigresv1alpha1.Shard,
	pod *corev1.Pod,
) (*corev1.Pod, bool) {
	if quarantinedPod(shard, pod.Name) {
		return nil, false
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	latest := &multigresv1alpha1.Shard{}
	fresh := &corev1.Pod{}
	if r.disruptionReader().Get(ctx, client.ObjectKeyFromObject(shard), latest) != nil ||
		latest.UID != shard.UID || latest.Generation != shard.Generation ||
		!latest.DeletionTimestamp.IsZero() || quarantinedPod(latest, pod.Name) ||
		r.disruptionReader().Get(ctx, client.ObjectKeyFromObject(pod), fresh) != nil ||
		fresh.UID != pod.UID || fresh.Annotations[metadata.AnnotationDrainState] != pod.Annotations[metadata.AnnotationDrainState] {
		return nil, false
	}
	if store == nil {
		var err error
		store, err = r.topoStore(ctx, latest)
		if err != nil || store == nil {
			return nil, false
		}
		defer func() { _ = store.Close() }()
	}
	cells := topo.CollectCells(latest)
	for _, cell := range append(slices.Clone(latest.Status.Cells), multigresv1alpha1.CellName(fresh.Labels[metadata.LabelMultigresCell])) {
		if cell != "" && !slices.Contains(cells, string(cell)) {
			cells = append(cells, string(cell))
		}
	}
	if !quarantineClearInCells(ctx, store, latest, fresh.Name, cells) {
		return nil, false
	}
	// During migration a pod can still publish lifecycle to its old topology.
	// The absence of an entry in the new topology alone is not clearance.
	if previous := previousPoolerTopology(fresh, latest); previous != nil {
		oldStore, err := r.topoStore(ctx, previous)
		if err != nil || oldStore == nil {
			return nil, false
		}
		defer func() { _ = oldStore.Close() }()
		if !quarantineClearInCells(ctx, oldStore, previous, fresh.Name, cells) {
			return nil, false
		}
	}
	return fresh, true
}

func quarantineClearInCells(
	ctx context.Context,
	store topoclient.Store,
	shard *multigresv1alpha1.Shard,
	podName string,
	cells []string,
) bool {
	for _, cell := range cells {
		poolers, err := store.GetMultipoolersByCell(ctx, cell, topo.ShardFilter(shard))
		if err != nil {
			return false
		}
		for _, pooler := range poolers {
			if topo.PodMatchesPooler(podName, pooler) &&
				topo.IsQuarantinedPooler(pooler.Multipooler) {
				return false
			}
		}
	}
	return true
}

func previousPoolerTopology(
	pod *corev1.Pod,
	shard *multigresv1alpha1.Shard,
) *multigresv1alpha1.Shard {
	containers := slices.Clone(pod.Spec.Containers)
	for _, c := range pod.Spec.InitContainers {
		if c.Name == multipoolerContainerName && c.RestartPolicy != nil &&
			*c.RestartPolicy == corev1.ContainerRestartPolicyAlways {
			containers = append(containers, c)
		}
	}
	for _, c := range containers {
		if c.Name != multipoolerContainerName {
			continue
		}
		var address, root string
		for _, arg := range c.Args {
			if value, ok := strings.CutPrefix(arg, topoGlobalAddressFlag); ok {
				address = value
			}
			if value, ok := strings.CutPrefix(arg, topoGlobalRootFlag); ok {
				root = value
			}
		}
		if address == "" || root == "" ||
			address == shard.Spec.GlobalTopoServer.Address &&
				root == shard.Spec.GlobalTopoServer.RootPath {
			return nil
		}
		previous := shard.DeepCopy()
		previous.Spec.GlobalTopoServer.Address = address
		previous.Spec.GlobalTopoServer.RootPath = root
		return previous
	}
	return nil
}
