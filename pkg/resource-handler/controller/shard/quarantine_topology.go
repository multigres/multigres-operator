package shard

import (
	"context"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/data-handler/topo"
)

const (
	annotationSupervisedTopologyClearance = "multigres.com/supervised-topology-clearance"
	conditionQuarantineTopology           = "QuarantineTopologyClearance"
)

// poolerTopologyArgs describes the Pod's claimed source, not a dial target.
func poolerTopologyArgs(pod *corev1.Pod) (address, root string, ok bool) {
	containers := slices.Clone(pod.Spec.Containers)
	for _, c := range pod.Spec.InitContainers {
		if c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways {
			containers = append(containers, c)
		}
	}
	for _, c := range containers {
		if c.Name != multipoolerContainerName {
			continue
		}
		for _, arg := range c.Args {
			if value, found := strings.CutPrefix(arg, topoGlobalAddressFlag); found {
				address = value
			}
			if value, found := strings.CutPrefix(arg, topoGlobalRootFlag); found {
				root = value
			}
		}
		return address, root, address != "" && root != ""
	}
	return "", "", false
}

func (r *ShardReconciler) topologyStoreID(ctx context.Context, shard *multigresv1alpha1.Shard,
	ref multigresv1alpha1.GlobalTopoServerRef,
) (string, error) {
	if r.ReadTopologyStoreID != nil {
		return r.ReadTopologyStoreID(ctx, shard.Namespace, ref)
	}
	if r.CreateTopoStore != nil {
		// Custom stores have no etcd transport. They can supply their own identity.
		return "", nil
	}
	id, err := topo.ReadEtcdIdentity(ctx, r.disruptionReader(), shard.Namespace, ref, r.DialContext)
	if err != nil {
		return "", err
	}
	if id.StatusClusterID == 0 {
		return "", fmt.Errorf("topology at %s returned no backend identity", ref.Address)
	}
	return fmt.Sprintf("%x", id.StatusClusterID), nil
}

// recordTopology accepts a new operator-configured topology after its identity
// can be read. It retains the previous full ref, including its own TLS references.
// Until this is persisted, drain verification can still use the recorded current ref.
func (r *ShardReconciler) recordTopology(
	ctx context.Context,
	shard *multigresv1alpha1.Shard,
) error {
	ref := shard.Spec.GlobalTopoServer
	current := shard.Status.CurrentTopology
	if ref.Address == "" || (current != nil && current.Ref == ref) {
		return nil
	}
	id, err := r.topologyStoreID(ctx, shard, ref)
	if err != nil || id == "" {
		return err
	}
	shard.Status.PreviousTopology = current
	shard.Status.CurrentTopology = &multigresv1alpha1.ShardTopologyObservation{
		Ref:     ref,
		StoreID: id,
	}
	return nil
}

func trustedSource(
	shard *multigresv1alpha1.Shard,
	address, root string,
) *multigresv1alpha1.ShardTopologyObservation {
	for _, record := range []*multigresv1alpha1.ShardTopologyObservation{
		shard.Status.PreviousTopology, shard.Status.CurrentTopology,
	} {
		if record != nil && record.StoreID != "" && record.Ref.Address == address &&
			record.Ref.RootPath == root {
			return record
		}
	}
	return nil
}

func topologyClearanceValue(shard *multigresv1alpha1.Shard, address, root string) string {
	return fmt.Sprintf("%d %s %s", shard.Generation, address, root)
}

func noteTopologyClearance(
	shard *multigresv1alpha1.Shard,
	state metav1.ConditionStatus,
	reason, message string,
) {
	meta.SetStatusCondition(&shard.Status.Conditions, metav1.Condition{
		Type: conditionQuarantineTopology, Status: state, Reason: reason,
		ObservedGeneration: shard.Generation, Message: message,
	})
}

func allowSupervisedTopology(shard *multigresv1alpha1.Shard, address, root string) bool {
	value := topologyClearanceValue(shard, address, root)
	if shard.Annotations[annotationSupervisedTopologyClearance] == value {
		noteTopologyClearance(shard, metav1.ConditionTrue, "SupervisedClearance",
			fmt.Sprintf("Accepted supervised clearance for topology %s %s", address, root))
		return true
	}
	noteTopologyClearance(
		shard,
		metav1.ConditionFalse,
		"SourceUnverified",
		fmt.Sprintf(
			"Cannot verify previous topology %s %s. Fence and retire the old topology before setting %s to %q.",
			address,
			root,
			annotationSupervisedTopologyClearance,
			value,
		),
	)
	return false
}
