// Package drain implements the drain state machine for graceful pod removal.
package drain

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/monitoring"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
)

const (
	// DrainTimeout is the age at which the state machine can force a drain to end.
	DrainTimeout = 5 * time.Minute
)

// ExecuteDrainStateMachine advances a pod through its drain states.
func ExecuteDrainStateMachine(
	ctx context.Context,
	k8sClient client.Client,
	recorder record.EventRecorder,
	shard *multigresv1alpha1.Shard,
	pod *corev1.Pod,
) (bool, error) {
	logger := log.FromContext(ctx)

	if !inFlight(pod) {
		return false, nil
	}
	state := pod.Annotations[metadata.AnnotationDrainState]
	clusterName := shard.Labels[metadata.LabelMultigresCluster]

	started, err := drainStart(pod)
	if err != nil {
		logger.Error(err, "Malformed drain-requested-at annotation", "pod", pod.Name,
			"value", pod.Annotations[metadata.AnnotationDrainRequestedAt])
	}
	if !started.IsZero() && time.Since(started) > DrainTimeout {
		if err := patchDrainState(
			ctx,
			k8sClient,
			pod,
			metadata.DrainStateReadyForDeletion,
		); err != nil {
			if apierrors.IsConflict(err) {
				return true, nil
			}
			return false, err
		}
		logger.Info(
			"Drain timed out; marked pod ready for deletion",
			"pod",
			pod.Name,
			"state",
			state,
		)
		monitoring.IncrementDrainOperations(clusterName, shard.Name, "timeout")
		if recorder != nil {
			recorder.Eventf(
				shard,
				"Warning",
				"DrainTimeout",
				"Pod %s did not finish draining within %s (state %s, requested %s); forced ready-for-deletion",
				pod.Name,
				DrainTimeout,
				state,
				started.UTC().Format(time.RFC3339),
			)
		}
		return true, nil
	}

	switch state {
	case metadata.DrainStateRequested:
		logger.Info("Advancing drain state", "pod", pod.Name)
		return UpdateDrainState(ctx, k8sClient, pod, metadata.DrainStateDraining)

	case metadata.DrainStateDraining:
		return UpdateDrainState(ctx, k8sClient, pod, metadata.DrainStateAcknowledged)

	case metadata.DrainStateAcknowledged:
		monitoring.IncrementDrainOperations(clusterName, shard.Name, "success")
		if recorder != nil {
			recorder.Eventf(
				shard,
				"Normal",
				"DrainCompleted",
				"Pod %s is ready for deletion",
				pod.Name,
			)
		}
		return UpdateDrainState(ctx, k8sClient, pod, metadata.DrainStateReadyForDeletion)
	}

	return false, nil
}

func inFlight(pod *corev1.Pod) bool {
	state := pod.Annotations[metadata.AnnotationDrainState]
	return state != "" && state != metadata.DrainStateReadyForDeletion
}

func drainStart(pod *corev1.Pod) (time.Time, error) {
	if stamp := pod.Annotations[metadata.AnnotationDrainRequestedAt]; stamp != "" {
		started, err := time.Parse(time.RFC3339, stamp)
		if err != nil {
			return time.Time{}, err
		}
		if !started.IsZero() {
			return started, nil
		}
	}
	if !pod.DeletionTimestamp.IsZero() {
		return pod.DeletionTimestamp.Time, nil
	}
	return time.Time{}, nil
}

// Waits is the Shard-as-parent view of its pods: one DeletionWait per
// in-flight drain with a known start.
func Waits(shard *multigresv1alpha1.Shard, pods []corev1.Pod) []monitoring.DeletionWait {
	var waits []monitoring.DeletionWait
	for i := range pods {
		if !inFlight(&pods[i]) {
			continue
		}
		if started, _ := drainStart(&pods[i]); !started.IsZero() {
			waits = append(waits, monitoring.DeletionWait{
				Cluster: shard.Labels[metadata.LabelMultigresCluster],
				Name:    pods[i].Name,
				Since:   started,
			})
		}
	}
	return waits
}

// UpdateDrainState patches a pod's drain state annotation.
func UpdateDrainState(
	ctx context.Context,
	k8sClient client.Client,
	pod *corev1.Pod,
	newState string,
) (bool, error) {
	err := patchDrainState(ctx, k8sClient, pod, newState)
	return err == nil, err
}

func patchDrainState(
	ctx context.Context,
	k8sClient client.Client,
	pod *corev1.Pod,
	newState string,
) error {
	updated := pod.DeepCopy()
	if updated.Annotations == nil {
		updated.Annotations = make(map[string]string)
	}
	updated.Annotations[metadata.AnnotationDrainState] = newState
	if err := k8sClient.Patch(
		ctx,
		updated,
		client.MergeFromWithOptions(pod, client.MergeFromWithOptimisticLock{}),
	); err != nil {
		return fmt.Errorf("updating pod drain state to %s: %w", newState, err)
	}
	*pod = *updated
	return nil
}
