package shard

import (
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/monitoring"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
)

const (
	// sidecarDefaultStartupDeadline is the sidecar startup probe's period times
	// its failure threshold (5s x 60), used when a pod's probe cannot be read.
	sidecarDefaultStartupDeadline = 300 * time.Second

	// sidecarImagePullAllowance is added to the startup deadline because a
	// pod's age includes the time the kubelet spends pulling images, which the
	// startup probe does not start counting until after.
	sidecarImagePullAllowance = 120 * time.Second
)

// sidecarStartupOverdue is diagnostic only. Published kubelet status is
// not a lifetime history and must never authorize an exceptional drain.
//
// A container's Started flag is false both before its first start and while it
// restarts after a crash, so it cannot tell the two apart. The pod's
// Initialized condition can: kubelet sets it True while every init container
// has started or while any regular container is running or has run, so with it
// True the pod has served and keeps the gated path. It is recomputed on each
// sync rather than latched, which is why it is read as "nothing regular is
// running now" and not "never started".
//
// The previous run's exit code is deliberately not consulted. Kubelet kills a
// live sidecar that fails its startup probe with SIGTERM, which the sidecar
// handles and exits 0 on, so a clean exit does not mean it ever started.
func (r *ShardReconciler) sidecarStartupOverdue(pod *corev1.Pod, now time.Time) bool {
	if pod == nil || !pod.DeletionTimestamp.IsZero() ||
		pod.Annotations[metadata.AnnotationDrainState] != "" {
		return false
	}
	var spec *corev1.Container
	for i := range pod.Spec.InitContainers {
		if pod.Spec.InitContainers[i].Name == PgBackRestSidecarContainerName {
			spec = &pod.Spec.InitContainers[i]
		}
	}
	if spec == nil {
		return false
	}
	var status *corev1.ContainerStatus
	for i := range pod.Status.InitContainerStatuses {
		if pod.Status.InitContainerStatuses[i].Name == PgBackRestSidecarContainerName {
			status = &pod.Status.InitContainerStatuses[i]
		}
	}
	if status == nil || (status.Started != nil && *status.Started) {
		return false
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodInitialized && cond.Status == corev1.ConditionTrue {
			return false
		}
	}
	deadline := r.SidecarStartupDeadline
	if deadline <= 0 {
		deadline = sidecarStartupDeadline(spec)
	}
	return now.Sub(pod.CreationTimestamp.Time) >= deadline
}

// sidecarStartupDeadline is how long a pod may take to start its sidecar:
// the container's own startup probe budget (read from the pod, so it follows
// the builder) plus the image pull allowance.
func sidecarStartupDeadline(c *corev1.Container) time.Duration {
	budget := sidecarDefaultStartupDeadline
	if p := c.StartupProbe; p != nil && p.PeriodSeconds > 0 && p.FailureThreshold > 0 {
		budget = time.Duration(p.PeriodSeconds) * time.Duration(p.FailureThreshold) * time.Second
	}
	return budget + sidecarImagePullAllowance
}

// isLegacyStartupRepair marks drains from the removed startup bypass.
// Cancel them rather than completing an operation with no safety verdict.
func isLegacyStartupRepair(pod *corev1.Pod) bool {
	return strings.HasPrefix(pod.Annotations[metadata.AnnotationDrainReason], "startup-repair/")
}

func (r *ShardReconciler) reportStartupBlocked(shard *multigresv1alpha1.Shard, pods []string) {
	const condition = "StartupBlocked"
	monitoring.SetShardStartupBlocked(shard.Name, shard.Namespace, len(pods))
	before := meta.FindStatusCondition(shard.Status.Conditions, condition)
	if len(pods) == 0 {
		meta.RemoveStatusCondition(&shard.Status.Conditions, condition)
		return
	}
	slices.Sort(pods)
	message := fmt.Sprintf(
		"pgBackRest startup is blocked on %d pool Pod(s), including %s; check the sidecar logs. If the ordinary rollout remains blocked, verify serving state before manual recovery",
		len(pods),
		pods[0],
	)
	if before == nil || before.Message != message {
		r.Recorder.Event(shard, "Warning", condition, message)
	}
	meta.SetStatusCondition(&shard.Status.Conditions, metav1.Condition{
		Type: condition, Status: metav1.ConditionTrue, Reason: "PgBackRestStartupBlocked",
		Message: message, ObservedGeneration: shard.Generation,
	})
}
