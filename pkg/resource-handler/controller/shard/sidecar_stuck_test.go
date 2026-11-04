package shard

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

func TestSidecarStartupOverdueIsDiagnostic(t *testing.T) {
	r := &ShardReconciler{}
	now := time.Now()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.NewTime(now.Add(-time.Hour))},
		Spec: corev1.PodSpec{
			InitContainers: []corev1.Container{{Name: PgBackRestSidecarContainerName}},
		},
		Status: corev1.PodStatus{
			InitContainerStatuses: []corev1.ContainerStatus{
				{Name: PgBackRestSidecarContainerName, Started: ptr.To(false)},
			},
		},
	}
	require.True(t, r.sidecarStartupOverdue(pod, now))
	pod.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.PodInitialized, Status: corev1.ConditionTrue},
	}
	require.False(t, r.sidecarStartupOverdue(pod, now))
	pod.Status.Conditions = nil
	pod.CreationTimestamp = metav1.NewTime(now)
	require.False(t, r.sidecarStartupOverdue(pod, now))
}
