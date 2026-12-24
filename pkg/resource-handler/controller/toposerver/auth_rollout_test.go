package toposerver

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	api "github.com/multigres/multigres-operator/api/v1alpha1"
)

func authRolloutFixture(t *testing.T, ts *api.TopoServer) (*appsv1.StatefulSet, []corev1.Pod) {
	t.Helper()
	listener := ClientListenerOperatorOnly
	if ts.Status.AuthEnabled {
		listener = ClientListenerOpen
	}
	sts, err := BuildStatefulSet(ts, certScheme(), listener)
	require.NoError(t, err)
	sts.UID, sts.Generation = "topology-sts", 2
	n := *sts.Spec.Replicas
	sts.Status = appsv1.StatefulSetStatus{
		ObservedGeneration: sts.Generation, Replicas: n, UpdatedReplicas: n, ReadyReplicas: n,
		CurrentRevision: "new", UpdateRevision: "new",
	}
	pods := make([]corev1.Pod, n)
	for i := range pods {
		template := sts.Spec.Template.DeepCopy()
		pod := &pods[i]
		pod.ObjectMeta, pod.Spec = template.ObjectMeta, template.Spec
		pod.Name, pod.Namespace = fmt.Sprintf("%s-%d", sts.Name, i), sts.Namespace
		pod.OwnerReferences = []metav1.OwnerReference{
			*metav1.NewControllerRef(sts, appsv1.SchemeGroupVersion.WithKind("StatefulSet")),
		}
		pod.Labels[appsv1.StatefulSetRevisionLabel] = sts.Status.UpdateRevision
		pod.Status.Conditions = []corev1.PodCondition{
			{Type: corev1.PodReady, Status: corev1.ConditionTrue},
		}
	}
	return sts, pods
}

func TestAuthListenerRollout(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*appsv1.StatefulSet, []corev1.Pod)
	}{
		{
			"foreign StatefulSet",
			func(sts *appsv1.StatefulSet, _ []corev1.Pod) { sts.OwnerReferences = nil },
		},
		{
			"stale status",
			func(sts *appsv1.StatefulSet, _ []corev1.Pod) { sts.Status.ObservedGeneration-- },
		},
		{
			"unreplaced member",
			func(sts *appsv1.StatefulSet, _ []corev1.Pod) { sts.Status.UpdatedReplicas-- },
		},
		{
			"old revision",
			func(sts *appsv1.StatefulSet, _ []corev1.Pod) { sts.Status.CurrentRevision = "old" },
		},
		{
			"wrong template listener",
			func(sts *appsv1.StatefulSet, _ []corev1.Pod) { sts.Spec.Template.Spec.Containers[0].Env = nil },
		},
		{
			"missing ordinal",
			func(_ *appsv1.StatefulSet, pods []corev1.Pod) { pods[0].Name += "-extra" },
		},
		{
			"foreign pod",
			func(_ *appsv1.StatefulSet, pods []corev1.Pod) { pods[0].OwnerReferences = nil },
		},
		{"old pod revision", func(_ *appsv1.StatefulSet, pods []corev1.Pod) {
			pods[0].Labels[appsv1.StatefulSetRevisionLabel] = "old"
		}},
		{
			"wrong pod listener",
			func(_ *appsv1.StatefulSet, pods []corev1.Pod) { pods[0].Spec.Containers[0].Env = nil },
		},
		{
			"unready pod",
			func(_ *appsv1.StatefulSet, pods []corev1.Pod) { pods[0].Status.Conditions = nil },
		},
		{"terminating pod", func(_ *appsv1.StatefulSet, pods []corev1.Pod) {
			pods[0].DeletionTimestamp = ptr.To(metav1.Now())
			pods[0].Finalizers = []string{"test"}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ts := authManagedTopoServer("shared", "stores", "topology-ca")
			sts, pods := authRolloutFixture(t, ts)
			tt.mutate(sts, pods)
			r := &TopoServerReconciler{APIReader: rolloutTestClient(t, sts, pods)}
			ready, err := r.authBootstrapReady(t.Context(), ts)
			require.NoError(t, err)
			require.False(t, ready)
		})
	}
}

func rolloutTestClient(t *testing.T, sts *appsv1.StatefulSet, pods []corev1.Pod) client.Client {
	t.Helper()
	scheme := certScheme()
	require.NoError(t, appsv1.AddToScheme(scheme))
	objects := []client.Object{sts}
	for i := range pods {
		objects = append(objects, &pods[i])
	}
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()
}

func TestAuthListenerModes(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		ts := authManagedTopoServer("shared", "stores", "topology-ca")
		ts.Spec.Etcd.Replicas = ptr.To(int32(1))
		ts.Status.AuthEnabled = enabled
		sts, pods := authRolloutFixture(t, ts)
		r := &TopoServerReconciler{APIReader: rolloutTestClient(t, sts, pods)}
		ready, err := r.authBootstrapReady(t.Context(), ts)
		require.NoError(t, err)
		require.Equal(t, !enabled, ready)
	}

	ts := certTestTopoServer(&api.TopoTLSConfig{Enabled: ptr.To(true)})
	sts, _ := authRolloutFixture(t, ts)
	require.False(t, hasBootstrapListener(&sts.Spec.Template.Spec, servingCommonName(ts)))
}
