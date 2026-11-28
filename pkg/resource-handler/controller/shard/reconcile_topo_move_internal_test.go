package shard

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
)

const (
	topoMovePool = "pool-1"
	topoMoveCell = "zone1"
)

var (
	oldGlobalTopo = multigresv1alpha1.GlobalTopoServerRef{
		Address:        "old-topo.default.svc:2379",
		RootPath:       "/multigres/global",
		Implementation: "etcd",
	}
	newGlobalTopo = multigresv1alpha1.GlobalTopoServerRef{
		Address:        "https://shared-topo.shared.svc:2379",
		RootPath:       "/multigres/project/global",
		Implementation: "etcd",
	}
)

func topoMoveScheme() *runtime.Scheme {
	scheme := runtime.NewScheme()
	_ = multigresv1alpha1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)
	return scheme
}

func topoMovePoolSpec() multigresv1alpha1.PoolSpec {
	return multigresv1alpha1.PoolSpec{
		ReplicasPerCell: ptr.To(int32(3)),
		Cells:           []multigresv1alpha1.CellName{topoMoveCell},
		Storage:         multigresv1alpha1.StorageSpec{Size: "10Gi"},
	}
}

func topoMoveShard(topo multigresv1alpha1.GlobalTopoServerRef) *multigresv1alpha1.Shard {
	return &multigresv1alpha1.Shard{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-shard",
			Namespace: "default",
			UID:       "shard-uid",
			Labels:    map[string]string{metadata.LabelMultigresCluster: "test-cluster"},
		},
		Spec: multigresv1alpha1.ShardSpec{
			DatabaseName:     "db",
			TableGroupName:   "tg",
			ShardName:        "s1",
			GlobalTopoServer: topo,
			Pools: map[multigresv1alpha1.PoolName]multigresv1alpha1.PoolSpec{
				topoMovePool: topoMovePoolSpec(),
			},
		},
	}
}

// buildTopoMovePod builds pool pod index as the operator would have for a
// shard on topo, with its pooler readiness gate, and so PodReady, set to
// ready.
func TestPodUsesDifferentTopology(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*corev1.Pod)
		want   bool
	}{
		{name: "current"},
		{name: "old ready primary or replica", change: func(p *corev1.Pod) {
			for i := range p.Spec.Containers {
				if p.Spec.Containers[i].Name == multipoolerContainerName {
					p.Spec.Containers[i].Args = append(p.Spec.Containers[i].Args, topoGlobalAddressFlag+oldGlobalTopo.Address)
				}
			}
			p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
		}, want: true},
		{name: "different root with existing drain", change: func(p *corev1.Pod) {
			for i := range p.Spec.Containers {
				if p.Spec.Containers[i].Name == multipoolerContainerName {
					p.Spec.Containers[i].Args = append(p.Spec.Containers[i].Args, topoGlobalRootFlag+oldGlobalTopo.RootPath)
				}
			}
			p.Annotations[metadata.AnnotationDrainState] = metadata.DrainStateReadyForDeletion
		}, want: true},
		{name: "unknown topology", change: func(p *corev1.Pod) {
			for i := range p.Spec.Containers {
				if p.Spec.Containers[i].Name == multipoolerContainerName {
					p.Spec.Containers[i].Args = nil
				}
			}
		}, want: true},
		{name: "no multipooler", change: func(p *corev1.Pod) { p.Spec.Containers = nil }, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod, err := BuildPoolPod(topoMoveShard(newGlobalTopo), topoMovePool, topoMoveCell,
				topoMovePoolSpec(), 0, topoMoveScheme())
			if err != nil {
				t.Fatal(err)
			}
			if tc.change != nil {
				tc.change(pod)
			}
			if got := podUsesDifferentTopology(pod, newGlobalTopo); got != tc.want {
				t.Errorf("podUsesDifferentTopology() = %v, want %v", got, tc.want)
			}
		})
	}
}
