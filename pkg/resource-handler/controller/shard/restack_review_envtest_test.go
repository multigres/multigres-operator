//go:build integration

package shard

import (
	"testing"

	cm "github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/data-handler/poolerclient"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
	"github.com/multigres/multigres/go/common/rpcclient"
	"github.com/multigres/multigres/go/common/topoclient"
	"github.com/multigres/multigres/go/common/topoclient/memorytopo"
)

func seedReviewPoolPod(
	t *testing.T,
	f *shardUnderQuota,
	spec *multigresv1alpha1.Shard,
	pool, cell string,
	ordinal int,
	ready, surge bool,
) *corev1.Pod {
	t.Helper()
	ctx := t.Context()
	stampPostgresConfigHashes(spec, f.r.renderEffectiveConfig(ctx, spec))
	pod, err := BuildPoolPod(
		spec,
		pool,
		cell,
		spec.Spec.Pools[multigresv1alpha1.PoolName(pool)],
		ordinal,
		f.r.Scheme,
	)
	require.NoError(t, err)
	if surge {
		pod.Annotations[metadata.AnnotationMaintenanceSurge] = "true"
	}
	require.NoError(t, f.c.Create(ctx, pod))
	pod.Status.Phase = corev1.PodRunning
	if ready {
		pod.Status.Conditions = []corev1.PodCondition{
			{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			{Type: PoolerDataReadyCondition, Status: corev1.ConditionTrue},
		}
	}
	require.NoError(t, f.c.Status().Update(ctx, pod))
	return pod
}

func reviewDrain(t *testing.T, f *shardUnderQuota, pod *corev1.Pod) string {
	t.Helper()
	live := &corev1.Pod{}
	require.NoError(t, f.c.Get(t.Context(), client.ObjectKeyFromObject(pod), live))
	return live.Annotations[metadata.AnnotationDrainState]
}

func emptyReviewTopology(t *testing.T, f *shardUnderQuota, cells ...string) {
	t.Helper()
	if len(cells) == 0 {
		cells = []string{"zone1"}
	}
	store, factory := memorytopo.NewServerAndFactory(t.Context(), cells...)
	t.Cleanup(func() { _ = store.Close() })
	f.r.CreateTopoStore = func(*multigresv1alpha1.Shard) (topoclient.Store, error) {
		return topoclient.NewWithFactory(
			factory,
			"",
			[]string{""},
			topoclient.NewDefaultTopoConfig(),
		), nil
	}
	f.r.PoolerClients = poolerclient.Static(rpcclient.NewFakeClient())
}

func TestTopologyStrandedPoolsContinueThroughAdmissionRefusal(t *testing.T) {
	f := newShardUnderQuota(t, "topology-refusal", false, "other")
	ctx := t.Context()
	old := f.shard.DeepCopy()
	old.Spec.GlobalTopoServer = oldGlobalTopo
	refused := seedReviewPoolPod(t, f, old, "default", "zone1", 0, false, false)
	accepted := seedReviewPoolPod(t, f, old, "other", "zone1", 0, false, false)
	verdict := &dryRunVerdict{
		errFor: map[string]error{
			refused.Name: forbiddenPod("replacement request exceeds LimitRange maximum"),
		},
	}
	f.r.Client = interceptor.NewClient(f.c, verdict.funcs())
	emptyReviewTopology(t, f)
	_, err := f.r.Reconcile(ctx, f.request)
	require.NoError(t, err)
	require.Len(t, verdict.probes, 2)
	require.Equal(t, refused.Name, verdict.probes[0].Name)
	require.Equal(t, accepted.Name, verdict.probes[1].Name)
	require.Empty(t, reviewDrain(t, f, refused))
	require.Equal(t, metadata.DrainStateRequested, reviewDrain(t, f, accepted))
}

func setReviewStuckStatus(pod *corev1.Pod) {
	pod.Status.Phase = corev1.PodPending
	pod.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.PodInitialized, Status: corev1.ConditionFalse},
	}
	pod.Status.InitContainerStatuses = []corev1.ContainerStatus{
		{Name: PgBackRestSidecarContainerName, Started: ptr.To(false)},
	}
}

func TestQuotaFallbackDoesNotDrainPrimaryInOldTopology(t *testing.T) {
	f := newShardUnderQuota(t, "old-primary", false, "other")
	ctx := t.Context()
	old := f.shard.DeepCopy()
	old.Spec.GlobalTopoServer = oldGlobalTopo
	primary := seedReviewPoolPod(t, f, old, "other", "zone1", 0, false, false)
	primary.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.PodInitialized, Status: corev1.ConditionTrue},
		{Type: corev1.ContainersReady, Status: corev1.ConditionTrue},
		{Type: corev1.PodReady, Status: corev1.ConditionFalse},
		{Type: PoolerDataReadyCondition, Status: corev1.ConditionFalse},
	}
	require.NoError(t, f.c.Status().Update(ctx, primary))
	extra := seedReviewPoolPod(t, f, f.shard.DeepCopy(), "other", "zone1", 1, true, false)
	oldStore, oldFactory := memorytopo.NewServerAndFactory(ctx, "zone1")
	t.Cleanup(func() { _ = oldStore.Close() })
	require.NoError(t, oldStore.RegisterMultipooler(ctx, &cm.Multipooler{
		Id: &cm.ID{
			Cell: "zone1",
			Name: primary.Name,
		},
		Hostname: primary.Name,
		Type:     cm.PoolerType_PRIMARY,
		ShardRef: &cm.ShardRef{
			Database:   string(f.shard.Spec.DatabaseName),
			TableGroup: string(f.shard.Spec.TableGroupName), Shard: string(f.shard.Spec.ShardName),
		},
	}, false))
	emptyReviewTopology(t, f)
	newStore := f.r.CreateTopoStore
	f.r.CreateTopoStore = func(s *multigresv1alpha1.Shard) (topoclient.Store, error) {
		if s.Spec.GlobalTopoServer.Address == oldGlobalTopo.Address {
			return topoclient.NewWithFactory(
				oldFactory,
				"",
				[]string{""},
				topoclient.NewDefaultTopoConfig(),
			), nil
		}
		return newStore(s)
	}
	f.quota(t, "full", corev1.ResourcePods, "2", "2")
	_, err := f.r.Reconcile(ctx, f.request)
	require.NoError(t, err)
	require.True(t, f.r.quotaWaiting.waiting(f.request.NamespacedName))
	require.Empty(t, reviewDrain(t, f, primary))
	require.Empty(t, reviewDrain(t, f, extra))
}

func TestNamespaceDesiredSlotsPrecedeSurges(t *testing.T) {
	for _, ownerFirst := range []bool{true, false} {
		name := "desired-first"
		if ownerFirst {
			name = "surge-first"
		}
		t.Run(name, func(t *testing.T) {
			f := newShardUnderQuota(t, name, false)
			ctx, owner := t.Context(), f.shard
			pool := owner.Spec.Pools["default"]
			pool.Cells = append(pool.Cells, "zone2")
			owner.Spec.Pools["default"] = pool
			owner.Spec.DurabilityPolicy = multiCellAtLeast2Policy
			owner.Spec.Multiorch.Cells = pool.Cells
			require.NoError(t, f.c.Update(ctx, owner))
			peer := seedReviewPoolPod(t, f, owner.DeepCopy(), "default", "zone1", 0, true, false)
			peer.Annotations[metadata.AnnotationMaintenanceRequested] = "true"
			require.NoError(t, f.c.Update(ctx, peer))
			seedReviewPoolPod(t, f, owner.DeepCopy(), "default", "zone2", 0, true, false)
			other := owner.DeepCopy()
			other.ObjectMeta = metav1.ObjectMeta{
				Name:      "other-shard",
				Namespace: owner.Namespace,
				Labels:    map[string]string{metadata.LabelMultigresCluster: "other-cluster"},
			}
			other.Spec.DurabilityPolicy = ""
			pool.Cells = []multigresv1alpha1.CellName{"zone1"}
			other.Spec.Pools["default"] = pool
			other.Spec.Multiorch.Cells = pool.Cells
			require.NoError(t, f.c.Create(ctx, other))
			missing := BuildPoolPodName(other, "default", "zone1", 0)
			surge := BuildPoolPodName(owner, "default", "zone1", 1)
			f.quota(t, "full", corev1.ResourcePods, "3", "2")
			pass := func(s *multigresv1alpha1.Shard) {
				_, err := f.r.Reconcile(ctx, requestOf(s))
				require.NoError(t, err)
			}
			if ownerFirst {
				pass(owner)
				live := &multigresv1alpha1.Shard{}
				require.NoError(t, f.c.Get(ctx, client.ObjectKeyFromObject(owner), live))
				cond := meta.FindStatusCondition(live.Status.Conditions, rollingUpdateCondition)
				require.NotNil(t, cond)
				require.Contains(t, cond.Message, missing)
				require.Empty(t, f.r.enqueueSurgesForSlot(ctx, peer))
			}
			pass(other)
			desired := &corev1.Pod{}
			require.NoError(
				t,
				f.c.Get(ctx, client.ObjectKey{Namespace: owner.Namespace, Name: missing}, desired),
			)
			if ownerFirst {
				require.Equal(
					t,
					[]reconcile.Request{requestOf(owner)},
					f.r.enqueueSurgesForSlot(ctx, desired),
				)
			}
			pass(owner)
			require.True(
				t,
				apierrors.IsNotFound(
					f.c.Get(
						ctx,
						client.ObjectKey{Namespace: owner.Namespace, Name: surge},
						&corev1.Pod{},
					),
				),
			)
			require.Empty(t, reviewDrain(t, f, peer))
		})
	}
}
