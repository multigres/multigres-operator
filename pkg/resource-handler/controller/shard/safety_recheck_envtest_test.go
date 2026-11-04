//go:build integration

package shard

import (
	"context"
	"testing"
	"time"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
)

func TestLiteQuotaPublishesOnlyWhileWaiting(t *testing.T) {
	f := newShardUnderQuota(t, "quota-status", true)
	ctx, c, r := t.Context(), f.c, f.r
	available := func() (string, multigresv1alpha1.ShardStatus) {
		shard := &multigresv1alpha1.Shard{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(f.shard), shard))
		cond := meta.FindStatusCondition(shard.Status.Conditions, "Available")
		require.NotNil(t, cond)
		return cond.Message, shard.Status
	}
	f.quota(t, "team-pods", corev1.ResourcePods, "5", "5")
	require.Equal(t, quotaHoldFloor, f.reconcileUntilOverQuota(t).RequeueAfter)
	turnedDownAt := f.now

	// Status is written at the start of a pass, so the next one reports it.
	f.now = f.now.Add(time.Second)
	res, err := r.Reconcile(ctx, f.request)
	require.NoError(t, err)
	require.Equal(t, quotaHoldFloor-time.Second, res.RequeueAfter)
	podName := BuildPoolPodName(f.shard, "default", "zone1", 0)
	want := "0/1 pods ready; pod " + podName +
		" waiting on ResourceQuota team-pods (pods) since " +
		turnedDownAt.UTC().Format(time.RFC3339)
	message, status := available()
	require.Equal(t, want, message)

	// Follow the returned deadlines, as the workqueue would. The first
	// five-second hold has one scheduled retry, not the independent
	// error limiter's several subsecond retries. Extra watch-driven
	// passes do not send a create and still request the same deadline.
	f.quota(t, "team-pods", corev1.ResourcePods, "5", "7")
	sent := f.sent
	for range 5 {
		again, err := r.Reconcile(ctx, f.request)
		require.NoError(t, err)
		require.Equal(t, res.RequeueAfter, again.RequeueAfter)
	}
	require.Equal(t, sent, f.sent, "a create was sent within the pod's wait")
	for i, seconds := range []int{10, 20, 40, 80, 160, 300, 300, 300} {
		f.now = f.now.Add(res.RequeueAfter)
		res, err = r.Reconcile(ctx, f.request)
		require.NoError(t, err)
		require.Equal(t, time.Duration(seconds)*time.Second, res.RequeueAfter)
		require.Equal(t, sent+i+1, f.sent, "each scheduled hold expiry gets one create")
	}
	message, sameStatus := available()
	require.Equal(t, want, message)
	require.Equal(t, status, sameStatus, "the waiting passes changed the Shard's status")

	// Only the quota changes after the prolonged stall. The retry at the
	// cap must try the create, without relying on an event or queue backoff.
	f.quota(t, "team-pods", corev1.ResourcePods, "5", "4")
	f.now = f.now.Add(res.RequeueAfter)
	_, err = r.Reconcile(ctx, f.request)
	require.NoError(t, err)
	require.NoError(
		t,
		c.Get(ctx, client.ObjectKey{Namespace: "default", Name: podName}, &corev1.Pod{}),
	)
	_, _ = r.Reconcile(ctx, f.request)
	message, _ = available()
	require.Equal(t, "0/1 pods ready", message)
	_, final := available()
	cnd := meta.FindStatusCondition(final.Conditions, rollingUpdateCondition)
	if cnd != nil {
		require.NotEqual(t, "RolloutBlocked", cnd.Reason, cnd.Message)
	}
}

func TestLateSurgeQuotaPublishesOnlyFinalVerdict(t *testing.T) {
	f := newShardUnderQuota(t, "late-quota", false)
	ctx, s := t.Context(), f.shard
	z := s.Spec.Pools["default"]
	z.Cells = []multigresv1alpha1.CellName{"zone2"}
	z.ReplicasPerCell = ptr.To(int32(2))
	s.Spec.Pools["support"] = z
	s.Spec.Multiorch.Cells = []multigresv1alpha1.CellName{"zone1", "zone2"}
	s.Spec.DurabilityPolicy = multiCellAtLeast2Policy
	require.NoError(t, f.c.Update(ctx, s))
	old := s.DeepCopy()
	old.Spec.Images.PgBackRestd = "old:v0"
	pod := seedReviewPoolPod(t, f, old, "default", "zone1", 0, false, false)
	pod.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.PodReady, Status: corev1.ConditionFalse},
		{Type: corev1.PodInitialized, Status: corev1.ConditionTrue},
	}
	require.NoError(t, f.c.Status().Update(ctx, pod))
	for i := range 2 {
		seedReviewPoolPod(t, f, s.DeepCopy(), "support", "zone2", i, true, false)
	}
	observeHealthyDisruption(t, f.r, s, "default", "zone1")
	f.quota(t, "full", corev1.ResourcePods, "3", "3")
	var reasons []string
	f.r.Client = interceptor.NewClient(
		f.c,
		interceptor.Funcs{
			SubResourcePatch: func(ctx context.Context, c client.Client, sr string, o client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
				if u, ok := o.(*unstructured.Unstructured); ok {
					conds, _, _ := unstructured.NestedSlice(u.Object, "status", "conditions")
					for _, x := range conds {
						m := x.(map[string]any)
						if m["type"] == rollingUpdateCondition {
							reasons = append(reasons, m["reason"].(string))
						}
					}
				}
				return c.SubResource(sr).Patch(ctx, o, p, opts...)
			},
		},
	)
	for i := range 4 {
		reasons = nil
		res, err := f.r.Reconcile(ctx, f.request)
		require.NoError(t, err)
		t.Log(i, res, reasons)
		require.True(t, f.r.quotaWaiting.waiting(f.request.NamespacedName))
		if i == 0 {
			require.Equal(t, []string{"RolloutBlocked"}, reasons)
		} else {
			require.Empty(t, reasons, "unchanged quota should not rewrite condition")
		}
	}
}

func TestDisabledDemandDoesNotBlockAndStaleGrantRevoked(t *testing.T) {
	for _, disabled := range []bool{false, true} {
		name := "pending-deletion"
		if disabled {
			name = "disabled"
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
			peer.Annotations[metadata.AnnotationMaintenanceReady] = "true"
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
			if disabled {
				other.Labels["multigres.com/reconcile"] = "disabled"
			}
			require.NoError(t, f.c.Create(ctx, other))
			missing := BuildPoolPodName(other, "default", "zone1", 0)
			surge := BuildPoolPodName(owner, "default", "zone1", 1)
			f.quota(t, "full", corev1.ResourcePods, "3", "2")
			pass := func(s *multigresv1alpha1.Shard) {
				_, err := f.r.Reconcile(ctx, requestOf(s))
				require.NoError(t, err)
			}
			pass(owner)
			p := &corev1.Pod{}
			require.NoError(t, f.c.Get(ctx, client.ObjectKeyFromObject(peer), p))
			q := &multigresv1alpha1.Shard{}
			require.NoError(t, f.c.Get(ctx, client.ObjectKeyFromObject(owner), q))
			t.Logf(
				"blocked=%+v retained-grant=%s",
				meta.FindStatusCondition(q.Status.Conditions, rollingUpdateCondition),
				p.Annotations[metadata.AnnotationMaintenanceReady],
			)
			t.Log(missing, surge)
			require.NotEqual(t, "true", p.Annotations[metadata.AnnotationMaintenanceReady])
			surgeKey := client.ObjectKey{Namespace: owner.Namespace, Name: surge}
			if !disabled {
				require.True(t, apierrors.IsNotFound(f.c.Get(ctx, surgeKey, &corev1.Pod{})))
				require.Contains(
					t,
					meta.FindStatusCondition(q.Status.Conditions, rollingUpdateCondition).Message,
					missing,
				)
				before := other.DeepCopy()
				other.Annotations = map[string]string{
					multigresv1alpha1.AnnotationPendingDeletion: "true",
				}
				require.NoError(t, f.c.Update(ctx, other))
				require.True(
					t,
					surgeDemandChanged.Update(
						event.TypedUpdateEvent[*multigresv1alpha1.Shard]{
							ObjectOld: before,
							ObjectNew: other,
						},
					),
				)
				require.Equal(
					t,
					[]ctrl.Request{requestOf(owner)},
					f.r.enqueueSurgesForSlot(ctx, other),
				)
				pass(owner)
			}
			require.NoError(t, f.c.Get(ctx, surgeKey, &corev1.Pod{}))
		})
	}
}
