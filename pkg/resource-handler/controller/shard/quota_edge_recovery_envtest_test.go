//go:build integration

package shard

import (
	"context"
	"testing"
	"time"

	v "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
	"github.com/multigres/multigres/go/common/topoclient"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestRevokesLaterMaintenanceGrantBeforeEarlierQuotaDenial(t *testing.T) {
	f := newShardUnderQuota(t, "grantorder", false)
	ctx, s := t.Context(), f.shard
	pool := s.Spec.Pools["default"]
	z := pool
	z.Cells = []v.CellName{"zone2"}
	s.Spec.Pools["later"] = z
	s.Spec.Multiorch.Cells = []v.CellName{"zone1", "zone2"}
	s.Spec.DurabilityPolicy = multiCellAtLeast2Policy
	require.NoError(t, f.c.Update(ctx, s))
	p := seedReviewPoolPod(t, f, s.DeepCopy(), "later", "zone2", 0, true, false)
	p.Annotations[metadata.AnnotationMaintenanceRequested] = "true"
	p.Annotations[metadata.AnnotationMaintenanceReady] = "true"
	require.NoError(t, f.c.Update(ctx, p))
	f.quota(t, "full", corev1.ResourcePods, "1", "1")
	for range 2 {
		res, err := f.r.Reconcile(ctx, f.request)
		require.NoError(t, err)
		f.now = f.now.Add(res.RequeueAfter)
		require.True(t, f.r.quotaWaiting.waiting(f.request.NamespacedName))
		require.NoError(t, f.c.Get(ctx, client.ObjectKeyFromObject(p), p))
		t.Log(res.RequeueAfter, p.Annotations[metadata.AnnotationMaintenanceReady])
	}
	require.NotEqual(t, "true", p.Annotations[metadata.AnnotationMaintenanceReady])
}

func TestLiteOfflineRecoveryClearsQuotaBlock(t *testing.T) {
	f := newShardUnderQuota(t, "liteoffline", true)
	ctx, s := t.Context(), f.shard
	f.quota(t, "full", corev1.ResourcePods, "1", "1")
	f.reconcileUntilOverQuota(t)
	pvc := &corev1.PersistentVolumeClaim{}
	require.NoError(
		t,
		f.c.Get(
			ctx,
			client.ObjectKey{
				Namespace: s.Namespace,
				Name:      BuildPoolDataPVCName(s, "default", "zone1", 0),
			},
			pvc,
		),
	)
	pvc.Status.Phase = corev1.ClaimBound
	require.NoError(t, f.c.Status().Update(ctx, pvc))
	f.r.CreateTopoStore = func(*v.Shard) (topoclient.Store, error) { return nil, context.DeadlineExceeded }
	f.quota(t, "full", corev1.ResourcePods, "1", "0")
	f.now = f.now.Add(time.Minute)
	for range 3 {
		_, err := f.r.Reconcile(ctx, f.request)
		require.NoError(t, err)
	}
	require.NoError(
		t,
		f.c.Get(
			ctx,
			client.ObjectKey{
				Namespace: s.Namespace,
				Name:      BuildPoolPodName(s, "default", "zone1", 0),
			},
			&corev1.Pod{},
		),
	)
	require.False(t, f.r.quotaWaiting.waiting(f.request.NamespacedName))
	q := &v.Shard{}
	require.NoError(t, f.c.Get(ctx, client.ObjectKeyFromObject(s), q))
	cond := meta.FindStatusCondition(q.Status.Conditions, rollingUpdateCondition)
	require.NotNil(t, cond)
	require.NotEqual(t, "RolloutBlocked", cond.Reason, cond.Message)
}

// An old exceptional drain must never be completed, even if name-based
// topology changes without a Pod update. The status diagnosis does not write a drain.
func TestStartupBlockedReportsWithoutExceptionalDeletion(t *testing.T) {
	for _, tc := range []struct {
		name            string
		legacy, primary bool
	}{
		{"all-stuck", false, false}, {"possible-primary", false, true}, {"old-exception-promotion", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newShardUnderQuota(t, "startup-blocked", false)
			ctx, shard := t.Context(), f.shard
			old := shard.DeepCopy()
			old.Spec.Images.PgBackRestd = "old:v1"
			pod := seedReviewPoolPod(t, f, old, "default", "zone1", 0, false, false)
			setReviewStuckStatus(pod)
			require.NoError(t, f.c.Status().Update(ctx, pod))
			if tc.legacy {
				pod.Annotations[metadata.AnnotationDrainState] = metadata.DrainStateReadyForDeletion
				pod.Annotations[metadata.AnnotationDrainReason] = "startup-repair/" + string(
					pod.UID,
				)
				require.NoError(t, f.c.Update(ctx, pod))
			}
			if tc.primary {
				shard.Status.Phase = v.PhaseHealthy
				shard.Status.PodRoles = map[string]string{pod.Name: "PRIMARY"}
				require.NoError(t, f.c.Status().Update(ctx, shard))
			}
			f.now = pod.CreationTimestamp.Add(time.Hour)
			for range 2 {
				_, err := f.r.Reconcile(ctx, f.request)
				require.NoError(t, err)
			}
			live := &corev1.Pod{}
			require.NoError(t, f.c.Get(ctx, client.ObjectKeyFromObject(pod), live))
			require.Equal(t, pod.UID, live.UID)
			require.Empty(t, live.Annotations[metadata.AnnotationDrainState])
			stored := &v.Shard{}
			require.NoError(t, f.c.Get(ctx, client.ObjectKeyFromObject(shard), stored))
			cond := meta.FindStatusCondition(stored.Status.Conditions, "StartupBlocked")
			require.NotNil(t, cond)
			require.Contains(t, cond.Message, pod.Name)
		})
	}
}

func TestLeavingSurgePolicyRevokesStaleGrant(t *testing.T) {
	f := newShardUnderQuota(t, "grantorder", false)
	ctx, s := t.Context(), f.shard
	pool := s.Spec.Pools["default"]
	z := pool
	z.Cells = []v.CellName{"zone2"}
	s.Spec.Pools["later"] = z
	s.Spec.Multiorch.Cells = []v.CellName{"zone1", "zone2"}
	s.Spec.DurabilityPolicy = multiCellAtLeast2Policy
	require.NoError(t, f.c.Update(ctx, s))
	p := seedReviewPoolPod(t, f, s.DeepCopy(), "later", "zone2", 0, true, false)
	// Existing grant outlives the two-cell rule and maintenance request.
	p.Annotations[metadata.AnnotationMaintenanceReady] = "true"
	require.NoError(t, f.c.Update(ctx, p))
	s.Spec.DurabilityPolicy = ""
	require.NoError(t, f.c.Update(ctx, s))
	f.quota(t, "full", corev1.ResourcePods, "1", "1")
	for range 2 {
		res, err := f.r.Reconcile(ctx, f.request)
		require.NoError(t, err)
		f.now = f.now.Add(res.RequeueAfter)
		require.True(t, f.r.quotaWaiting.waiting(f.request.NamespacedName))
		require.NoError(t, f.c.Get(ctx, client.ObjectKeyFromObject(p), p))
		t.Log(res.RequeueAfter, p.Annotations[metadata.AnnotationMaintenanceReady])
	}
	require.NotEqual(t, "true", p.Annotations[metadata.AnnotationMaintenanceReady])
}
