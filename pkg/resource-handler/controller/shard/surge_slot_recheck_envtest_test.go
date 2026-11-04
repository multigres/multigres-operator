//go:build integration

package shard

import (
	"context"
	"testing"

	v "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestSecondSurgeDoesNotConsumeDeletedDesiredSlot(t *testing.T) {
	f := newShardUnderQuota(t, "two-surges", false)
	s := f.shard
	z := s.Spec.Pools["default"]
	z.Cells = []v.CellName{"zone2"}
	s.Spec.Pools["middle"] = z
	s.Spec.Pools["tail"] = z
	s.Spec.Multiorch.Cells = []v.CellName{"zone1", "zone2"}
	s.Spec.DurabilityPolicy = multiCellAtLeast2Policy
	ctx := t.Context()
	require.NoError(t, f.c.Update(ctx, s))
	for _, k := range []struct{ pool, cell string }{{"default", "zone1"}, {"middle", "zone2"}, {"tail", "zone2"}} {
		p := seedReviewPoolPod(t, f, s.DeepCopy(), k.pool, k.cell, 0, true, false)
		if k.pool == "middle" {
			p.Annotations[metadata.AnnotationDrainState] = metadata.DrainStateReadyForDeletion
		} else {
			p.Annotations[metadata.AnnotationMaintenanceRequested] = "true"
		}
		require.NoError(t, f.c.Update(ctx, p))
	}
	emptyReviewTopology(t, f, "zone1", "zone2")
	f.r.Client = interceptor.NewClient(
		f.c,
		interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, o client.Object, opts ...client.CreateOption) error {
				if _, ok := o.(*corev1.Pod); ok {
					p := &corev1.PodList{}
					require.NoError(t, c.List(ctx, p, client.InNamespace(s.Namespace)))
					if len(p.Items) >= 4 {
						return forbiddenPod(
							"exceeded quota: full, requested: pods=1, used: pods=4, limited: pods=4",
						)
					}
				}
				return c.Create(ctx, o, opts...)
			},
		},
	)
	for i := range 4 {
		res, err := f.r.Reconcile(ctx, f.request)
		require.NoError(t, err)
		ps := &corev1.PodList{}
		require.NoError(t, f.c.List(ctx, ps, client.InNamespace(s.Namespace)))
		var names []string
		for _, p := range ps.Items {
			names = append(names, p.Name)
		}
		t.Logf("%d %v %v", i, res.RequeueAfter, names)
		f.now = f.now.Add(res.RequeueAfter)
	}
	m := &corev1.Pod{}
	err := f.c.Get(
		ctx,
		client.ObjectKey{Namespace: s.Namespace, Name: BuildPoolPodName(s, "middle", "zone2", 0)},
		m,
	)
	if apierrors.IsNotFound(err) {
		t.Fatal("known desired replacement never got its slot")
	}
	require.NoError(t, err)
}
