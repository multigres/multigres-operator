package shard

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
)

func TestNamespaceSurgeCompletesOnceAtFleetScale(t *testing.T) {
	ctx := t.Context()
	shard := maintenanceSurgeTestShard()
	spec := shard.Spec.Pools["primary"]
	scheme := maintenanceSurgeTestScheme(t)
	var lists int
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(shard).
		WithInterceptorFuncs(interceptor.Funcs{
			List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				lists++
				return cl.List(ctx, list, opts...)
			},
		}).
		Build()
	r := &ShardReconciler{Client: c}
	pass := withReplacementPass(ctx)
	for range 20 {
		require.Error(t, r.checkSurgePriority(pass, shard))
	}
	require.Equal(t, 2, lists, "one namespace evaluation per pass, two cache lists")
	wait := r.surgePriority.lock(shard.Namespace, false)
	require.NotNil(t, wait)
	for i := range 4999 {
		wait.owners[fmt.Sprint("owner-", i)] = true
	}
	r.surgePriority.unlock(shard.Namespace, wait)
	pod := func(cell string) *corev1.Pod {
		p, err := BuildPoolPod(shard, "primary", cell, spec, 0, scheme)
		require.NoError(t, err)
		require.NoError(t, c.Create(ctx, p))
		return p
	}
	require.Empty(t, r.enqueueSurgesForSlot(ctx, pod("zone-a")), "a partial fill wakes nobody")
	last := pod("zone-b")
	last.Labels["multigres.com/reconcile"] = "disabled"
	require.NoError(t, c.Update(ctx, last))
	require.Len(
		t,
		r.enqueueSurgesForSlot(ctx, last),
		5000,
		"an owned Pod counts even when its own reconcile is disabled",
	)
	require.Empty(t, r.enqueueSurgesForSlot(ctx, last), "completion wakes each owner once")
	_, retained := r.surgePriority.namespaces.Load(shard.Namespace)
	require.False(t, retained, "completion retires idle state")
	require.NoError(t, r.checkSurgePriority(withReplacementPass(ctx), shard))
	_, retained = r.surgePriority.namespaces.Load(shard.Namespace)
	require.False(t, retained, "unchanged complete namespace does not retain state")
}

func TestSurgeSlotAppearedOnControllerBitChange(t *testing.T) {
	old := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{
		{Name: "other", Kind: "Shard", UID: "uid", Controller: ptr.To(false)},
	}}}
	adopted := old.DeepCopy()
	adopted.OwnerReferences[0].Controller = ptr.To(true)
	require.True(
		t,
		desiredSlotAppeared.Update(
			event.TypedUpdateEvent[*corev1.Pod]{ObjectOld: old, ObjectNew: adopted},
		),
	)
}

func TestSurgeCompletionRetriesNamespaceCacheFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	shard := maintenanceSurgeTestShard()
	spec := shard.Spec.Pools["primary"]
	scheme := maintenanceSurgeTestScheme(t)
	var fail atomic.Bool
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(shard).
		WithInterceptorFuncs(interceptor.Funcs{
			List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if fail.CompareAndSwap(true, false) {
					return errors.New("transient cache failure")
				}
				return cl.List(ctx, list, opts...)
			},
		}).
		Build()
	r := &ShardReconciler{Client: c}
	r.surgePriority.initRetry()
	require.Error(t, r.checkSurgePriority(ctx, shard))
	var last *corev1.Pod
	for _, cell := range []string{"zone-a", "zone-b"} {
		pod, err := BuildPoolPod(shard, "primary", cell, spec, 0, scheme)
		require.NoError(t, err)
		require.NoError(t, c.Create(ctx, pod))
		last = pod
	}
	fail.Store(true)
	require.Empty(t, r.enqueueSurgesForSlot(ctx, last))
	_, registered := r.surgePriority.namespaces.Load(shard.Namespace)
	require.True(t, registered)
	done := make(chan error, 1)
	go func() { done <- r.runSurgeRetries(ctx) }()
	select {
	case e := <-r.surgePriority.wake:
		require.Equal(t, shard.Name, e.Object.GetName())
	case <-time.After(5 * time.Second):
		t.Fatal("the failed completion scan did not wake the owner")
	}
	cancel()
	require.NoError(t, <-done)
	_, registered = r.surgePriority.namespaces.Load(shard.Namespace)
	require.False(t, registered)
}
