package shard

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
)

// twoPoolFixture is a shard with pools "main" and "other" of three replicas
// in one cell, production-built Ready pods at the given ordinals, and a pod
// quota that admits a create only while fewer than podLimit pods exist.
type twoPoolFixture struct {
	*replacementFixture
	pool     multigresv1alpha1.PoolSpec
	podLimit int
	// desired are the UIDs of the pods within the replica count as the
	// fixture was built.
	desired map[types.UID]string
}

const fullQuotaMessage = "exceeded quota: full, requested: pods=1, used: pods=6, limited: pods=6"

func newTwoPoolFixture(t *testing.T, main, other []int) *twoPoolFixture {
	t.Helper()
	ctx := t.Context()
	f := &twoPoolFixture{
		replacementFixture: newReplacementFixture(t),
		desired:            map[types.UID]string{},
	}
	require.NoError(t, f.client.Delete(ctx, f.pod))
	f.pool = f.replacementFixture.pool
	f.pool.ReplicasPerCell = ptr.To(int32(3))
	f.pool.Cells = []multigresv1alpha1.CellName{"z1"}
	f.shard.Spec.Pools = map[multigresv1alpha1.PoolName]multigresv1alpha1.PoolSpec{
		"main": f.pool, "other": f.pool,
	}
	for poolName, ordinals := range map[string][]int{"main": main, "other": other} {
		for _, i := range ordinals {
			pod, err := BuildPoolPod(f.shard, poolName, "z1", f.pool, i, f.scheme)
			require.NoError(t, err)
			pod.UID = types.UID(pod.Name)
			require.NoError(t, f.client.Create(ctx, pod))
			if i < 3 {
				f.desired[pod.UID] = pod.Name
			}
		}
	}
	f.podLimit = len(main) + len(other)
	f.shard.Status.PodRoles = map[string]string{
		BuildPoolPodName(f.shard, "main", "z1", 2): "PRIMARY",
	}
	backup, err := BuildSharedBackupPVC(f.shard, true, f.scheme)
	require.NoError(t, err)
	require.NoError(t, f.client.Create(ctx, backup))
	base := f.client.(client.WithWatch)
	f.reconciler.Client = interceptor.NewClient(base, interceptor.Funcs{
		Create: func(
			ctx context.Context, c client.WithWatch, obj client.Object,
			opts ...client.CreateOption,
		) error {
			if _, isPod := obj.(*corev1.Pod); isPod && len(f.listPods(t)) >= f.podLimit {
				return forbiddenPod(fullQuotaMessage)
			}
			return c.Create(ctx, obj, opts...)
		},
	})
	f.settle(t)
	return f
}

// settle stands in for the kubelet, the drain state machine and multiorch
// between two passes: created pods become Ready, a pod whose drain was
// requested is gone, and the cohort is observed healthy again. A drain
// takes longer than the wait between two creates of an object a quota
// turned down, so those waits are over as well.
func (f *twoPoolFixture) settle(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	for _, pod := range f.listPods(t) {
		if pod.Annotations[metadata.AnnotationDrainState] != "" {
			require.NoError(t, f.client.Delete(ctx, &pod))
			f.reconciler.quotaWaiting.retryNow(client.ObjectKeyFromObject(f.shard))
			continue
		}
		pod.Status.Conditions = []corev1.PodCondition{
			{Type: corev1.PodReady, Status: corev1.ConditionTrue},
		}
		require.NoError(t, f.client.Status().Update(ctx, &pod))
	}
	observeHealthyDisruption(t, f.reconciler, f.shard, "main", "z1")
}

// pass reconciles the pools in the given order with one tracker, as one
// reconcile of the Shard does, and returns the tracker and the first error.
func (f *twoPoolFixture) pass(t *testing.T, order ...string) (*shardRolloutTracker, error) {
	t.Helper()
	rollout := &shardRolloutTracker{generation: f.shard.Generation}
	ctx := withReplacementPass(t.Context())
	for _, poolName := range order {
		if err := f.reconciler.reconcilePoolPods(
			ctx, f.shard, poolName, "z1", f.pool, rollout,
		); err != nil {
			return rollout, err
		}
	}
	return rollout, f.reconciler.startDisruption(ctx, f.shard, rollout)
}

// draining are the names of the pods whose drain was requested, and it fails
// the test if one of them is a pod within its replica count.
func (f *twoPoolFixture) draining(t *testing.T) []string {
	t.Helper()
	var names []string
	for _, pod := range f.listPods(t) {
		if pod.Annotations[metadata.AnnotationDrainState] == "" {
			continue
		}
		names = append(names, pod.Name)
		if name, desired := f.desired[pod.UID]; desired {
			t.Fatalf("desired pod %s was drained while a desired pod is missing", name)
		}
	}
	slices.Sort(names)
	return names
}

func (f *twoPoolFixture) podNames(t *testing.T) []string {
	t.Helper()
	var names []string
	for _, pod := range f.listPods(t) {
		names = append(names, pod.Name)
	}
	slices.Sort(names)
	return names
}

// Only a quota's answer is carried to the end of the pass. A desired pod's
// create that fails for another reason is not waiting for the room an extra
// pod holds, so it ends the pass like any other error, as a claim's does.
func TestAPodCreateFailingForAnotherReasonEndsThePass(t *testing.T) {
	f := newTwoPoolFixture(t, []int{1, 2}, []int{0, 1, 2, 3})
	missing := BuildPoolPodName(f.shard, "main", "z1", 0)
	broken := errors.New("the API server is not answering")
	f.reconciler.Client = interceptor.NewClient(
		f.reconciler.Client.(client.WithWatch), interceptor.Funcs{
			Create: func(
				ctx context.Context, c client.WithWatch, obj client.Object,
				opts ...client.CreateOption,
			) error {
				if obj.GetName() == missing {
					return broken
				}
				return c.Create(ctx, obj, opts...)
			},
		})

	_, err := f.pass(t, "main", "other")
	require.ErrorIs(t, err, broken)
	assert.Empty(t, f.draining(t))
}

func forbiddenClaim(detail string) error {
	return apierrors.NewForbidden(
		schema.GroupResource{Resource: "persistentvolumeclaims"}, "claim", errors.New(detail))
}

// A Lite shard whose data claim a quota turns down waits on the quota like
// one whose pod does.
func TestLiteClaimTurnedDownByAQuotaIsAQuotaWait(t *testing.T) {
	shard, pool := newTestLiteShard(), newTestPoolSpec()
	scheme := reloadTestScheme(t)
	turnedDown := forbiddenClaim("exceeded quota: full, requested: requests.storage=10Gi, " +
		"used: requests.storage=95Gi, limited: requests.storage=100Gi")
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(shard).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(
				context.Context, client.WithWatch, client.Object, ...client.CreateOption,
			) error {
				return turnedDown
			},
		}).Build()
	r := &ShardReconciler{Client: c, Scheme: scheme, Recorder: record.NewFakeRecorder(10)}
	ctx := withReplacementPass(t.Context())
	_, err := r.ensureLiteDataPVC(ctx, shard, "main", "z1", pool)
	require.ErrorIs(t, err, turnedDown)
	pass, _ := ctx.Value(replacementPassKey{}).(*replacementPass)
	assert.True(t, pass.quotaWait)
}

// A maintenance surge's claim and pod are creates of the shard like any
// other: one that a quota turns down puts the Shard on record as waiting on
// the quota, and it is not sent again before its wait is over, while every
// pass in between ends on the quota's answer as if it had been.
func TestMaintenanceSurgeCreateTurnedDownByAQuotaIsAQuotaWait(t *testing.T) {
	for name, claimExists := range map[string]bool{"claim": false, "pod": true} {
		t.Run(name, func(t *testing.T) {
			f := newReplacementFixture(t)
			claims := map[string]*corev1.PersistentVolumeClaim{}
			if claimExists {
				claim, err := BuildPoolDataPVC(f.shard, "main", "z1", f.pool, 1, false, f.scheme)
				require.NoError(t, err)
				require.NoError(t, f.client.Create(t.Context(), claim))
				claims[claim.Name] = claim
			}
			turnedDown := forbiddenPod(fullQuotaMessage)
			sent := 0
			now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			f.reconciler.Clock = func() time.Time { return now }
			f.reconciler.Client = interceptor.NewClient(
				f.client.(client.WithWatch), interceptor.Funcs{
					Create: func(
						context.Context, client.WithWatch, client.Object, ...client.CreateOption,
					) error {
						sent++
						return turnedDown
					},
				})
			for attempt, wantSent := range []int{1, 1, 2, 2} {
				ctx := withReplacementPass(t.Context())
				pass, _ := ctx.Value(replacementPassKey{}).(*replacementPass)
				err := f.reconciler.createOrAdoptMaintenanceSurge(
					ctx, f.shard, "main", "z1", f.pool, map[string]*corev1.Pod{}, claims, 1)
				require.ErrorIs(t, err, turnedDown)
				require.True(t, quotaExceeded(err))
				require.Equal(t, wantSent, sent, "attempt %d", attempt)
				now = now.Add(quotaHoldFloor / 2)
				assert.True(t, pass.quotaWait)
				assert.True(t,
					f.reconciler.quotaWaiting.waiting(client.ObjectKeyFromObject(f.shard)))
			}
		})
	}
}

// A quota may count claims and not pods: a cap on requests.storage or on
// the number of claims is a common way to bound a namespace. A pool whose
// scale-up waits on such a quota, for the claim of the new ordinal, must
// still recreate a pod within its count that is lost: that pod's claim
// exists and the quota does not look at the pod.
func TestLostPodIsRecreatedWhileAClaimWaitsOnAQuota(t *testing.T) {
	const storageQuota = "exceeded quota: full, requested: requests.storage=10Gi, " +
		"used: requests.storage=95Gi, limited: requests.storage=100Gi"
	f := newTwoPoolFixture(t, []int{0, 1, 2}, []int{0, 1, 2})
	f.podLimit = 100
	pool := f.pool
	pool.ReplicasPerCell = ptr.To(int32(4))
	f.shard.Spec.Pools["main"] = pool
	newClaim := BuildPoolDataPVCName(f.shard, "main", "z1", 3)
	podCreates, claimCreates := 0, 0
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	f.reconciler.Clock = func() time.Time { return now }
	base := f.reconciler.Client.(client.WithWatch)
	f.reconciler.Client = interceptor.NewClient(base, interceptor.Funcs{
		Create: func(
			ctx context.Context, c client.WithWatch, obj client.Object,
			opts ...client.CreateOption,
		) error {
			if _, isClaim := obj.(*corev1.PersistentVolumeClaim); isClaim &&
				obj.GetName() == newClaim {
				claimCreates++
				return forbiddenClaim(storageQuota)
			}
			if _, isPod := obj.(*corev1.Pod); isPod {
				podCreates++
			}
			return c.Create(ctx, obj, opts...)
		},
	})
	pass := func() error {
		return f.reconciler.reconcilePoolPods(
			withReplacementPass(t.Context()), f.shard, "main", "z1", pool,
			&shardRolloutTracker{})
	}
	// The scale-up has waited for a while.
	for range 11 {
		require.ErrorContains(t, pass(), storageQuota)
		now = now.Add(quotaHoldCap)
	}
	require.Equal(t, 11, claimCreates)
	require.Zero(t, podCreates)

	lost := BuildPoolPodName(f.shard, "main", "z1", 1)
	pod := &corev1.Pod{}
	require.NoError(t, f.client.Get(t.Context(),
		client.ObjectKey{Namespace: f.shard.Namespace, Name: lost}, pod))
	require.NoError(t, f.client.Delete(t.Context(), pod))
	require.ErrorContains(t, pass(), storageQuota)
	assert.Equal(t, 1, podCreates, "the lost pod must be recreated on the pass after its loss")
	assert.Contains(t, f.podNames(t), lost)
}
