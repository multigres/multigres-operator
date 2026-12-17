//go:build integration

package shard_test

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/cluster-handler/controller/tablegroup"
	"github.com/multigres/multigres-operator/pkg/data-handler/poolerclient"
	shardcontroller "github.com/multigres/multigres-operator/pkg/resource-handler/controller/shard"
	"github.com/multigres/multigres-operator/pkg/testutil"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
)

// TestPendingDeletionBeforeFirstStatusWrite covers a Shard whose first
// reconcile already sees the PendingDeletion annotation, so the status
// subresource has never been written. orchReady and poolsReady are required
// by the CRD, so the ReadyForDeletion write must carry them; otherwise the API
// server rejects it on every pass and the owning TableGroup never deletes the
// Shard. The reconciler is driven directly, with no manager, so no normal
// reconcile can write status first.
func TestPendingDeletionBeforeFirstStatusWrite(t *testing.T) {
	t.Parallel()

	c, r := pendingDeletionEnv(t)
	ctx := t.Context()

	shard := gatingTestShard("pending-before-status", "cluster-pending")
	setTestPostgresPasswordSecretRef(shard)
	shard.Annotations = map[string]string{
		multigresv1alpha1.AnnotationPendingDeletion: "2026-01-01T00:00:00Z",
	}
	require.NoError(t, c.Create(ctx, shard))

	key := types.NamespacedName{Name: shard.Name, Namespace: shard.Namespace}

	// Two passes: the first may only add the finalizer, the second must not
	// fail on a condition the first already wrote.
	for range 2 {
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
		require.NoError(t, err)
	}

	got := &multigresv1alpha1.Shard{}
	require.NoError(t, c.Get(ctx, key, got))
	require.True(
		t,
		meta.IsStatusConditionTrue(
			got.Status.Conditions,
			multigresv1alpha1.ConditionReadyForDeletion,
		),
		"shard never reported ReadyForDeletion; conditions: %+v",
		got.Status.Conditions,
	)
}

// TestPendingDeletionKeepsWrittenStatus covers the ReadyForDeletion write on a
// Shard whose status has already been written: the write must keep the stored
// orchReady, poolsReady, phase and other conditions, not reset them.
func TestPendingDeletionKeepsWrittenStatus(t *testing.T) {
	t.Parallel()

	c, r := pendingDeletionEnv(t)
	ctx := t.Context()

	shard := gatingTestShard("pending-after-status", "cluster-pending-status")
	setTestPostgresPasswordSecretRef(shard)
	require.NoError(t, c.Create(ctx, shard))
	key := types.NamespacedName{Name: shard.Name, Namespace: shard.Namespace}

	// The values the ReadyForDeletion write must keep. They differ from the
	// zero values, so a write that resets them is seen.
	written := &multigresv1alpha1.Shard{}
	require.NoError(t, c.Get(ctx, key, written))
	written.Status = multigresv1alpha1.ShardStatus{
		ObservedGeneration: written.Generation,
		OrchReady:          true,
		PoolsReady:         true,
		Phase:              multigresv1alpha1.PhaseHealthy,
		Message:            "Ready",
		Conditions: []metav1.Condition{{
			Type:               "Available",
			Status:             metav1.ConditionTrue,
			Reason:             "AllPodsReady",
			Message:            "All 1 pods are ready",
			ObservedGeneration: written.Generation,
			LastTransitionTime: metav1.NewTime(time.Now().Add(-time.Hour).Truncate(time.Second)),
		}},
	}
	require.NoError(t, c.Status().Update(ctx, written))

	annotated := &multigresv1alpha1.Shard{}
	require.NoError(t, c.Get(ctx, key, annotated))
	patch := client.MergeFrom(annotated.DeepCopy())
	annotated.Annotations = map[string]string{
		multigresv1alpha1.AnnotationPendingDeletion: "2026-01-01T00:00:00Z",
	}
	require.NoError(t, c.Patch(ctx, annotated, patch))

	for range 2 {
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
		require.NoError(t, err)
	}

	got := &multigresv1alpha1.Shard{}
	require.NoError(t, c.Get(ctx, key, got))
	require.True(
		t,
		meta.IsStatusConditionTrue(
			got.Status.Conditions,
			multigresv1alpha1.ConditionReadyForDeletion,
		),
		"shard never reported ReadyForDeletion; conditions: %+v",
		got.Status.Conditions,
	)
	require.True(t, got.Status.OrchReady, "orchReady was reset")
	require.True(t, got.Status.PoolsReady, "poolsReady was reset")
	require.Equal(t, multigresv1alpha1.PhaseHealthy, got.Status.Phase)
	require.Equal(t, written.Status.ObservedGeneration, got.Status.ObservedGeneration)
	available := meta.FindStatusCondition(got.Status.Conditions, "Available")
	require.NotNil(t, available, "the Available condition was dropped")
	require.True(t,
		written.Status.Conditions[0].LastTransitionTime.Equal(&available.LastTransitionTime),
		"the Available condition's transition time changed")
	require.Equal(t, metav1.ConditionTrue, available.Status)
}

// pendingDeletionEnv starts envtest and returns a client that reads the API
// server directly and a Shard reconciler using it, driven by calling
// Reconcile, with no manager.
func pendingDeletionEnv(t *testing.T) (client.Client, *shardcontroller.ShardReconciler) {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, multigresv1alpha1.AddToScheme(scheme))
	require.NoError(t, appsv1.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, policyv1.AddToScheme(scheme))

	cfg := testutil.SetUpEnvtest(t,
		testutil.WithCRDPaths(filepath.Join("../../../../", "config", "crd", "bases")),
	)
	c := testutil.SetUpClient(t, cfg, scheme)
	return c, &shardcontroller.ShardReconciler{
		Client:   c,
		Scheme:   scheme,
		Recorder: record.NewFakeRecorder(100),
	}
}

func TestLegacyLiteBackupPropagation(t *testing.T) {
	for _, action := range []string{"s3-storage", "filesystem-storage", "rollout", "recovery-and-deletion",
		"distributed-rollout", "distributed-recovery-and-deletion", "distributed-committed-drain"} {
		t.Run(action, func(t *testing.T) {
			c, r := pendingDeletionEnv(t)
			ctx := t.Context()
			_, r.CreateTopoStore = liteTopo(t)
			s := newLiteTestShard("legacy-lite", "legacy-cluster")
			distributed := strings.HasPrefix(action, "distributed-")
			poolName, register := "default", func() {}
			if distributed {
				s = gatingTestShard("legacy-distributed", "legacy-cluster")
				poolName = "primary"
				pool := s.Spec.Pools["primary"]
				pool.ReplicasPerCell = new(int32(3))
				s.Spec.Pools["primary"] = pool
				rpc, factory, registerPoolers := rolloutDataPlane(t, s, 3, false)
				r.CreateTopoStore, r.PoolerClients, register = factory, poolerclient.Static(rpc), registerPoolers
			}
			s.Spec.Backup = &multigresv1alpha1.BackupConfig{
				Type: multigresv1alpha1.BackupTypeS3,
				S3: &multigresv1alpha1.S3BackupConfig{
					Bucket:             "repo",
					Region:             "us-west-2",
					ServiceAccountName: "existing-irsa",
				},
			}
			setTestPostgresPasswordSecretRef(s)
			if action == "filesystem-storage" {
				s.Spec.Backup = newLiteTestShard("", "").Spec.Backup
			}
			location := s.Spec.Backup.DeepCopy()
			s.Spec.SidecarBackupLocation, s.Spec.Images.PgBackRestd = location, "example/sidecar:paired"
			pool := s.Spec.Pools[multigresv1alpha1.PoolName(poolName)]
			build := func(index int) (*corev1.Pod, error) {
				if distributed {
					return shardcontroller.BuildPoolPod(s, poolName, "zone1", pool, index, r.Scheme)
				}
				return shardcontroller.BuildLitePod(s, poolName, "zone1", pool, r.Scheme)
			}
			oldPod, err := build(0)
			require.NoError(t, err)
			oldPod.Annotations[metadata.AnnotationSpecHash] = "release-n"
			s.Spec.SidecarBackupLocation, s.Spec.Images.PgBackRestd = nil, ""
			createTestPostgresPasswordSecret(t, ctx, c, s.Namespace)
			require.NoError(t, c.Create(ctx, s))
			key := client.ObjectKeyFromObject(s)
			podKey := client.ObjectKeyFromObject(oldPod)
			backupKey := client.ObjectKey{
				Namespace: s.Namespace,
				Name:      shardcontroller.BuildSharedBackupPVCName(s),
			}
			reconcile := func() {
				_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
				require.NoError(t, err)
			}
			propagate := func() {
				require.NoError(t, c.Get(ctx, key, s))
				s.Spec.SidecarBackupLocation = location
				require.NoError(t, c.Update(ctx, s))
			}
			pod := &corev1.Pod{}
			ready := func(p *corev1.Pod) {
				p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
				require.NoError(t, c.Status().Update(ctx, p))
			}
			readyCohort := func() {
				register()
				for i := range 3 {
					key := client.ObjectKey{Namespace: s.Namespace, Name: shardcontroller.BuildPoolPodName(s, poolName, "zone1", i)}
					require.NoError(t, c.Get(ctx, key, pod))
					ready(pod)
				}
			}
			switch action {
			case "s3-storage", "filesystem-storage":
				reconcile()
				require.True(
					t,
					apierrors.IsNotFound(c.Get(ctx, backupKey, &corev1.PersistentVolumeClaim{})),
				)
				propagate()
				reconcile()
				err := c.Get(ctx, backupKey, &corev1.PersistentVolumeClaim{})
				if action == "s3-storage" {
					require.True(
						t,
						apierrors.IsNotFound(err),
						"S3 must not get a PVC after propagation",
					)
				} else {
					require.NoError(t, err, "filesystem PVC is created after propagation")
				}
			case "rollout", "distributed-rollout":
				reconcile() // Add the finalizer and create the initial pod.
				require.NoError(t, c.Get(ctx, podKey, pod))
				require.NoError(t, c.Delete(ctx, pod))
				require.NoError(t, c.Get(ctx, key, s))
				oldPod.OwnerReferences[0].UID = s.UID
				require.NoError(t, c.Create(ctx, oldPod))
				if distributed {
					readyCohort()
				} else {
					tg := &multigresv1alpha1.TableGroup{Spec: multigresv1alpha1.TableGroupSpec{Mode: s.Spec.Mode}}
					apply := func() {
						child, err := tablegroup.BuildShard(tg, &multigresv1alpha1.ShardResolvedSpec{Backup: s.Spec.Backup}, r.Scheme)
						require.NoError(t, err)
						require.NoError(t, c.Get(ctx, key, s))
						s.Spec.SidecarBackupLocation, s.Spec.Images.PgBackRestd = child.Spec.SidecarBackupLocation, tg.Spec.Images.PgBackRestd
						require.NoError(t, c.Update(ctx, s))
					}
					apply() // A legacy TableGroup reconciles before the cluster.
					propagate = func() {
						tg.Spec.SidecarBackupLocation, tg.Spec.Images.PgBackRestd = location, "example/sidecar:paired"
						apply()
					}
				}
				reconcile()
				require.NoError(t, c.Get(ctx, podKey, pod))
				require.Equal(t, oldPod.UID, pod.UID)
				require.Empty(t, pod.Annotations[metadata.AnnotationDrainState])
				require.NoError(t, c.Get(ctx, key, s))
				hold := meta.FindStatusCondition(s.Status.Conditions, "RollingUpdate")
				require.NotNil(t, hold)
				require.Equal(t, "WaitingForBackupLocation", hold.Reason)
				propagate()
				reconcile()
				if distributed {
					require.NoError(t, c.Get(ctx, podKey, pod))
					require.Equal(t, metadata.DrainStateRequested, pod.Annotations[metadata.AnnotationDrainState])
					for range 4 {
						reconcile()
					}
				}
				require.True(t, apierrors.IsNotFound(c.Get(ctx, podKey, pod)))
				reconcile()
				require.NoError(t, c.Get(ctx, podKey, pod))
				ready(pod)
				if !distributed {
					require.Equal(t, "example/sidecar:paired", pod.Spec.InitContainers[0].Image)
				}
				uid := pod.UID
				reconcile()
				require.NoError(t, c.Get(ctx, podKey, pod))
				require.Equal(t, uid, pod.UID)
			case "recovery-and-deletion", "distributed-recovery-and-deletion", "distributed-committed-drain":
				reconcile()
				require.NoError(t, c.Get(ctx, podKey, pod))
				extra, err := build(3)
				require.NoError(t, err)
				if action == "distributed-committed-drain" {
					require.NoError(t, c.Create(ctx, extra))
					pod.Annotations[metadata.AnnotationDrainState] = metadata.DrainStateReadyForDeletion
					require.NoError(t, c.Update(ctx, pod))
				} else {
					pod.Status.Phase, pod.Status.Reason = corev1.PodFailed, "Evicted"
					require.NoError(t, c.Status().Update(ctx, pod))
				}
				reconcile()
				require.True(t, apierrors.IsNotFound(c.Get(ctx, podKey, pod)), "held pod was not deleted for recreation")
				reconcile()
				require.NoError(t, c.Get(ctx, podKey, pod))
				require.Equal(t, "existing-irsa", pod.Spec.ServiceAccountName)
				require.Contains(t, pod.Spec.InitContainers[0].Args, "--location-type=s3")
				require.Equal(
					t,
					string(s.Spec.Images.Multipooler),
					pod.Spec.InitContainers[0].Image,
				)
				if action == "distributed-committed-drain" {
					readyCohort()
					for range 6 {
						reconcile()
					}
					require.True(t, apierrors.IsNotFound(c.Get(ctx, client.ObjectKeyFromObject(extra), pod)), "scale-down did not finish while held")
				}
				require.NoError(t, c.Delete(ctx, s))
				reconcile()
				reconcile()
				require.True(t, apierrors.IsNotFound(c.Get(ctx, podKey, pod)))
				require.True(t, apierrors.IsNotFound(c.Get(ctx, key, s)))
			}
		})
	}
}
