//go:build integration

package shard

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/multigres/multigres/go/common/rpcclient"
	"github.com/multigres/multigres/go/common/topoclient"
	"github.com/multigres/multigres/go/pb/clustermetadata"
	md "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/data-handler/poolerclient"
	"github.com/multigres/multigres-operator/pkg/ownership"
	"github.com/multigres/multigres-operator/pkg/testutil"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
)

func TestQuarantinedRoutingPrimaryRetainsPodAndData(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	scheme := postureTestScheme(t)
	cfg := testutil.SetUpEnvtest(t,
		testutil.WithCRDPaths(filepath.Join("../../../../", "config", "crd", "bases")))
	c := testutil.SetUpClient(t, cfg, scheme)
	shard := qrShard()
	shard.Spec.PostgresPasswordSecretRef = multigresv1alpha1.PostgresPasswordSecretRef{
		Name: "multigres-admin-password", Key: PostgresPasswordSecretKey,
	}
	shard.Spec.GlobalTopoServer = multigresv1alpha1.GlobalTopoServerRef{
		Address: "global-topo:2379", RootPath: "/multigres/global", Implementation: "etcd",
	}
	shard.Spec.Images = multigresv1alpha1.ShardImages{
		Multiorch: "multigres:main", Multipooler: "multigres:main", Postgres: "postgres:17",
	}
	pool := shard.Spec.Pools[qrPool]
	pool.Type = "readWrite"
	pool.Storage.Size = "1Gi"
	shard.Spec.Pools[qrPool] = pool
	require.NoError(t, c.Create(ctx, shard))
	markBackupHealthy(shard)
	require.NoError(t, c.Status().Update(ctx, shard))

	pod := qrPod(shard, 1, time.Time{}, false)
	peer := qrPod(shard, 0, time.Time{}, false)
	pvc := qrPVC(shard, 1)
	pvc.Spec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
	pvc.Spec.Resources.Requests = corev1.ResourceList{
		corev1.ResourceStorage: resource.MustParse("1Gi"),
	}
	for _, p := range []*corev1.Pod{pod, peer} {
		p.OwnerReferences = []metav1.OwnerReference{
			*metav1.NewControllerRef(shard, multigresv1alpha1.GroupVersion.WithKind("Shard")),
		}
		p.Spec.Containers = []corev1.Container{{Name: "postgres", Image: "postgres:17"}}
		require.NoError(t, c.Create(ctx, p))
	}
	require.NoError(t, c.Create(ctx, pvc))
	peer.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.PodReady, Status: corev1.ConditionTrue},
	}
	require.NoError(t, c.Status().Update(ctx, peer))

	// The API server supplies real object identities. Only the discovery view
	// needs an aged creation timestamp to exercise the original wipe path.
	r := &ShardReconciler{
		Client:   ageQuarantinePod{Client: ownership.SkipNoopApplies(c), name: pod.Name},
		Recorder: record.NewFakeRecorder(20),
		Scheme:   scheme,
	}
	var role clustermetadata.RoutingRole
	r.CreateTopoStore = func(*multigresv1alpha1.Shard) (topoclient.Store, error) {
		store := qrStoreWithQuarantined(t, shard, 1)
		primary, err := store.GetMultipooler(ctx, &clustermetadata.ID{Cell: qrCell, Name: pod.Name})
		require.NoError(t, err)
		primary.RoutingState.Role = role
		return store, store.UpdateMultipooler(ctx, primary)
	}

	for _, tc := range []struct {
		routingRole clustermetadata.RoutingRole
		wantRole    string
	}{
		{clustermetadata.RoutingRole_ROUTING_ROLE_PRIMARY, "PRIMARY"},
		{clustermetadata.RoutingRole_ROUTING_ROLE_REPLICA, "QUARANTINED"},
		{clustermetadata.RoutingRole_ROUTING_ROLE_PRIMARY, "PRIMARY"},
	} {
		role = tc.routingRole
		_, err := r.reconcileDataPlane(ctx, shard, renderedConfig{})
		require.NoError(t, err)
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(shard), shard))
		for _, obj := range []client.Object{pod, pvc} {
			live := obj.DeepCopyObject().(client.Object)
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(obj), live))
			require.Equal(t, obj.GetUID(), live.GetUID())
			require.Nil(t, live.GetDeletionTimestamp())
		}
		require.Equal(t, tc.wantRole, shard.Status.PodRoles[pod.Name])
	}
}

type ageQuarantinePod struct {
	client.Client
	name string
}

func (c ageQuarantinePod) List(
	ctx context.Context,
	list client.ObjectList,
	opts ...client.ListOption,
) error {
	if err := c.Client.List(ctx, list, opts...); err != nil {
		return err
	}
	if pods, ok := list.(*corev1.PodList); ok {
		for i := range pods.Items {
			if pods.Items[i].Name == c.name {
				pods.Items[i].CreationTimestamp = metav1.NewTime(time.Now().Add(-time.Hour))
			}
		}
	}
	return nil
}

// Exercise the controller entry point, including pool reconciliation before
// the data-plane status refresh, and PVC owner-ref reconciliation after it.
func TestQuarantineScaleDownThroughReconcile(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	scheme := postureTestScheme(t)
	require.NoError(t, policyv1.AddToScheme(scheme))
	cfg := testutil.SetUpEnvtest(
		t,
		testutil.WithCRDPaths(filepath.Join("../../../../", "config", "crd", "bases")),
	)
	c := testutil.SetUpClient(t, cfg, scheme)
	shard := qrShard()
	shard.Spec.PostgresPasswordSecretRef = multigresv1alpha1.PostgresPasswordSecretRef{
		Name: "multigres-admin-password", Key: PostgresPasswordSecretKey,
	}
	shard.Spec.GlobalTopoServer = multigresv1alpha1.GlobalTopoServerRef{
		Address: "global-topo:2379", RootPath: "/multigres/global", Implementation: "etcd",
	}
	shard.Spec.Images = multigresv1alpha1.ShardImages{
		Multiorch: "multigres:main", Multipooler: "multigres:main", Postgres: "postgres:17",
	}
	pool := shard.Spec.Pools[qrPool]
	pool.Type = "readWrite"
	pool.Storage.Size = "1Gi"
	pool.ReplicasPerCell = ptr.To(int32(2))
	shard.Spec.Pools[qrPool] = pool
	require.NoError(t, c.Create(ctx, shard))
	require.NoError(t, c.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      shard.Spec.PostgresPasswordSecretRef.Name,
			Namespace: shard.Namespace,
		},
		Data: map[string][]byte{PostgresPasswordSecretKey: []byte("test-password")},
	}))
	id := func(i int) *clustermetadata.ID {
		return &clustermetadata.ID{Cell: qrCell, Name: BuildPoolPodName(shard, qrPool, qrCell, i)}
	}
	leader, target := id(0), id(1)
	decision := &clustermetadata.ShardRule{
		RuleNumber: &clustermetadata.RuleNumber{CoordinatorTerm: 2},
		LeaderId:   leader,
		CohortMembers: []*clustermetadata.ID{
			leader,
			target,
		},
		DurabilityPolicy: topoclient.AtLeastN(1),
	}
	rpc := rpcclient.NewFakeClient()
	posture := func(id *clustermetadata.ID, postgres md.PostgresStatus, ready bool) {
		res := &md.StatusResponse{
			Status: &md.Status{IsInitialized: true, PostgresReady: ready, PostgresStatus: postgres},
			ConsensusStatus: &clustermetadata.ConsensusStatus{
				Id: id,
				CurrentPosition: &clustermetadata.PoolerPosition{
					Position: &clustermetadata.RulePosition{Decision: decision},
				},
			},
			AvailabilityStatus: &clustermetadata.AvailabilityStatus{
				CohortEligibilityStatus: &clustermetadata.CohortEligibilityStatus{
					Signal: clustermetadata.CohortEligibilitySignal_COHORT_ELIGIBILITY_SIGNAL_ELIGIBLE,
				},
			},
		}
		if postgres == md.PostgresStatus_POSTGRES_STATUS_PRIMARY {
			res.Status.PrimaryStatus = &md.PrimaryStatus{
				Ready:              true,
				ConnectedFollowers: []*clustermetadata.ID{target},
			}
		}
		rpc.SetStatusResponse(topoclient.ComponentIDString(id), res)
	}
	posture(leader, md.PostgresStatus_POSTGRES_STATUS_PRIMARY, true)
	posture(target, md.PostgresStatus_POSTGRES_STATUS_STANDBY, true)
	quarantine := false
	role := clustermetadata.RoutingRole_ROUTING_ROLE_REPLICA
	r := &ShardReconciler{
		Client: ownership.SkipNoopApplies(c), APIReader: c, Scheme: scheme,
		Recorder: record.NewFakeRecorder(500), PoolerClients: poolerclient.Static(rpc),
	}
	r.CreateTopoStore = func(*multigresv1alpha1.Shard) (topoclient.Store, error) {
		var indexes []int
		if quarantine {
			indexes = []int{1}
		}
		store := qrStoreWithQuarantined(t, shard, indexes...)
		for _, item := range []struct {
			id   *clustermetadata.ID
			role clustermetadata.RoutingRole
		}{
			{leader, clustermetadata.RoutingRole_ROUTING_ROLE_PRIMARY}, {target, role},
		} {
			_, err := store.UpdateMultipoolerFields(
				ctx,
				item.id,
				func(mp *clustermetadata.Multipooler) error {
					mp.RoutingState.Role = item.role
					return nil
				},
			)
			require.NoError(t, err)
		}
		return store, nil
	}
	pass := func() ctrl.Result {
		t.Helper()
		result, err := r.Reconcile(
			ctx,
			ctrl.Request{NamespacedName: client.ObjectKeyFromObject(shard)},
		)
		require.NoError(t, err)
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(shard), shard))
		return result
	}
	podKey := func(id *clustermetadata.ID) client.ObjectKey {
		return client.ObjectKey{Namespace: shard.Namespace, Name: id.Name}
	}
	setReady := func(id *clustermetadata.ID, ready corev1.ConditionStatus) {
		t.Helper()
		p := &corev1.Pod{}
		require.NoError(t, c.Get(ctx, podKey(id), p))
		p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: ready}}
		require.NoError(t, c.Status().Update(ctx, p))
	}
	pass()
	setReady(leader, corev1.ConditionTrue)
	setReady(target, corev1.ConditionFalse)
	quarantine = true
	posture(target, md.PostgresStatus_POSTGRES_STATUS_UNKNOWN, false)
	// The only unready desired slot is quarantined. Neither readiness timer may poll.
	require.Equal(t, ctrl.Result{}, pass())
	require.Equal(t, []string{target.Name}, shard.Status.QuarantinedPods)
	// A separate readiness failure still needs the normal re-observation.
	setReady(leader, corev1.ConditionFalse)
	require.Positive(t, pass().RequeueAfter)
	setReady(leader, corev1.ConditionTrue)
	pvcKey := client.ObjectKey{
		Namespace: shard.Namespace,
		Name:      BuildPoolDataPVCName(shard, qrPool, qrCell, 1),
	}
	var originalPod corev1.Pod
	var originalPVC corev1.PersistentVolumeClaim
	require.NoError(t, c.Get(ctx, podKey(target), &originalPod))
	require.NoError(t, c.Get(ctx, pvcKey, &originalPVC))
	pool.ReplicasPerCell = ptr.To(int32(1))
	shard.Spec.Pools[qrPool] = pool
	require.NoError(t, c.Update(ctx, shard))
	pass()
	verify := func(state string) *corev1.Pod {
		t.Helper()
		p := &corev1.Pod{}
		require.NoError(t, c.Get(ctx, podKey(target), p))
		require.Equal(t, originalPod.UID, p.UID)
		require.Nil(t, p.DeletionTimestamp)
		require.Equal(t, state, p.Annotations[metadata.AnnotationDrainState])
		pvc := &corev1.PersistentVolumeClaim{}
		require.NoError(t, c.Get(ctx, pvcKey, pvc))
		require.Equal(t, originalPVC.UID, pvc.UID)
		require.Nil(t, pvc.DeletionTimestamp)
		require.NotContains(t, pvc.Labels, metadata.LabelOrphan)
		return p
	}
	// No drain may be initiated; tests below simulate drains persisted before
	// the target became quarantined, including one already cleared to delete.
	p := verify("")
	role = clustermetadata.RoutingRole_ROUTING_ROLE_PRIMARY
	for _, state := range []string{
		metadata.DrainStateRequested, metadata.DrainStateDraining,
		metadata.DrainStateAcknowledged, metadata.DrainStateReadyForDeletion,
	} {
		p.Annotations[metadata.AnnotationDrainState] = state
		require.NoError(t, c.Update(ctx, p))
		pass()
		p = verify(state)
		require.Equal(t, "PRIMARY", shard.Status.PodRoles[target.Name])
		require.Contains(t, shard.Status.QuarantinedPods, target.Name)
	}

	// Positive control: once supervised recovery publishes a settled standby,
	// normal shrink must drain and remove the actual controller-built replica.
	// The surviving primary already has a committed cohort that omits the extra.
	quarantine = false
	role = clustermetadata.RoutingRole_ROUTING_ROLE_REPLICA
	decision.CohortMembers = []*clustermetadata.ID{leader}
	posture(leader, md.PostgresStatus_POSTGRES_STATUS_PRIMARY, true)
	posture(target, md.PostgresStatus_POSTGRES_STATUS_STANDBY, true)
	delete(p.Annotations, metadata.AnnotationDrainState)
	require.NoError(t, c.Update(ctx, p))
	setReady(target, corev1.ConditionTrue)
	pass() // Publish the complete demotion before trying another drain.
	require.Equal(t, "REPLICA", shard.Status.PodRoles[target.Name])
	require.Empty(t, shard.Status.QuarantinedPods)
	for _, state := range []string{metadata.DrainStateDraining, metadata.DrainStateAcknowledged, metadata.DrainStateReadyForDeletion} {
		pass()
		verify(state)
	}
	pass()
	err := c.Get(ctx, podKey(target), &corev1.Pod{})
	require.True(
		t,
		apierrors.IsNotFound(err),
		"verified extra replica should be removed, got %v",
		err,
	)
	require.NoError(t, c.Get(ctx, pvcKey, &originalPVC))
	require.NotEmpty(
		t,
		originalPVC.Labels[metadata.LabelOrphan],
		"the PVC follows WhenScaled=Delete",
	)
	require.NoError(t, c.Get(ctx, podKey(leader), &corev1.Pod{}))
}
