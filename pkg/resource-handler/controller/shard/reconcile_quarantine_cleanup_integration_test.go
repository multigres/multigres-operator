//go:build integration

package shard

import (
	"path/filepath"
	"testing"

	meta "k8s.io/apimachinery/pkg/api/meta"

	"github.com/multigres/multigres/go/common/rpcclient"
	"github.com/multigres/multigres/go/common/topoclient"
	"github.com/multigres/multigres/go/pb/clustermetadata"
	md "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"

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

func TestQuarantineHoldsDesiredRolloutCleanup(t *testing.T) {
	t.Parallel()
	testQuarantineHoldsDesiredRolloutCleanup(t, false)
}

func TestQuarantineHoldsSourceNativeSidecar(t *testing.T) {
	t.Parallel()
	testQuarantineHoldsDesiredRolloutCleanup(t, true)
}

func testQuarantineHoldsDesiredRolloutCleanup(t *testing.T, sourceNativeSidecar bool) {
	t.Helper()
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
	r.CreateTopoStore = func(request *multigresv1alpha1.Shard) (topoclient.Store, error) {
		if request.Spec.GlobalTopoServer.Address == "new:2379" {
			return &disruptionTopo{}, nil
		}
		var indexes []int
		if quarantine {
			indexes = []int{1}
		}
		store := qrStoreWithQuarantined(t, shard, indexes...)
		for _, item := range []struct {
			id   *clustermetadata.ID
			role clustermetadata.RoutingRole
		}{
			{leader, func() clustermetadata.RoutingRole {
				if quarantine && role == clustermetadata.RoutingRole_ROUTING_ROLE_PRIMARY {
					return clustermetadata.RoutingRole_ROUTING_ROLE_REPLICA
				}
				return clustermetadata.RoutingRole_ROUTING_ROLE_PRIMARY
			}()}, {target, role},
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
	setReady(target, corev1.ConditionTrue)
	pass()
	require.Equal(t, "REPLICA", shard.Status.PodRoles[target.Name])
	var p corev1.Pod
	require.NoError(t, c.Get(ctx, podKey(target), &p))
	if sourceNativeSidecar {
		// Recreate the same rendered pooler using the native sidecar layout,
		// then move the Shard. Only the source store will advertise quarantine.
		require.NoError(t, c.Delete(ctx, &p))
		p.ObjectMeta = metav1.ObjectMeta{
			Name: p.Name, Namespace: p.Namespace, Labels: p.Labels,
			OwnerReferences: p.OwnerReferences, Annotations: p.Annotations,
		}
		p.Status = corev1.PodStatus{}
		moved := false
		for i, container := range p.Spec.Containers {
			if container.Name == multipoolerContainerName {
				container.RestartPolicy = ptr.To(corev1.ContainerRestartPolicyAlways)
				p.Spec.InitContainers = append(p.Spec.InitContainers, container)
				p.Spec.Containers = append(p.Spec.Containers[:i], p.Spec.Containers[i+1:]...)
				moved = true
				break
			}
		}
		require.True(t, moved)
		require.NoError(t, c.Create(ctx, &p))
		shard.Spec.GlobalTopoServer.Address = "new:2379"
	}

	uid := p.UID
	// A rollout is still necessary when its target enters quarantine between passes.
	shard.Spec.PostgresConfig = map[string]string{"max_connections": "247"}
	require.NoError(t, c.Update(ctx, shard))
	p.Annotations[metadata.AnnotationDrainState] = metadata.DrainStateReadyForDeletion
	require.NoError(t, c.Update(ctx, &p))
	quarantine = true
	role = clustermetadata.RoutingRole_ROUTING_ROLE_PRIMARY
	decision.LeaderId = target
	posture(leader, md.PostgresStatus_POSTGRES_STATUS_STANDBY, true)
	posture(target, md.PostgresStatus_POSTGRES_STATUS_PRIMARY, true)
	pass()
	require.NoError(t, c.Get(ctx, podKey(target), &p))
	require.Equal(t, uid, p.UID)
	require.Nil(t, p.DeletionTimestamp)
	if !sourceNativeSidecar {
		require.Equal(t, "PRIMARY", shard.Status.PodRoles[target.Name])
		require.Contains(t, shard.Status.QuarantinedPods, target.Name)
	}

	claim := &corev1.PersistentVolumeClaim{}
	require.NoError(t, c.Get(ctx, client.ObjectKey{
		Namespace: shard.Namespace,
		Name:      BuildPoolDataPVCName(shard, qrPool, qrCell, 1),
	}, claim))
	require.Nil(t, claim.DeletionTimestamp)
	require.NotContains(t, claim.Labels, metadata.LabelOrphan)
}

func TestPrimaryOnlyScaleDownReportsHandoff(t *testing.T) {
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
			{leader, func() clustermetadata.RoutingRole {
				if role == clustermetadata.RoutingRole_ROUTING_ROLE_PRIMARY {
					return clustermetadata.RoutingRole_ROUTING_ROLE_REPLICA
				}
				return clustermetadata.RoutingRole_ROUTING_ROLE_PRIMARY
			}()}, {target, role},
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
	setReady(target, corev1.ConditionTrue)
	role = clustermetadata.RoutingRole_ROUTING_ROLE_PRIMARY
	decision.LeaderId = target
	posture(target, md.PostgresStatus_POSTGRES_STATUS_PRIMARY, true)
	posture(leader, md.PostgresStatus_POSTGRES_STATUS_STANDBY, true)
	pass()
	pool.ReplicasPerCell = ptr.To(int32(1))
	shard.Spec.Pools[qrPool] = pool
	require.NoError(t, c.Update(ctx, shard))
	checkHandoff := func(state string) *corev1.Pod {
		t.Helper()
		pass()
		p := &corev1.Pod{}
		require.NoError(t, c.Get(ctx, podKey(target), p))
		require.Equal(t, state, p.Annotations[metadata.AnnotationDrainState])
		require.Nil(t, p.DeletionTimestamp)
		condition := meta.FindStatusCondition(shard.Status.Conditions, "RollingUpdate")
		require.NotNil(t, condition)
		require.Equal(t, "RolloutBlocked", condition.Reason)
		require.Contains(t, condition.Message, "primary handoff")
		require.Contains(t, condition.Message, target.Name)
		return p
	}
	checkHandoff("")
}
