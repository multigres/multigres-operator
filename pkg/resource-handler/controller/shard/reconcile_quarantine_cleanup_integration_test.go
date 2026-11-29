//go:build integration

package shard

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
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
	testQuarantineHoldsDesiredRolloutCleanup(t, "rollout")
}

func TestQuarantineHoldsSourceNativeSidecar(t *testing.T) {
	t.Parallel()
	testQuarantineHoldsDesiredRolloutCleanup(t, "trusted-source")
}

func TestQuarantineTerminalReplacementWaits(t *testing.T) {
	t.Parallel()
	testQuarantineHoldsDesiredRolloutCleanup(t, "terminal")
}

func TestQuarantineUntrustedSourceNeedsSupervision(t *testing.T) {
	t.Parallel()
	testQuarantineHoldsDesiredRolloutCleanup(t, "unknown-source")
}

func TestQuarantineVerificationErrorRetriesCleanup(t *testing.T) {
	t.Parallel()
	testQuarantineHoldsDesiredRolloutCleanup(t, "transient")
}

func TestQuarantineDeleteChecksPodVersion(t *testing.T) {
	t.Parallel()
	testQuarantineHoldsDesiredRolloutCleanup(t, "delete-conflict")
}

func TestQuarantineDrainAdvanceChecksPodVersion(t *testing.T) {
	t.Parallel()
	testQuarantineHoldsDesiredRolloutCleanup(t, "patch-conflict")
}

func TestQuarantineDuplicateRecordsPreservePrimaryPosture(t *testing.T) {
	t.Parallel()
	testQuarantineHoldsDesiredRolloutCleanup(t, "duplicate-record")
}

func TestQuarantineLegacyStatusSurvivesPartialRead(t *testing.T) {
	t.Parallel()
	testQuarantineHoldsDesiredRolloutCleanup(t, "legacy-partial")
}

const quarantineUnavailableCell = "z-unavailable"

// quarantineObservationFaults controls read order and availability at the store
// boundary. In particular the duplicate is always returned after the primary.
type quarantineObservationFaults struct {
	topoclient.Store
	duplicate *topoclient.MultipoolerInfo
	partial   bool
}

func (s quarantineObservationFaults) GetMultipoolersByCell(
	ctx context.Context, cell string, opts *topoclient.GetMultipoolersByCellOptions,
) ([]*topoclient.MultipoolerInfo, error) {
	if cell == quarantineUnavailableCell {
		if s.partial {
			return nil, fmt.Errorf("UNAVAILABLE: simulated cell read failure")
		}
		return nil, nil
	}
	poolers, err := s.Store.GetMultipoolersByCell(ctx, cell, opts)
	if err == nil && cell == qrCell && s.duplicate != nil {
		poolers = append(poolers, s.duplicate)
	}
	return poolers, err
}

// podWriteRace makes a real API update after controller validation, but before
// applying the drain patch or Pod delete under test.
type podWriteRace struct {
	client.Client
	name         string
	beforeDelete bool
	fired        bool
}

func (c *podWriteRace) race(ctx context.Context, obj client.Object) error {
	pod, ok := obj.(*corev1.Pod)
	if !ok || c.fired || pod.Name != c.name {
		return nil
	}
	fresh := &corev1.Pod{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(pod), fresh); err != nil {
		return err
	}
	fresh.Labels["test.multigres.com/newer"] = "true"
	c.fired = true
	return c.Update(ctx, fresh)
}

func (c *podWriteRace) Patch(
	ctx context.Context,
	obj client.Object,
	patch client.Patch,
	opts ...client.PatchOption,
) error {
	if !c.beforeDelete {
		if err := c.race(ctx, obj); err != nil {
			return err
		}
	}
	return c.Client.Patch(ctx, obj, patch, opts...)
}

func (c *podWriteRace) Delete(
	ctx context.Context,
	obj client.Object,
	opts ...client.DeleteOption,
) error {
	if c.beforeDelete {
		if err := c.race(ctx, obj); err != nil {
			return err
		}
	}
	return c.Client.Delete(ctx, obj, opts...)
}

func testQuarantineHoldsDesiredRolloutCleanup(t *testing.T, scenario string) {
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
	if scenario == "legacy-partial" {
		pool.Cells = append(pool.Cells, quarantineUnavailableCell)
	}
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
	sourceRef := shard.Spec.GlobalTopoServer
	if scenario == "trusted-source" {
		sourceRef.CASecret = "source-ca"
		sourceRef.ClientCertSecret = "source-client"
		shard.Spec.GlobalTopoServer = sourceRef
		require.NoError(t, c.Update(ctx, shard))
	}
	var sourceReads, untrustedDials int
	var failTopology, partial bool
	var duplicate *topoclient.MultipoolerInfo
	r.ReadTopologyStoreID = func(_ context.Context, _ string, ref multigresv1alpha1.GlobalTopoServerRef) (string, error) {
		return ref.Address, nil
	}
	r.CreateTopoStore = func(request *multigresv1alpha1.Shard) (topoclient.Store, error) {
		if failTopology {
			failTopology = false
			return nil, fmt.Errorf("transient topology verification failure")
		}
		if request.Spec.GlobalTopoServer.Address == "new:2379" {
			return &disruptionTopo{}, nil
		}
		if request.Spec.GlobalTopoServer.Address != sourceRef.Address {
			untrustedDials++
			return nil, fmt.Errorf("attempted to dial untrusted topology")
		}
		sourceReads++
		require.Equal(t, sourceRef, request.Spec.GlobalTopoServer)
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
		return quarantineObservationFaults{
			Store:     store,
			duplicate: duplicate,
			partial:   partial,
		}, nil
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
	switch scenario {
	case "duplicate-record":
		// The later record has a different service ID but resolves to the same
		// rendered Pod by its advertised DNS hostname.
		aliasID := &clustermetadata.ID{Cell: qrCell, Name: BuildPoolServiceID(p.Name)}
		duplicate = &topoclient.MultipoolerInfo{Multipooler: &clustermetadata.Multipooler{
			Id: aliasID,
			Hostname: strings.Join(
				[]string{p.Spec.Hostname, p.Spec.Subdomain, p.Namespace, "svc"},
				".",
			),
			RoutingState: &clustermetadata.RoutingState{
				Role: clustermetadata.RoutingRole_ROUTING_ROLE_REPLICA,
			},
			LifecycleStatus: &clustermetadata.PoolerLifecycle{
				Status: clustermetadata.PoolerLifecycleStatus_LIFECYCLE_QUARANTINED,
			},
		}}
		role = clustermetadata.RoutingRole_ROUTING_ROLE_PRIMARY
		posture(target, md.PostgresStatus_POSTGRES_STATUS_PRIMARY, true)
		posture(aliasID, md.PostgresStatus_POSTGRES_STATUS_STANDBY, true)
		pass()
		pass()
		require.Contains(t, shard.Status.QuarantinedPods, p.Name)
		require.Equal(t, "PRIMARY", shard.Status.PodRoles[p.Name])
		require.Equal(t, "PRIMARY", shard.Status.PodPostures[p.Name])
		condition := meta.FindStatusCondition(shard.Status.Conditions, "PostureConsistent")
		require.NotNil(t, condition)
		require.Equal(t, metav1.ConditionFalse, condition.Status)
		require.Equal(t, "MultiplePrimaries", condition.Reason)
		// Once the other Pod demotes, the alias must not manufacture a routing
		// mismatch for the one remaining write-capable primary.
		posture(leader, md.PostgresStatus_POSTGRES_STATUS_STANDBY, true)
		pass()
		pass()
		condition = meta.FindStatusCondition(shard.Status.Conditions, "PostureConsistent")
		require.NotNil(t, condition)
		require.Equal(t, metav1.ConditionTrue, condition.Status)
		return
	case "legacy-partial":
		// Simulate status written by a controller before quarantine had its own
		// field. The readable cell only advertises a replica for this Pod.
		shard.Status.PodRoles[p.Name] = "QUARANTINED"
		require.Empty(t, shard.Status.QuarantinedPods)
		require.Empty(t, shard.Status.QuarantineHeldPods)
		require.NoError(t, c.Status().Update(ctx, shard))
		partial = true
		pass()
		require.Equal(t, "QUARANTINED", shard.Status.PodRoles[p.Name])
		require.Contains(t, shard.Status.QuarantinedPods, p.Name)
		require.Equal(t, string(p.UID), shard.Status.QuarantineHeldPods[p.Name])
		partial = false
		pass()
		require.Equal(t, "REPLICA", shard.Status.PodRoles[p.Name])
		require.Empty(t, shard.Status.QuarantinedPods)
		require.Equal(t, string(p.UID), shard.Status.QuarantineHeldPods[p.Name])
		return
	}

	if scenario == "trusted-source" || scenario == "unknown-source" {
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
				if scenario == "unknown-source" {
					for j, arg := range container.Args {
						if strings.HasPrefix(arg, topoGlobalAddressFlag) {
							container.Args[j] = topoGlobalAddressFlag + "unknown:2379"
						}
					}
				}
				container.RestartPolicy = ptr.To(corev1.ContainerRestartPolicyAlways)
				p.Spec.InitContainers = append(p.Spec.InitContainers, container)
				p.Spec.Containers = slices.Delete(p.Spec.Containers, i, i+1)
				moved = true
				break
			}
		}
		require.True(t, moved)
		require.NoError(t, c.Create(ctx, &p))
		shard.Spec.GlobalTopoServer.Address = "new:2379"
		shard.Spec.GlobalTopoServer.CASecret = ""
		shard.Spec.GlobalTopoServer.ClientCertSecret = ""
	}

	uid := p.UID
	// A rollout is still necessary when its target enters quarantine between passes.
	shard.Spec.PostgresConfig = map[string]string{"max_connections": "247"}
	require.NoError(t, c.Update(ctx, shard))
	if scenario == "terminal" {
		p.Status.Phase = corev1.PodFailed
		require.NoError(t, c.Status().Update(ctx, &p))
	} else {
		p.Annotations[metadata.AnnotationDrainState] = metadata.DrainStateReadyForDeletion
		require.NoError(t, c.Update(ctx, &p))
	}
	if scenario == "transient" || scenario == "delete-conflict" || scenario == "patch-conflict" {
		if scenario == "patch-conflict" {
			p.Annotations[metadata.AnnotationDrainState] = metadata.DrainStateDraining
			require.NoError(t, c.Update(ctx, &p))
		}
		failTopology = scenario == "transient"
		race := &podWriteRace{
			Client:       r.Client,
			name:         target.Name,
			beforeDelete: scenario == "delete-conflict",
		}
		if !failTopology {
			r.Client = race
		}
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(shard)})
		if scenario == "transient" {
			require.ErrorContains(t, err, "transient topology verification failure")
		} else {
			require.True(t, race.fired)
			require.True(
				t,
				apierrors.IsConflict(err),
				"write should reject newer Pod version: %v",
				err,
			)
		}
		require.NoError(t, c.Get(ctx, podKey(target), &p))
		require.Equal(t, uid, p.UID)
		pass()
		if scenario == "patch-conflict" {
			require.NoError(t, c.Get(ctx, podKey(target), &p))
			require.Equal(
				t,
				metadata.DrainStateAcknowledged,
				p.Annotations[metadata.AnnotationDrainState],
			)
		} else {
			require.True(t, apierrors.IsNotFound(c.Get(ctx, podKey(target), &p)))
		}
		return
	}
	quarantine = scenario != "unknown-source"
	role = clustermetadata.RoutingRole_ROUTING_ROLE_PRIMARY
	decision.LeaderId = target
	posture(leader, md.PostgresStatus_POSTGRES_STATUS_STANDBY, true)
	posture(target, md.PostgresStatus_POSTGRES_STATUS_PRIMARY, true)
	readsBefore := sourceReads
	pass()
	require.Zero(t, untrustedDials)
	require.NoError(t, c.Get(ctx, podKey(target), &p))
	require.Equal(t, uid, p.UID)
	require.Nil(t, p.DeletionTimestamp)
	if scenario == "unknown-source" {
		condition := meta.FindStatusCondition(shard.Status.Conditions, conditionQuarantineTopology)
		require.NotNil(t, condition)
		require.Equal(t, "SourceUnverified", condition.Reason)
		if shard.Annotations == nil {
			shard.Annotations = make(map[string]string)
		}

		shard.Annotations[annotationSupervisedTopologyClearance] = topologyClearanceValue(
			shard,
			"unknown:2379",
			sourceRef.RootPath,
		)
		require.NoError(t, c.Update(ctx, shard))
		pass()
		require.True(t, apierrors.IsNotFound(c.Get(ctx, podKey(target), &p)))
		condition = meta.FindStatusCondition(shard.Status.Conditions, conditionQuarantineTopology)
		require.NotNil(t, condition)
		require.Equal(t, "SupervisedClearance", condition.Reason)
		require.Zero(t, untrustedDials)
		return
	}
	require.Equal(t, "PRIMARY", shard.Status.PodRoles[target.Name])
	require.Contains(t, shard.Status.QuarantinedPods, target.Name)
	if scenario == "trusted-source" {
		require.Greater(t, sourceReads, readsBefore)
		require.NotNil(t, shard.Status.PreviousTopology)
		require.Equal(t, sourceRef, shard.Status.PreviousTopology.Ref)
	}
	if scenario == "rollout" {
		pass()
		condition := meta.FindStatusCondition(shard.Status.Conditions, "RollingUpdate")
		require.NotNil(t, condition)
		require.Equal(t, "PodsDrifted", condition.Reason)
		require.Contains(t, condition.Message, "2 pods need update")
	}

	claim := &corev1.PersistentVolumeClaim{}
	require.NoError(t, c.Get(ctx, client.ObjectKey{
		Namespace: shard.Namespace,
		Name:      BuildPoolDataPVCName(shard, qrPool, qrCell, 1),
	}, claim))
	require.Nil(t, claim.DeletionTimestamp)
	require.NotContains(t, claim.Labels, metadata.LabelOrphan)
}

func TestPrimaryOnlyScaleDownPreservesMainCleanup(t *testing.T) {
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
	pass()
	before := meta.FindStatusCondition(shard.Status.Conditions, "RollingUpdate")
	if before != nil {
		require.NotContains(t, before.Message, "waiting for primary handoff")
	}
	p := &corev1.Pod{}
	require.NoError(t, c.Get(ctx, podKey(target), p))
	p.Annotations[metadata.AnnotationDrainState] = metadata.DrainStateReadyForDeletion
	require.NoError(t, c.Update(ctx, p))
	pass()
	require.True(t, apierrors.IsNotFound(c.Get(ctx, podKey(target), p)))
	condition := meta.FindStatusCondition(shard.Status.Conditions, "RollingUpdate")
	if condition != nil {
		require.NotContains(t, condition.Message, "waiting for primary handoff")
	}
}
