package shard

import (
	"slices"
	"testing"

	"github.com/multigres/multigres-operator/pkg/data-handler/topo"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
	"github.com/multigres/multigres/go/common/topoclient"
	cm "github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestKnownQuarantineNotSelectedForRollingUpdate(t *testing.T) {
	ctx := t.Context()
	r, s, groups, rpc, rs := fourToTwoFixture(t)
	store, err := r.CreateTopoStore(s)
	require.NoError(t, err)
	s.Spec.DurabilityPolicy = "AT_LEAST_2"
	pool := s.Spec.Pools["main"]
	pool.ReplicasPerCell = ptr.To(int32(2))
	s.Spec.Pools["main"] = pool
	name := BuildPoolPodName(s, "main", "b", 0)
	p := groups["b"][name]
	var rec *topoclient.MultipoolerInfo
	for _, a := range store.(*disruptionTopo).poolers {
		if a.Id.Name == name {
			rec = a
			rec.LifecycleStatus = &cm.PoolerLifecycle{
				Status: cm.PoolerLifecycleStatus_LIFECYCLE_QUARANTINED,
			}
		}
	}
	require.NotNil(t, rec)
	for _, resp := range rs {
		// The survivor cohort has already excluded the quarantined member.
		decision := resp.ConsensusStatus.CurrentPosition.Position.Decision
		decision.DurabilityPolicy = topoclient.AtLeastN(2)
		decision.CohortMembers = slices.DeleteFunc(
			decision.CohortMembers,
			func(id *cm.ID) bool { return id.Name == name },
		)
		if resp.ConsensusStatus.Id.Name == name {
			resp.Status.PostgresReady = false
			resp.AvailabilityStatus.CohortEligibilityStatus.Signal = cm.CohortEligibilitySignal_COHORT_ELIGIBILITY_SIGNAL_INELIGIBLE
		}
		rpc.SetStatusResponse(topoclient.ComponentIDString(resp.ConsensusStatus.Id), resp)
	}
	key := client.ObjectKeyFromObject(p)
	require.NoError(t, r.Get(ctx, key, p))
	p.Status.Conditions = []core.PodCondition{{Type: core.PodReady, Status: core.ConditionFalse}}
	require.NoError(t, r.Status().Update(ctx, p))
	s.Status.PodRoles[name] = topo.GetPoolerStatus(ctx, store, s, []string{name}).Roles[name]
	require.Equal(t, "QUARANTINED", s.Status.PodRoles[name])
	s.Status.QuarantinedPods = []string{name}
	err = r.handleRollingUpdates(
		ctx,
		s,
		"main",
		"b",
		pool,
		groups["b"],
		1,
		false,
		false,
		&shardRolloutTracker{},
	)
	require.NoError(t, err)
	require.NoError(t, r.Get(ctx, key, p))
	require.Empty(t, p.Annotations[metadata.AnnotationDrainState])
	sibling := &core.Pod{}
	require.NoError(
		t,
		r.Get(
			ctx,
			client.ObjectKey{Namespace: s.Namespace, Name: BuildPoolPodName(s, "main", "b", 1)},
			sibling,
		),
	)
	require.Equal(
		t,
		metadata.DrainStateRequested,
		sibling.Annotations[metadata.AnnotationDrainState],
		"an eligible sibling can still roll",
	)
}
