package shard

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/rpcclient"
	"github.com/multigres/multigres/go/common/topoclient"
	cm "github.com/multigres/multigres/go/pb/clustermetadata"
	md "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/data-handler/poolerclient"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
)

type disruptionTopo struct {
	topoclient.Store
	poolers []*topoclient.MultipoolerInfo
}

func fourToTwoFixture(
	t *testing.T,
) (*ShardReconciler, *multigresv1alpha1.Shard, map[string]map[string]*corev1.Pod, *rpcclient.FakeClient, []*md.StatusResponse) {
	t.Helper()
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = multigresv1alpha1.AddToScheme(scheme)
	shard := &multigresv1alpha1.Shard{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "shard",
			Namespace: "default",
			Labels:    map[string]string{metadata.LabelMultigresCluster: "cluster"},
		},
		Spec: multigresv1alpha1.ShardSpec{
			Images: multigresv1alpha1.ShardImages{
				PgBackRestd: "registry/multigres@sha256:abc",
			},
			DatabaseName:     "db",
			TableGroupName:   "tg",
			ShardName:        "0",
			DurabilityPolicy: multiCellAtLeast2Policy,
			Pools: map[multigresv1alpha1.PoolName]multigresv1alpha1.PoolSpec{
				"main": {
					Cells:           []multigresv1alpha1.CellName{"a", "b"},
					ReplicasPerCell: ptr.To(int32(1)),
				},
			},
		},
		Status: multigresv1alpha1.ShardStatus{PodRoles: map[string]string{}},
	}
	groups := map[string]map[string]*corev1.Pod{}
	objects := []client.Object{shard}
	for _, cell := range []string{"a", "b"} {
		groups[cell] = map[string]*corev1.Pod{}
		for i := 0; i < 2; i++ {
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      BuildPoolPodName(shard, "main", cell, i),
					Namespace: shard.Namespace,
					Labels:    buildPoolLabelsWithCell(shard, "main", cell),
				},
				Status: corev1.PodStatus{
					Conditions: []corev1.PodCondition{
						{Type: corev1.PodReady, Status: corev1.ConditionTrue},
					},
				},
			}
			groups[cell][pod.Name] = pod
			objects = append(objects, pod)
			shard.Status.PodRoles[pod.Name] = "REPLICA"
		}
	}
	shard.Status.PodRoles[BuildPoolPodName(shard, "main", "a", 1)] = "PRIMARY"
	r := &ShardReconciler{
		Client:   fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build(),
		Scheme:   scheme,
		Recorder: record.NewFakeRecorder(100),
	}
	rpc, responses := observeHealthyDisruption(t, r, shard, "main", "a")
	for _, response := range responses {
		response.ConsensusStatus.CurrentPosition.Position.Decision.DurabilityPolicy = topoclient.MultiCellAtLeastN(
			2,
		)
		rpc.SetStatusResponse(topoclient.ComponentIDString(response.ConsensusStatus.Id), response)
	}
	return r, shard, groups, rpc, responses
}

func TestScaleDownUnregisteredExtra(t *testing.T) {
	for _, tc := range []struct {
		name          string
		nodeName      string
		scheduled     bool
		stillInCohort bool
		wantAction    bool
	}{
		{name: "unscheduled extra is cleaned up", wantAction: true},
		{name: "bound pod still needs registration", nodeName: "worker"},
		{name: "scheduled condition still needs registration", scheduled: true},
		{name: "missing committed member blocks cleanup", stillInCohort: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, shard, groups, rpc, responses := fourToTwoFixture(t)
			name := BuildPoolPodName(shard, "main", "b", 1)
			key := client.ObjectKey{Namespace: shard.Namespace, Name: name}
			pod := &corev1.Pod{}
			if err := r.Get(t.Context(), key, pod); err != nil {
				t.Fatal(err)
			}
			pod.Status.Phase = corev1.PodPending
			pod.Status.Conditions = []corev1.PodCondition{
				{Type: corev1.PodReady, Status: corev1.ConditionFalse},
			}
			if err := r.Status().Update(t.Context(), pod); err != nil {
				t.Fatal(err)
			}
			groups["b"][name] = pod.DeepCopy()
			// Keep the caller's pod stale: scheduling evidence must come from
			// the uncached API reader used by the disruption preflight.
			pod.Spec.NodeName = tc.nodeName
			if err := r.Update(t.Context(), pod); err != nil {
				t.Fatal(err)
			}
			if tc.scheduled {
				pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
					Type: corev1.PodScheduled, Status: corev1.ConditionTrue,
				})
				if err := r.Status().Update(t.Context(), pod); err != nil {
					t.Fatal(err)
				}
			}
			r.APIReader = r.Client
			store, err := r.CreateTopoStore(shard)
			if err != nil {
				t.Fatal(err)
			}
			topo := store.(*disruptionTopo)
			topo.poolers = slices.DeleteFunc(
				topo.poolers,
				func(p *topoclient.MultipoolerInfo) bool {
					return p.Id.Name == name
				},
			)
			if !tc.stillInCohort {
				for _, response := range responses {
					rule := response.ConsensusStatus.CurrentPosition.Position.Decision
					rule.CohortMembers = slices.DeleteFunc(
						rule.CohortMembers,
						func(id *cm.ID) bool { return id.Name == name },
					)
					rpc.SetStatusResponse(
						topoclient.ComponentIDString(response.ConsensusStatus.Id),
						response,
					)
				}
			}
			allowed, err := r.canStartDisruption(
				t.Context(),
				shard,
				groups["b"][name],
				&shardRolloutTracker{},
			)
			if err != nil || allowed != tc.wantAction {
				t.Fatalf(
					"preflight with stale target: allowed=%v err=%v; want %v",
					allowed,
					err,
					tc.wantAction,
				)
			}
			tracker := &shardRolloutTracker{}
			action, _, err := r.scaleDownPass(
				t.Context(),
				shard,
				"main",
				shard.Spec.Pools["main"],
				groups["b"],
				1,
				1,
				false,
				tracker,
			)
			if err != nil {
				t.Fatal(err)
			}
			if action != tc.wantAction || tracker.waitingForRecovery == tc.wantAction {
				t.Fatalf(
					"action=%v waitingForRecovery=%v; want action=%v",
					action,
					tracker.waitingForRecovery,
					tc.wantAction,
				)
			}
			if !tc.wantAction {
				return
			}
			if !tracker.HasStarted() {
				t.Fatal("cleanup must reserve this pass's disruption")
			}
			// Complete the ordinary drain/PVC cleanup path, then ensure the
			// other cell's excess primary is no longer blocked by this pod.
			for range 3 {
				if _, err := r.reconcileDrainState(t.Context(), store, shard); err != nil {
					t.Fatal(err)
				}
			}
			if err := r.Get(t.Context(), key, pod); err != nil {
				t.Fatal(err)
			}
			groups["b"][name] = pod
			if _, _, err := r.scaleDownPass(
				t.Context(),
				shard,
				"main",
				shard.Spec.Pools["main"],
				groups["b"],
				1,
				1,
				false,
				&shardRolloutTracker{},
			); err != nil {
				t.Fatal(err)
			}
			if err := r.Get(t.Context(), key, &corev1.Pod{}); !apierrors.IsNotFound(err) {
				t.Fatalf("excess pod was not deleted: %v", err)
			}
			action, _, err = r.scaleDownPass(
				t.Context(),
				shard,
				"main",
				shard.Spec.Pools["main"],
				groups["a"],
				1,
				1,
				false,
				&shardRolloutTracker{},
			)
			if err != nil || !action {
				t.Fatalf("next scale-down did not resume: action=%v err=%v", action, err)
			}
		})
	}
}

func TestScaleDownWaitsForOtherCellsExtraPodDrain(t *testing.T) {
	for _, state := range []string{metadata.DrainStateRequested, metadata.DrainStateDraining, metadata.DrainStateAcknowledged, metadata.DrainStateReadyForDeletion, "terminating"} {
		t.Run(state, func(t *testing.T) {
			r, shard, groups, _, _ := fourToTwoFixture(t)
			pod := &corev1.Pod{}
			key := client.ObjectKey{
				Namespace: shard.Namespace,
				Name:      BuildPoolPodName(shard, "main", "a", 1),
			}
			if err := r.Get(t.Context(), key, pod); err != nil {
				t.Fatal(err)
			}
			if state == "terminating" {
				pod.Finalizers = []string{"test/hold"}
				if err := r.Update(t.Context(), pod); err != nil {
					t.Fatal(err)
				}
				if err := r.Delete(t.Context(), pod); err != nil {
					t.Fatal(err)
				}
			} else {
				pod.Annotations = map[string]string{metadata.AnnotationDrainState: state}
				if err := r.Update(t.Context(), pod); err != nil {
					t.Fatal(err)
				}
			}
			// No shared in-memory tracker survives this new reconciliation.
			action, _, err := r.scaleDownPass(
				t.Context(),
				shard,
				"main",
				shard.Spec.Pools["main"],
				groups["b"],
				1,
				1,
				false,
				&shardRolloutTracker{},
			)
			if err != nil || action {
				t.Fatalf("overlapping drain: action=%v err=%v", action, err)
			}
		})
	}
}

func TestScaleDownReplicaFirstAndWaitsForCohortRecovery(t *testing.T) {
	r, shard, groups, rpc, responses := fourToTwoFixture(t)
	// run is one pass: scale-down maintenance for both cells, then the walk.
	run := func() (bool, *shardRolloutTracker) {
		t.Helper()
		tracker := &shardRolloutTracker{}
		for _, cell := range []string{"a", "b"} {
			if _, _, err := r.handleScaleDown(t.Context(), shard, "main",
				shard.Spec.Pools["main"], groups[cell], 1, 1, false, tracker); err != nil {
				t.Fatal(err)
			}
		}
		if err := r.startDisruption(t.Context(), shard, tracker); err != nil {
			t.Fatal(err)
		}
		return tracker.HasStarted(), tracker
	}
	drained := func(cell string, index int) bool {
		t.Helper()
		pod := &corev1.Pod{}
		key := client.ObjectKey{
			Namespace: shard.Namespace,
			Name:      BuildPoolPodName(shard, "main", cell, index),
		}
		if err := r.Get(t.Context(), key, pod); err != nil {
			t.Fatal(err)
		}
		return pod.Annotations[metadata.AnnotationDrainState] != ""
	}
	if action, _ := run(); !action || !drained("b", 1) {
		t.Fatal("replica drain did not start")
	}
	if drained("a", 1) {
		t.Fatal("primary selected while another cell has a removable replica")
	}
	if action, _ := run(); action {
		t.Fatal("second reconcile started an overlapping drain")
	}
	removed := groups["b"][BuildPoolPodName(shard, "main", "b", 1)]
	if err := r.Delete(t.Context(), removed); err != nil {
		t.Fatal(err)
	}
	delete(groups["b"], removed.Name)
	if action, tracker := run(); action || !tracker.waitingForRecovery {
		t.Fatal("must requeue while deleted member remains in committed cohort")
	}
	// Multigres commits a smaller cohort; the remaining primary is active and
	// both surviving replicas stream from it, with one member in each cell.
	for _, response := range responses {
		rule := response.ConsensusStatus.CurrentPosition.Position.Decision
		rule.CohortMembers = slices.DeleteFunc(
			rule.CohortMembers,
			func(id *cm.ID) bool { return id.Name == removed.Name },
		)
		rpc.SetStatusResponse(topoclient.ComponentIDString(response.ConsensusStatus.Id), response)
	}
	if action, _ := run(); !action {
		t.Fatal("scale-down did not resume after cohort recovery")
	}
}

func TestDisruptionReadsUncachedState(t *testing.T) {
	r, shard, groups, _, _ := fourToTwoFixture(t)
	objects := []client.Object{}
	for cell, group := range groups {
		for _, pod := range group {
			copy := pod.DeepCopy()
			if cell == "a" {
				copy.Annotations = map[string]string{
					metadata.AnnotationDrainState: metadata.DrainStateDraining,
				}
			}
			objects = append(objects, copy)
		}
	}
	r.APIReader = fake.NewClientBuilder().WithScheme(r.Scheme).WithObjects(objects...).Build()
	healthy, err := r.isShardHealthy(t.Context(), shard)
	if err != nil || healthy {
		t.Fatalf("uncached drain ignored: healthy=%v err=%v", healthy, err)
	}
}

func TestDisruptionWithoutObservationsFailsClosed(t *testing.T) {
	r, shard, groups, _, _ := fourToTwoFixture(t)
	r.PoolerClients = nil
	tracker := &shardRolloutTracker{}
	allowed, err := r.canStartDisruption(
		t.Context(),
		shard,
		groups["b"][BuildPoolPodName(shard, "main", "b", 1)],
		tracker,
	)
	if err != nil || allowed || !tracker.waitingForRecovery {
		t.Fatalf(
			"missing observations: allowed=%v retry=%v err=%v",
			allowed,
			tracker.waitingForRecovery,
			err,
		)
	}
}

func TestScaleDownCleanupReservesShardDisruption(t *testing.T) {
	r, shard, groups, _, _ := fourToTwoFixture(t)
	name := BuildPoolPodName(shard, "main", "b", 1)
	pod := &corev1.Pod{}
	if err := r.Get(
		t.Context(),
		client.ObjectKey{Namespace: shard.Namespace, Name: name},
		pod,
	); err != nil {
		t.Fatal(err)
	}
	pod.Annotations = map[string]string{
		metadata.AnnotationDrainState: metadata.DrainStateReadyForDeletion,
	}
	if err := r.Update(t.Context(), pod); err != nil {
		t.Fatal(err)
	}
	groups["b"][name] = pod
	tracker := &shardRolloutTracker{}
	action, _, err := r.scaleDownPass(
		t.Context(),
		shard,
		"main",
		shard.Spec.Pools["main"],
		groups["b"],
		1,
		1,
		false,
		tracker,
	)
	if err != nil || !action || !tracker.HasStarted() {
		t.Fatalf("cleanup did not reserve disruption: action=%v err=%v", action, err)
	}
	action, _, err = r.scaleDownPass(
		t.Context(),
		shard,
		"main",
		shard.Spec.Pools["main"],
		groups["a"],
		1,
		1,
		false,
		tracker,
	)
	if err != nil || action {
		t.Fatalf("cleanup allowed another drain in same pass: action=%v err=%v", action, err)
	}
}

func (s *disruptionTopo) Close() error { return nil }

func (s *disruptionTopo) GetMultipoolersByCell(
	_ context.Context,
	cell string,
	_ *topoclient.GetMultipoolersByCellOptions,
) ([]*topoclient.MultipoolerInfo, error) {
	var result []*topoclient.MultipoolerInfo
	for _, p := range s.poolers {
		if p.Id.Cell == cell {
			result = append(result, p)
		}
	}
	return result, nil
}

// observeHealthyDisruption gives controller unit fixtures a serving consensus
// cohort. Older fixtures model only the pods acted on; add explicitly desired
// supporting replicas when needed so those tests do not remove the last member.
func observeHealthyDisruption(
	t *testing.T,
	r *ShardReconciler,
	shard *multigresv1alpha1.Shard,
	poolName, cellName string,
) (*rpcclient.FakeClient, []*md.StatusResponse) {
	t.Helper()
	pods := &corev1.PodList{}
	if err := r.List(t.Context(), pods, client.InNamespace(shard.Namespace)); err != nil {
		t.Fatal(err)
	}
	slices.SortFunc(pods.Items, func(a, b corev1.Pod) int {
		if a.Name < b.Name {
			return -1
		}
		if a.Name > b.Name {
			return 1
		}
		return 0
	})
	if shard.Spec.Pools == nil {
		shard.Spec.Pools = map[multigresv1alpha1.PoolName]multigresv1alpha1.PoolSpec{}
	}
	pool := shard.Spec.Pools[multigresv1alpha1.PoolName(poolName)]
	if len(pool.Cells) == 0 {
		pool.Cells = []multigresv1alpha1.CellName{multigresv1alpha1.CellName(cellName)}
	}
	if pool.ReplicasPerCell == nil {
		//nolint:gosec // Unit fixtures contain only a handful of pods.
		pool.ReplicasPerCell = ptr.To(int32(len(pods.Items)))
	}
	shard.Spec.Pools[multigresv1alpha1.PoolName(poolName)] = pool
	missing := 3 - len(pods.Items)
	for i := 0; i < missing; i++ {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      BuildPoolPodName(shard, "support", cellName, i),
				Namespace: shard.Namespace,
				Labels: map[string]string{
					metadata.LabelMultigresPool: "support",
					metadata.LabelMultigresCell: cellName,
				},
			},
			Status: corev1.PodStatus{
				Conditions: []corev1.PodCondition{
					{Type: corev1.PodReady, Status: corev1.ConditionTrue},
				},
			},
		}
		if err := r.Create(t.Context(), pod); err != nil {
			t.Fatal(err)
		}
		pods.Items = append(pods.Items, *pod)
	}
	if missing > 0 {
		support := multigresv1alpha1.PoolSpec{
			Cells:           []multigresv1alpha1.CellName{multigresv1alpha1.CellName(cellName)},
			ReplicasPerCell: ptr.To(int32(missing)),
		}
		shard.Spec.Pools["support"] = support
		// The support pods are on the current spec, so a test's drifted pods
		// are the only ones the shard has.
		for i := range pods.Items {
			pod := &pods.Items[i]
			if pod.Labels[metadata.LabelMultigresPool] != "support" {
				continue
			}
			index, _ := resolvePodIndex(pod.Name)
			desired, err := BuildPoolPod(shard, "support", cellName, support, index, r.Scheme)
			if err != nil {
				t.Fatal(err)
			}
			pod.Annotations = map[string]string{
				metadata.AnnotationSpecHash: ComputeSpecHash(desired),
			}
		}
	}
	store := &disruptionTopo{}
	ids := make([]*cm.ID, len(pods.Items))
	leaderIndex := -1
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.Labels == nil {
			pod.Labels = map[string]string{}
		}
		for key, value := range map[string]string{metadata.LabelMultigresCluster: shard.Labels[metadata.LabelMultigresCluster], metadata.LabelMultigresDatabase: string(shard.Spec.DatabaseName), metadata.LabelMultigresTableGroup: string(shard.Spec.TableGroupName), metadata.LabelMultigresShard: string(shard.Spec.ShardName), metadata.LabelAppComponent: PoolComponentName} {
			pod.Labels[key] = value
		}
		if pod.Labels[metadata.LabelMultigresPool] == "" {
			pod.Labels[metadata.LabelMultigresPool] = poolName
		}
		if pod.Labels[metadata.LabelMultigresCell] == "" {
			pod.Labels[metadata.LabelMultigresCell] = cellName
		}
		// Pool maintenance and the walk act only on pods that carry the
		// pool/cell's labels and that the shard owns.
		for key, value := range buildPoolLabelsWithCell(shard,
			pod.Labels[metadata.LabelMultigresPool], pod.Labels[metadata.LabelMultigresCell]) {
			if pod.Labels[key] == "" {
				pod.Labels[key] = value
			}
		}
		if metav1.GetControllerOf(pod) == nil {
			if err := ctrl.SetControllerReference(shard, pod, r.Scheme); err != nil {
				t.Fatal(err)
			}
		}
		if err := r.Update(t.Context(), pod); err != nil {
			t.Fatal(err)
		}
		if len(pod.Status.Conditions) == 0 {
			pod.Status.Conditions = []corev1.PodCondition{
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			}
			if err := r.Client.Status().Update(t.Context(), pod); err != nil {
				t.Fatal(err)
			}
		}
		ids[i] = &cm.ID{Name: pod.Name, Cell: pod.Labels[metadata.LabelMultigresCell]}
		if shard.Status.PodRoles[pod.Name] == "PRIMARY" {
			leaderIndex = i
		}
	}
	if leaderIndex < 0 {
		leaderIndex = len(ids) - 1
		if shard.Status.PodRoles == nil {
			shard.Status.PodRoles = map[string]string{}
		}
		shard.Status.PodRoles[ids[leaderIndex].Name] = "PRIMARY"
	}
	rule := &cm.ShardRule{
		RuleNumber:       &cm.RuleNumber{CoordinatorTerm: 2},
		LeaderId:         ids[leaderIndex],
		CohortMembers:    ids,
		DurabilityPolicy: topoclient.AtLeastN(2),
	}
	rpc := rpcclient.NewFakeClient()
	responses := make([]*md.StatusResponse, len(ids))
	for i, id := range ids {
		role := cm.RoutingRole_ROUTING_ROLE_REPLICA
		response := &md.StatusResponse{
			Status: &md.Status{
				IsInitialized:  true,
				PostgresReady:  true,
				PostgresStatus: md.PostgresStatus_POSTGRES_STATUS_STANDBY,
			},
			AvailabilityStatus: &cm.AvailabilityStatus{
				CohortEligibilityStatus: &cm.CohortEligibilityStatus{
					Signal: cm.CohortEligibilitySignal_COHORT_ELIGIBILITY_SIGNAL_ELIGIBLE,
				},
			},
			ConsensusStatus: &cm.ConsensusStatus{
				Id: id,
				CurrentPosition: &cm.PoolerPosition{
					Position: &cm.RulePosition{Decision: proto.Clone(rule).(*cm.ShardRule)},
				},
			},
		}
		if i == leaderIndex {
			role = cm.RoutingRole_ROUTING_ROLE_PRIMARY
			response.Status.PostgresStatus = md.PostgresStatus_POSTGRES_STATUS_PRIMARY
			response.Status.PrimaryStatus = &md.PrimaryStatus{Ready: true, ConnectedFollowers: ids}
			// Healthy primaries omit leadership status in the pinned server.
		}
		store.poolers = append(
			store.poolers,
			&topoclient.MultipoolerInfo{
				Multipooler: &cm.Multipooler{
					Id:           id,
					Hostname:     id.Name,
					RoutingState: &cm.RoutingState{Role: role},
				},
			},
		)
		responses[i] = response
		rpc.SetStatusResponse(topoclient.ComponentIDString(id), response)
	}
	r.PoolerClients = poolerclient.Static(rpc)
	r.CreateTopoStore = func(*multigresv1alpha1.Shard) (topoclient.Store, error) { return store, nil }
	return rpc, responses
}

func TestDisruptionBlockedIsLoggedAtABoundedCadence(t *testing.T) {
	r, shard, groups, _, responses := fourToTwoFixture(t)
	// A cohort member with no pod blocks the preflight with a posture error.
	name := BuildPoolPodName(shard, "main", "b", 1)
	target := groups["b"][name]
	r.APIReader = r.Client
	store, err := r.CreateTopoStore(shard)
	if err != nil {
		t.Fatal(err)
	}
	topo := store.(*disruptionTopo)
	topo.poolers = slices.DeleteFunc(
		topo.poolers,
		func(p *topoclient.MultipoolerInfo) bool { return p.Id.Name == name },
	)
	if len(responses) == 0 {
		t.Fatal("fixture has no pooler responses")
	}
	now := time.Now()
	r.Clock = func() time.Time { return now }

	var lines []string
	logger := funcr.New(func(prefix, args string) {
		lines = append(lines, args)
	}, funcr.Options{})
	ctx := logr.NewContext(t.Context(), logger)

	preflight := func() {
		t.Helper()
		pods, err := r.listDisruptionPods(ctx, shard)
		require.NoError(t, err)
		view, _, err := r.observeDisruption(ctx, shard, pods, listedPodNames(pods.Items))
		require.NoError(t, err)
		require.NotNil(t, view)
		chosen, refused, err := r.chooseReadyReplacement(ctx, shard, view,
			[]disruptionCandidate{{pod: target, kind: disruptExtra}}, nil)
		require.NoError(t, err)
		require.Nil(t, chosen)
		require.Contains(t, refused, name)
	}
	preflight()
	if len(lines) != 1 {
		t.Fatalf("first block not logged exactly once: %q", lines)
	}
	for _, want := range []string{"Disruption blocked", name, "reason"} {
		if !strings.Contains(lines[0], want) {
			t.Errorf("log line %q lacks %q", lines[0], want)
		}
	}
	now = now.Add(disruptionBlockedLogEvery - time.Second)
	preflight()
	if len(lines) != 1 {
		t.Fatalf("repeat within the cadence was logged: %q", lines)
	}
	now = now.Add(2 * time.Second)
	preflight()
	if len(lines) != 2 {
		t.Fatalf("block past the cadence was not logged again: %q", lines)
	}

	// A pod that was blocked once and never again leaves no entry behind:
	// the next block of another pod past the cadence drops it.
	now = now.Add(disruptionBlockedLogEvery)
	other := target.DeepCopy()
	other.Name = "gone-since"
	r.logDisruptionBlocked(ctx, shard, other, context.Canceled)
	if _, kept := r.disruptionLoggedAt[client.ObjectKeyFromObject(target).String()]; kept ||
		len(r.disruptionLoggedAt) != 1 {
		t.Fatalf("entries past the cadence were kept: %v", r.disruptionLoggedAt)
	}
}
