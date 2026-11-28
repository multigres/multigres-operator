package shard

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/multigres/multigres/go/common/topoclient"
	"github.com/multigres/multigres/go/common/topoclient/memorytopo"
	clustermetadata "github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/stretchr/testify/require"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/data-handler/backuphealth"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
)

// markBackupHealthy sets the shard's backup-health condition to True so
// quarantine remediation's backup-health gate is satisfied.
func markBackupHealthy(shard *multigresv1alpha1.Shard) {
	shard.Status.Conditions = []metav1.Condition{{
		Type:               backuphealth.ConditionHealthy,
		Status:             metav1.ConditionTrue,
		Reason:             "Healthy",
		LastTransitionTime: metav1.Now(),
	}}
}

const (
	qrCell   = "cell1"
	qrPool   = "primary"
	qrNS     = "default"
	qrReason = "postgres failed to recover for 5m0s across 60 attempts"
)

func qrShard() *multigresv1alpha1.Shard {
	return &multigresv1alpha1.Shard{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-shard",
			Namespace: qrNS,
			Labels:    map[string]string{metadata.LabelMultigresCluster: "test-cluster"},
		},
		Spec: multigresv1alpha1.ShardSpec{
			DatabaseName:   "testdb",
			TableGroupName: "default",
			ShardName:      "shard0",
			Pools: map[multigresv1alpha1.PoolName]multigresv1alpha1.PoolSpec{
				multigresv1alpha1.PoolName(qrPool): {Cells: []multigresv1alpha1.CellName{qrCell}},
			},
		},
	}
}

func qrPod(shard *multigresv1alpha1.Shard, idx int, created time.Time, ready bool) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              BuildPoolPodName(shard, qrPool, qrCell, idx),
			Namespace:         qrNS,
			Labels:            buildPoolLabelsWithCell(shard, qrPool, qrCell),
			CreationTimestamp: metav1.NewTime(created),
		},
	}
	if ready {
		pod.Status.Conditions = []corev1.PodCondition{
			{Type: corev1.PodReady, Status: corev1.ConditionTrue},
		}
	}
	return pod
}

func qrPVC(shard *multigresv1alpha1.Shard, idx int) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      BuildPoolDataPVCName(shard, qrPool, qrCell, idx),
			Namespace: qrNS,
			Labels:    buildPoolLabelsWithCell(shard, qrPool, qrCell),
		},
	}
}

// qrStoreWithQuarantined returns a memory topo store with the pooler backing the
// given pod indexes registered as LIFECYCLE_QUARANTINED (reason=qrReason), plus a
// healthy primary.
func qrStoreWithQuarantined(
	t *testing.T,
	shard *multigresv1alpha1.Shard,
	quarantinedIdxs ...int,
) topoclient.Store {
	return qrStoreWithQuarantinedReason(t, shard, qrReason, quarantinedIdxs...)
}

// qrStoreWithQuarantinedReason is qrStoreWithQuarantined with an explicit reason
// on the quarantined records (use "" to exercise the empty-reason fallback).
func qrStoreWithQuarantinedReason(
	t *testing.T,
	shard *multigresv1alpha1.Shard,
	reason string,
	quarantinedIdxs ...int,
) topoclient.Store {
	t.Helper()
	_, factory := memorytopo.NewServerAndFactory(context.Background(), qrCell)
	store := topoclient.NewWithFactory(factory, "", []string{""}, topoclient.NewDefaultTopoConfig())
	t.Cleanup(func() { _ = store.Close() })

	q := map[int]bool{}
	for _, i := range quarantinedIdxs {
		q[i] = true
	}
	for idx := 0; idx < 2; idx++ {
		name := BuildPoolPodName(shard, qrPool, qrCell, idx)
		mp := &clustermetadata.Multipooler{
			Id:       &clustermetadata.ID{Cell: qrCell, Name: name},
			Hostname: name,
			RoutingState: &clustermetadata.RoutingState{
				Role: clustermetadata.RoutingRole_ROUTING_ROLE_REPLICA,
			},
			ShardRef: &clustermetadata.ShardRef{
				Database: "testdb", TableGroup: "default", Shard: "shard0",
			},
		}
		if q[idx] {
			mp.LifecycleStatus = &clustermetadata.PoolerLifecycle{
				Status: clustermetadata.PoolerLifecycleStatus_LIFECYCLE_QUARANTINED,
				Reason: reason,
			}
		}
		if err := store.RegisterMultipooler(context.Background(), mp, false); err != nil {
			t.Fatalf("register pooler %s: %v", name, err)
		}
	}
	return store
}

func qrReconciler(t *testing.T, objs ...client.Object) *ShardReconciler {
	t.Helper()
	scheme := runtime.NewScheme()
	_ = multigresv1alpha1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&multigresv1alpha1.Shard{}).
		WithObjects(objs...).
		Build()
	return &ShardReconciler{Client: c, Scheme: scheme, Recorder: record.NewFakeRecorder(20)}
}

func exists(t *testing.T, r *ShardReconciler, obj client.Object, key client.ObjectKey) bool {
	t.Helper()
	err := r.Get(context.Background(), key, obj)
	if err == nil {
		return true
	}
	if apierrors.IsNotFound(err) {
		return false
	}
	t.Fatalf("unexpected get error for %s: %v", key, err)
	return false
}

func TestReconcileQuarantineRemediation(t *testing.T) {
	for _, tc := range []struct {
		name, quarantineReason, wantEvent string
		quarantined, backupHealthy        bool
	}{
		{"cannot fence promotion", qrReason, "needs supervised recovery", true, true},
		{"missing reason", "", "reason: unspecified", true, true},
		{"no healthy backup", qrReason, "even with a healthy backup", true, false},
		{"no quarantine", "", "", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shard := qrShard()
			if tc.backupHealthy {
				markBackupHealthy(shard)
			}
			old := time.Now().Add(-time.Hour)
			pod := qrPod(shard, 1, old, !tc.quarantined)
			pvc := qrPVC(shard, 1)
			r := qrReconciler(t, shard, pod, pvc, qrPod(shard, 0, old, true))
			var quarantined []int
			if tc.quarantined {
				quarantined = []int{1}
			}
			store := qrStoreWithQuarantinedReason(t, shard, tc.quarantineReason, quarantined...)
			if err := r.reconcileQuarantineRemediation(
				shard,
				r.reconcilePodRoles(t.Context(), store, shard),
			); err != nil {
				t.Fatal(err)
			}
			if !exists(t, r, &corev1.Pod{}, client.ObjectKeyFromObject(pod)) ||
				!exists(t, r, &corev1.PersistentVolumeClaim{}, client.ObjectKeyFromObject(pvc)) {
				t.Fatal("quarantine remediation must retain the pod and data PVC")
			}
			select {
			case event := <-r.Recorder.(*record.FakeRecorder).Events:
				if tc.wantEvent == "" || !strings.Contains(event, tc.wantEvent) {
					t.Errorf("got %q, want event containing %q", event, tc.wantEvent)
				}
			default:
				if tc.wantEvent != "" {
					t.Errorf("missing event containing %q", tc.wantEvent)
				}
			}
		})
	}
}

// PRIMARY and quarantine can be reported by different cells. Losing one cell
// does not demote its primary. A later complete replica observation can.
type quarantineCellRead struct {
	*disruptionTopo
	unavailable bool
}

func (q *quarantineCellRead) GetMultipoolersByCell(
	ctx context.Context,
	cell string,
	opts *topoclient.GetMultipoolersByCellOptions,
) ([]*topoclient.MultipoolerInfo, error) {
	if cell == "a" && q.unavailable {
		return nil, fmt.Errorf("cell unavailable")
	}
	return q.disruptionTopo.GetMultipoolersByCell(ctx, cell, opts)
}

func TestQuarantinePartialPrimaryObservation(t *testing.T) {
	r, shard, _, _, _ := fourToTwoFixture(t)
	store, err := r.CreateTopoStore(shard)
	require.NoError(t, err)
	topo := &quarantineCellRead{disruptionTopo: store.(*disruptionTopo)}
	name := BuildPoolPodName(shard, "main", "a", 1)
	topo.poolers = append(
		topo.poolers,
		&topoclient.MultipoolerInfo{Multipooler: &clustermetadata.Multipooler{
			Id: &clustermetadata.ID{
				Cell: "b",
				Name: "overlapping-pooler",
			},
			Hostname: name + ".svc.cluster.local",
			RoutingState: &clustermetadata.RoutingState{
				Role: clustermetadata.RoutingRole_ROUTING_ROLE_REPLICA,
			},
			LifecycleStatus: &clustermetadata.PoolerLifecycle{
				Status: clustermetadata.PoolerLifecycleStatus_LIFECYCLE_QUARANTINED,
			},
		}},
	)
	r.reconcilePodRoles(t.Context(), topo, shard)
	require.Equal(t, "PRIMARY", shard.Status.PodRoles[name])
	require.Contains(t, shard.Status.QuarantinedPods, name)
	topo.unavailable = true
	r.reconcilePodRoles(t.Context(), topo, shard)
	require.Equal(t, "PRIMARY", shard.Status.PodRoles[name])
	topo.unavailable = false
	for _, pooler := range topo.poolers {
		if pooler.Id.Cell == "a" && pooler.Id.Name == name {
			pooler.RoutingState.Role = clustermetadata.RoutingRole_ROUTING_ROLE_REPLICA
		}
	}
	r.reconcilePodRoles(t.Context(), topo, shard)
	require.Equal(t, "QUARANTINED", shard.Status.PodRoles[name])
}
