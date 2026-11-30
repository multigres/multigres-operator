package multigrescluster

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/monitoring"
	"github.com/multigres/multigres-operator/pkg/testutil"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
	"github.com/multigres/multigres/go/common/topoclient"
)

func TestReconcile_DeletionBlockedOnEarlyReturn(t *testing.T) {
	for _, tc := range []struct {
		name            string
		multiadminError bool
		cellError       bool
		waitingLocal    bool
		databaseError   bool
	}{
		{name: "multiadmin-error", multiadminError: true},
		{name: "cell-error", cellError: true},
		{name: "global-topology-error"},
		{name: "local-topology-requeue", waitingLocal: true},
		{name: "database-error", databaseError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			coreTpl, cellTpl, shardTpl, cluster, _, namespace := setupFixtures(t)
			cluster.Name = tc.name
			initialized := metav1.NewTime(time.Now().Add(-time.Hour).UTC().Truncate(time.Second))
			cluster.Status.InitializedAt = &initialized
			if tc.cellError {
				cluster.Spec.Cells[0].CellTemplate = "missing"
			}
			if tc.waitingLocal {
				cluster.Spec.Cells[0].Spec = &multigresv1alpha1.CellInlineSpec{
					LocalTopoServer: &multigresv1alpha1.LocalTopoServerSpec{
						Etcd: &multigresv1alpha1.EtcdSpec{},
					},
				}
			}
			if tc.databaseError {
				cluster.Spec.Databases[0].TableGroups[0].Shards[0].ShardTemplate = "missing"
			}

			overdue := time.Now().Add(-20 * time.Minute).UTC().Truncate(time.Second)
			orphan := &multigresv1alpha1.Cell{
				ObjectMeta: metav1.ObjectMeta{
					Name:      cluster.Name + "-zone-b",
					Namespace: namespace,
					Labels:    map[string]string{metadata.LabelMultigresCluster: cluster.Name},
					Annotations: map[string]string{
						multigresv1alpha1.AnnotationPendingDeletion: overdue.Format(time.RFC3339),
					},
				},
				Spec: multigresv1alpha1.CellSpec{Name: "zone-b"},
			}
			t.Cleanup(func() { monitoring.ForgetCluster(cluster.Name, namespace) })
			scheme := setupScheme()
			c := fake.NewClientBuilder().WithScheme(scheme).
				WithObjects(coreTpl, cellTpl, shardTpl, cluster, orphan).
				WithStatusSubresource(cluster, orphan).Build()
			reconcileClient := client.Client(c)
			multiadminErr := errors.New("MultiAdmin Deployment apply rejected")
			if tc.multiadminError {
				reconcileClient = testutil.NewFakeClientWithFailures(c, &testutil.FailureConfig{
					OnPatch: testutil.FailOnObjectName(cluster.Name+"-multiadmin", multiadminErr),
				})
			}
			topoErr := errors.New("topology credentials unavailable")
			r := &MultigresClusterReconciler{
				Client:   reconcileClient,
				Scheme:   scheme,
				Recorder: record.NewFakeRecorder(100),
				CreateTopoStore: func(multigresv1alpha1.GlobalTopoServerRef) (topoclient.Store, error) {
					if tc.databaseError {
						return noCloseStore{newClusterTopologyMemoryStore(t)}, nil
					}
					return nil, topoErr
				},
			}
			key := client.ObjectKeyFromObject(cluster)
			reconcile := func() *multigresv1alpha1.MultigresCluster {
				t.Helper()
				result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
				switch {
				case tc.multiadminError:
					require.ErrorIs(t, err, multiadminErr)
					require.ErrorContains(t, err, "failed to apply multiadmin deployment")
				case tc.cellError:
					require.ErrorContains(t, err, "failed to resolve cell 'zone-a'")
				case tc.waitingLocal:
					require.NoError(t, err)
					require.Equal(t, localTopoServerRequeueDelay, result.RequeueAfter)
				case tc.databaseError:
					require.ErrorContains(t, err, "failed to resolve shard 's1'")
				default:
					require.ErrorIs(t, err, topoErr)
				}
				got := &multigresv1alpha1.MultigresCluster{}
				require.NoError(t, c.Get(ctx, key, got))
				require.True(t, initialized.Equal(got.Status.InitializedAt))
				if errors.Is(err, topoErr) {
					require.True(
						t,
						meta.IsStatusConditionFalse(got.Status.Conditions, conditionTopologyReady),
					)
				}
				return got
			}

			got := reconcile()
			cond := meta.FindStatusCondition(
				got.Status.Conditions,
				multigresv1alpha1.ConditionDeletionBlocked,
			)
			require.NotNil(t, cond)
			require.Equal(t, metav1.ConditionTrue, cond.Status)
			require.Contains(t, cond.Message, orphan.Name)
			require.Equal(
				t,
				[]float64{float64(overdue.Unix())},
				clusterDeletionWaitStamps(t, cluster.Name),
			)

			require.NoError(t, c.Delete(ctx, orphan))
			got = reconcile()
			require.Nil(
				t,
				meta.FindStatusCondition(
					got.Status.Conditions,
					multigresv1alpha1.ConditionDeletionBlocked,
				),
			)
			require.Empty(t, clusterDeletionWaitStamps(t, cluster.Name))
		})
	}
}

func clusterDeletionWaitStamps(t *testing.T, cluster string) []float64 {
	t.Helper()
	families, err := ctrlmetrics.Registry.Gather()
	require.NoError(t, err)
	var stamps []float64
	for _, family := range families {
		if family.GetName() != "multigres_operator_deletion_wait_start_timestamp_seconds" {
			continue
		}
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "cluster" && label.GetValue() == cluster {
					stamps = append(stamps, metric.GetGauge().GetValue())
				}
			}
		}
	}
	return stamps
}

func TestUpdateStatus_DeletionBlocked(t *testing.T) {
	overdue := time.Now().Add(-20 * time.Minute).UTC().Format(time.RFC3339)
	clusterLabels := map[string]string{"multigres.com/cluster": "blocked"}
	stampedCell := func(ready bool) *multigresv1alpha1.Cell {
		cell := &multigresv1alpha1.Cell{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "blocked-zone-b",
				Namespace: "default",
				Labels:    clusterLabels,
				Annotations: map[string]string{
					multigresv1alpha1.AnnotationPendingDeletion: overdue,
				},
			},
			Spec: multigresv1alpha1.CellSpec{Name: "zone-b"},
		}
		if ready {
			cell.Status.Conditions = []metav1.Condition{{
				Type:               multigresv1alpha1.ConditionReadyForDeletion,
				Status:             metav1.ConditionTrue,
				Reason:             "LocalTopoServerDeleted",
				LastTransitionTime: metav1.Now(),
			}}
		}
		return cell
	}
	stampedTableGroup := &multigresv1alpha1.TableGroup{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "blocked-db-old",
			Namespace:   "default",
			Labels:      clusterLabels,
			Annotations: map[string]string{multigresv1alpha1.AnnotationPendingDeletion: overdue},
		},
		Spec: multigresv1alpha1.TableGroupSpec{DatabaseName: "db", TableGroupName: "old"},
	}

	// judge runs updateStatus twice over children and returns the persisted
	// DeletionBlocked condition and the DeletionBlocked/DeletionUnblocked
	// events across both passes.
	judge := func(
		t *testing.T,
		status multigresv1alpha1.MultigresClusterStatus,
		children ...client.Object,
	) (*metav1.Condition, []string) {
		t.Helper()
		cluster := &multigresv1alpha1.MultigresCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "blocked", Namespace: "default"},
			Spec: multigresv1alpha1.MultigresClusterSpec{
				GlobalTopoServer: &multigresv1alpha1.GlobalTopoServerSpec{
					Etcd: &multigresv1alpha1.EtcdSpec{Image: "etcd"},
				},
			},
			Status: status,
		}
		c := fake.NewClientBuilder().WithScheme(setupScheme()).
			WithObjects(append(children, cluster)...).
			WithStatusSubresource(cluster).
			Build()
		recorder := record.NewFakeRecorder(100)
		r := &MultigresClusterReconciler{Client: c, Scheme: setupScheme(), Recorder: recorder}
		for range 2 {
			if err := r.updateStatus(context.Background(), cluster); err != nil {
				t.Fatalf("updateStatus: %v", err)
			}
		}
		got := &multigresv1alpha1.MultigresCluster{}
		if err := c.Get(
			context.Background(),
			client.ObjectKeyFromObject(cluster),
			got,
		); err != nil {
			t.Fatal(err)
		}
		var events []string
		for len(recorder.Events) > 0 {
			e := <-recorder.Events
			if strings.Contains(e, " DeletionBlocked ") ||
				strings.Contains(e, " DeletionUnblocked ") {
				events = append(events, e)
			}
		}
		return meta.FindStatusCondition(
			got.Status.Conditions, multigresv1alpha1.ConditionDeletionBlocked), events
	}
	wasBlocked := multigresv1alpha1.MultigresClusterStatus{Conditions: []metav1.Condition{{
		Type:               multigresv1alpha1.ConditionDeletionBlocked,
		Status:             metav1.ConditionTrue,
		Reason:             "ChildNotReadyForDeletion",
		Message:            "stale",
		LastTransitionTime: metav1.Now(),
	}}}

	t.Run("overdue Cell", func(t *testing.T) {
		cond, events := judge(t, multigresv1alpha1.MultigresClusterStatus{}, stampedCell(false))
		if cond == nil || cond.Status != metav1.ConditionTrue ||
			!strings.Contains(cond.Message, "Cell blocked-zone-b (marked "+overdue+")") {
			t.Fatalf("DeletionBlocked = %+v, want True naming the Cell", cond)
		}
		if len(events) != 1 || !strings.HasPrefix(events[0], "Warning DeletionBlocked ") {
			t.Fatalf("events = %q, want one Warning across two passes", events)
		}
	})

	t.Run("overdue draining TableGroup", func(t *testing.T) {
		cond, _ := judge(
			t,
			multigresv1alpha1.MultigresClusterStatus{},
			stampedTableGroup.DeepCopy(),
		)
		if cond == nil || !strings.Contains(cond.Message, "TableGroup blocked-db-old") {
			t.Fatalf("DeletionBlocked = %+v, want it to name the draining TableGroup", cond)
		}
	})

	t.Run("both kinds in one condition", func(t *testing.T) {
		cond, events := judge(t, multigresv1alpha1.MultigresClusterStatus{},
			stampedCell(false), stampedTableGroup.DeepCopy())
		if cond == nil || !strings.Contains(cond.Message, "Cell blocked-zone-b") ||
			!strings.Contains(cond.Message, "TableGroup blocked-db-old") {
			t.Fatalf("DeletionBlocked = %+v, want both children named", cond)
		}
		if len(events) != 1 {
			t.Fatalf("events = %q, want one Warning for both children", events)
		}
	})

	t.Run("ready child clears it", func(t *testing.T) {
		cond, events := judge(t, wasBlocked, stampedCell(true))
		if cond != nil {
			t.Fatalf("DeletionBlocked = %+v, want absent once the Cell is ready", cond)
		}
		if len(events) != 1 || !strings.HasPrefix(events[0], "Normal DeletionUnblocked ") {
			t.Fatalf("events = %q, want one Normal DeletionUnblocked", events)
		}
	})

	t.Run("removed stamp clears it", func(t *testing.T) {
		cell := stampedCell(false)
		cell.Annotations = nil
		cond, _ := judge(t, wasBlocked, cell)
		if cond != nil {
			t.Fatalf("DeletionBlocked = %+v, want absent once the stamp is gone", cond)
		}
	})
}
