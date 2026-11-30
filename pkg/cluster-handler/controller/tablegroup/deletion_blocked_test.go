package tablegroup

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/monitoring"
	"github.com/multigres/multigres-operator/pkg/testutil"
	"github.com/multigres/multigres-operator/pkg/util/name"
)

// deletionBlockedHarness reconciles one TableGroup whose only child Shard is
// stamped pending-deletion 20 minutes ago and has not drained.
type deletionBlockedHarness struct {
	c        client.Client
	r        *TableGroupReconciler
	recorder *record.FakeRecorder
	tgKey    types.NamespacedName
	shardKey types.NamespacedName
}

func newDeletionBlockedHarness(
	t *testing.T,
	tgName string,
	tgPending bool,
) *deletionBlockedHarness {
	t.Helper()
	scheme := runtime.NewScheme()
	_ = multigresv1alpha1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)

	tg, _, namespace, clusterName, dbName, tgLabelName := setupFixtures(t)
	tg.Name = tgName
	tg.Spec.Shards = nil
	if tgPending {
		tg.Annotations = map[string]string{
			multigresv1alpha1.AnnotationPendingDeletion: time.Now().UTC().Format(time.RFC3339),
		}
	}
	shard := &multigresv1alpha1.Shard{
		ObjectMeta: metav1.ObjectMeta{
			Name: name.JoinWithConstraints(
				name.DefaultConstraints, clusterName, dbName, tgLabelName, tgName+"-shard-0",
			),
			Namespace: namespace,
			Labels: map[string]string{
				"multigres.com/cluster":    clusterName,
				"multigres.com/database":   dbName,
				"multigres.com/tablegroup": tgLabelName,
			},
			Annotations: map[string]string{
				multigresv1alpha1.AnnotationPendingDeletion: time.Now().
					Add(-20 * time.Minute).UTC().Format(time.RFC3339),
			},
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(tg, shard).
		WithStatusSubresource(&multigresv1alpha1.TableGroup{}, &multigresv1alpha1.Shard{}).
		Build()
	recorder := record.NewFakeRecorder(100)
	return &deletionBlockedHarness{
		c:        c,
		r:        &TableGroupReconciler{Client: c, Scheme: scheme, Recorder: recorder},
		recorder: recorder,
		tgKey:    client.ObjectKeyFromObject(tg),
		shardKey: client.ObjectKeyFromObject(shard),
	}
}

func (h *deletionBlockedHarness) reconcile(t *testing.T) ctrl.Result {
	t.Helper()
	res, err := h.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: h.tgKey})
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	return res
}

func (h *deletionBlockedHarness) conditions(t *testing.T) []metav1.Condition {
	t.Helper()
	tg := &multigresv1alpha1.TableGroup{}
	if err := h.c.Get(t.Context(), h.tgKey, tg); err != nil {
		t.Fatalf("get TableGroup: %v", err)
	}
	return tg.Status.Conditions
}

func (h *deletionBlockedHarness) markShardReady(t *testing.T) {
	t.Helper()
	shard := &multigresv1alpha1.Shard{}
	if err := h.c.Get(t.Context(), h.shardKey, shard); err != nil {
		t.Fatalf("get Shard: %v", err)
	}
	meta.SetStatusCondition(&shard.Status.Conditions, metav1.Condition{
		Type:   multigresv1alpha1.ConditionReadyForDeletion,
		Status: metav1.ConditionTrue,
		Reason: "DrainComplete",
	})
	if err := h.c.Status().Update(t.Context(), shard); err != nil {
		t.Fatalf("mark Shard ready: %v", err)
	}
}

// events drains the recorder and returns the events whose "type reason"
// prefix is one of reasons.
func (h *deletionBlockedHarness) events(reasons ...string) []string {
	var out []string
	for {
		select {
		case e := <-h.recorder.Events:
			for _, r := range reasons {
				if strings.HasPrefix(e, r+" ") {
					out = append(out, e)
				}
			}
		default:
			return out
		}
	}
}

func TestTableGroupReconciler_OverdueOrphanBlocksDeletion(t *testing.T) {
	h := newDeletionBlockedHarness(t, "tg-overdue-orphan", false)

	h.reconcile(t)
	c := meta.FindStatusCondition(h.conditions(t), multigresv1alpha1.ConditionDeletionBlocked)
	if c == nil || c.Status != metav1.ConditionTrue ||
		!strings.Contains(c.Message, "Shard "+h.shardKey.Name) {
		t.Fatalf("DeletionBlocked = %+v, want True naming %s", c, h.shardKey.Name)
	}
	if got := h.events("Warning DeletionBlocked"); len(got) != 1 {
		t.Fatalf("events = %q, want one Warning DeletionBlocked", got)
	}

	h.reconcile(t)
	if got := h.events("Warning DeletionBlocked"); len(got) != 0 {
		t.Fatalf("second pass events = %q, want no repeat", got)
	}

	h.markShardReady(t)
	h.reconcile(t)
	if err := h.c.Get(
		t.Context(),
		h.shardKey,
		&multigresv1alpha1.Shard{},
	); !apierrors.IsNotFound(
		err,
	) {
		t.Fatalf("expected the drained Shard to be deleted, get err: %v", err)
	}
	if c := meta.FindStatusCondition(
		h.conditions(t), multigresv1alpha1.ConditionDeletionBlocked,
	); c != nil {
		t.Fatalf("DeletionBlocked = %+v after the Shard drained, want absent", c)
	}
	if got := h.events("Normal DeletionUnblocked"); len(got) != 1 {
		t.Fatalf("events = %q, want one Normal DeletionUnblocked", got)
	}
}

func TestTableGroupReconciler_PendingTableGroupPersistsDeletionBlocked(t *testing.T) {
	h := newDeletionBlockedHarness(t, "tg-pending-blocked", true)

	if res := h.reconcile(t); res.RequeueAfter != 5*time.Second {
		t.Fatalf("result = %+v, want a 5s requeue while the Shard drains", res)
	}
	if !meta.IsStatusConditionTrue(h.conditions(t), multigresv1alpha1.ConditionDeletionBlocked) {
		t.Fatalf("conditions = %+v, want DeletionBlocked persisted", h.conditions(t))
	}
	if got := h.events("Warning DeletionBlocked"); len(got) != 1 {
		t.Fatalf("events = %q, want one Warning DeletionBlocked", got)
	}

	h.markShardReady(t)
	if res := h.reconcile(t); res != (ctrl.Result{}) {
		t.Fatalf("result = %+v, want no requeue once every Shard is ready", res)
	}
	conditions := h.conditions(t)
	if !meta.IsStatusConditionTrue(conditions, multigresv1alpha1.ConditionReadyForDeletion) {
		t.Fatalf("conditions = %+v, want ReadyForDeletion True", conditions)
	}
	if c := meta.FindStatusCondition(
		conditions,
		multigresv1alpha1.ConditionDeletionBlocked,
	); c != nil {
		t.Fatalf("DeletionBlocked = %+v next to ReadyForDeletion, want absent", c)
	}
}

func TestTableGroupReconciler_DeletionBlockedWhenAnotherShardWriteFails(t *testing.T) {
	for _, pending := range []bool{false, true} {
		name := "desired-apply"
		if pending {
			name = "pending-stamp"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			h := newDeletionBlockedHarness(t, "tg-failed-"+name, pending)
			t.Cleanup(func() { monitoring.ForgetTableGroup(h.tgKey.Name, h.tgKey.Namespace) })

			tg := &multigresv1alpha1.TableGroup{}
			require.NoError(t, h.c.Get(ctx, h.tgKey, tg))
			tg.Status.Phase = multigresv1alpha1.PhaseHealthy
			tg.Status.Message = "Previously healthy"
			require.NoError(t, h.c.Status().Update(ctx, tg))

			var failedShard *multigresv1alpha1.Shard
			if pending {
				orphan := &multigresv1alpha1.Shard{}
				require.NoError(t, h.c.Get(ctx, h.shardKey, orphan))
				failedShard = &multigresv1alpha1.Shard{ObjectMeta: metav1.ObjectMeta{
					Name:      "unstamped-shard",
					Namespace: orphan.Namespace,
					Labels:    orphan.Labels,
				}}
				require.NoError(t, h.c.Create(ctx, failedShard))
			} else {
				tg.Spec.Shards = []multigresv1alpha1.ShardResolvedSpec{{Name: "desired"}}
				require.NoError(t, h.c.Update(ctx, tg))
				var err error
				failedShard, err = BuildShard(tg, &tg.Spec.Shards[0], h.r.Scheme)
				require.NoError(t, err)
			}

			writeErr := errors.New("shard write failed")
			h.r.Client = testutil.NewFakeClientWithFailures(h.c, &testutil.FailureConfig{
				OnPatch: testutil.FailOnObjectName(failedShard.Name, writeErr),
			})
			_, err := h.r.Reconcile(ctx, ctrl.Request{NamespacedName: h.tgKey})
			require.ErrorIs(t, err, writeErr)
			require.NoError(t, h.c.Get(ctx, h.tgKey, tg))
			condition := meta.FindStatusCondition(
				tg.Status.Conditions,
				multigresv1alpha1.ConditionDeletionBlocked,
			)
			require.NotNil(t, condition)
			require.Contains(t, condition.Message, h.shardKey.Name)
			require.Equal(t, multigresv1alpha1.PhaseHealthy, tg.Status.Phase)
			require.Equal(t, "Previously healthy", tg.Status.Message)
			require.Equal(t, 1, shardWaitSeries(t, h.tgKey.Name))
			require.Len(t, h.events("Warning DeletionBlocked"), 1)
		})
	}
}

func TestTableGroupReconciler_NotFoundForgetsShardWaits(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = multigresv1alpha1.AddToScheme(scheme)
	monitoring.ReplaceDeletionWaits("tg-gone", "default", monitoring.WaitKindShard,
		[]monitoring.DeletionWait{{Cluster: "c", Name: "tg-gone-shard-0", Since: time.Now()}})
	if shardWaitSeries(t, "tg-gone") != 1 {
		t.Fatal("setup: expected one published Shard wait")
	}

	r := &TableGroupReconciler{
		Client:   fake.NewClientBuilder().WithScheme(scheme).Build(),
		Scheme:   scheme,
		Recorder: record.NewFakeRecorder(10),
	}
	if _, err := r.Reconcile(t.Context(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "tg-gone", Namespace: "default"},
	}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	if n := shardWaitSeries(t, "tg-gone"); n != 0 {
		t.Fatalf("expected the deleted TableGroup's Shard waits to be forgotten, %d remain", n)
	}
}

func shardWaitSeries(t *testing.T, parent string) int {
	t.Helper()
	families, err := ctrlmetrics.Registry.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	n := 0
	for _, f := range families {
		if f.GetName() != "multigres_operator_deletion_wait_start_timestamp_seconds" {
			continue
		}
		for _, m := range f.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "parent" && l.GetValue() == parent {
					n++
				}
			}
		}
	}
	return n
}
