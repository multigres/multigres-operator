package drain_test

import (
	"context"
	"errors"
	"slices"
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
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/data-handler/drain"
	"github.com/multigres/multigres-operator/pkg/monitoring"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
)

func TestExecuteDrainStateMachine(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		from string
		want string
	}{
		{name: "requested", from: metadata.DrainStateRequested, want: metadata.DrainStateDraining},
		{
			name: "draining",
			from: metadata.DrainStateDraining,
			want: metadata.DrainStateAcknowledged,
		},
		{
			name: "acknowledged",
			from: metadata.DrainStateAcknowledged,
			want: metadata.DrainStateReadyForDeletion,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			shard, pod, k8sClient := testObjects(t, tt.from)

			requeue, err := drain.ExecuteDrainStateMachine(
				context.Background(), k8sClient, record.NewFakeRecorder(1), shard, pod,
			)
			if err != nil {
				t.Fatalf("execute drain state machine: %v", err)
			}
			if !requeue {
				t.Fatal("expected a requeue after a state transition")
			}

			updated := &corev1.Pod{}
			if err := k8sClient.Get(
				context.Background(),
				client.ObjectKeyFromObject(pod),
				updated,
			); err != nil {
				t.Fatalf("get updated pod: %v", err)
			}
			if got := updated.Annotations[metadata.AnnotationDrainState]; got != tt.want {
				t.Fatalf("drain state = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestExecuteDrainStateMachineTimeout(t *testing.T) {
	shard, pod, k8sClient := testObjects(t, metadata.DrainStateDraining)
	shard.Name = "shard-timeout"
	requestedAt := time.Now().Add(-drain.DrainTimeout - time.Second).UTC().Format(time.RFC3339)
	pod.Annotations[metadata.AnnotationDrainRequestedAt] = requestedAt
	if err := k8sClient.Update(context.Background(), pod); err != nil {
		t.Fatalf("update pod: %v", err)
	}
	stale := pod.DeepCopy()
	recorder := record.NewFakeRecorder(10)

	requeue, err := drain.ExecuteDrainStateMachine(
		context.Background(),
		k8sClient,
		recorder,
		shard,
		pod,
	)
	if err != nil {
		t.Fatalf("execute timed out drain: %v", err)
	}
	if !requeue {
		t.Fatal("expected a requeue after the timeout transition")
	}

	updated := &corev1.Pod{}
	if err := k8sClient.Get(
		context.Background(),
		client.ObjectKeyFromObject(pod),
		updated,
	); err != nil {
		t.Fatalf("get updated pod: %v", err)
	}
	if got := updated.Annotations[metadata.AnnotationDrainState]; got != metadata.DrainStateReadyForDeletion {
		t.Fatalf("drain state = %q, want %q", got, metadata.DrainStateReadyForDeletion)
	}
	events := drainEvents(recorder)
	if len(events) != 1 ||
		!strings.HasPrefix(events[0], "Warning DrainTimeout Pod pooler-0 ") ||
		!strings.Contains(events[0], "state draining, requested "+requestedAt) {
		t.Fatalf("events = %q, want one Warning DrainTimeout for pooler-0", events)
	}
	if got := timeouts(t, shard.Name); got != 1 {
		t.Fatalf("timeout count = %v, want 1", got)
	}

	if _, err := drain.ExecuteDrainStateMachine(
		context.Background(), k8sClient, recorder, shard, updated,
	); err != nil {
		t.Fatalf("execute after timeout: %v", err)
	}
	if events := drainEvents(recorder); len(events) != 0 {
		t.Fatalf("second pass events = %q, want none", events)
	}
	if got := timeouts(t, shard.Name); got != 1 {
		t.Fatalf("timeout count after second pass = %v, want 1", got)
	}
	if retry, err := drain.ExecuteDrainStateMachine(
		t.Context(), k8sClient, recorder, shard, stale,
	); err != nil || !retry {
		t.Fatalf("execute from a stale snapshot: retry=%v, err=%v", retry, err)
	}
	if got := stale.Annotations[metadata.AnnotationDrainState]; got != metadata.DrainStateDraining {
		t.Fatalf("stale snapshot state = %q, want draining after the rejected patch", got)
	}
	if events := drainEvents(recorder); len(events) != 0 {
		t.Fatalf("stale snapshot events = %q, want none", events)
	}
	if got := timeouts(t, shard.Name); got != 1 {
		t.Fatalf("timeout count after stale snapshot = %v, want 1", got)
	}
}

func TestExecuteDrainStateMachineTimeoutWithoutRecorder(t *testing.T) {
	shard, pod, k8sClient := testObjects(t, metadata.DrainStateRequested)
	shard.Name = "shard-timeout-nil-recorder"
	pod.DeletionTimestamp = &metav1.Time{Time: time.Now().Add(-drain.DrainTimeout - time.Minute)}

	if _, err := drain.ExecuteDrainStateMachine(
		context.Background(), k8sClient, nil, shard, pod,
	); err != nil {
		t.Fatalf("execute timed out drain: %v", err)
	}
	if got := timeouts(t, shard.Name); got != 1 {
		t.Fatalf("timeout count = %v, want 1", got)
	}
}

func TestExecuteDrainStateMachineTimeoutPatchFailure(t *testing.T) {
	shard, pod, _ := testObjects(t, metadata.DrainStateDraining)
	shard.Name = "shard-timeout-patch-failure"
	pod.Annotations[metadata.AnnotationDrainRequestedAt] = time.Now().
		Add(-drain.DrainTimeout - time.Second).
		Format(time.RFC3339)
	k8sClient := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(shard, pod).
		WithInterceptorFuncs(interceptor.Funcs{
			Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
				return errors.New("patch refused")
			},
		}).
		Build()
	recorder := record.NewFakeRecorder(10)

	if _, err := drain.ExecuteDrainStateMachine(
		context.Background(), k8sClient, recorder, shard, pod,
	); err == nil {
		t.Fatal("expected the failed patch to surface as an error")
	}
	if events := drainEvents(recorder); len(events) != 0 {
		t.Fatalf("events = %q, want none after a failed patch", events)
	}
	if got := timeouts(t, shard.Name); got != 0 {
		t.Fatalf("timeout count = %v, want 0 after a failed patch", got)
	}
}

func TestExecuteDrainStateMachineTimeoutTimestamp(t *testing.T) {
	now := time.Now()
	deleted := metav1.NewTime(now.Add(-drain.DrainTimeout - time.Minute))
	zero := time.Time{}.Format(time.RFC3339)
	tests := []struct {
		name      string
		requested string
		deletedAt *metav1.Time
		wantState string
	}{
		{
			name:      "requested-at-wins",
			requested: now.Format(time.RFC3339),
			deletedAt: &deleted,
			wantState: metadata.DrainStateDraining,
		},
		{
			name:      "malformed-request",
			requested: "yesterday",
			deletedAt: &deleted,
			wantState: metadata.DrainStateDraining,
		},
		{
			name:      "zero-request",
			requested: zero,
			wantState: metadata.DrainStateDraining,
		},
		{
			name:      "zero-request-falls-back",
			requested: zero,
			deletedAt: &deleted,
			wantState: metadata.DrainStateReadyForDeletion,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			shard, pod, k8sClient := testObjects(t, metadata.DrainStateRequested)
			shard.Name = tt.name
			pod.Annotations[metadata.AnnotationDrainRequestedAt] = tt.requested
			if err := k8sClient.Update(t.Context(), pod); err != nil {
				t.Fatal(err)
			}
			pod.DeletionTimestamp = tt.deletedAt
			if _, err := drain.ExecuteDrainStateMachine(
				t.Context(),
				k8sClient,
				nil,
				shard,
				pod,
			); err != nil {
				t.Fatal(err)
			}
			if got := pod.Annotations[metadata.AnnotationDrainState]; got != tt.wantState {
				t.Fatalf("drain state = %s, want %s", got, tt.wantState)
			}
		})
	}
}

func TestWaits(t *testing.T) {
	requested := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	pod := func(name, state, requestedAt string) corev1.Pod {
		return corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: name,
			Annotations: map[string]string{
				metadata.AnnotationDrainState:       state,
				metadata.AnnotationDrainRequestedAt: requestedAt,
			},
		}}
	}
	shard := &multigresv1alpha1.Shard{ObjectMeta: metav1.ObjectMeta{
		Labels: map[string]string{metadata.LabelMultigresCluster: "cluster"},
	}}

	got := drain.Waits(shard, []corev1.Pod{
		pod("draining", metadata.DrainStateDraining, requested.Format(time.RFC3339)),
		pod("idle", "", ""),
		pod("done", metadata.DrainStateReadyForDeletion, requested.Format(time.RFC3339)),
		pod("unknown-start", metadata.DrainStateRequested, "soon"),
		pod("zero-start", metadata.DrainStateRequested, time.Time{}.Format(time.RFC3339)),
	})

	want := []monitoring.DeletionWait{{Cluster: "cluster", Name: "draining", Since: requested}}
	if !slices.Equal(got, want) {
		t.Fatalf("Waits() = %+v, want %+v", got, want)
	}
}

func drainEvents(recorder *record.FakeRecorder) []string {
	var events []string
	for {
		select {
		case e := <-recorder.Events:
			events = append(events, e)
		default:
			return events
		}
	}
}

func timeouts(t *testing.T, shard string) float64 {
	t.Helper()
	families, err := ctrlmetrics.Registry.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, f := range families {
		if f.GetName() != "multigres_operator_drain_operations_total" {
			continue
		}
		for _, m := range f.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			if labels["shard"] == shard && labels["result"] == "timeout" {
				return m.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func TestExecuteDrainStateMachineNoop(t *testing.T) {
	for _, state := range []string{"", metadata.DrainStateReadyForDeletion} {
		t.Run(state, func(t *testing.T) {
			shard, pod, k8sClient := testObjects(t, state)
			requeue, err := drain.ExecuteDrainStateMachine(
				context.Background(),
				k8sClient,
				nil,
				shard,
				pod,
			)
			if err != nil {
				t.Fatalf("execute drain state machine: %v", err)
			}
			if requeue {
				t.Fatal("did not expect a requeue")
			}
		})
	}
}

func testObjects(
	t testing.TB,
	state string,
) (*multigresv1alpha1.Shard, *corev1.Pod, client.Client) {
	t.Helper()
	shard := &multigresv1alpha1.Shard{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "shard",
			Namespace: "default",
			Labels:    map[string]string{metadata.LabelMultigresCluster: "cluster"},
		},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "pooler-0",
			Namespace:   shard.Namespace,
			Annotations: map[string]string{metadata.AnnotationDrainState: state},
		},
	}
	return shard, pod, fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(shard, pod).
		Build()
}

func testScheme(t testing.TB) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := multigresv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("add Multigres scheme: %v", err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("add core scheme: %v", err)
	}
	return scheme
}

func TestDrainAdvanceDoesNotMarkReplacementPod(t *testing.T) {
	_, old, c := testObjects(t, metadata.DrainStateAcknowledged)
	ctx := t.Context()
	if err := c.Delete(ctx, old); err != nil {
		t.Fatal(err)
	}
	replacement := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: old.Name, Namespace: old.Namespace, UID: "replacement",
	}}
	if err := c.Create(ctx, replacement); err != nil {
		t.Fatal(err)
	}
	if err := c.Update(ctx, replacement); err != nil {
		t.Fatal(err)
	}
	if _, err := drain.UpdateDrainState(
		ctx,
		c,
		old,
		metadata.DrainStateReadyForDeletion,
	); !apierrors.IsConflict(
		err,
	) {
		t.Fatalf("advance against a new UID: want conflict, got %v", err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(replacement), replacement); err != nil {
		t.Fatal(err)
	}
	if replacement.Annotations[metadata.AnnotationDrainState] != "" {
		t.Fatal("advance marked the replacement for deletion")
	}
}
