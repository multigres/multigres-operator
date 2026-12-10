package shard

import (
	"errors"
	"maps"
	"testing"
	"time"

	"github.com/multigres/multigres/go/common/topoclient"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/features"
	"github.com/multigres/multigres-operator/pkg/monitoring"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
)

// podWaits returns the Pod deletion-wait series shard publishes, as pod → start.
func podWaits(t *testing.T, shard string) map[string]float64 {
	t.Helper()
	families, err := ctrlmetrics.Registry.Gather()
	if err != nil {
		t.Fatalf("Gather() error: %v", err)
	}
	out := map[string]float64{}
	for _, f := range families {
		if f.GetName() != "multigres_operator_deletion_wait_start_timestamp_seconds" {
			continue
		}
		for _, m := range f.GetMetric() {
			l := map[string]string{}
			for _, p := range m.GetLabel() {
				l[p.GetName()] = p.GetValue()
			}
			if l["parent"] == shard && l["kind"] == string(monitoring.WaitKindPod) {
				out[l["name"]] = m.GetGauge().GetValue()
			}
		}
	}
	return out
}

type drainFixture struct {
	c           client.Client
	shard       *multigresv1alpha1.Shard
	requestedAt time.Time
	reconcile   func()
}

// newDrainFixture seeds a pending-deletion Shard with pool-0 draining and pool-1
// ready for deletion, so Reconcile reaches the drain path without topology.
func newDrainFixture(t *testing.T, name string) *drainFixture {
	t.Helper()
	t.Cleanup(func() { monitoring.ForgetShard(name, "default") })

	scheme := runtime.NewScheme()
	_ = multigresv1alpha1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)

	shard := &multigresv1alpha1.Shard{
		ObjectMeta: metav1.ObjectMeta{
			Name:       name,
			Namespace:  "default",
			Labels:     map[string]string{metadata.LabelMultigresCluster: "test-cluster"},
			Finalizers: []string{shardFinalizer},
			Annotations: map[string]string{
				multigresv1alpha1.AnnotationPendingDeletion: time.Now().UTC().Format(time.RFC3339),
			},
		},
		Spec: multigresv1alpha1.ShardSpec{
			DatabaseName:   "testdb",
			TableGroupName: "default",
			ShardName:      "shard-0",
		},
	}
	podLabels := map[string]string{
		metadata.LabelMultigresCluster:    "test-cluster",
		metadata.LabelMultigresDatabase:   "testdb",
		metadata.LabelMultigresTableGroup: "default",
		metadata.LabelMultigresShard:      "shard-0",
		metadata.LabelAppComponent:        PoolComponentName,
		metadata.LabelAppManagedBy:        metadata.ManagedByMultigres,
	}
	requestedAt := time.Now().Add(-3 * time.Minute).UTC().Truncate(time.Second)
	pod := func(podName, state string) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name:      podName,
			Namespace: "default",
			Labels:    maps.Clone(podLabels),
			Annotations: map[string]string{
				metadata.AnnotationDrainState:       state,
				metadata.AnnotationDrainRequestedAt: requestedAt.Format(time.RFC3339),
			},
		}}
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(
			// The gate reads the Namespace before the Shard's own labels.
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}},
			shard,
			pod("pool-0", metadata.DrainStateDraining),
			pod("pool-1", metadata.DrainStateReadyForDeletion)).
		WithStatusSubresource(&multigresv1alpha1.Shard{}).
		Build()
	r := &ShardReconciler{
		Client:    c,
		APIReader: c,
		Scheme:    scheme,
		Recorder:  record.NewFakeRecorder(100),
		CreateTopoStore: func(*multigresv1alpha1.Shard) (topoclient.Store, error) {
			return nil, errors.New("topology unavailable")
		},
	}
	return &drainFixture{
		c:           c,
		shard:       shard,
		requestedAt: requestedAt,
		reconcile: func() {
			t.Helper()
			if _, err := r.Reconcile(t.Context(), ctrl.Request{
				NamespacedName: types.NamespacedName{Name: name, Namespace: "default"},
			}); err != nil {
				t.Fatalf("Reconcile() error: %v", err)
			}
		},
	}
}

func (f *drainFixture) deletePods(t *testing.T, names ...string) {
	t.Helper()
	for _, n := range names {
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: n, Namespace: "default"}}
		if err := f.c.Delete(t.Context(), p); client.IgnoreNotFound(err) != nil {
			t.Fatalf("delete pod %s: %v", n, err)
		}
	}
}

func TestReconcile_PublishesPodDrainWaits(t *testing.T) {
	const name = "drain-waits-shard"
	f := newDrainFixture(t, name)

	f.reconcile()
	want := map[string]float64{"pool-0": float64(f.requestedAt.Unix())}
	if got := podWaits(t, name); !maps.Equal(got, want) {
		t.Fatalf("pod waits = %v, want only the in-flight drain %v", got, want)
	}

	f.deletePods(t, "pool-0", "pool-1")
	f.reconcile()
	if got := podWaits(t, name); len(got) != 0 {
		t.Fatalf("pod waits = %v, want none once the pods are gone", got)
	}
}

func TestReconcile_PausedShardRefreshesPodDrainWaits(t *testing.T) {
	const name = "paused-drain-waits-shard"
	f := newDrainFixture(t, name)

	f.reconcile()
	want := map[string]float64{"pool-0": float64(f.requestedAt.Unix())}
	if got := podWaits(t, name); !maps.Equal(got, want) {
		t.Fatalf("pod waits = %v, want the in-flight drain %v", got, want)
	}

	paused := &multigresv1alpha1.Shard{}
	if err := f.c.Get(t.Context(), client.ObjectKeyFromObject(f.shard), paused); err != nil {
		t.Fatalf("get shard: %v", err)
	}
	patch := client.MergeFrom(paused.DeepCopy())
	paused.Labels[features.ReconcileLabel] = features.Disabled
	if err := f.c.Patch(t.Context(), paused, patch); err != nil {
		t.Fatalf("pause shard: %v", err)
	}

	f.reconcile()
	if got := podWaits(t, name); !maps.Equal(got, want) {
		t.Fatalf("pod waits = %v, want a paused Shard to keep its running drain %v", got, want)
	}

	f.deletePods(t, "pool-0")
	f.reconcile()
	if got := podWaits(t, name); len(got) != 0 {
		t.Fatalf("pod waits = %v, want none once the draining pod is gone while paused", got)
	}
}
