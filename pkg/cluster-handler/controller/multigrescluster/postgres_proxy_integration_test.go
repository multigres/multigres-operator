//go:build integration
// +build integration

package multigrescluster

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/ownership"
	"github.com/multigres/multigres-operator/pkg/testutil"
)

// A cluster that enables TLS offload and relied on the operator's default
// CIDRs must stop reporting Healthy once that default is removed, and must
// recover once trusted CIDRs are available again.
func TestPostgresProxyFailureReachesStatus(t *testing.T) {
	t.Parallel()

	scheme := setupScheme()
	cfg := testutil.SetUpEnvtest(t, testutil.WithCRDPaths(
		filepath.Join("..", "..", "..", "..", "config", "crd", "bases"),
	))
	c := testutil.SetUpClient(t, cfg, scheme)
	ctx := t.Context()

	cluster := &multigresv1alpha1.MultigresCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "proxy-default-removed", Namespace: "default"},
		Spec: multigresv1alpha1.MultigresClusterSpec{
			Cells:          []multigresv1alpha1.CellConfig{{Name: "zone-a", ZoneID: "use1-az1"}},
			CertCommonName: "db.example.com",
			PostgresProxy:  &multigresv1alpha1.PostgresProxyConfig{TLSOffload: ptr.To(true)},
			PostgresPasswordSecretRef: multigresv1alpha1.PostgresPasswordSecretRef{
				Name: "multigres-admin-password", Key: "password",
			},
		},
	}
	if err := c.Create(ctx, cluster); err != nil {
		t.Fatalf("create: %v", err)
	}
	key := client.ObjectKeyFromObject(cluster)
	get := func() *multigresv1alpha1.MultigresCluster {
		t.Helper()
		cur := &multigresv1alpha1.MultigresCluster{}
		if err := c.Get(ctx, key, cur); err != nil {
			t.Fatalf("get: %v", err)
		}
		return cur
	}

	// The last successful pass left the cluster Healthy.
	healthy := get()
	healthy.Status.Phase = multigresv1alpha1.PhaseHealthy
	healthy.Status.Message = "Ready"
	if err := ownership.ApplyStatus(
		ctx, c, statusApplyObject(healthy), ownership.ManagerCluster,
	); err != nil {
		t.Fatalf("status apply: %v", err)
	}

	// The operator restarts without a default.
	recorder := record.NewFakeRecorder(20)
	r := &MultigresClusterReconciler{Client: c, Scheme: scheme, Recorder: recorder}
	request := ctrl.Request{NamespacedName: key}
	for range 2 {
		result, err := r.Reconcile(ctx, request)
		require.NoError(t, err)
		require.Equal(t, ctrl.Result{}, result)
	}

	// Subsequent watch events must not repeat the warning for the same failure.
	var warnings []string
	for len(recorder.Events) > 0 {
		if event := <-recorder.Events; strings.HasPrefix(event, "Warning FailedApply ") {
			warnings = append(warnings, event)
		}
	}
	require.Len(t, warnings, 1)
	require.Contains(t, warnings[0], "TLS offload requires trusted CIDRs")

	got := get()
	if got.Status.Phase != multigresv1alpha1.PhaseDegraded {
		t.Errorf("phase = %q, want %q", got.Status.Phase, multigresv1alpha1.PhaseDegraded)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, conditionPostgresProxyConfigured)
	if cond == nil || cond.Status != metav1.ConditionFalse ||
		cond.Reason != reasonTrustedCIDRsMissing {
		t.Fatalf("%s condition = %+v", conditionPostgresProxyConfigured, cond)
	}
	if cond.ObservedGeneration != got.Generation {
		t.Errorf(
			"condition observed generation %d, want %d",
			cond.ObservedGeneration,
			got.Generation,
		)
	}

	// The default comes back, and the condition clears in memory for the next
	// status apply.
	r.DefaultPostgresProxyTrustedCIDRs = []string{"fd00:10::/64"}
	recovered := get()
	if err := r.resolvePostgresProxy(recovered); err != nil {
		t.Fatalf("resolvePostgresProxy with a default: %v", err)
	}
	if meta.FindStatusCondition(
		recovered.Status.Conditions,
		conditionPostgresProxyConfigured,
	) != nil {
		t.Errorf(
			"%s not cleared after the configuration resolved",
			conditionPostgresProxyConfigured,
		)
	}
}
