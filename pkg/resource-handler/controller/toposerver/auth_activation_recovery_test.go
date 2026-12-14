package toposerver

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/testutil"
)

func TestTopologyAuthGuardsBootstrap(t *testing.T) {
	for _, tc := range []struct {
		name, reason, message string
		setup                 func(*testing.T, *TopoServerReconciler, *api.TopoServer, *fakeEtcdAuth)
	}{
		{
			name: "old listeners still running", reason: "BootstrapPending",
			setup: func(t *testing.T, r *TopoServerReconciler, ts *api.TopoServer, _ *fakeEtcdAuth) {
				sts := &appsv1.StatefulSet{}
				require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(ts), sts))
				sts.Status.UpdatedReplicas = 0
				require.NoError(t, r.Status().Update(t.Context(), sts))
			},
		},
		{
			name: "vulnerable server", reason: "UnsupportedEtcdVersion", message: "unsupported etcd version",
			setup: func(_ *testing.T, r *TopoServerReconciler, ts *api.TopoServer, auth *fakeEtcdAuth) {
				probe := newAuthVersionClient(ts, auth.clusterID)
				probe.statuses[maintenanceEndpoints(ts)[0]].Version = "3.6.13"
				r.MaintenanceClientFactory = func(context.Context, *api.TopoServer) (EtcdMaintenanceClient, error) {
					return &authGrantMaintenance{EtcdMaintenanceClient: probe, fakeEtcdAuth: auth}, nil
				}
			},
		},
		{
			name: "unknown user", reason: "ReconcileFailed", message: `unexpected etcd user "unknown"`,
			setup: func(_ *testing.T, _ *TopoServerReconciler, _ *api.TopoServer, auth *fakeEtcdAuth) {
				auth.users["unknown"] = []string{"root"}
			},
		},
		{
			name: "unprepared activation", reason: "ReconcileFailed", message: "without a recorded bootstrap",
			setup: func(_ *testing.T, _ *TopoServerReconciler, _ *api.TopoServer, auth *fakeEtcdAuth) {
				auth.enabled = true
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, ts, _, auth := authReconcileFixture(t)
			tc.setup(t, r, ts, auth)
			ready, err := r.reconcileTopologyAuth(t.Context(), ts, authListener{})
			if tc.message == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.message)
			}
			require.False(t, ready)
			require.False(t, ts.Status.AuthEnabled)
			require.Empty(t, auth.mutations)
			requireAuthorizationCondition(t, ts, metav1.ConditionFalse, tc.reason)
		})
	}
}

func TestTopologyAuthRecreatesKnownUsersBeforeActivation(t *testing.T) {
	r, ts, _, auth := authReconcileFixture(t)
	for _, name := range []string{"root", operatorEtcdUsername, "/multigres/project"} {
		auth.users[name] = []string{"root"}
	}
	ready, err := r.reconcileTopologyAuth(t.Context(), ts, authListener{})
	require.NoError(t, err)
	require.True(t, ready)
	for _, name := range []string{"root", operatorEtcdUsername, "/multigres/project"} {
		require.Contains(t, auth.mutations, "delete-user:"+name)
		require.Contains(t, auth.mutations, "user:"+name)
	}
	require.Equal(t, []string{"/multigres/project"}, auth.users["/multigres/project"])
	require.Equal(t, "enable", auth.mutations[len(auth.mutations)-1])
}

func TestReconcileRecoversLostTopologyActivationStatus(t *testing.T) {
	ctx := t.Context()
	r, ts, _, auth := authReconcileFixture(t)
	r.Recorder = record.NewFakeRecorder(10)
	statusFailure := errors.New("activation status write lost")
	base := r.Client
	r.Client = testutil.NewFakeClientWithFailures(base, &testutil.FailureConfig{
		OnStatusPatch: func(obj client.Object) error {
			if obj.(*api.TopoServer).Status.AuthEnabled {
				return statusFailure
			}
			return nil
		},
	})

	ready, err := r.reconcileTopologyAuth(ctx, ts, authListener{})
	require.ErrorIs(t, err, statusFailure)
	require.False(t, ready)
	require.True(t, auth.enabled)
	r.Client = base

	key := client.ObjectKeyFromObject(ts)
	stored := &api.TopoServer{}
	require.NoError(t, r.Get(ctx, key, stored))
	require.False(t, stored.Status.AuthEnabled)
	require.Equal(t, "7b", stored.Status.AuthBootstrapClusterID)
	require.NoError(t, r.Create(ctx, fallbackRootCluster("projects", "refused")))
	require.NoError(t, r.Create(ctx, authGrantCluster("bad", "bad")))
	require.NoError(t, r.Create(ctx, authGrantCluster("newcomer", "newcomer")))
	auth.failRoles = map[string]bool{"/multigres/bad": true}
	auth.mutations = nil

	ready, err = r.reconcileTopologyAuth(ctx, stored, authListener{})
	require.ErrorContains(t, err, "projects/refused")
	require.ErrorContains(t, err, "etcd identities failed to reconcile")
	require.False(t, ready)
	require.NoError(t, r.updateStatus(ctx, stored))
	require.NoError(t, r.Get(ctx, key, stored))
	require.True(t, stored.Status.AuthEnabled)
	require.Empty(t, stored.Status.AuthBootstrapClusterID)
	requireAuthorizationCondition(t, stored, metav1.ConditionFalse, "IdentitiesFailed")
	require.Contains(t, auth.users, "/multigres/newcomer")
	require.NotContains(t, auth.mutations, "enable")
}
