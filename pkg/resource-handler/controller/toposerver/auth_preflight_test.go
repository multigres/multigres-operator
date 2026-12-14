package toposerver

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/topology"
	"github.com/multigres/multigres-operator/pkg/util/certs"
)

func TestReconcileRestrictsClientListenerOnlyWhenActivationCanProceed(t *testing.T) {
	type fixture struct {
		r    *TopoServerReconciler
		ts   *api.TopoServer
		auth *fakeEtcdAuth
	}
	refuseCluster := func(t *testing.T, f fixture) {
		require.NoError(t, f.r.Create(t.Context(), fallbackRootCluster("projects", "noref")))
	}
	deleteAdminSecret := func(t *testing.T, f fixture) {
		key := topology.AdminSecretKey(authFixtureOperatorNamespace, f.ts)
		require.NoError(t, f.r.Delete(t.Context(), &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace},
		}))
	}
	tests := map[string]struct {
		liveListener   ClientListener
		noStatefulSet  bool
		noPods         bool
		change         func(*testing.T, fixture)
		wantRestricted bool
		wantErr        bool
		wantReason     string
		wantMessage    string
	}{
		"serving server with a cluster that has no project ref": {
			change:      refuseCluster,
			wantErr:     true,
			wantReason:  "ProjectRefRequired",
			wantMessage: "projects/noref",
		},
		"serving server without the administrator Secret": {
			change:      deleteAdminSecret,
			wantReason:  "PendingCredentials",
			wantMessage: "administrator credentials",
		},
		"serving server with a member below the minimum version": {
			change: func(_ *testing.T, f fixture) {
				f.r.MaintenanceClientFactory = func(
					_ context.Context, server *api.TopoServer,
				) (EtcdMaintenanceClient, error) {
					versions := newAuthVersionClient(server, f.auth.clusterID)
					versions.statuses[maintenanceEndpoints(server)[0]].Version = "3.6.13"
					return &authGrantMaintenance{
						EtcdMaintenanceClient: versions, fakeEtcdAuth: f.auth,
					}, nil
				}
			},
			wantErr:     true,
			wantReason:  "UnsupportedEtcdVersion",
			wantMessage: `unsupported etcd version "3.6.13"`,
		},
		"serving server with etcd users the operator did not create": {
			change: func(_ *testing.T, f fixture) {
				f.auth.users["supa-admin"] = []string{"root"}
				f.auth.users["backup"] = nil
			},
			wantErr:     true,
			wantReason:  "ReconcileFailed",
			wantMessage: `unexpected etcd user "backup", "supa-admin"`,
		},
		"serving server with authorization enabled outside the operator": {
			change:      func(_ *testing.T, f fixture) { f.auth.enabled = true },
			wantErr:     true,
			wantReason:  "ReconcileFailed",
			wantMessage: "already enabled without a recorded bootstrap",
		},
		"serving server with every prerequisite met": {
			wantRestricted: true,
			wantReason:     "BootstrapPending",
		},
		"restricted server whose prerequisite breaks": {
			liveListener:   ClientListenerOperatorOnly,
			change:         refuseCluster,
			wantRestricted: true,
			wantReason:     "BootstrapPending",
			wantMessage:    "projects/noref",
		},
		"server with recorded identities whose activation cannot proceed": {
			change: func(t *testing.T, f fixture) {
				f.ts.Status.AuthIdentities = []string{"/multigres/tenant"}
				require.NoError(t, f.r.Status().Update(t.Context(), f.ts))
			},
			wantRestricted: true,
			wantErr:        true,
			wantReason:     "ReconcileFailed",
			wantMessage:    "has no recorded cluster",
		},
		"new server without a StatefulSet": {
			noStatefulSet:  true,
			change:         deleteAdminSecret,
			wantRestricted: true,
			wantReason:     "PendingCredentials",
			wantMessage:    "administrator credentials",
		},
		"StatefulSet that has no pods yet": {
			noPods:         true,
			change:         deleteAdminSecret,
			wantRestricted: true,
			wantReason:     "PendingCredentials",
			wantMessage:    "administrator credentials",
		},
		"activated server": {
			liveListener: ClientListenerOperatorOnly,
			change: func(t *testing.T, f fixture) {
				ready, err := f.r.reconcileTopologyAuth(t.Context(), f.ts, authListener{})
				require.NoError(t, err)
				require.True(t, ready)
				require.NoError(t, f.r.Status().Update(t.Context(), f.ts))
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			r, ts, _, auth := authReconcileFixture(t)
			r.Scheme = r.Client.Scheme()
			require.NoError(t, policyv1.AddToScheme(r.Scheme))
			require.NoError(t, storagev1.AddToScheme(r.Scheme))
			r.Scheme.AddKnownTypeWithName(certs.GVK, &unstructured.Unstructured{})
			r.Recorder = record.NewFakeRecorder(100)
			key := client.ObjectKeyFromObject(ts)
			if tt.change != nil {
				tt.change(t, fixture{r: r, ts: ts, auth: auth})
			}
			// The reconciler applies the live StatefulSet so that it owns the
			// listener fields, as it does on a real server.
			live := &appsv1.StatefulSet{}
			require.NoError(t, r.Get(ctx, key, live))
			status := live.Status
			require.NoError(t, r.Delete(ctx, live))
			if !tt.noStatefulSet {
				require.NoError(t, r.reconcileStatefulSet(ctx, ts, tt.liveListener))
				require.NoError(t, r.Get(ctx, key, live))
				if !tt.noPods {
					live.Status = status
				}
				require.NoError(t, r.Status().Update(ctx, live))
			}

			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			if tt.wantErr {
				require.ErrorContains(t, err, tt.wantMessage)
			} else {
				require.NoError(t, err)
			}

			require.NoError(t, r.Get(ctx, key, live))
			allowed, restricted := etcdEnvMap(t, live)[etcdClientAllowedHostname]
			require.Equal(t, tt.wantRestricted, restricted)
			if restricted {
				require.Equal(t, adminBootstrapDNSName, allowed)
			}
			if tt.wantReason == "" {
				return
			}
			stored := &api.TopoServer{}
			require.NoError(t, r.Get(ctx, key, stored))
			requireAuthorizationCondition(t, stored, metav1.ConditionFalse, tt.wantReason)
			require.Contains(
				t,
				meta.FindStatusCondition(stored.Status.Conditions, "AuthorizationReady").Message,
				tt.wantMessage,
			)
		})
	}
}
