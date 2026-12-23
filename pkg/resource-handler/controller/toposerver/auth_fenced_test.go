package toposerver

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/authpb"
	appsv1 "k8s.io/api/apps/v1"
	policyv1 "k8s.io/api/policy/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/ownership"
	"github.com/multigres/multigres-operator/pkg/testutil"
	"github.com/multigres/multigres-operator/pkg/util/certs"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
)

// fencedPass runs the listener decision and the authorization pass, as one
// reconcile does, on a server whose listener is already restricted.
func fencedPass(t *testing.T, r *TopoServerReconciler, ts *api.TopoServer) error {
	t.Helper()
	require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(ts), ts))
	listener, err := r.planAuthListener(t.Context(), ts)
	require.NoError(t, err)
	require.Equal(t, ClientListenerOperatorOnly, listener.mode)
	_, err = r.reconcileTopologyAuth(t.Context(), ts, listener)
	return err
}

func TestRestrictedServerActivatesWithoutRefusedClusters(t *testing.T) {
	tests := map[string]struct {
		configure func(*api.MultigresCluster)
		cause     string
		reason    string
	}{
		"no project ref": {
			configure: func(cluster *api.MultigresCluster) { cluster.Annotations = nil },
			cause:     metadata.AnnotationProjectRef,
			reason:    "ProjectRefRequired",
		},
		"root outside the project": {
			configure: func(cluster *api.MultigresCluster) {
				cluster.Spec.GlobalTopoServer.External.RootPath = "/multigres/project/global"
			},
			cause:  "outside project prefix",
			reason: "ClusterConfigInvalid",
		},
	}
	for name, tc := range tenantConfigErrors {
		if name == "unresolved Cell template" {
			// This cluster keeps its other roots. See the next test.
			continue
		}
		tests[name] = struct {
			configure func(*api.MultigresCluster)
			cause     string
			reason    string
		}{tc.configure, tc.cause, "ClusterConfigInvalid"}
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			r, ts, _, auth := authReconcileFixture(t)
			bad := authGrantCluster("bad", "bad")
			tc.configure(bad)
			require.NoError(t, r.Create(t.Context(), bad))

			err := fencedPass(t, r, ts)
			require.ErrorContains(t, err, "projects/bad")
			require.ErrorContains(t, err, tc.cause)
			require.ErrorContains(t, err, "get no topology access")
			requireAuthorizationCondition(t, ts, metav1.ConditionFalse, tc.reason)
			require.True(t, auth.enabled)
			require.True(t, ts.Status.AuthEnabled)
			require.Equal(t, map[string][]string{
				"root": {"root"}, operatorEtcdUsername: {"root"},
				"/multigres/project": {"/multigres/project"},
			}, auth.users)
			require.Equal(t, []string{"/multigres/project"}, ts.Status.AuthIdentities)
		})
	}
}

// The global root and the existing Cell's local root resolve, and only the
// pending Cell does not, so the pods already running keep both.
func TestActivationGrantsResolvedRootsOfClusterWithBrokenPendingCell(t *testing.T) {
	const identity = "/multigres/tenant"
	setup := func(t *testing.T) (
		*TopoServerReconciler, *api.TopoServer, *fakeEtcdAuth, *api.MultigresCluster,
	) {
		t.Helper()
		r, ts, _, auth := authReconcileFixture(t)
		tenant := authGrantCluster("tenant", "tenant")
		tenant.Spec.Cells = []api.CellConfig{
			{Name: "zone-a", CellTemplate: "zone"}, {Name: "zone-b", CellTemplate: "missing"},
		}
		require.NoError(t, r.Create(t.Context(), tenant))
		require.NoError(t, r.Create(t.Context(), &api.Cell{
			ObjectMeta: metav1.ObjectMeta{
				Name: "tenant-zone-a", Namespace: tenant.Namespace,
				Labels: map[string]string{metadata.LabelMultigresCluster: tenant.Name},
			},
			Spec: api.CellSpec{
				Name: "zone-a",
				GlobalTopoServer: api.GlobalTopoServerRef{
					Address: "shared.stores:2379", RootPath: identity + "/global",
				},
				TopoServer: &api.LocalTopoServerSpec{External: &api.ExternalTopoServerSpec{
					Endpoints: []api.EndpointUrl{"https://shared.stores:2379"},
					RootPath:  identity + "/zone-a",
				}},
			},
		}))
		return r, ts, auth, tenant
	}
	granted := []string{identity + "/global/", identity + "/zone-a/"}
	requireReported := func(t *testing.T, ts *api.TopoServer, err error) {
		t.Helper()
		require.ErrorContains(t, err, "projects/tenant")
		require.ErrorContains(t, err, "'missing' not found")
		requireAuthorizationCondition(t, ts, metav1.ConditionFalse, "ClusterConfigInvalid")
	}

	t.Run("activates and settles", func(t *testing.T) {
		r, ts, auth, tenant := setup(t)
		err := fencedPass(t, r, ts)
		requireReported(t, ts, err)
		require.ErrorContains(t, err, "only to their other topology roots")
		require.NotContains(t, err.Error(), "get no topology access")
		require.True(t, auth.enabled)
		require.Equal(t, []string{identity}, auth.users[identity])
		require.Equal(t, granted, rolePermissionKeys(auth, identity))
		require.Equal(t, "projects/tenant", ts.Status.AuthIdentityClusters[identity])

		_, err = r.reconcileTopologyAuth(t.Context(), ts, authListener{})
		requireReported(t, ts, err)
		require.ErrorContains(t, err, "keep the topology access they already have")
		require.Equal(t, granted, rolePermissionKeys(auth, identity))

		require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(tenant), tenant))
		tenant.Spec.Cells[1] = api.CellConfig{Name: "zone-b", Spec: &api.CellInlineSpec{
			LocalTopoServer: &api.LocalTopoServerSpec{External: &api.ExternalTopoServerSpec{
				Endpoints: []api.EndpointUrl{"https://shared.stores:2379"},
				RootPath:  identity + "/zone-b",
			}},
		}}
		require.NoError(t, r.Update(t.Context(), tenant))
		_, err = r.reconcileTopologyAuth(t.Context(), ts, authListener{})
		require.NoError(t, err)
		require.Equal(t, append(granted, identity+"/zone-b/"), rolePermissionKeys(auth, identity))
	})
	t.Run("removes ranges put on its role while auth was off", func(t *testing.T) {
		r, ts, auth, _ := setup(t)
		wide := etcdPrefixPermission("/multigres/")
		auth.roles[identity] = []*authpb.Permission{{
			Key: []byte(wide.Key), RangeEnd: []byte(wide.RangeEnd), PermType: wide.Type,
		}}
		requireReported(t, ts, fencedPass(t, r, ts))
		require.True(t, auth.enabled, "the leftover range does not block activation")
		require.Equal(t, granted, rolePermissionKeys(auth, identity))
	})
	t.Run("finishes after an interrupted attempt", func(t *testing.T) {
		r, ts, auth, _ := setup(t)
		auth.failRoles = map[string]bool{identity: true}
		require.Error(t, fencedPass(t, r, ts))
		require.False(t, auth.enabled)
		auth.failRoles = nil
		requireReported(t, ts, fencedPass(t, r, ts))
		require.True(t, auth.enabled)
		require.Equal(t, granted, rolePermissionKeys(auth, identity))
	})
	t.Run("still blocks an open listener", func(t *testing.T) {
		r, ts, auth, _ := setup(t)
		_, err := r.reconcileTopologyAuth(t.Context(), ts, authListener{})
		require.ErrorContains(t, err, "'missing' not found")
		require.False(t, auth.enabled)
		require.Empty(t, auth.mutations)
	})
}

// restoredFixture returns a server that had auth on for the fixture's cluster
// and for tenant, and whose restored etcd has auth off and altered roles.
func restoredFixture(
	t *testing.T, tenant *api.MultigresCluster, identity string,
) (*TopoServerReconciler, *api.TopoServer, *fakeEtcdAuth) {
	t.Helper()
	r, ts, _, auth := authReconcileFixture(t)
	require.NoError(t, r.Create(t.Context(), tenant))
	require.NoError(t, fencedPass(t, r, ts))
	require.Contains(t, auth.users, identity)

	require.NoError(t, r.saveAuthActivation(t.Context(), ts, false, ""))
	auth.enabled = false
	auth.users[identity] = append(auth.users[identity], "root")
	other := etcdPrefixPermission("/multigres/")
	auth.roles[identity] = append(auth.roles[identity], &authpb.Permission{
		Key: []byte(other.Key), RangeEnd: []byte(other.RangeEnd), PermType: other.Type,
	})
	return r, ts, auth
}

func TestReactivationLocksOutRefusedCluster(t *testing.T) {
	const identity = "/multigres/tenant"
	tenant := authGrantCluster("tenant", "tenant")
	r, ts, auth := restoredFixture(t, tenant, identity)
	require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(tenant), tenant))
	tenant.Annotations = nil
	require.NoError(t, r.Update(t.Context(), tenant))

	require.ErrorContains(t, fencedPass(t, r, ts), "projects/tenant")
	require.True(t, auth.enabled)
	require.True(t, ts.Status.AuthEnabled)
	require.Contains(t, auth.users, "/multigres/project")
	require.NotContains(t, auth.users, identity)
	require.NotContains(t, auth.roles, identity)
	require.Equal(t, []string{"/multigres/project"}, ts.Status.AuthIdentities)

	tenant.Annotations = map[string]string{metadata.AnnotationProjectRef: "tenant"}
	require.NoError(t, r.Update(t.Context(), tenant))
	_, err := r.reconcileTopologyAuth(t.Context(), ts, authListener{})
	require.NoError(t, err)
	require.Equal(t, []string{identity}, auth.users[identity])
	require.Equal(t, []string{identity + "/global/"}, rolePermissionKeys(auth, identity))
}

// The healthy cluster shares its project ref, and so its identity, with the
// refused one. It comes back with its own range and nothing the role held.
func TestReactivationKeepsHealthyClusterOfSharedIdentity(t *testing.T) {
	const identity = "/multigres/tenant"
	healthy := authGrantCluster("tenant", "healthy")
	r, ts, auth := restoredFixture(t, healthy, identity)
	refused := authGrantCluster("tenant", "refused")
	refused.Spec.GlobalTopoServer.External.ClientCertSecret = "custom-client"
	require.NoError(t, r.Create(t.Context(), refused))
	require.NoError(t, r.saveAuthIdentities(t.Context(), ts, ts.Status.AuthIdentities,
		map[string]string{
			"/multigres/project": "projects/cluster",
			identity:             "projects/healthy,projects/refused",
		}))

	require.ErrorContains(t, fencedPass(t, r, ts), "projects/refused")
	require.True(t, auth.enabled)
	require.Equal(t, []string{identity}, auth.users[identity])
	require.Equal(t, []string{identity + "/global/"}, rolePermissionKeys(auth, identity))
}

func TestRestrictedServerStillFailsOnUnreadableCluster(t *testing.T) {
	r, ts, _, auth := authReconcileFixture(t)
	flaky := authGrantCluster("flaky", "flaky")
	flaky.Spec.Cells = []api.CellConfig{{Name: "zone", CellTemplate: "flaky"}}
	require.NoError(t, r.Create(t.Context(), flaky))
	r.APIReader = testutil.NewFakeClientWithFailures(r.Client, &testutil.FailureConfig{
		OnGet: func(key client.ObjectKey) error {
			if key.Name == "flaky" {
				return errors.New("template read unavailable")
			}
			return nil
		},
	})

	require.ErrorContains(t, fencedPass(t, r, ts), "template read unavailable")
	require.False(t, auth.enabled)
	require.Empty(t, auth.mutations)
}

func TestOwnedRestrictedServerNeedsAnIdentity(t *testing.T) {
	r, ts, guest, auth := authReconcileFixture(t)
	require.NoError(t, r.Delete(t.Context(), guest))
	owner := fallbackRootCluster("stores", "owner")
	require.NoError(t, r.Create(t.Context(), owner))
	ts.OwnerReferences = controllerRef("MultigresCluster", owner)
	require.NoError(t, r.Update(t.Context(), ts))

	err := fencedPass(t, r, ts)
	require.ErrorContains(t, err, "no project identities resolved")
	require.ErrorContains(t, err, "stores/owner")
	require.False(t, auth.enabled)
	requireAuthorizationCondition(t, ts, metav1.ConditionFalse, "ProjectRefRequired")
}

func fullReconcileFixture(
	t *testing.T,
) (*TopoServerReconciler, *api.TopoServer, *fakeEtcdAuth, *record.FakeRecorder) {
	t.Helper()
	r, ts, _, auth := authReconcileFixture(t)
	r.Scheme = r.Client.Scheme()
	require.NoError(t, policyv1.AddToScheme(r.Scheme))
	require.NoError(t, storagev1.AddToScheme(r.Scheme))
	r.Scheme.AddKnownTypeWithName(certs.GVK, &unstructured.Unstructured{})
	recorder := record.NewFakeRecorder(100)
	r.Recorder = recorder
	r.Client = withoutGuardWrites{r.Client}
	return r, ts, auth, recorder
}

// withoutGuardWrites drops the StorageClass condition writes. The fake client
// has no field ownership to skip an unchanged one by, so every pass would move
// the resource version before the authorization writes that depend on it.
type withoutGuardWrites struct{ client.Client }

func (c withoutGuardWrites) Status() client.SubResourceWriter {
	return statusWithoutGuardWrites{c.Client.Status()}
}

type statusWithoutGuardWrites struct{ client.SubResourceWriter }

func (w statusWithoutGuardWrites) Patch(
	ctx context.Context,
	obj client.Object,
	patch client.Patch,
	opts ...client.SubResourcePatchOption,
) error {
	applied := &client.SubResourcePatchOptions{}
	applied.ApplyOptions(opts)
	if applied.FieldManager == ownership.ManagerTopoServerGuard {
		return nil
	}
	return w.SubResourceWriter.Patch(ctx, obj, patch, opts...)
}

func TestReconcileReopensListenerSoonAfterActivation(t *testing.T) {
	for name, withRefusal := range map[string]bool{"clean": false, "with a refusal": true} {
		t.Run(name, func(t *testing.T) {
			r, ts, auth, _ := fullReconcileFixture(t)
			if withRefusal {
				require.NoError(t, r.Create(t.Context(), fallbackRootCluster("projects", "noref")))
			}
			request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ts)}

			result, err := r.Reconcile(t.Context(), request)
			require.NoError(t, err)
			require.True(t, auth.enabled)
			require.Equal(t, authActivatedRequeue, result.RequeueAfter)

			require.NoError(t, r.Get(t.Context(), request.NamespacedName, ts))
			listener, err := r.planAuthListener(t.Context(), ts)
			require.NoError(t, err)
			require.Equal(t, ClientListenerOpen, listener.mode)
			result, err = r.Reconcile(t.Context(), request)
			if withRefusal {
				require.ErrorContains(t, err, "projects/noref")
				return
			}
			require.NoError(t, err)
			require.NotEqual(t, authActivatedRequeue, result.RequeueAfter)
		})
	}
}

func TestBlockedActivationLeavesPeerRestrictionAsItIs(t *testing.T) {
	for name, live := range map[string]ClientListener{
		"server without it": ClientListenerAuthBlocked,
		"server with it":    ClientListenerOpen,
	} {
		t.Run(name, func(t *testing.T) {
			r, ts, _, _ := fullReconcileFixture(t)
			require.NoError(t, r.Create(t.Context(), fallbackRootCluster("projects", "noref")))
			key := client.ObjectKeyFromObject(ts)
			before := &appsv1.StatefulSet{}
			require.NoError(t, r.Get(t.Context(), key, before))
			status := before.Status
			require.NoError(t, r.Delete(t.Context(), before))
			require.NoError(t, r.reconcileStatefulSet(t.Context(), ts, live))
			require.NoError(t, r.Get(t.Context(), key, before))
			before.Status = status
			require.NoError(t, r.Status().Update(t.Context(), before))

			_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
			require.ErrorContains(t, err, "projects/noref")
			after := &appsv1.StatefulSet{}
			require.NoError(t, r.Get(t.Context(), key, after))
			require.Equal(t, before.Spec.Template, after.Spec.Template)
			_, restricted := etcdEnvMap(t, after)[etcdPeerAllowedCN]
			require.Equal(t, live == ClientListenerOpen, restricted)
		})
	}
}

// A pass that read the TopoServer before another one pruned an identity must
// not bring it back, because its cluster record is gone.
func TestUpdateStatusLeavesIdentitiesToTheirWriter(t *testing.T) {
	r, ts, _, _ := fullReconcileFixture(t)
	require.NoError(t, r.saveAuthIdentities(t.Context(), ts,
		[]string{"/multigres/gone", "/multigres/project"},
		map[string]string{
			"/multigres/gone": "projects/gone", "/multigres/project": "projects/cluster",
		}))
	require.NoError(t, r.updateStatus(t.Context(), ts))
	stale := ts.DeepCopy()
	require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(ts), ts))
	require.NoError(t, r.saveAuthIdentities(t.Context(), ts,
		[]string{"/multigres/project"},
		map[string]string{"/multigres/project": "projects/cluster"}))

	stale.Status.Message = "stale"
	require.NoError(t, r.updateStatus(t.Context(), stale))
	stored := &api.TopoServer{}
	require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(ts), stored))
	require.Equal(t, []string{"/multigres/project"}, stored.Status.AuthIdentities)
}

func recordedWarnings(recorder *record.FakeRecorder) []string {
	var found []string
	for len(recorder.Events) > 0 {
		if event := <-recorder.Events; strings.HasPrefix(event, "Warning ") {
			found = append(found, event)
		}
	}
	return found
}

func TestReconcileWarnsAboutUnrecognizedEndpoints(t *testing.T) {
	r, ts, auth, recorder := fullReconcileFixture(t)
	for name, endpoint := range map[string]api.EndpointUrl{
		"ip":     "https://10.0.0.5:2379",
		"alias":  "https://etcd-alias.stores.svc:2379",
		"domain": "https://shared.stores.svc.corp.example:2379",
		"issuer": "https://10.0.0.6:2379",
		"own":    "https://10.0.0.7:2379",
	} {
		cluster := authGrantCluster(name, name)
		cluster.Spec.GlobalTopoServer.External.Endpoints = []api.EndpointUrl{endpoint}
		switch name {
		case "issuer":
			cluster.Spec.TopoTLS.IssuerName = "another-issuer"
		case "own":
			cluster.Spec.GlobalTopoServer.External.ClientCertSecret = "own-client"
		}
		require.NoError(t, r.Create(t.Context(), cluster))
	}
	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ts)}

	_, err := r.Reconcile(t.Context(), request)
	require.NoError(t, err, "an unrecognized endpoint is not a refusal")
	require.True(t, auth.enabled)
	found := recordedWarnings(recorder)
	require.Len(t, found, 1)
	require.Contains(t, found[0], "UnrecognizedTopologyEndpoint")
	require.Contains(t, found[0], "projects/alias (https://etcd-alias.stores.svc:2379), "+
		"projects/domain (https://shared.stores.svc.corp.example:2379), "+
		"projects/ip (https://10.0.0.5:2379)")
	require.NotContains(t, found[0], "more)")

	_, err = r.Reconcile(t.Context(), request)
	require.NoError(t, err)
	require.Empty(t, recordedWarnings(recorder))
}

func TestUnrecognizedEndpointEventFollowsTheList(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, ts, auth, recorder := fullReconcileFixture(t)
		reconcile := func() []string {
			t.Helper()
			_, err := r.Reconcile(
				t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ts)},
			)
			require.NoError(t, err)
			return recordedWarnings(recorder)
		}
		addCluster := func(name string) *api.MultigresCluster {
			t.Helper()
			cluster := authGrantCluster(name, name)
			cluster.Spec.GlobalTopoServer.External.Endpoints = []api.EndpointUrl{
				"https://10.0.0.5:2379",
			}
			require.NoError(t, r.Create(t.Context(), cluster))
			return cluster
		}

		first := addCluster("first")
		found := reconcile()
		require.Len(t, found, 1)
		require.Contains(t, found[0], "lose access once authorization is on")
		require.True(t, auth.enabled)

		addCluster("second")
		require.Empty(t, reconcile(), "the next look is not due yet")
		time.Sleep(endpointWarningInterval)
		found = reconcile()
		require.Len(t, found, 1, "a cluster that joins an active server is reported")
		require.Contains(t, found[0], "projects/first")
		require.Contains(t, found[0], "projects/second")
		require.Contains(t, found[0], "get no access from that endpoint")

		time.Sleep(endpointWarningInterval)
		require.Empty(t, reconcile(), "an unchanged list is not reported again")

		require.NoError(t, r.Delete(t.Context(), first))
		time.Sleep(endpointWarningInterval)
		found = reconcile()
		require.Len(t, found, 1)
		require.NotContains(t, found[0], "projects/first")
	})
}
