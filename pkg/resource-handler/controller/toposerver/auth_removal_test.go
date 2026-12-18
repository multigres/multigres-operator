package toposerver

import (
	"testing"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/multigres/multigres-operator/api/v1alpha1"
)

func TestDesiredEtcdGrantsKeepsOwnerRootAfterMove(t *testing.T) {
	owner := authGrantCluster("owner", "owner")
	owner.Spec.GlobalTopoServer.External.Endpoints = []api.EndpointUrl{"https://other.stores:2379"}
	ts := &api.TopoServer{
		ObjectMeta: metav1.ObjectMeta{
			Name: "owner-global-topo", Namespace: owner.Namespace,
			OwnerReferences: controllerRef("MultigresCluster", owner),
		},
		Spec: api.TopoServerSpec{Etcd: &api.EtcdSpec{RootPath: "/multigres/owner/global"}},
	}

	grants, _, err := desiredEtcdGrants(t.Context(), authGrantReconciler(t, owner).Client, ts)
	require.NoError(t, err)
	require.Equal(t, []etcdIdentityGrant{{
		Name:        "/multigres/owner",
		Clusters:    []client.ObjectKey{client.ObjectKeyFromObject(owner)},
		Permissions: []etcdPermission{etcdPrefixPermission("/multigres/owner/global/")},
	}}, grants)
}
