package toposerver

import (
	"testing"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
)

func requireConfigRefusal(
	t *testing.T,
	refused []clusterRefusal,
	cluster *api.MultigresCluster,
	contains string,
) {
	t.Helper()
	require.Len(t, refused, 1)
	require.Equal(t, client.ObjectKeyFromObject(cluster), refused[0].cluster)
	require.True(t, refused[0].invalidConfig)
	require.Contains(t, refused[0].reason, contains)
}

func TestAuthFailureReasonSeparatesConfigRefusals(t *testing.T) {
	noref := clusterRefusal{
		cluster: client.ObjectKey{Namespace: "tenants", Name: "noref"},
		reason:  "has no " + metadata.AnnotationProjectRef + " annotation",
	}
	custom := clusterRefusal{
		cluster:       client.ObjectKey{Namespace: "tenants", Name: "custom"},
		reason:        "has a topology configuration that cannot be authorized",
		invalidConfig: true,
	}
	require.Equal(t, "ProjectRefRequired",
		authFailureReason(&refusedClustersError{refused: []clusterRefusal{noref}}))
	require.Equal(t, "ClusterConfigInvalid",
		authFailureReason(&refusedClustersError{refused: []clusterRefusal{noref, custom}}))
}

// A cluster with a valid ref and a root outside its prefix is not missing a ref.
func TestRootOutsideProjectIsAConfigRefusal(t *testing.T) {
	cluster := authGrantCluster("acme", "acme")
	cluster.Spec.GlobalTopoServer.External.RootPath = "/multigres/other/global"
	ts := &api.TopoServer{ObjectMeta: metav1.ObjectMeta{Name: "shared", Namespace: "stores"}}

	_, refused, err := desiredEtcdGrants(t.Context(), authGrantReconciler(t, cluster).Client, ts)
	require.NoError(t, err)
	requireConfigRefusal(t, refused, cluster, "outside project prefix")
	require.Equal(t, "ClusterConfigInvalid",
		authFailureReason(&refusedClustersError{refused: refused}))
}
