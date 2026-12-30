package multigrescluster

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/cluster-handler/controller/tablegroup"
	"github.com/multigres/multigres-operator/pkg/resource-handler/controller/cell"
	"github.com/multigres/multigres-operator/pkg/resource-handler/controller/shard"
)

// Check the final Pod specs, including the pgctld native sidecar. The child
// CRs can carry both settings even when a workload builder drops them.
func TestWorkloadImagePullSettings(t *testing.T) {
	scheme := setupScheme()
	coreTpl, cellTpl, shardTpl, cluster, _, _ := setupFixtures(t)
	cluster.Spec.Images.MultiadminWeb = "web:v1"
	secrets := []corev1.LocalObjectReference{{Name: "registry-a"}, {Name: "registry-b"}}
	cluster.Spec.Images.ImagePullSecrets = secrets
	cluster.Spec.Images.ImagePullPolicy = corev1.PullNever

	check := func(name string, spec corev1.PodSpec) {
		t.Helper()
		assert.Equal(t, secrets, spec.ImagePullSecrets, name)
		for _, c := range slices.Concat(spec.InitContainers, spec.Containers) {
			assert.Equal(t, corev1.PullNever, c.ImagePullPolicy, "%s/%s", name, c.Name)
		}
	}

	topo := multigresv1alpha1.GlobalTopoServerRef{Address: "topo:2379", RootPath: "/global"}
	admin, err := BuildMultiadminDeployment(cluster, coreTpl.Spec.Multiadmin, nil, topo, scheme)
	require.NoError(t, err)
	check("multiadmin", admin.Spec.Template.Spec)
	web, err := BuildMultiadminWebDeployment(cluster, &multigresv1alpha1.StatelessSpec{}, scheme)
	require.NoError(t, err)
	check("multiadmin-web", web.Spec.Template.Spec)

	zone := &cluster.Spec.Cells[0]
	cellCR, err := BuildCell(
		cluster,
		zone,
		cellTpl.Spec.Multigateway,
		nil,
		nil,
		topo,
		[]multigresv1alpha1.CellName{zone.Name},
		scheme,
	)
	require.NoError(t, err)
	gateway, err := cell.BuildMultigatewayDeployment(cellCR, scheme)
	require.NoError(t, err)
	check("multigateway", gateway.Spec.Template.Spec)

	db := cluster.Spec.Databases[0]
	group := &db.TableGroups[0]
	tg, err := BuildTableGroup(cluster, db, group, nil, topo, scheme)
	require.NoError(t, err)
	sh, err := tablegroup.BuildShard(tg, &multigresv1alpha1.ShardResolvedSpec{
		Name: string(group.Shards[0].Name),
	}, scheme)
	require.NoError(t, err)
	cellName := string(zone.Name)
	orch, err := shard.BuildMultiorchDeployment(sh, cellName, scheme)
	require.NoError(t, err)
	check("multiorch", orch.Spec.Template.Spec)

	pool := shardTpl.Spec.Pools["primary"]
	pod, err := shard.BuildPoolPod(sh, "primary", cellName, pool, 0, scheme)
	require.NoError(t, err)
	check("pool", pod.Spec)

	sh.Spec.Mode = multigresv1alpha1.ModeLite
	lite, err := shard.BuildLitePod(sh, "primary", cellName, pool, scheme)
	require.NoError(t, err)
	check("lite", lite.Spec)

	sh.Spec.Mode = ""
	sh.Annotations = map[string]string{
		multigresv1alpha1.AnnotationTableGroupID:      "42",
		multigresv1alpha1.AnnotationForeignTableGroup: "true",
	}
	foreign, err := shard.BuildForeignPoolerPod(sh, "primary", cellName, pool, scheme)
	require.NoError(t, err)
	check("foreign", foreign.Spec)
}
