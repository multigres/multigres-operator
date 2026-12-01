//go:build integration

package tablegroup_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/multigres/multigres-operator/api/v1alpha1"
)

func TestSidecarTLSAndImageFieldsReachShard(t *testing.T) {
	t.Parallel()
	c := startTableGroupController(t)
	tg := createTableGroup(t, c, "sidecar-fields", api.ShardResolvedSpec{
		Name:  "s1",
		Pools: map[api.PoolName]api.PoolSpec{"primary": {Type: "readWrite", Cells: []api.CellName{"zone-a"}}},
	})
	update := func(location *api.BackupConfig) {
		require.NoError(t, c.Get(t.Context(), client.ObjectKeyFromObject(tg), tg))
		tg.Spec.Images.PgBackRestd = "custom/sidecar:version"
		tg.Spec.SidecarBackupLocation = location
		require.NoError(t, c.Update(t.Context(), tg))
	}
	ca := &api.BackupConfig{Type: api.BackupTypeS3, S3: &api.S3BackupConfig{
		Bucket: "b", Region: "local", Endpoint: "https://backup.local", CA: &api.S3CAReference{
			ConfigMap: &api.S3CAKeyReference{Name: "trust", Key: "bundle.pem"},
		},
	}}
	update(ca)
	requireClusterShard(t, c, "sidecar-fields", "private CA and pinned sidecar", func(spec api.ShardSpec) bool {
		loc := spec.SidecarBackupLocation
		return spec.Images.PgBackRestd == "custom/sidecar:version" && loc != nil && loc.S3 != nil &&
			loc.S3.CA != nil && loc.S3.CA.ConfigMap != nil && loc.S3.CA.ConfigMap.Name == "trust" &&
			loc.S3.CA.ConfigMap.Key == "bundle.pem" && loc.S3.VerifyTLS == nil
	})
	skip := ca.DeepCopy()
	skip.S3.CA = nil
	skip.S3.VerifyTLS = new(false)
	update(skip)
	requireClusterShard(t, c, "sidecar-fields", "skip TLS replaces CA in SSA", func(spec api.ShardSpec) bool {
		loc := spec.SidecarBackupLocation
		return loc != nil && loc.S3.SkipsTLSVerification() && loc.S3.CA == nil
	})
}
