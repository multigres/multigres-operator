package handlers

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	api "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/resolver"
)

func TestDefaulterKeepsImagePinsAndS3TrustIntent(t *testing.T) {
	t.Parallel()
	scheme := runtime.NewScheme()
	require.NoError(t, api.AddToScheme(scheme))
	res := resolver.NewResolver(fake.NewClientBuilder().WithScheme(scheme).Build(), "default")
	d := NewMultigresClusterDefaulter(res)
	for _, verify := range []*bool{nil, new(true)} {
		cluster := &api.MultigresCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "lite", Namespace: "default"},
			Spec: api.MultigresClusterSpec{
				Mode: api.ModeLite,
				Images: api.ClusterImages{
					Multipooler: "pinned-runtime:1",
					Postgres:    "pinned-postgres:1",
				},
				Backup: &api.BackupConfig{Type: api.BackupTypeS3, S3: &api.S3BackupConfig{
					Bucket: "bucket",
					Region: "local",
					CA:     &api.S3CAReference{Secret: &api.S3CAKeyReference{Name: "first-ca"}},
				}},
				Databases: []api.DatabaseConfig{
					{
						Name: "postgres",
						TableGroups: []api.TableGroupConfig{
							{Name: "default", Shards: []api.ShardConfig{
								{
									Name: "0-inf",
									Backup: &api.BackupConfig{
										Type: api.BackupTypeS3,
										S3:   &api.S3BackupConfig{VerifyTLS: verify},
									},
								},
							}},
						},
					},
				},
			},
		}
		require.NoError(t, d.Default(t.Context(), cluster))
		raw, err := json.Marshal(cluster)
		require.NoError(t, err)
		var stored api.MultigresCluster
		require.NoError(t, json.Unmarshal(raw, &stored))
		require.Equal(t, cluster.Spec.Images.Multipooler, stored.Spec.Images.Multipooler)
		require.Empty(
			t,
			stored.Spec.Images.PgBackRestd,
			"admission must not turn a derived image into a pin",
		)
		shard := &stored.Spec.Databases[0].TableGroups[0].Shards[0]
		require.Nil(t, shard.Backup.S3.CA)
		require.Equal(t, verify, shard.Backup.S3.VerifyTLS)
		stored.Spec.Backup.S3.CA.Secret.Name = "new-ca"
		resolved, err := res.ResolveShard(
			t.Context(),
			shard,
			resolver.ResolveShardOptions{InheritedBackup: stored.Spec.Backup, Mode: api.ModeLite},
		)
		require.NoError(t, err)
		require.Equal(t, "new-ca", resolved.Backup.S3.CA.Secret.Name)
		pool := resolved.Pools["default"]
		require.Equal(t, "100m", pool.PgBackRestResources.Requests.Cpu().String())
	}
}
