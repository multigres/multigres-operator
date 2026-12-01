package multigrescluster

import (
	"os"
	"testing"

	"github.com/multigres/multigres/go/common/topoclient"
	pb "github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/yaml"

	api "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/cluster-handler/controller/tablegroup"
	"github.com/multigres/multigres-operator/pkg/data-handler/topo"
	"github.com/multigres/multigres-operator/pkg/images"
	"github.com/multigres/multigres-operator/pkg/resolver"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
)

func TestSidecarBackupLocationMatchesDatabaseTopology(t *testing.T) {
	t.Parallel()
	s3 := func(bucket, prefix string) *api.BackupConfig {
		return &api.BackupConfig{
			Type: api.BackupTypeS3,
			S3: &api.S3BackupConfig{
				Bucket:    bucket,
				Region:    "local",
				Endpoint:  "https://storage.local",
				KeyPrefix: prefix,
			},
		}
	}
	withCA := s3("parent", "projects/p1")
	withCA.S3.CA = &api.S3CAReference{ConfigMap: &api.S3CAKeyReference{Name: "test-ca"}}
	withSkip := s3("db", "/")
	withSkip.S3.VerifyTLS = new(false)
	for _, tc := range []struct {
		name                      string
		cluster, db, group, shard *api.BackupConfig
		want                      *pb.BackupLocation
		legacyBucket              string
	}{
		{name: "implicit filesystem", want: &pb.BackupLocation{Location: &pb.BackupLocation_Filesystem{Filesystem: &pb.FilesystemBackup{Path: "/backups"}}}},
		{
			name: "S3 without lower overrides", cluster: withCA,
			want: &pb.BackupLocation{Location: &pb.BackupLocation_S3{S3: &pb.S3Backup{Bucket: "parent", Region: "local", Endpoint: "https://storage.local", KeyPrefix: "projects/p1", CaFile: "/etc/pgbackrest/s3-ca/ca.crt"}}}, legacyBucket: "parent",
		},
		{
			name: "S3 with conflicting lower overrides", cluster: withCA,
			db: withSkip, group: s3("tablegroup", "wrong"), shard: s3("shard", "also-wrong"),
			want: &pb.BackupLocation{Location: &pb.BackupLocation_S3{S3: &pb.S3Backup{Bucket: "db", Region: "local", Endpoint: "https://storage.local", SkipTlsVerify: true}}}, legacyBucket: "shard",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			cluster := &api.MultigresCluster{
				ObjectMeta: metav1.ObjectMeta{Name: "c", Namespace: "default"},
				Spec: api.MultigresClusterSpec{
					Backup: tc.cluster,
					GlobalTopoServer: &api.GlobalTopoServerSpec{
						External: &api.ExternalTopoServerSpec{
							Endpoints: []api.EndpointUrl{"http://topo:2379"},
						},
					},
					Cells: []api.CellConfig{{Name: "cell1"}},
					Databases: []api.DatabaseConfig{
						{
							Name:   "db",
							Backup: tc.db,
							TableGroups: []api.TableGroupConfig{
								{
									Name:   "default",
									Backup: tc.group,
									Shards: []api.ShardConfig{{Name: "0-inf", Backup: tc.shard}},
								},
							},
						},
					},
				},
			}
			store := newClusterTopologyMemoryStore(t)
			scheme := setupScheme()
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster).Build()
			r := &MultigresClusterReconciler{
				Client:          c,
				Scheme:          scheme,
				Recorder:        record.NewFakeRecorder(20),
				CreateTopoStore: func(api.GlobalTopoServerRef) (topoclient.Store, error) { return noCloseStore{store}, nil },
			}
			res := resolver.NewResolver(c, cluster.Namespace)
			_, err := r.reconcileTopology(ctx, cluster, res)
			require.NoError(t, err)
			db := cluster.Spec.Databases[0]
			group, _, err := r.resolveTableGroup(
				ctx,
				cluster,
				res,
				db,
				&db.TableGroups[0],
				api.GlobalTopoServerRef{},
				nil,
			)
			require.NoError(t, err)
			group.Annotations = map[string]string{api.AnnotationTableGroupID: "42"}
			shard, err := tablegroup.BuildShard(group, &group.Spec.Shards[0], scheme)
			require.NoError(t, err)
			require.Equal(t, "42", shard.Annotations[api.AnnotationTableGroupID])
			require.NotNil(t, shard.Spec.SidecarBackupLocation)
			if tc.legacyBucket != "" {
				require.Equal(t, tc.legacyBucket, shard.Spec.Backup.S3.Bucket)
			}
			require.Equal(t, group.Spec.SidecarBackupLocation, shard.Spec.SidecarBackupLocation)

			// Register a second record to check both paths against the same expected location.
			require.NoError(t, topo.RegisterDatabaseFromSpec(
				ctx,
				store,
				r.Recorder,
				cluster,
				api.DatabaseConfig{
					Name: "from-shard",
				},
				[]string{"cell1"},
				shard.Spec.SidecarBackupLocation,
				"",
			))
			checkLocation := func(name string, want *pb.BackupLocation) {
				t.Helper()
				db, err := store.GetDatabase(ctx, name)
				require.NoError(t, err)
				require.True(
					t,
					proto.Equal(want, db.GetBackupLocation()),
					"%s location: got %v, want %v",
					name,
					db.GetBackupLocation(),
					want,
				)
			}
			checkLocation("db", tc.want)
			checkLocation("from-shard", tc.want)
			if tc.want.GetS3() != nil {
				cluster.Spec.Backup = cluster.Spec.Backup.DeepCopy()
				cluster.Spec.Backup.S3.CA = nil
				if cluster.Spec.Databases[0].Backup != nil {
					cluster.Spec.Databases[0].Backup = cluster.Spec.Databases[0].Backup.DeepCopy()
					cluster.Spec.Databases[0].Backup.S3.VerifyTLS = nil
				}
				_, err = r.reconcileTopology(ctx, cluster, res)
				require.NoError(t, err)
				wantWithoutTrust := proto.CloneOf(tc.want)
				wantWithoutTrust.GetS3().CaFile = ""
				wantWithoutTrust.GetS3().SkipTlsVerify = false
				checkLocation("db", wantWithoutTrust)
			}
		})
	}
}

func TestLiteFixtureDerivesSidecarFromPinnedMinigres(t *testing.T) {
	t.Parallel()
	source, err := os.ReadFile("../../../../test/e2e/dedicated/minigres/testdata/cluster.yaml")
	require.NoError(t, err)
	cluster := &api.MultigresCluster{}
	require.NoError(t, yaml.Unmarshal(source, cluster))
	cluster.Namespace = "default"
	pooler, postgres := cluster.Spec.Images.Multipooler, cluster.Spec.Images.Postgres
	require.NotEmpty(t, pooler)
	require.NotEmpty(t, postgres)
	require.Empty(t, cluster.Spec.Images.PgBackRestd)
	require.Equal(t, api.ModeLite, cluster.Spec.Mode)
	c := fake.NewClientBuilder().WithScheme(setupScheme()).WithObjects(cluster).Build()
	r := &MultigresClusterReconciler{
		Client:   c,
		Scheme:   setupScheme(),
		Recorder: record.NewFakeRecorder(20),
		Images:   testImagesConfig(images.UpdateLazy),
	}
	require.NoError(t, r.resolveImages(t.Context(), cluster))
	require.NotEqual(t, r.Images.Defaults.Multipooler, pooler)
	// In Lite, the resolved shard backup wins even if the database differs.
	inline := &cluster.Spec.Databases[0].TableGroups[0].Shards[0]
	inline.Backup = &api.BackupConfig{
		Type:       api.BackupTypeFilesystem,
		Filesystem: &api.FilesystemBackupConfig{Path: "/backups/lite"},
	}
	tgCfg := &cluster.Spec.Databases[0].TableGroups[0]
	tg, _, err := r.resolveTableGroup(
		t.Context(),
		cluster,
		resolver.NewResolver(c, cluster.Namespace),
		cluster.Spec.Databases[0],
		tgCfg,
		api.GlobalTopoServerRef{},
		nil,
	)
	require.NoError(t, err)
	shard, err := tablegroup.BuildShard(tg, &tg.Spec.Shards[0], r.Scheme)
	require.NoError(t, err)
	require.Equal(t, pooler, shard.Spec.Images.PgBackRestd)
	require.Equal(t, pooler, shard.Spec.Images.Multipooler)
	require.Equal(t, postgres, shard.Spec.Images.Postgres)
	require.Equal(t, "/backups/lite", shard.Spec.SidecarBackupLocation.Filesystem.Path)
	require.Equal(t, shard.Spec.Backup, shard.Spec.SidecarBackupLocation)
	stored := &api.MultigresCluster{}
	require.NoError(t, c.Get(t.Context(), client.ObjectKeyFromObject(cluster), stored))
	require.NotEmpty(t, stored.Annotations[metadata.AnnotationAppliedImages])
	require.Empty(t, stored.Spec.Images.PgBackRestd)
}
