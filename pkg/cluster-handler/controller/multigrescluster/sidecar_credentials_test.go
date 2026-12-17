package multigrescluster

import (
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	api "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/cluster-handler/controller/tablegroup"
	"github.com/multigres/multigres-operator/pkg/resolver"
	shardctl "github.com/multigres/multigres-operator/pkg/resource-handler/controller/shard"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
)

func TestResolvedSidecarCredentialsAndConfinement(t *testing.T) {
	t.Parallel()
	for _, shape := range []struct {
		name string
		mode string
	}{{"distributed", ""}, {"lite", api.ModeLite}} {
		for _, level := range []string{"database", "tablegroup", "shard"} {
			for _, mode := range []string{"static", "web-identity"} {
				t.Run(shape.name+"/"+level+"/"+mode, func(t *testing.T) {
					backup := func(level, bucket string) *api.BackupConfig {
						cfg := &api.BackupConfig{
							Type: api.BackupTypeS3,
							S3:   &api.S3BackupConfig{Bucket: bucket},
							Encryption: &api.BackupEncryptionConfig{
								SecretName: level + "-cipher",
							},
							PgBackRestTLS: &api.PgBackRestTLSConfig{
								SecretName: level + "-peer-tls",
							},
						}
						if mode == "static" {
							cfg.S3.CredentialsSecret = level + "-keys"
						} else {
							cfg.S3.ServiceAccountName = level + "-backup"
						}
						return cfg
					}
					db := api.DatabaseConfig{
						Name:   "postgres",
						Backup: backup("database", "db-repo"),
						TableGroups: []api.TableGroupConfig{{
							Name: "default", Shards: []api.ShardConfig{{Name: "0-inf"}},
						}},
					}
					db.Backup.S3.Region = "us-west-2"
					db.Backup.S3.KeyPrefix = "db-prefix"
					db.Backup.S3.Endpoint = "https://storage.example.test"
					db.Backup.S3.CA = &api.S3CAReference{
						Secret: &api.S3CAKeyReference{Name: "repo-ca"},
					}
					tg := &db.TableGroups[0]
					wantBucket := "db-repo"
					if level != "database" {
						override := backup(level, "override-repo")
						if level == "tablegroup" {
							tg.Backup = override
						} else {
							tg.Shards[0].Backup = override
						}
						if shape.mode == api.ModeLite {
							wantBucket = "override-repo"
						}
					}
					cluster := &api.MultigresCluster{
						ObjectMeta: metav1.ObjectMeta{Name: "sidecar", Namespace: "default"},
						Spec: api.MultigresClusterSpec{
							Mode:      shape.mode,
							Cells:     []api.CellConfig{{Name: "zone1"}},
							Databases: []api.DatabaseConfig{db},
						},
					}
					scheme := setupScheme()
					c := fake.NewClientBuilder().WithScheme(scheme).Build()
					r := &MultigresClusterReconciler{Client: c, Scheme: scheme}
					group, _, err := r.resolveTableGroup(
						t.Context(),
						cluster,
						resolver.NewResolver(c, cluster.Namespace),
						db,
						tg,
						api.GlobalTopoServerRef{},
						nil,
					)
					require.NoError(t, err)
					shard, err := tablegroup.BuildShard(group, &group.Spec.Shards[0], scheme)
					require.NoError(t, err)
					require.Len(t, shard.Spec.Pools, 1)
					var pod *corev1.Pod
					for name, pool := range shard.Spec.Pools {
						if shape.mode == api.ModeLite {
							pod, err = shardctl.BuildLitePod(
								shard,
								string(name),
								"zone1",
								pool,
								scheme,
							)
						} else {
							pod, err = shardctl.BuildPoolPod(
								shard,
								string(name),
								"zone1",
								pool,
								0,
								scheme,
							)
						}
						require.NoError(t, err)
					}
					sidecar := pod.Spec.InitContainers[0]
					require.Equal(t, shardctl.PgBackRestSidecarContainerName, sidecar.Name)
					for _, arg := range []string{
						"--s3-bucket=" + wantBucket, "--s3-region=us-west-2", "--s3-key-prefix=db-prefix",
						"--s3-endpoint=https://storage.example.test", "--s3-ca-file=" + api.S3CAFilePath,
						"--s3-cred-source=" + mode, "--cipher-key-file=" + shardctl.PgBackRestCipherKeyFilePath,
					} {
						require.Contains(t, sidecar.Args, arg)
					}
					want := []string{level + "-cipher", level + "-peer-tls", "repo-ca"}
					if mode == "static" {
						require.Empty(t, pod.Spec.ServiceAccountName)
						want = append(want, level+"-keys")
					} else {
						require.Equal(t, level+"-backup", pod.Spec.ServiceAccountName)
					}
					secrets := map[string]bool{}
					for _, name := range append(slices.Clone(want), "database-cipher", "database-keys", "database-peer-tls") {
						secrets[name] = true
					}
					for _, c := range slices.Concat(pod.Spec.InitContainers, pod.Spec.Containers) {
						refs := backupSecretReferences(pod, c, secrets)
						if c.Name == sidecar.Name {
							require.ElementsMatch(t, want, refs)
						} else {
							require.Empty(t, refs, "%s must not reference backup Secrets", c.Name)
							require.Contains(
								t,
								strings.Split(
									pod.Annotations[shardctl.SkipContainersAnnotation],
									",",
								),
								c.Name,
							)
						}
					}
					require.NotContains(
						t,
						strings.Split(pod.Annotations[shardctl.SkipContainersAnnotation], ","),
						sidecar.Name,
					)
					require.Equal(
						t,
						shardctl.ComputeSpecHash(pod),
						pod.Annotations[metadata.AnnotationSpecHash],
					)
				})
			}
		}
	}
}

func backupSecretReferences(pod *corev1.Pod, c corev1.Container, secrets map[string]bool) []string {
	var refs []string
	add := func(name string) {
		if secrets[name] && !slices.Contains(refs, name) {
			refs = append(refs, name)
		}
	}
	for _, v := range pod.Spec.Volumes {
		if !slices.ContainsFunc(
			c.VolumeMounts,
			func(m corev1.VolumeMount) bool { return m.Name == v.Name },
		) {
			continue
		}
		if v.Secret != nil {
			add(v.Secret.SecretName)
		}
		if v.Projected != nil {
			for _, src := range v.Projected.Sources {
				if src.Secret != nil {
					add(src.Secret.Name)
				}
			}
		}
	}
	for _, e := range c.Env {
		if e.ValueFrom != nil && e.ValueFrom.SecretKeyRef != nil {
			add(e.ValueFrom.SecretKeyRef.Name)
		}
	}
	for _, e := range c.EnvFrom {
		if e.SecretRef != nil {
			add(e.SecretRef.Name)
		}
	}
	return refs
}
