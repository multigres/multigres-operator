package suite

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	api "github.com/multigres/multigres-operator/api/v1alpha1"
	shardctl "github.com/multigres/multigres-operator/pkg/resource-handler/controller/shard"
)

func TestSidecarCredentialOverrideDoesNotReroll(t *testing.T) {
	const peerTLSName = "shard-peer-tls"
	c := newCase(t)
	c.NoError(c.Create(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "shard-cipher", Namespace: c.NS},
		StringData: map[string]string{shardctl.PgBackRestCipherKeyDataKey: `{"1":"test-only"}`},
	}))
	c.NoError(c.Create(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "shard-s3", Namespace: c.NS},
		StringData: map[string]string{
			"AWS_ACCESS_KEY_ID":     "test",
			"AWS_SECRET_ACCESS_KEY": "test-only",
		},
	}))
	c.NoError(c.Create(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: peerTLSName, Namespace: c.NS},
		StringData: map[string]string{
			"ca.crt":  "test-ca",
			"tls.crt": "test-cert",
			"tls.key": "test-only",
		},
	}))
	cluster := c.newCluster("sidecar", func(s *MultigresClusterSpec) {
		s.Databases = []api.DatabaseConfig{
			{
				Name:    "postgres",
				Default: true,
				// Only the shard's Secrets exist. Validating the database references would block startup.
				Backup: &api.BackupConfig{
					Type: api.BackupTypeS3,
					S3: &api.S3BackupConfig{
						Bucket: "database-repo",
						Region: "us-west-2",
					},
					Encryption: &api.BackupEncryptionConfig{
						SecretName: "unused-database-cipher",
					},
					PgBackRestTLS: &api.PgBackRestTLSConfig{SecretName: "unused-database-peer-tls"},
				},
				TableGroups: []api.TableGroupConfig{
					{Name: "default", Default: true, Shards: []api.ShardConfig{{
						Name: "0-inf",
						Backup: &api.BackupConfig{
							Type: api.BackupTypeS3,
							S3: &api.S3BackupConfig{
								Bucket:            "unused-shard-repo",
								Region:            "us-west-2",
								CredentialsSecret: "shard-s3",
							},
							Encryption:    &api.BackupEncryptionConfig{SecretName: "shard-cipher"},
							PgBackRestTLS: &api.PgBackRestTLSConfig{SecretName: peerTLSName},
						},
					}}},
				},
			},
		}
	})
	c.WaitForClusterHealthy(cluster)
	c.RequireQuiescent(5*time.Second, 60*time.Second)
	pods := c.sortedPoolPods()
	require.NotEmpty(t, pods)
	for _, pod := range pods {
		require.Contains(t, pod.Spec.InitContainers[0].Args, "--s3-cred-source=static")
		require.Contains(
			t,
			pod.Spec.InitContainers[0].Args,
			"--cipher-key-file="+shardctl.PgBackRestCipherKeyFilePath,
		)
	}
	// Touch an owned Service to run the shard reconciler without changing its desired state.
	services := &corev1.ServiceList{}
	c.NoError(c.List(services))
	var service *corev1.Service
	for _, svc := range services.Items {
		if owner := metav1.GetControllerOf(&svc); owner != nil && owner.Kind == "Shard" {
			service = &svc
			break
		}
	}
	require.NotNil(t, service)
	since := time.Now()
	ops := c.WritesOverPasses([]string{"shard"}, 2, 30*time.Second, func(round int) {
		c.touch(t.Context(), service, round)
	})
	for _, op := range ops {
		require.NotEqual(t, "Pod", op.Kind, "converged override caused a pod write: %+v", op)
	}
	for _, pass := range Suite.Reconciles.InNamespace(c.NS) {
		if pass.Controller == "shard" && pass.Start.After(since) {
			require.NoError(t, pass.Err)
		}
	}
	after := c.sortedPoolPods()
	require.Len(t, after, len(pods))
	for i, pod := range after {
		require.Equal(t, pods[i].UID, pod.UID)
	}
}
