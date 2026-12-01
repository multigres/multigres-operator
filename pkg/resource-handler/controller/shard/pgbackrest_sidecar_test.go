package shard

import (
	"fmt"
	"path"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/ptr"

	api "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
)

func TestPgBackRestPodContract(t *testing.T) {
	const keyVolumeRef = "test-repo-key-volume"
	for _, shape := range []string{"multipooler", "minigres"} {
		for _, tc := range []struct {
			name              string
			initdb            api.InitdbArgs
			segment, stateMiB int64
			s3                *api.S3BackupConfig
			caKey             string
			legacy            bool
		}{
			{name: "propagated filesystem subdirectory", segment: 16, stateMiB: 544},
			{
				name: "legacy S3 and IRSA", segment: 16, stateMiB: 544, legacy: true,
				s3: &api.S3BackupConfig{Bucket: "repo", ServiceAccountName: "existing-irsa"},
			},
			{
				name: "custom WAL and static S3", initdb: "--wal-segsize=16 --wal-segsize 256", segment: 256, stateMiB: 1280,
				s3: &api.S3BackupConfig{Bucket: "repo", Region: "us-west-2", Endpoint: "https://s3.example.test", KeyPrefix: "db", CredentialsSecret: keyVolumeRef},
			},
			{
				name: "web identity and root prefix", segment: 16, stateMiB: 544,
				s3: &api.S3BackupConfig{Bucket: "repo", KeyPrefix: "/", ServiceAccountName: "existing-irsa"},
			},
			{
				name: "S3 Secret CA", segment: 16, stateMiB: 544, caKey: "custom.pem",
				s3: &api.S3BackupConfig{Bucket: "repo", ServiceAccountName: "existing-irsa", CA: &api.S3CAReference{Secret: &api.S3CAKeyReference{Name: "repo-ca", Key: "custom.pem"}}},
			},
			{
				name: "S3 ConfigMap CA", segment: 16, stateMiB: 544, caKey: "ca.crt",
				s3: &api.S3BackupConfig{Bucket: "repo", ServiceAccountName: "existing-irsa", CA: &api.S3CAReference{ConfigMap: &api.S3CAKeyReference{Name: "repo-ca"}}, VerifyTLS: new(true)},
			},
			{
				name: "S3 auto with verification opted out", segment: 16, stateMiB: 544,
				s3: &api.S3BackupConfig{Bucket: "repo", VerifyTLS: new(false)},
			},
		} {
			t.Run(shape+"/"+tc.name, func(t *testing.T) {
				s := newTestShard()
				s.Spec.Images.PgBackRestd = "example/pgbackrestd:candidate"
				s.Spec.InitdbArgs = tc.initdb
				s.Annotations = map[string]string{api.AnnotationTableGroupID: "42"}
				s.Spec.PostgresSuperuser = "admin"
				s.Spec.Observability = &api.ObservabilityConfig{
					OTLPEndpoint:    "http://collector:4318",
					MetricsExporter: "otlp",
				}
				pool := newTestPoolSpec()
				pool.PgBackRestResources = corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("100m"),
						corev1.ResourceMemory: resource.MustParse("256Mi"),
					},
					Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")},
				}
				if tc.s3 == nil {
					s.Spec.SidecarBackupLocation = &api.BackupConfig{
						Type:       api.BackupTypeFilesystem,
						Filesystem: &api.FilesystemBackupConfig{Path: "/backups/lite"},
					}
				} else {
					loc := &api.BackupConfig{
						Type: api.BackupTypeS3, S3: tc.s3,
						PgBackRestTLS: &api.PgBackRestTLSConfig{SecretName: "backup-tls"},
						Encryption:    &api.BackupEncryptionConfig{SecretName: "cipher"},
					}
					s.Spec.Backup = loc.DeepCopy()
					if !tc.legacy {
						s.Spec.Backup.S3.Bucket = "wrong"
						s.Spec.SidecarBackupLocation = loc
					}
					pool.Postgres.RunAsUser = new(int64(1001))
					pool.Postgres.RunAsGroup = new(int64(1002))
				}
				var pod *corev1.Pod
				var err error
				if shape == "minigres" {
					pod, err = BuildLitePod(s, "main", "z1", pool, testScheme())
				} else {
					pod, err = BuildPoolPod(s, "main", "z1", pool, 0, testScheme())
				}
				require.NoError(t, err)
				require.Len(t, pod.Spec.InitContainers, 2)
				sc, pg := pod.Spec.InitContainers[0], pod.Spec.InitContainers[1]
				require.Equal(t, PgBackRestSidecarContainerName, sc.Name)
				require.Equal(t, "postgres", pg.Name)
				require.Equal(t, new(corev1.ContainerRestartPolicyAlways), sc.RestartPolicy)
				require.Equal(t, string(s.Spec.Images.PgBackRestd), sc.Image)
				require.Equal(t, []string{PgBackRestSidecarBinary, "serve"}, sc.Command)
				require.Equal(
					t,
					[]corev1.ContainerPort{
						{Name: "pgbackrest", ContainerPort: 8432, Protocol: corev1.ProtocolTCP},
					},
					sc.Ports,
				)
				require.Equal(t, pool.PgBackRestResources, sc.Resources)
				require.Equal(t, pg.SecurityContext.RunAsUser, sc.SecurityContext.RunAsUser)
				require.Equal(t, pg.SecurityContext.RunAsGroup, sc.SecurityContext.RunAsGroup)
				require.Equal(t, pg.SecurityContext.RunAsGroup, pod.Spec.SecurityContext.FSGroup)
				require.False(t, ptr.Deref(pod.Spec.ShareProcessNamespace, false))
				require.Nil(t, pod.Spec.AutomountServiceAccountToken)
				require.Nil(t, sc.ReadinessProbe)
				require.NotNil(t, sc.StartupProbe)
				require.Equal(
					t,
					corev1.ProbeHandler{
						Exec: &corev1.ExecAction{
							Command: []string{PgBackRestSidecarBinary, "health"},
						},
					},
					sc.StartupProbe.ProbeHandler,
				)
				for _, arg := range []string{
					"--pgdata=" + PgDataPath, "--pg-socket-dir=" + PostgresSocketDir,
					"--pg-password-file=" + PostgresPasswordFilePath, "--pg-user=admin", "--table-group=default", "--shard=0-inf", "--tablegroup-id=42",
					fmt.Sprintf("--wal-segment-size-bytes=%d", tc.segment<<20),
				} {
					require.Contains(t, sc.Args, arg)
				}
				require.Contains(
					t,
					sc.Env,
					corev1.EnvVar{
						Name:  "OTEL_EXPORTER_OTLP_ENDPOINT",
						Value: "http://collector:4318",
					},
				)
				require.True(t, slices.ContainsFunc(sc.Env, func(e corev1.EnvVar) bool {
					return e.Name == "OTEL_RESOURCE_ATTRIBUTES" &&
						strings.Contains(e.Value, "multigres.component=pgbackrestd")
				}), "sidecar OTel identity must be present")
				volumes := map[string]corev1.Volume{}
				for _, v := range pod.Spec.Volumes {
					volumes[v.Name] = v
				}
				for _, name := range []string{PgBackRestStateVolumeName, PgBackRestWALVolumeName, PgBackRestControlVolumeName} {
					require.NotNil(t, volumes[name].EmptyDir)
				}
				require.Equal(
					t,
					fmt.Sprintf("%dMi", tc.stateMiB),
					volumes[PgBackRestStateVolumeName].EmptyDir.SizeLimit.String(),
				)
				require.Contains(
					t,
					pg.VolumeMounts,
					corev1.VolumeMount{Name: DataVolumeName, MountPath: DataMountPath},
				)
				require.Contains(
					t,
					sc.VolumeMounts,
					corev1.VolumeMount{Name: DataVolumeName, MountPath: DataMountPath},
				)
				require.Contains(t, sc.VolumeMounts, postgresPasswordVolumeMount())
				wantMounts := map[string][]string{
					PgBackRestCertVolumeName:  {sc.Name},
					PgBackRestStateVolumeName: {sc.Name},
					PgBackRestWALVolumeName: {
						sc.Name,
						pg.Name,
					},
					PgBackRestControlVolumeName:   {sc.Name, shape},
					BackupVolumeName:              {},
					PgBackRestS3VolumeName:        {},
					PgBackRestCipherKeyVolumeName: {},
					PgBackRestS3CAVolumeName:      {},
				}
				if tc.s3 == nil {
					wantMounts[BackupVolumeName] = []string{sc.Name}
					require.Equal(
						t,
						BuildSharedBackupPVCName(s),
						volumes[BackupVolumeName].PersistentVolumeClaim.ClaimName,
					)
					require.Contains(t, sc.Args, "--fs-repo-path=/backups/lite")
					require.Contains(
						t,
						sc.VolumeMounts,
						corev1.VolumeMount{Name: BackupVolumeName, MountPath: "/backups"},
					)
					require.Empty(t, pod.Spec.ServiceAccountName)
				} else {
					wantMounts[PgBackRestCipherKeyVolumeName] = []string{sc.Name}
					require.Contains(t, sc.Args, "--location-type=s3")
					require.NotContains(t, volumes, BackupVolumeName)
					require.Equal(
						t,
						"cipher",
						volumes[PgBackRestCipherKeyVolumeName].Secret.SecretName,
					)
					require.Equal(
						t,
						"backup-tls",
						volumes[PgBackRestCertVolumeName].Projected.Sources[0].Secret.Name,
					)
					require.Contains(t, sc.Args, "--s3-bucket=repo")
					require.Contains(t, sc.Args, "--cipher-key-file="+PgBackRestCipherKeyFilePath)
					require.Equal(t, tc.s3.ServiceAccountName, pod.Spec.ServiceAccountName)
					if tc.s3.CredentialsSecret != "" {
						wantMounts[PgBackRestS3VolumeName] = []string{sc.Name}
						for _, arg := range []string{"--s3-cred-source=static", "--s3-key-prefix=db", "--s3-region=us-west-2", "--s3-endpoint=https://s3.example.test"} {
							require.Contains(t, sc.Args, arg)
						}
						projected := volumes[PgBackRestS3VolumeName].Projected
						require.Len(t, projected.Sources, 2)
						require.Equal(t, keyVolumeRef, projected.Sources[0].Secret.Name)
						require.Equal(
							t,
							[]corev1.KeyToPath{
								{Key: s3AccessKeyIDKey, Path: s3AccessKeyIDKey},
								{Key: s3SecretAccessKeyKey, Path: s3SecretAccessKeyKey},
							},
							projected.Sources[0].Secret.Items,
						)
						require.Equal(
							t,
							[]corev1.KeyToPath{{Key: s3SessionTokenKey, Path: s3SessionTokenKey}},
							projected.Sources[1].Secret.Items,
						)
						require.Equal(t, new(true), projected.Sources[1].Secret.Optional)
					} else {
						mode := "auto"
						if tc.s3.ServiceAccountName != "" {
							mode = "web-identity"
						}
						require.Contains(t, sc.Args, "--s3-cred-source="+mode)
						assertNotContainsFlag(t, sc.Args, "--s3-key-prefix")
					}
				}
				if assertS3TrustContract(t, tc.s3, tc.caKey, sc, volumes) {
					wantMounts[PgBackRestS3CAVolumeName] = []string{sc.Name}
				}
				gotMounts := map[string][]string{}
				var skipped []string
				for _, c := range slices.Concat(pod.Spec.InitContainers, pod.Spec.Containers) {
					requireAcceptedMultigresFlags(t, c)
					if c.Name == shape {
						require.Contains(t, c.Args, "--tablegroup-id=42")
						require.Contains(t, c.Args, pgbackrestControlSocketArg())
					}
					if c.Name != sc.Name {
						skipped = append(skipped, c.Name)
						for _, e := range c.Env {
							require.False(t, strings.HasPrefix(e.Name, "AWS_"), e.Name)
						}
						for _, flag := range []string{"--pgbackrest-cert-dir", "--pgbackrest-port", "--pgbackrest-cert-file", "--pgbackrest-key-file", "--pgbackrest-ca-file", "--pgbackrest-cipher-key-file"} {
							assertNotContainsFlag(t, c.Args, flag)
						}
					}
					for _, m := range c.VolumeMounts {
						require.Contains(t, volumes, m.Name)
						if _, ok := wantMounts[m.Name]; ok {
							gotMounts[m.Name] = append(gotMounts[m.Name], c.Name)
						}
					}
				}
				for name, want := range wantMounts {
					require.ElementsMatch(t, want, gotMounts[name], name)
				}
				slices.Sort(skipped)
				require.Equal(
					t,
					strings.Join(skipped, ","),
					pod.Annotations[SkipContainersAnnotation],
				)
				original := pod.Annotations[metadata.AnnotationSpecHash]
				require.Equal(t, ComputeSpecHash(pod), original)
				changed := pod.DeepCopy()
				changed.Spec.InitContainers[0].RestartPolicy = nil
				require.NotEqual(t, original, ComputeSpecHash(changed))
				changed = pod.DeepCopy()
				changed.Annotations[SkipContainersAnnotation] += ",new"
				require.NotEqual(t, original, ComputeSpecHash(changed))
			})
		}
	}
}

// assertS3TrustContract checks the exact topology path, the projected file
// and the mutual exclusion between custom trust and skipping verification.
func assertS3TrustContract(
	t *testing.T,
	s3 *api.S3BackupConfig,
	key string,
	sc corev1.Container,
	volumes map[string]corev1.Volume,
) bool {
	t.Helper()
	if s3.SkipsTLSVerification() {
		require.Contains(t, sc.Args, "--s3-skip-tls-verify")
	} else {
		assertNotContainsFlag(t, sc.Args, "--s3-skip-tls-verify")
	}
	if s3 == nil || s3.CA == nil {
		assertNotContainsFlag(t, sc.Args, "--s3-ca-file")
		require.NotContains(t, volumes, PgBackRestS3CAVolumeName)
		return false
	}
	require.Contains(t, sc.Args, "--s3-ca-file="+api.S3CAFilePath)
	require.Contains(t, sc.VolumeMounts, corev1.VolumeMount{
		Name: PgBackRestS3CAVolumeName, MountPath: path.Dir(api.S3CAFilePath), ReadOnly: true,
	})
	projection := volumes[PgBackRestS3CAVolumeName].Projected
	require.NotNil(t, projection)
	require.Len(t, projection.Sources, 1)
	items := []corev1.KeyToPath{{Key: key, Path: path.Base(api.S3CAFilePath)}}
	source := projection.Sources[0]
	if s3.CA.Secret != nil {
		require.Equal(
			t,
			&corev1.SecretProjection{
				LocalObjectReference: corev1.LocalObjectReference{Name: "repo-ca"},
				Items:                items,
				Optional:             new(true),
			},
			source.Secret,
		)
		require.Nil(t, source.ConfigMap)
	} else {
		require.Equal(
			t,
			&corev1.ConfigMapProjection{
				LocalObjectReference: corev1.LocalObjectReference{Name: "repo-ca"},
				Items:                items,
				Optional:             new(true),
			},
			source.ConfigMap,
		)
		require.Nil(t, source.Secret)
	}
	return true
}

func TestWALSegmentBytes(t *testing.T) {
	for _, tc := range []struct {
		args string
		mib  int64
	}{
		{"", 16},
		{"--wal-segsize=64", 64},
		{"--wal-segsize 1", 1},
		{"--wal-segsize=1024", 1024},
		{"--wal-segsize=18446744073709551615", 16},
		{"--wal-segsize=3", 16},
	} {
		require.Equal(t, tc.mib<<20, walSegmentBytes(tc.args), tc.args)
	}
}
