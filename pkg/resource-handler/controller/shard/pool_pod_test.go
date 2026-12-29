package shard

import (
	"crypto/x509"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
)

func newTestShard() *multigresv1alpha1.Shard {
	return &multigresv1alpha1.Shard{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-shard",
			Namespace: "default",
			UID:       "test-uid",
			Labels:    map[string]string{"multigres.com/cluster": "test-cluster"},
		},
		Spec: multigresv1alpha1.ShardSpec{
			DatabaseName:   "postgres",
			TableGroupName: "default",
			ShardName:      "0-inf",
			PostgresPasswordSecretRef: multigresv1alpha1.PostgresPasswordSecretRef{
				Name: "multigres-admin-password",
				Key:  PostgresPasswordSecretKey,
			},
		},
	}
}

func newTestPoolSpec() multigresv1alpha1.PoolSpec {
	return multigresv1alpha1.PoolSpec{
		Type: "replica",
		Storage: multigresv1alpha1.StorageSpec{
			Size: "10Gi",
		},
	}
}

func testScheme() *runtime.Scheme {
	scheme := runtime.NewScheme()
	_ = multigresv1alpha1.AddToScheme(scheme)
	return scheme
}

func TestBuildPoolPod_BasicStructure(t *testing.T) {
	shard := newTestShard()
	pool := newTestPoolSpec()

	pod, err := BuildPoolPod(shard, "main", "z1", pool, 0, testScheme())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if pod.Namespace != "default" {
		t.Errorf("namespace = %q, want %q", pod.Namespace, "default")
	}

	// Verify owner reference
	if len(pod.OwnerReferences) != 1 {
		t.Fatalf("expected 1 owner reference, got %d", len(pod.OwnerReferences))
	}
	if pod.OwnerReferences[0].Name != "test-shard" {
		t.Errorf("owner name = %q, want %q", pod.OwnerReferences[0].Name, "test-shard")
	}
	if pod.OwnerReferences[0].Kind != "Shard" {
		t.Errorf("owner kind = %q, want %q", pod.OwnerReferences[0].Kind, "Shard")
	}

	// Verify labels
	expectedLabels := map[string]string{
		"app.kubernetes.io/instance":   "test-cluster",
		"app.kubernetes.io/component":  PoolComponentName,
		"app.kubernetes.io/managed-by": "multigres-operator",
		"multigres.com/cluster":        "test-cluster",
		"multigres.com/cell":           "z1",
		"multigres.com/pool":           "main",
		"multigres.com/shard":          "0-inf",
		"multigres.com/database":       "postgres",
		"multigres.com/tablegroup":     "default",
	}
	for k, want := range expectedLabels {
		if got := pod.Labels[k]; got != want {
			t.Errorf("label %q = %q, want %q", k, got, want)
		}
	}

	if got := pod.Annotations[metadata.AnnotationProjectRef]; got != "test-cluster" {
		t.Errorf("annotation %q = %q, want %q", metadata.AnnotationProjectRef, got, "test-cluster")
	}
	if len(pod.Spec.ReadinessGates) != 1 ||
		pod.Spec.ReadinessGates[0].ConditionType != PoolerDataReadyCondition {
		t.Errorf(
			"readiness gates = %#v, want %q",
			pod.Spec.ReadinessGates,
			PoolerDataReadyCondition,
		)
	}
}

func TestBuildPoolPod_ProjectRefAnnotation(t *testing.T) {
	tests := map[string]struct {
		annotations map[string]string
		want        string
	}{
		"falls back to cluster name": {
			want: "test-cluster",
		},
		"uses explicit project ref": {
			annotations: map[string]string{
				metadata.AnnotationProjectRef: "proj_123",
			},
			want: "proj_123",
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			shard := newTestShard()
			shard.Annotations = tc.annotations

			pod, err := BuildPoolPod(shard, "main", "z1", newTestPoolSpec(), 0, testScheme())
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if got := pod.Annotations[metadata.AnnotationProjectRef]; got != tc.want {
				t.Fatalf("annotation %q = %q, want %q", metadata.AnnotationProjectRef, got, tc.want)
			}
		})
	}
}

func TestBuildPoolPod_PrometheusScrapeAnnotations(t *testing.T) {
	pod, err := BuildPoolPod(newTestShard(), "main", "z1", newTestPoolSpec(), 0, testScheme())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	wantAnnotations := map[string]string{
		metadata.AnnotationPrometheusScrape: "true",
		metadata.AnnotationPrometheusPort:   "9187",
		metadata.AnnotationPrometheusPath:   "/metrics",
	}
	for key, want := range wantAnnotations {
		if got := pod.Annotations[key]; got != want {
			t.Fatalf("annotation %q = %q, want %q", key, got, want)
		}
	}
}

func TestBuildPoolPod_Containers(t *testing.T) {
	pod, err := BuildPoolPod(newTestShard(), "main", "z1", newTestPoolSpec(), 0, testScheme())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(pod.Spec.InitContainers) != 1 {
		t.Fatalf(
			"expected 1 init container (pgctld sidecar), got %d",
			len(pod.Spec.InitContainers),
		)
	}
	if pod.Spec.InitContainers[0].Name != "postgres" {
		t.Errorf(
			"init container name = %q, want %q",
			pod.Spec.InitContainers[0].Name,
			"postgres",
		)
	}

	if len(pod.Spec.Containers) != 2 {
		t.Fatalf(
			"expected 2 containers (multipooler + postgres-exporter), got %d",
			len(pod.Spec.Containers),
		)
	}
	if pod.Spec.Containers[0].Name != "multipooler" {
		t.Errorf("container name = %q, want %q", pod.Spec.Containers[0].Name, "multipooler")
	}
	if pod.Spec.Containers[1].Name != "postgres-exporter" {
		t.Errorf(
			"container name = %q, want %q",
			pod.Spec.Containers[1].Name,
			"postgres-exporter",
		)
	}
}

func TestBuildPoolPod_Volumes(t *testing.T) {
	pod, err := BuildPoolPod(newTestShard(), "main", "z1", newTestPoolSpec(), 0, testScheme())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	volumeNames := make(map[string]bool)
	for _, v := range pod.Spec.Volumes {
		volumeNames[v.Name] = true
	}

	required := []string{
		DataVolumeName,
		"backup-data",
		"socket-dir",
		PgHbaVolumeName,
		PostgresPasswordVolumeName,
	}
	for _, name := range required {
		if !volumeNames[name] {
			t.Errorf("missing required volume %q", name)
		}
	}

	// Verify data volume references PVC
	for _, v := range pod.Spec.Volumes {
		if v.Name == DataVolumeName {
			if v.PersistentVolumeClaim == nil {
				t.Fatal("data volume should reference a PVC")
			}
			pvcName := v.PersistentVolumeClaim.ClaimName
			if pvcName == "" {
				t.Error("data volume PVC claim name is empty")
			}
		}
	}
}

func TestBuildPoolPod_UsesShardWideBackupPVC(t *testing.T) {
	shard := newTestShard()
	shard.Spec.Backup = &multigresv1alpha1.BackupConfig{
		Type:       multigresv1alpha1.BackupTypeFilesystem,
		Filesystem: &multigresv1alpha1.FilesystemBackupConfig{},
	}

	pool := newTestPoolSpec()
	pool.Cells = []multigresv1alpha1.CellName{"zone-a", "zone-b"}
	podA, err := BuildPoolPod(shard, "main", "zone-a", pool, 0, testScheme())
	if err != nil {
		t.Fatalf("build zone-a pooler pod: %v", err)
	}
	podB, err := BuildPoolPod(shard, "main", "zone-b", pool, 0, testScheme())
	if err != nil {
		t.Fatalf("build zone-b pooler pod: %v", err)
	}

	backupClaim := func(pod *corev1.Pod) string {
		for _, volume := range pod.Spec.Volumes {
			if volume.Name == BackupVolumeName && volume.PersistentVolumeClaim != nil {
				return volume.PersistentVolumeClaim.ClaimName
			}
		}
		return ""
	}

	want := BuildSharedBackupPVCName(shard)
	if got := backupClaim(podA); got != want {
		t.Errorf("zone-a backup claim = %q, want %q", got, want)
	}
	if got := backupClaim(podB); got != want {
		t.Errorf("zone-b backup claim = %q, want %q", got, want)
	}
}

func TestBuildPoolPod_PostgresPasswordFile(t *testing.T) {
	pod, err := BuildPoolPod(newTestShard(), "main", "z1", newTestPoolSpec(), 0, testScheme())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	passwordVolume := findVolume(pod.Spec.Volumes, PostgresPasswordVolumeName)
	if passwordVolume == nil {
		t.Fatalf("missing postgres password volume %q", PostgresPasswordVolumeName)
	}
	if passwordVolume.Secret == nil {
		t.Fatal("postgres password volume should use Secret source")
	}
	if passwordVolume.Secret.SecretName != "multigres-admin-password" {
		t.Errorf(
			"postgres password SecretName = %q, want %q",
			passwordVolume.Secret.SecretName,
			"multigres-admin-password",
		)
	}
	if passwordVolume.Secret.DefaultMode == nil || *passwordVolume.Secret.DefaultMode != 0o444 {
		t.Errorf("postgres password defaultMode = %v, want 0444", passwordVolume.Secret.DefaultMode)
	}

	postgres := pod.Spec.InitContainers[0]
	multipooler := pod.Spec.Containers[0]
	for name, c := range map[string]corev1.Container{
		"postgres":    postgres,
		"multipooler": multipooler,
	} {
		t.Run(name, func(t *testing.T) {
			assertEnvVarValue(t, c.Env, "POSTGRES_PASSWORD_FILE", PostgresPasswordFilePath)
			assertNotContainsEnvVar(t, c.Env, "POSTGRES_PASSWORD")
			assertReadOnlyVolumeMount(
				t,
				c.VolumeMounts,
				PostgresPasswordVolumeName,
				PostgresPasswordMountPath,
			)
		})
	}

	exporter := pod.Spec.Containers[1]
	assertEnvVarValue(t, exporter.Env, "DATA_SOURCE_PASS_FILE", PostgresPasswordFilePath)
	assertNotContainsEnvVar(t, exporter.Env, "DATA_SOURCE_PASS")
	assertReadOnlyVolumeMount(
		t,
		exporter.VolumeMounts,
		PostgresPasswordVolumeName,
		PostgresPasswordMountPath,
	)
	assertNotContainsEnvVar(t, exporter.Env, "POSTGRES_PASSWORD")
	assertNotContainsEnvVar(t, exporter.Env, "POSTGRES_PASSWORD_FILE")
}

func TestBuildPoolPod_PostgresPasswordSecretRef(t *testing.T) {
	shard := newTestShard()
	shard.Spec.PostgresPasswordSecretRef = multigresv1alpha1.PostgresPasswordSecretRef{
		Name: "multigres-admin-password",
		Key:  "current",
	}

	pod, err := BuildPoolPod(shard, "main", "z1", newTestPoolSpec(), 0, testScheme())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	passwordVolume := findVolume(pod.Spec.Volumes, PostgresPasswordVolumeName)
	if passwordVolume == nil {
		t.Fatalf("missing postgres password volume %q", PostgresPasswordVolumeName)
	}
	if passwordVolume.Secret == nil {
		t.Fatal("postgres password volume should use Secret source")
	}
	if passwordVolume.Secret.SecretName != "multigres-admin-password" {
		t.Errorf(
			"postgres password SecretName = %q, want multigres-admin-password",
			passwordVolume.Secret.SecretName,
		)
	}
	if len(passwordVolume.Secret.Items) != 1 ||
		passwordVolume.Secret.Items[0].Key != "current" ||
		passwordVolume.Secret.Items[0].Path != PostgresPasswordSecretKey {
		t.Errorf(
			"postgres password Secret items = %+v, want key current projected to password",
			passwordVolume.Secret.Items,
		)
	}

	exporter := pod.Spec.Containers[1]
	assertEnvVarValue(t, exporter.Env, "DATA_SOURCE_PASS_FILE", PostgresPasswordFilePath)
	assertNotContainsEnvVar(t, exporter.Env, "DATA_SOURCE_PASS")
	assertReadOnlyVolumeMount(
		t,
		exporter.VolumeMounts,
		PostgresPasswordVolumeName,
		PostgresPasswordMountPath,
	)
}

func TestBuildPoolPod_PostgresInitSecretsRef(t *testing.T) {
	shard := newTestShard()
	shard.Spec.PostgresInitSecretsRef = &multigresv1alpha1.PostgresInitSecretsRef{
		Name: "multigres-init-secrets",
		Key:  "custom-key.json",
	}

	pod, err := BuildPoolPod(shard, "main", "z1", newTestPoolSpec(), 0, testScheme())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	initSecretsVolume := findVolume(pod.Spec.Volumes, PostgresInitSecretsVolumeName)
	if initSecretsVolume == nil {
		t.Fatalf("missing postgres init-secrets volume %q", PostgresInitSecretsVolumeName)
	}
	if initSecretsVolume.Secret == nil {
		t.Fatal("postgres init-secrets volume should use Secret source")
	}
	if initSecretsVolume.Secret.SecretName != "multigres-init-secrets" {
		t.Errorf(
			"postgres init-secrets SecretName = %q, want multigres-init-secrets",
			initSecretsVolume.Secret.SecretName,
		)
	}
	if len(initSecretsVolume.Secret.Items) != 1 ||
		initSecretsVolume.Secret.Items[0].Key != "custom-key.json" ||
		initSecretsVolume.Secret.Items[0].Path != PostgresInitSecretsFileName {
		t.Errorf(
			"postgres init-secrets Secret items = %+v, want key custom-key.json projected to %q",
			initSecretsVolume.Secret.Items,
			PostgresInitSecretsFileName,
		)
	}

	postgres := pod.Spec.InitContainers[0]
	assertEnvVarValue(t, postgres.Env, "POSTGRES_INIT_SECRETS_FILE", PostgresInitSecretsFilePath)
	assertReadOnlyVolumeMount(
		t,
		postgres.VolumeMounts,
		PostgresInitSecretsVolumeName,
		PostgresInitSecretsMountPath,
	)

	multipooler := pod.Spec.Containers[0]
	assertNotContainsEnvVar(t, multipooler.Env, "POSTGRES_INIT_SECRETS_FILE")
	assertNotContainsVolumeMount(t, multipooler.VolumeMounts, PostgresInitSecretsVolumeName)

	exporter := pod.Spec.Containers[1]
	assertNotContainsEnvVar(t, exporter.Env, "POSTGRES_INIT_SECRETS_FILE")
	assertNotContainsVolumeMount(t, exporter.VolumeMounts, PostgresInitSecretsVolumeName)
}

func TestBuildPoolPod_PostgresInitSecretsRef_Absent(t *testing.T) {
	pod, err := BuildPoolPod(newTestShard(), "main", "z1", newTestPoolSpec(), 0, testScheme())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if v := findVolume(pod.Spec.Volumes, PostgresInitSecretsVolumeName); v != nil {
		t.Errorf("expected no postgres init-secrets volume, got %+v", v)
	}
}

func TestComputeSpecHash_ChangesOnPostgresInitSecretsRef(t *testing.T) {
	pod, err := BuildPoolPod(newTestShard(), "main", "z1", newTestPoolSpec(), 0, testScheme())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	wantHash := ComputeSpecHash(pod)

	shardWithRef := newTestShard()
	shardWithRef.Spec.PostgresInitSecretsRef = &multigresv1alpha1.PostgresInitSecretsRef{
		Name: "multigres-init-secrets",
	}
	podWithRef, err := BuildPoolPod(shardWithRef, "main", "z1", newTestPoolSpec(), 0, testScheme())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if got := ComputeSpecHash(podWithRef); got == wantHash {
		t.Error("spec hash should differ when postgres init-secrets ref is set vs unset")
	}
}

func TestBuildPoolPod_SecurityContext(t *testing.T) {
	pod, err := BuildPoolPod(newTestShard(), "main", "z1", newTestPoolSpec(), 0, testScheme())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if pod.Spec.SecurityContext != nil {
		t.Errorf(
			"pod security context = %v, want nil when fsGroup is not configured",
			pod.Spec.SecurityContext,
		)
	}

	if pod.Spec.TerminationGracePeriodSeconds == nil ||
		*pod.Spec.TerminationGracePeriodSeconds != 30 {
		t.Errorf(
			"terminationGracePeriodSeconds = %v, want 30",
			pod.Spec.TerminationGracePeriodSeconds,
		)
	}
}

func TestBuildPoolPod_FSGroupDoesNotOverrideContainerRuntimeIdentity(t *testing.T) {
	t.Run("custom images get the default identity", func(t *testing.T) {
		shard := newTestShard()
		shard.Spec.Images.Postgres = "example/pgctld:custom"
		shard.Spec.Images.Multipooler = "example/multipooler:custom"
		pool := newTestPoolSpec()
		pool.FSGroup = ptr.To(int64(2000))

		pod, err := BuildPoolPod(shard, "main", "z1", pool, 0, testScheme())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		// Overriding the image must not drop the numeric identity. pgctld
		// declares USER postgres by name, so leaving RunAsUser unset pairs
		// RunAsNonRoot with a username the kubelet cannot resolve, and every
		// pod fails CreateContainerConfigError. An image that genuinely runs
		// as something else sets RunAsUser explicitly — see the case below.
		assertPoolPodFSGroup(t, pod, 2000)
		assertContainerIdentity(
			t,
			pod.Spec.InitContainers[0],
			ptr.To(DefaultPostgresUID),
			ptr.To(DefaultPostgresGID),
		)
		assertContainerIdentity(
			t,
			pod.Spec.Containers[0],
			ptr.To(DefaultMultipoolerUID),
			ptr.To(DefaultMultipoolerGID),
		)
		assertContainerIdentity(
			t,
			pod.Spec.Containers[1],
			ptr.To(DefaultPostgresExporterUID),
			ptr.To(DefaultPostgresExporterGID),
		)
	})

	t.Run("default pgctld identity is independent", func(t *testing.T) {
		pool := newTestPoolSpec()
		pool.FSGroup = ptr.To(int64(2000))

		pod, err := BuildPoolPod(newTestShard(), "main", "z1", pool, 0, testScheme())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		assertPoolPodFSGroup(t, pod, 2000)
		assertContainerIdentity(
			t,
			pod.Spec.InitContainers[0],
			ptr.To(DefaultPostgresUID),
			ptr.To(DefaultPostgresGID),
		)
		assertContainerIdentity(
			t,
			pod.Spec.Containers[0],
			ptr.To(DefaultMultipoolerUID),
			ptr.To(DefaultMultipoolerGID),
		)
		assertContainerIdentity(
			t,
			pod.Spec.Containers[1],
			ptr.To(DefaultPostgresExporterUID),
			ptr.To(DefaultPostgresExporterGID),
		)
	})

	t.Run("explicit identity is independent", func(t *testing.T) {
		shard := newTestShard()
		shard.Spec.Images.Postgres = "example/pgctld:named-user"
		shard.Spec.Images.Multipooler = "example/multipooler:named-user"
		pool := newTestPoolSpec()
		pool.FSGroup = ptr.To(int64(2000))
		pool.Postgres.RunAsUser = ptr.To(int64(1000))
		pool.Postgres.RunAsGroup = ptr.To(int64(1001))
		pool.Multipooler.RunAsUser = ptr.To(int64(1000))
		pool.Multipooler.RunAsGroup = ptr.To(int64(3001))

		pod, err := BuildPoolPod(shard, "main", "z1", pool, 0, testScheme())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		assertPoolPodFSGroup(t, pod, 2000)
		assertContainerIdentity(
			t,
			pod.Spec.InitContainers[0],
			ptr.To(int64(1000)),
			ptr.To(int64(1001)),
		)
		assertContainerIdentity(
			t,
			pod.Spec.Containers[0],
			ptr.To(int64(1000)),
			ptr.To(int64(3001)),
		)
		assertContainerIdentity(
			t,
			pod.Spec.Containers[1],
			ptr.To(DefaultPostgresExporterUID),
			ptr.To(DefaultPostgresExporterGID),
		)
	})

	t.Run("multipooler inherits explicit postgres UID when unset", func(t *testing.T) {
		shard := newTestShard()
		shard.Spec.Images.Postgres = "example/pgctld:named-user"
		pool := newTestPoolSpec()
		pool.FSGroup = ptr.To(int64(2000))
		pool.Postgres.RunAsUser = ptr.To(int64(1000))
		pool.Postgres.RunAsGroup = ptr.To(int64(1001))

		pod, err := BuildPoolPod(shard, "main", "z1", pool, 0, testScheme())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		assertPoolPodFSGroup(t, pod, 2000)
		assertContainerIdentity(
			t,
			pod.Spec.InitContainers[0],
			ptr.To(int64(1000)),
			ptr.To(int64(1001)),
		)
		assertContainerIdentity(
			t,
			pod.Spec.Containers[0],
			ptr.To(int64(1000)),
			ptr.To(DefaultMultipoolerGID),
		)
	})

	t.Run("rejects explicit multipooler UID without postgres UID", func(t *testing.T) {
		pool := newTestPoolSpec()
		pool.FSGroup = ptr.To(int64(2000))
		pool.Multipooler.RunAsUser = ptr.To(int64(1000))

		_, err := BuildPoolPod(newTestShard(), "main", "z1", pool, 0, testScheme())
		require.ErrorContains(t, err, "requires matching postgres runAsUser")
	})

	t.Run("rejects mismatched explicit shared data UIDs", func(t *testing.T) {
		pool := newTestPoolSpec()
		pool.FSGroup = ptr.To(int64(2000))
		pool.Postgres.RunAsUser = ptr.To(int64(999))
		pool.Multipooler.RunAsUser = ptr.To(int64(1000))

		_, err := BuildPoolPod(newTestShard(), "main", "z1", pool, 0, testScheme())
		require.ErrorContains(t, err, "must match because both access PGDATA")
	})
}

func TestBuildContainerSecurityContext(t *testing.T) {
	t.Run("image identity", func(t *testing.T) {
		sc := buildContainerSecurityContext(nil, nil)
		assert.True(t, *sc.RunAsNonRoot)
		assert.Nil(t, sc.RunAsUser)
		assert.Nil(t, sc.RunAsGroup)
	})

	t.Run("explicit identity", func(t *testing.T) {
		sc := buildContainerSecurityContext(ptr.To(int64(1000)), ptr.To(int64(1001)))
		assert.True(t, *sc.RunAsNonRoot)
		assert.Equal(t, int64(1000), *sc.RunAsUser)
		assert.Equal(t, int64(1001), *sc.RunAsGroup)
	})

	t.Run("non-root user with root group", func(t *testing.T) {
		sc := buildContainerSecurityContext(ptr.To(int64(1000)), ptr.To(int64(0)))
		assert.True(t, *sc.RunAsNonRoot)
		assert.Equal(t, int64(1000), *sc.RunAsUser)
		assert.Equal(t, int64(0), *sc.RunAsGroup)
	})
}

func assertPoolPodFSGroup(t *testing.T, pod *corev1.Pod, want int64) {
	t.Helper()
	if pod.Spec.SecurityContext == nil {
		t.Fatal("pod security context is nil")
	}
	if pod.Spec.SecurityContext.FSGroup == nil {
		t.Fatal("pod fsGroup is nil")
	}
	assert.Equal(t, want, *pod.Spec.SecurityContext.FSGroup)
	if assert.NotNil(t, pod.Spec.SecurityContext.FSGroupChangePolicy) {
		assert.Equal(
			t,
			corev1.FSGroupChangeOnRootMismatch,
			*pod.Spec.SecurityContext.FSGroupChangePolicy,
		)
	}
	assert.Nil(t, pod.Spec.SecurityContext.RunAsUser)
	assert.Nil(t, pod.Spec.SecurityContext.RunAsGroup)
}

func assertContainerIdentity(
	t *testing.T,
	container corev1.Container,
	wantUser *int64,
	wantGroup *int64,
) {
	t.Helper()
	if container.SecurityContext == nil {
		t.Fatalf("container %q security context is nil", container.Name)
	}
	assert.True(t, *container.SecurityContext.RunAsNonRoot)
	assert.Equal(t, wantUser, container.SecurityContext.RunAsUser, container.Name)
	assert.Equal(t, wantGroup, container.SecurityContext.RunAsGroup, container.Name)
}

func TestBuildPoolPod_SpecHash(t *testing.T) {
	pod, err := BuildPoolPod(newTestShard(), "main", "z1", newTestPoolSpec(), 0, testScheme())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	hash, ok := pod.Annotations[metadata.AnnotationSpecHash]
	if !ok {
		t.Fatal("spec-hash annotation missing")
	}
	if hash == "" {
		t.Error("spec-hash annotation is empty")
	}
	if len(hash) != 8 {
		t.Errorf("spec-hash length = %d, want 8 (FNV-1a 32-bit hex)", len(hash))
	}
}

func TestComputeSpecHash_ChangesOnPostgresPasswordFileSpec(t *testing.T) {
	pod, err := BuildPoolPod(newTestShard(), "main", "z1", newTestPoolSpec(), 0, testScheme())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	wantHash := ComputeSpecHash(pod)

	t.Run("volume", func(t *testing.T) {
		oldPod := pod.DeepCopy()
		oldPod.Spec.Volumes = removeVolume(oldPod.Spec.Volumes, PostgresPasswordVolumeName)
		if got := ComputeSpecHash(oldPod); got == wantHash {
			t.Error("spec hash should differ when postgres password volume is removed")
		}
	})

	t.Run("pgctld env", func(t *testing.T) {
		oldPod := pod.DeepCopy()
		useLegacyPasswordEnv(&oldPod.Spec.InitContainers[0])
		if got := ComputeSpecHash(oldPod); got == wantHash {
			t.Error("spec hash should differ when pgctld password env changes")
		}
	})

	t.Run("multipooler env", func(t *testing.T) {
		oldPod := pod.DeepCopy()
		useLegacyPasswordEnv(&oldPod.Spec.Containers[0])
		if got := ComputeSpecHash(oldPod); got == wantHash {
			t.Error("spec hash should differ when multipooler password env changes")
		}
	})

	t.Run("volume mount", func(t *testing.T) {
		oldPod := pod.DeepCopy()
		oldPod.Spec.Containers[0].VolumeMounts = removeVolumeMount(
			oldPod.Spec.Containers[0].VolumeMounts,
			PostgresPasswordVolumeName,
		)
		if got := ComputeSpecHash(oldPod); got == wantHash {
			t.Error("spec hash should differ when postgres password volume mount is removed")
		}
	})

	t.Run("volume mount read-only", func(t *testing.T) {
		changedPod := pod.DeepCopy()
		for i := range changedPod.Spec.Containers[0].VolumeMounts {
			if changedPod.Spec.Containers[0].VolumeMounts[i].Name == PostgresPasswordVolumeName {
				changedPod.Spec.Containers[0].VolumeMounts[i].ReadOnly = false
			}
		}
		if got := ComputeSpecHash(changedPod); got == wantHash {
			t.Error("spec hash should differ when postgres password volume mount readOnly changes")
		}
	})
}

func TestBuildPoolPod_NoFinalizers(t *testing.T) {
	pod, err := BuildPoolPod(newTestShard(), "main", "z1", newTestPoolSpec(), 0, testScheme())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(pod.Finalizers) != 0 {
		t.Errorf("finalizers = %v, want none", pod.Finalizers)
	}
}

func TestBuildPoolPod_Affinity(t *testing.T) {
	pool := newTestPoolSpec()
	pool.Affinity = &corev1.Affinity{
		NodeAffinity: &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
				NodeSelectorTerms: []corev1.NodeSelectorTerm{{
					MatchExpressions: []corev1.NodeSelectorRequirement{
						{
							Key:      "disk-type",
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"ssd"},
						},
					},
				}},
			},
		},
	}

	pod, err := BuildPoolPod(newTestShard(), "main", "z1", pool, 0, testScheme())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if pod.Spec.Affinity == nil || pod.Spec.Affinity.NodeAffinity == nil {
		t.Fatal("affinity not set on pod")
	}
}

func TestBuildPoolPod_Tolerations(t *testing.T) {
	pool := newTestPoolSpec()
	pool.Tolerations = []corev1.Toleration{
		{
			Key:      "dedicated",
			Operator: corev1.TolerationOpEqual,
			Value:    "database",
			Effect:   corev1.TaintEffectNoSchedule,
		},
	}

	pod, err := BuildPoolPod(newTestShard(), "main", "z1", pool, 0, testScheme())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(pod.Spec.Tolerations) != 1 {
		t.Fatalf("expected 1 toleration, got %d", len(pod.Spec.Tolerations))
	}
	if pod.Spec.Tolerations[0].Key != "dedicated" {
		t.Errorf("toleration key = %q, want %q", pod.Spec.Tolerations[0].Key, "dedicated")
	}
	if pod.Spec.Tolerations[0].Value != "database" {
		t.Errorf("toleration value = %q, want %q", pod.Spec.Tolerations[0].Value, "database")
	}
}

func TestComputeSpecHash_ChangesOnTolerations(t *testing.T) {
	pool1 := newTestPoolSpec()
	pod1, _ := BuildPoolPod(newTestShard(), "main", "z1", pool1, 0, testScheme())

	pool2 := newTestPoolSpec()
	pool2.Tolerations = []corev1.Toleration{
		{
			Key:      "dedicated",
			Operator: corev1.TolerationOpEqual,
			Value:    "database",
			Effect:   corev1.TaintEffectNoSchedule,
		},
	}
	pod2, _ := BuildPoolPod(newTestShard(), "main", "z1", pool2, 0, testScheme())

	hash1 := ComputeSpecHash(pod1)
	hash2 := ComputeSpecHash(pod2)

	if hash1 == hash2 {
		t.Error("spec hash should differ when tolerations change")
	}
}

func TestComputeSpecHash_ChangesOnFSGroup(t *testing.T) {
	pool1 := newTestPoolSpec()
	pod1, _ := BuildPoolPod(newTestShard(), "main", "z1", pool1, 0, testScheme())

	pool2 := newTestPoolSpec()
	pool2.FSGroup = ptr.To(int64(1234))
	pod2, _ := BuildPoolPod(newTestShard(), "main", "z1", pool2, 0, testScheme())

	hash1 := ComputeSpecHash(pod1)
	hash2 := ComputeSpecHash(pod2)

	if hash1 == hash2 {
		t.Error("spec hash should differ when fsGroup changes")
	}
}

func TestComputeSpecHash_ChangesOnRuntimeIdentity(t *testing.T) {
	pool1 := newTestPoolSpec()
	pool1.Postgres.RunAsUser = ptr.To(int64(1000))
	pool1.Multipooler.RunAsUser = ptr.To(int64(1000))
	pod1, err := BuildPoolPod(newTestShard(), "main", "z1", pool1, 0, testScheme())
	require.NoError(t, err)

	pool2 := newTestPoolSpec()
	pool2.Postgres.RunAsUser = ptr.To(int64(2000))
	pool2.Multipooler.RunAsUser = ptr.To(int64(2000))
	pod2, err := BuildPoolPod(newTestShard(), "main", "z1", pool2, 0, testScheme())
	require.NoError(t, err)

	assert.NotEqual(
		t,
		pod1.Annotations[metadata.AnnotationSpecHash],
		pod2.Annotations[metadata.AnnotationSpecHash],
	)
}

func TestBuildPoolPod_NodeSelector(t *testing.T) {
	shard := newTestShard()
	shard.Spec.CellTopologyLabels = map[multigresv1alpha1.CellName]map[string]string{
		"z1": {"topology.kubernetes.io/zone": "us-east-1a"},
	}

	pod, err := BuildPoolPod(shard, "main", "z1", newTestPoolSpec(), 0, testScheme())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if pod.Spec.NodeSelector == nil {
		t.Fatal("node selector is nil")
	}
	if pod.Spec.NodeSelector["topology.kubernetes.io/zone"] != "us-east-1a" {
		t.Errorf("node selector zone = %q, want %q",
			pod.Spec.NodeSelector["topology.kubernetes.io/zone"], "us-east-1a")
	}
}

func TestBuildPoolPod_Hostname(t *testing.T) {
	tests := map[string]struct {
		clusterName string
		namespace   string
		poolName    string
		cellName    string
		index       int
	}{
		"first replica":         {"test-cluster", "default", "main", "z1", 0},
		"another pool and cell": {"test-cluster", "tenant-a", "extra", "zone-b", 1},
		"truncated names and surge index": {
			strings.Repeat("cluster", 8), "tenant-b", "read-replicas", "us-east-1a", 10,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			shard := newTestShard()
			shard.Labels["multigres.com/cluster"] = tt.clusterName
			shard.Namespace = tt.namespace
			pool := newTestPoolSpec()
			pool.Cells = []multigresv1alpha1.CellName{multigresv1alpha1.CellName(tt.cellName)}
			shard.Spec.Pools = map[multigresv1alpha1.PoolName]multigresv1alpha1.PoolSpec{
				multigresv1alpha1.PoolName(tt.poolName): pool,
			}
			pod, err := BuildPoolPod(shard, tt.poolName, tt.cellName, pool, tt.index, testScheme())
			require.NoError(t, err)
			svc, err := BuildPoolHeadlessService(
				shard,
				tt.poolName,
				tt.cellName,
				pool,
				testScheme(),
			)
			require.NoError(t, err)

			assert.Equal(t, pod.Name, pod.Spec.Hostname)
			assert.Equal(t, svc.Name, pod.Spec.Subdomain)
			assert.True(t, svc.Spec.PublishNotReadyAddresses)
			for key, value := range svc.Spec.Selector {
				assert.Equal(t, value, pod.Labels[key], "headless service must select the pod")
			}
			hostname := fmt.Sprintf("%s.%s.%s.svc.cluster.local", pod.Name, svc.Name, tt.namespace)
			var hostnameArgs []string
			for _, container := range pod.Spec.Containers {
				for _, arg := range container.Args {
					if strings.HasPrefix(arg, "--hostname=") {
						assert.Equal(t, "multipooler", container.Name)
						hostnameArgs = append(hostnameArgs, arg)
					}
				}
			}
			assert.Equal(t, []string{"--hostname=" + hostname}, hostnameArgs)
			cert := &x509.Certificate{DNSNames: pgBackRestPoolDNSNames(shard)}
			assert.NoError(
				t,
				cert.VerifyHostname(hostname),
				"advertised address must match backup TLS SANs",
			)

			// Existing pods without the explicit address must enter the normal drift rollout.
			legacyPod := pod.DeepCopy()
			for i := range legacyPod.Spec.Containers {
				legacyPod.Spec.Containers[i].Args = slices.DeleteFunc(
					legacyPod.Spec.Containers[i].Args,
					func(arg string) bool { return strings.HasPrefix(arg, "--hostname=") },
				)
			}
			assert.Equal(t, ComputeSpecHash(pod), pod.Annotations[metadata.AnnotationSpecHash])
			assert.NotEqual(
				t,
				ComputeSpecHash(legacyPod),
				pod.Annotations[metadata.AnnotationSpecHash],
			)
		})
	}
}

func TestBuildPoolPod_ServiceAccountName(t *testing.T) {
	t.Run("set when S3 serviceAccountName configured", func(t *testing.T) {
		shard := newTestShard()
		shard.Spec.Backup = &multigresv1alpha1.BackupConfig{
			Type: multigresv1alpha1.BackupTypeS3,
			S3: &multigresv1alpha1.S3BackupConfig{
				Bucket:             "my-bucket",
				Region:             "us-east-1",
				ServiceAccountName: "multigres-backup",
			},
		}
		pod, err := BuildPoolPod(shard, "main", "z1", newTestPoolSpec(), 0, testScheme())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if pod.Spec.ServiceAccountName != "multigres-backup" {
			t.Errorf(
				"ServiceAccountName = %q, want %q",
				pod.Spec.ServiceAccountName,
				"multigres-backup",
			)
		}
	})

	t.Run("empty when no backup config", func(t *testing.T) {
		pod, err := BuildPoolPod(newTestShard(), "main", "z1", newTestPoolSpec(), 0, testScheme())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if pod.Spec.ServiceAccountName != "" {
			t.Errorf("ServiceAccountName = %q, want empty", pod.Spec.ServiceAccountName)
		}
	})

	t.Run("empty when S3 has no serviceAccountName", func(t *testing.T) {
		shard := newTestShard()
		shard.Spec.Backup = &multigresv1alpha1.BackupConfig{
			Type: multigresv1alpha1.BackupTypeS3,
			S3: &multigresv1alpha1.S3BackupConfig{
				Bucket: "my-bucket",
				Region: "us-east-1",
			},
		}
		pod, err := BuildPoolPod(shard, "main", "z1", newTestPoolSpec(), 0, testScheme())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if pod.Spec.ServiceAccountName != "" {
			t.Errorf("ServiceAccountName = %q, want empty", pod.Spec.ServiceAccountName)
		}
	})

	t.Run("empty when backup is filesystem type", func(t *testing.T) {
		shard := newTestShard()
		shard.Spec.Backup = &multigresv1alpha1.BackupConfig{
			Type: multigresv1alpha1.BackupTypeFilesystem,
		}
		pod, err := BuildPoolPod(shard, "main", "z1", newTestPoolSpec(), 0, testScheme())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if pod.Spec.ServiceAccountName != "" {
			t.Errorf("ServiceAccountName = %q, want empty", pod.Spec.ServiceAccountName)
		}
	})
}

func TestComputeSpecHash_ChangesOnServiceAccountName(t *testing.T) {
	shard := newTestShard()
	pod1, _ := BuildPoolPod(shard, "main", "z1", newTestPoolSpec(), 0, testScheme())

	shardWithSA := newTestShard()
	shardWithSA.Spec.Backup = &multigresv1alpha1.BackupConfig{
		Type: multigresv1alpha1.BackupTypeS3,
		S3: &multigresv1alpha1.S3BackupConfig{
			Bucket:             "my-bucket",
			Region:             "us-east-1",
			ServiceAccountName: "multigres-backup",
		},
	}
	pod2, _ := BuildPoolPod(shardWithSA, "main", "z1", newTestPoolSpec(), 0, testScheme())

	hash1 := ComputeSpecHash(pod1)
	hash2 := ComputeSpecHash(pod2)

	if hash1 == hash2 {
		t.Error("spec hash should differ when ServiceAccountName is added")
	}
}

func TestComputeSpecHash_Deterministic(t *testing.T) {
	pod1, _ := BuildPoolPod(newTestShard(), "main", "z1", newTestPoolSpec(), 0, testScheme())
	pod2, _ := BuildPoolPod(newTestShard(), "main", "z1", newTestPoolSpec(), 0, testScheme())

	hash1 := ComputeSpecHash(pod1)
	hash2 := ComputeSpecHash(pod2)

	if hash1 != hash2 {
		t.Errorf("spec hash not deterministic: %q != %q", hash1, hash2)
	}
}

func TestPodNeedsUpdateForImagePullSettings(t *testing.T) {
	shard, pool, scheme := newTestShard(), newTestPoolSpec(), testScheme()
	shard.Spec.Images.ImagePullPolicy = corev1.PullIfNotPresent
	shard.Spec.Images.ImagePullSecrets = []corev1.LocalObjectReference{
		{Name: "first"},
		{Name: "second"},
	}
	existing, err := BuildPoolPod(shard, "main", "z1", pool, 0, scheme)
	require.NoError(t, err)

	needsUpdate := func(desired *multigresv1alpha1.Shard) bool {
		return podNeedsUpdate(existing, desired, "main", "z1", pool, 0, scheme)
	}
	require.False(t, needsUpdate(shard))
	for name, change := range map[string]func(*multigresv1alpha1.ShardImages){
		"policy only": func(images *multigresv1alpha1.ShardImages) {
			images.ImagePullPolicy = corev1.PullAlways
		},
		"replace second secret": func(images *multigresv1alpha1.ShardImages) {
			images.ImagePullSecrets[1].Name = "replacement"
		},
		"remove secrets": func(images *multigresv1alpha1.ShardImages) {
			images.ImagePullSecrets = nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			desired := shard.DeepCopy()
			change(&desired.Spec.Images)
			require.True(t, needsUpdate(desired))
		})
	}
}

func TestComputeSpecHashImagePullPolicy(t *testing.T) {
	// Older operators omitted the policy. Only a change to the effective
	// policy should roll existing pods on upgrade.
	digest := "@sha256:" + strings.Repeat("a", 64)
	for _, tc := range []struct {
		image    string
		implicit corev1.PullPolicy
	}{
		{"registry:5000/pooler:v1", corev1.PullIfNotPresent},
		{"pooler" + digest, corev1.PullIfNotPresent},
		{"pooler:latest" + digest, corev1.PullAlways},
		{"registry:5000/pooler", corev1.PullAlways},
		{"pooler:latest", corev1.PullAlways},
	} {
		t.Run(tc.image, func(t *testing.T) {
			pod := &corev1.Pod{Spec: corev1.PodSpec{
				InitContainers: []corev1.Container{{Name: "postgres", Image: tc.image}},
				Containers:     []corev1.Container{{Name: "multipooler", Image: tc.image}},
			}}
			legacy := ComputeSpecHash(pod)
			policies := []corev1.PullPolicy{
				corev1.PullAlways,
				corev1.PullIfNotPresent,
				corev1.PullNever,
			}
			for _, c := range []*corev1.Container{&pod.Spec.InitContainers[0], &pod.Spec.Containers[0]} {
				for _, policy := range policies {
					c.ImagePullPolicy = policy
					got := ComputeSpecHash(pod)
					if policy == tc.implicit {
						assert.Equal(t, legacy, got, "%s with %s", c.Name, policy)
					} else {
						assert.NotEqual(t, legacy, got, "%s with %s", c.Name, policy)
					}
				}
				c.ImagePullPolicy = ""
			}
		})
	}
}

func TestPodNeedsUpdateWhenReadinessProtectionsChange(t *testing.T) {
	shard := newTestShard()
	pool := newTestPoolSpec()
	desired, err := BuildPoolPod(shard, "main", "z1", pool, 0, testScheme())
	require.NoError(t, err)

	legacy := desired.DeepCopy()
	legacy.Spec.ReadinessGates = nil
	for i := range legacy.Spec.InitContainers {
		legacy.Spec.InitContainers[i].ReadinessProbe = nil
	}
	for i := range legacy.Spec.Containers {
		legacy.Spec.Containers[i].ReadinessProbe = nil
	}
	legacy.Annotations[metadata.AnnotationSpecHash] = ComputeSpecHash(legacy)

	if !podNeedsUpdate(legacy, shard, "main", "z1", pool, 0, testScheme()) {
		t.Fatal("pod without the current readiness gates and probes must be replaced")
	}
}

func TestComputeSpecHashIncludesReadinessGatesAndProbes(t *testing.T) {
	desired, err := BuildPoolPod(
		newTestShard(),
		"main",
		"z1",
		newTestPoolSpec(),
		0,
		testScheme(),
	)
	require.NoError(t, err)
	wantHash := ComputeSpecHash(desired)

	tests := map[string]func(*corev1.Pod){
		"readiness gate": func(pod *corev1.Pod) {
			pod.Spec.ReadinessGates = nil
		},
		"startup probe": func(pod *corev1.Pod) {
			pod.Spec.Containers[0].StartupProbe = nil
		},
		"liveness probe": func(pod *corev1.Pod) {
			pod.Spec.Containers[0].LivenessProbe = nil
		},
		"readiness probe": func(pod *corev1.Pod) {
			pod.Spec.Containers[0].ReadinessProbe = nil
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			changed := desired.DeepCopy()
			mutate(changed)
			if got := ComputeSpecHash(changed); got == wantHash {
				t.Fatalf("spec hash did not change when %s changed", name)
			}
		})
	}
}

func TestComputeSpecHash_ChangesOnDrift(t *testing.T) {
	pool := newTestPoolSpec()
	pod1, _ := BuildPoolPod(newTestShard(), "main", "z1", pool, 0, testScheme())

	// Build a second pod with different affinity (changes operator-managed fields)
	pool2 := newTestPoolSpec()
	pool2.Affinity = &corev1.Affinity{
		NodeAffinity: &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
				NodeSelectorTerms: []corev1.NodeSelectorTerm{{
					MatchExpressions: []corev1.NodeSelectorRequirement{
						{
							Key:      "disk-type",
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"ssd"},
						},
					},
				}},
			},
		},
	}
	pod2, _ := BuildPoolPod(newTestShard(), "main", "z1", pool2, 0, testScheme())

	hash1 := ComputeSpecHash(pod1)
	hash2 := ComputeSpecHash(pod2)

	if hash1 == hash2 {
		t.Error("spec hash should differ when affinity changes")
	}
}

func TestComputeSpecHash_ChangesOnValueFromDrift(t *testing.T) {
	pod1, _ := BuildPoolPod(newTestShard(), "main", "z1", newTestPoolSpec(), 0, testScheme())
	pod1.Spec.Containers[0].Env = append(pod1.Spec.Containers[0].Env, corev1.EnvVar{
		Name: "TEST_ENV",
		ValueFrom: &corev1.EnvVarSource{
			SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: "secret1"},
				Key:                  "key1",
			},
		},
	})

	pod2, _ := BuildPoolPod(newTestShard(), "main", "z1", newTestPoolSpec(), 0, testScheme())
	pod2.Spec.Containers[0].Env = append(pod2.Spec.Containers[0].Env, corev1.EnvVar{
		Name: "TEST_ENV",
		ValueFrom: &corev1.EnvVarSource{
			SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: "secret2"},
				Key:                  "key1",
			},
		},
	})

	hash1 := ComputeSpecHash(pod1)
	hash2 := ComputeSpecHash(pod2)

	if hash1 == hash2 {
		t.Error("spec hash should differ when ValueFrom secret name changes")
	}
}

func TestComputeSpecHash_ChangesOnEnvFromDrift(t *testing.T) {
	pod1, _ := BuildPoolPod(newTestShard(), "main", "z1", newTestPoolSpec(), 0, testScheme())
	pod1.Spec.Containers[0].EnvFrom = append(pod1.Spec.Containers[0].EnvFrom, corev1.EnvFromSource{
		ConfigMapRef: &corev1.ConfigMapEnvSource{
			LocalObjectReference: corev1.LocalObjectReference{Name: "config1"},
		},
	})

	pod2, _ := BuildPoolPod(newTestShard(), "main", "z1", newTestPoolSpec(), 0, testScheme())
	pod2.Spec.Containers[0].EnvFrom = append(pod2.Spec.Containers[0].EnvFrom, corev1.EnvFromSource{
		ConfigMapRef: &corev1.ConfigMapEnvSource{
			LocalObjectReference: corev1.LocalObjectReference{Name: "config2"},
		},
	})

	hash1 := ComputeSpecHash(pod1)
	hash2 := ComputeSpecHash(pod2)

	if hash1 == hash2 {
		t.Error("spec hash should differ when EnvFrom config map name changes")
	}
}

func TestBuildPoolPodName_Truncation(t *testing.T) {
	shard := newTestShard()
	shard.Labels["multigres.com/cluster"] = "very-long-cluster-name-for-testing"
	shard.Spec.DatabaseName = "long-database-name"
	shard.Spec.TableGroupName = "long-tablegroup"
	shard.Spec.ShardName = "long-shard"

	name := BuildPoolPodName(shard, "main-pool", "us-east-1a", 99)

	if len(name) > 63 {
		t.Errorf("pod name %q exceeds 63 chars (len=%d)", name, len(name))
	}
	if !strings.HasSuffix(name, "-99") {
		t.Errorf("pod name %q should end with -99", name)
	}
}

func TestBuildPoolPodName_ShortName(t *testing.T) {
	name := BuildPoolPodName(newTestShard(), "main", "z1", 0)

	if len(name) > 63 {
		t.Errorf("pod name %q exceeds 63 chars (len=%d)", name, len(name))
	}
	if !strings.HasSuffix(name, "-0") {
		t.Errorf("pod name %q should end with -0", name)
	}
	// Pod name should contain meaningful parts
	if !strings.Contains(name, "pool") {
		t.Errorf("pod name %q should contain 'pool'", name)
	}
}

func TestComputeSpecHash_ChangesOnPostgresConfigHash(t *testing.T) {
	shard1 := newTestShard()
	pod1, _ := BuildPoolPod(shard1, "main", "z1", newTestPoolSpec(), 0, testScheme())

	shard2 := newTestShard()
	shard2.Annotations = map[string]string{
		metadata.AnnotationPostgresConfigHash: "abc123",
	}
	pod2, _ := BuildPoolPod(shard2, "main", "z1", newTestPoolSpec(), 0, testScheme())

	hash1 := ComputeSpecHash(pod1)
	hash2 := ComputeSpecHash(pod2)
	if hash1 == hash2 {
		t.Error("spec hash should differ when postgres config hash annotation is added")
	}
}

func TestComputeSpecHash_ChangesOnDifferentPostgresConfigHash(t *testing.T) {
	shard1 := newTestShard()
	shard1.Annotations = map[string]string{
		metadata.AnnotationPostgresConfigHash: "hash-v1",
	}
	pod1, _ := BuildPoolPod(shard1, "main", "z1", newTestPoolSpec(), 0, testScheme())

	shard2 := newTestShard()
	shard2.Annotations = map[string]string{
		metadata.AnnotationPostgresConfigHash: "hash-v2",
	}
	pod2, _ := BuildPoolPod(shard2, "main", "z1", newTestPoolSpec(), 0, testScheme())

	hash1 := ComputeSpecHash(pod1)
	hash2 := ComputeSpecHash(pod2)
	if hash1 == hash2 {
		t.Error("spec hash should differ when postgres config hash value changes")
	}
}

func TestBuildPoolPod_PropagatesPostgresConfigHash(t *testing.T) {
	shard := newTestShard()
	shard.Annotations = map[string]string{
		metadata.AnnotationPostgresConfigHash: "deadbeef",
	}

	pod, err := BuildPoolPod(shard, "main", "z1", newTestPoolSpec(), 0, testScheme())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	got := pod.Annotations[metadata.AnnotationPostgresConfigHash]
	if got != "deadbeef" {
		t.Errorf("postgres config hash annotation = %q, want %q", got, "deadbeef")
	}
}

func TestBuildPoolPod_OmitsPostgresConfigHashWhenAbsent(t *testing.T) {
	pod, err := BuildPoolPod(newTestShard(), "main", "z1", newTestPoolSpec(), 0, testScheme())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if _, ok := pod.Annotations[metadata.AnnotationPostgresConfigHash]; ok {
		t.Error("postgres config hash annotation should not be present when shard has none")
	}
}

func findVolume(volumes []corev1.Volume, name string) *corev1.Volume {
	for i := range volumes {
		if volumes[i].Name == name {
			return &volumes[i]
		}
	}
	return nil
}

func removeVolume(volumes []corev1.Volume, name string) []corev1.Volume {
	filtered := make([]corev1.Volume, 0, len(volumes))
	for _, v := range volumes {
		if v.Name != name {
			filtered = append(filtered, v)
		}
	}
	return filtered
}

func removeVolumeMount(mounts []corev1.VolumeMount, name string) []corev1.VolumeMount {
	filtered := make([]corev1.VolumeMount, 0, len(mounts))
	for _, m := range mounts {
		if m.Name != name {
			filtered = append(filtered, m)
		}
	}
	return filtered
}

func useLegacyPasswordEnv(container *corev1.Container) {
	for i, e := range container.Env {
		if e.Name == "POSTGRES_PASSWORD_FILE" {
			container.Env[i] = oldPostgresPasswordEnvVar()
			return
		}
	}
}

func oldPostgresPasswordEnvVar() corev1.EnvVar {
	return corev1.EnvVar{
		Name: "POSTGRES_PASSWORD",
		ValueFrom: &corev1.EnvVarSource{
			SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{
					Name: "multigres-admin-password",
				},
				Key: PostgresPasswordSecretKey,
			},
		},
	}
}
