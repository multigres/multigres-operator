package shard

import (
	"fmt"
	"hash"
	"path"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/ptr"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/images"
)

const (
	// PgBackRestSidecarContainerName is the native sidecar that alone holds
	// backup credentials, certificates and the cipher key.
	PgBackRestSidecarContainerName = "pgbackrest"

	// PgBackRestSidecarBinary is where the multigres image installs pgbackrestd.
	PgBackRestSidecarBinary = "/multigres/bin/pgbackrestd"

	// PgBackRestWALVolumeName carries the WAL socket between postgres and the
	// sidecar. Multipooler has no mount for it.
	PgBackRestWALVolumeName = "pgbackrest-wal"

	// PgBackRestWALMountPath is where the WAL socket directory is mounted.
	PgBackRestWALMountPath = "/run/pgbackrest-wal"

	// PgBackRestWALSocketPath is the WAL API socket.
	PgBackRestWALSocketPath = PgBackRestWALMountPath + "/wal.sock"

	// PgBackRestControlVolumeName carries the control socket between
	// multipooler and the sidecar. Postgres has no mount for it.
	PgBackRestControlVolumeName = "pgbackrest-control"

	// PgBackRestControlMountPath is where the control socket directory is mounted.
	PgBackRestControlMountPath = "/run/pgbackrest-control"

	// PgBackRestControlSocketPath is the control API socket.
	PgBackRestControlSocketPath = PgBackRestControlMountPath + "/control.sock"

	// PgBackRestStateVolumeName is the sidecar's private scratch space.
	PgBackRestStateVolumeName = "pgbackrest-state"

	// PgBackRestStateMountPath is the sidecar's private state directory.
	PgBackRestStateMountPath = "/var/lib/pgbackrestd"

	// PgBackRestS3VolumeName is the Secret volume holding static S3 credentials.
	PgBackRestS3VolumeName = "pgbackrest-s3"

	// PgBackRestS3CAVolumeName holds the configured S3 endpoint CA bundle.
	PgBackRestS3CAVolumeName = "pgbackrest-s3-ca"

	// PgBackRestS3MountPath is where the static S3 credentials Secret is mounted.
	//nolint:gosec // Mount path only; the credentials come from a Kubernetes Secret.
	PgBackRestS3MountPath = "/secrets/pgbackrest-s3"

	// SkipContainersAnnotation names the containers the EKS pod identity
	// webhook must not inject AWS credentials into.
	SkipContainersAnnotation = "eks.amazonaws.com/skip-containers"

	defaultWALSegmentBytes int64 = 16 << 20
	stateFloorBytes        int64 = 256 << 20
	walSegsizeFlag               = "--wal-segsize"
)

// sidecarLocation uses the stored backup config on legacy Shards until the
// parent propagates the topology location. Without either, use filesystem /backups.
func sidecarLocation(shard *multigresv1alpha1.Shard) *multigresv1alpha1.BackupConfig {
	if loc := shard.Spec.SidecarBackupLocation; loc != nil {
		return loc
	}
	if loc := shard.Spec.Backup; loc != nil {
		return loc
	}
	return &multigresv1alpha1.BackupConfig{
		Type:       multigresv1alpha1.BackupTypeFilesystem,
		Filesystem: &multigresv1alpha1.FilesystemBackupConfig{Path: BackupMountPath},
	}
}

func sidecarS3(loc *multigresv1alpha1.BackupConfig) *multigresv1alpha1.S3BackupConfig {
	if loc == nil || loc.Type != multigresv1alpha1.BackupTypeS3 {
		return nil
	}
	return loc.S3
}

// The repository backend comes from topology, but its credentials are resolved
// per shard. Do not inject S3 credentials into a filesystem backup pod.
func sidecarS3Credentials(shard *multigresv1alpha1.Shard) (secret, serviceAccount string) {
	if sidecarLocation(shard).Type == multigresv1alpha1.BackupTypeS3 {
		if s3 := sidecarS3(shard.Spec.Backup); s3 != nil {
			return s3.CredentialsSecret, s3.ServiceAccountName
		}
	}
	return "", ""
}

// sidecarTLSSecretName returns the resolved shard's peer TLS Secret. The
// repository's S3 CA is independent and follows its location.
func sidecarTLSSecretName(shard *multigresv1alpha1.Shard) string {
	if backup := shard.Spec.Backup; backup != nil && backup.PgBackRestTLS != nil {
		return backup.PgBackRestTLS.SecretName
	}
	return ""
}

func sidecarEncryption(shard *multigresv1alpha1.Shard) *multigresv1alpha1.BackupEncryptionConfig {
	if shard.Spec.Backup != nil {
		return shard.Spec.Backup.Encryption
	}
	return nil
}

func sidecarFilesystemPath(loc *multigresv1alpha1.BackupConfig) string {
	if loc.Filesystem != nil && loc.Filesystem.Path != "" {
		return loc.Filesystem.Path
	}
	return BackupMountPath
}

// pgbackrestStateSizeLimit sizes the sidecar's emptyDir. It must hold the
// archive-get prefetch queue (at least 256MiB or two segments), two segments
// in flight for archive-push, and fixed headroom for config, locks and logs.
func pgbackrestStateSizeLimit(shard *multigresv1alpha1.Shard) resource.Quantity {
	seg := walSegmentBytes(string(shard.Spec.InitdbArgs))
	queue := max(stateFloorBytes, 2*seg)
	return *resource.NewQuantity(queue+2*seg+stateFloorBytes, resource.BinarySI)
}

// walSegmentBytes reads --wal-segsize=<MB> (or "--wal-segsize <MB>") from an
// initdb argument string, falling back to postgres's 16MiB default for an
// absent or invalid value. Repeated options follow initdb: the last wins.
func walSegmentBytes(initdbArgs string) int64 {
	fields := strings.Fields(initdbArgs)
	seg := defaultWALSegmentBytes
	for i, f := range fields {
		var val string
		switch {
		case strings.HasPrefix(f, walSegsizeFlag+"="):
			val = strings.TrimPrefix(f, walSegsizeFlag+"=")
		case f == walSegsizeFlag && i+1 < len(fields):
			val = fields[i+1]
		default:
			continue
		}
		if mb, err := strconv.ParseInt(
			val,
			10,
			64,
		); err == nil && mb > 0 && mb <= 1024 &&
			mb&(mb-1) == 0 {
			seg = mb << 20
		}
	}
	return seg
}

func buildPgBackRestSidecar(
	shard *multigresv1alpha1.Shard,
	pool multigresv1alpha1.PoolSpec,
) corev1.Container {
	loc := sidecarLocation(shard)

	args := []string{
		"--data-volume=" + DataMountPath,
		"--pgdata=" + PgDataPath,
		"--pg-socket-dir=" + PostgresSocketDir,
		"--wal-socket=" + PgBackRestWALSocketPath,
		"--control-socket=" + PgBackRestControlSocketPath,
		"--state-dir=" + PgBackRestStateMountPath,
		"--pg-user=" + postgresSuperuserOrDefault(shard.Spec.PostgresSuperuser),
		"--pg-password-file=" + PostgresPasswordFilePath,
		"--location-type=" + string(loc.Type),
		"--wal-segment-size-bytes=" + strconv.FormatInt(
			walSegmentBytes(string(shard.Spec.InitdbArgs)),
			10,
		),
	}
	args = append(args, shardScopeArgs(shard)...)

	volumeMounts := []corev1.VolumeMount{
		{Name: DataVolumeName, MountPath: DataMountPath},
		postgresPasswordVolumeMount(),
		pgbackrestWALSocketMount(),
		pgbackrestControlSocketMount(),
		{Name: PgBackRestStateVolumeName, MountPath: PgBackRestStateMountPath},
	}

	if s3 := sidecarS3(loc); s3 != nil {
		args = append(args, "--s3-bucket="+s3.Bucket)
		if s3.Region != "" {
			args = append(args, "--s3-region="+s3.Region)
		}
		if s3.Endpoint != "" {
			args = append(args, "--s3-endpoint="+s3.Endpoint)
		}
		// The same value topology records for this location: multipooler
		// compares the two and refuses a sidecar that serves another prefix.
		if prefix := s3.KeyPrefix; prefix != "" && prefix != "/" {
			args = append(args, "--s3-key-prefix="+prefix)
		}
		secret, serviceAccount := sidecarS3Credentials(shard)
		if secret != "" {
			args = append(args,
				"--s3-cred-source=static",
				"--s3-static-key-dir="+PgBackRestS3MountPath,
			)
			volumeMounts = append(volumeMounts, corev1.VolumeMount{
				Name:      PgBackRestS3VolumeName,
				MountPath: PgBackRestS3MountPath,
				ReadOnly:  true,
			})
		} else if serviceAccount != "" {
			args = append(args, "--s3-cred-source=web-identity")
		} else {
			args = append(args, "--s3-cred-source=auto")
		}
		// Match topology's TLS verification choice in the sidecar fingerprint.
		switch {
		case s3.SkipsTLSVerification():
			args = append(args, "--s3-skip-tls-verify")
		case s3.CA != nil:
			args = append(args, "--s3-ca-file="+multigresv1alpha1.S3CAFilePath)
			volumeMounts = append(volumeMounts, corev1.VolumeMount{
				Name:      PgBackRestS3CAVolumeName,
				MountPath: path.Dir(multigresv1alpha1.S3CAFilePath),
				ReadOnly:  true,
			})
		}
	} else {
		repoPath := sidecarFilesystemPath(loc)
		args = append(args, "--fs-repo-path="+repoPath)
		volumeMounts = append(
			volumeMounts,
			corev1.VolumeMount{Name: BackupVolumeName, MountPath: BackupMountPath},
		)
	}

	// Cert and cipher material are private to the sidecar.
	args = append(args, "--tls-cert-dir="+PgBackRestCertMountPath)
	volumeMounts = append(volumeMounts, corev1.VolumeMount{
		Name:      PgBackRestCertVolumeName,
		MountPath: PgBackRestCertMountPath,
		ReadOnly:  true,
	})
	if sidecarEncryption(shard) != nil {
		args = append(args, "--cipher-key-file="+PgBackRestCipherKeyFilePath)
		volumeMounts = append(volumeMounts, corev1.VolumeMount{
			Name:      PgBackRestCipherKeyVolumeName,
			MountPath: PgBackRestCipherKeyMountPath,
			ReadOnly:  true,
		})
	}

	if _, otelMount := multigresv1alpha1.BuildOTELSamplingVolume(
		shard.Spec.Observability,
	); otelMount != nil {
		volumeMounts = append(volumeMounts, *otelMount)
	}

	uid, gid := effectivePgctldIdentity(pool.Postgres)
	// A stored Shard may not have received the derived image from its parent yet.
	resolved := multigresv1alpha1.ClusterImages{
		Multipooler: shard.Spec.Images.Multipooler,
		PgBackRestd: shard.Spec.Images.PgBackRestd,
	}
	images.DerivePgBackRestd(&resolved)

	return corev1.Container{
		Name:  PgBackRestSidecarContainerName,
		Image: string(resolved.PgBackRestd),
		// Run directly as PID 1 so signals reach the daemon.
		Command:       []string{PgBackRestSidecarBinary, "serve"},
		Args:          args,
		Env:           buildRuntimeOTELEnvVars(shard, "pgbackrestd"),
		RestartPolicy: &sidecarRestartPolicy,
		Ports: []corev1.ContainerPort{
			{Name: "pgbackrest", ContainerPort: PgBackRestPort, Protocol: corev1.ProtocolTCP},
		},
		SecurityContext: buildContainerSecurityContext(uid, gid),
		VolumeMounts:    volumeMounts,
		Resources:       *pool.PgBackRestResources.DeepCopy(),
		StartupProbe: &corev1.Probe{
			ProbeHandler:     healthProbeHandler(),
			PeriodSeconds:    5,
			TimeoutSeconds:   5,
			FailureThreshold: 60,
		},
	}
}

func healthProbeHandler() corev1.ProbeHandler {
	return corev1.ProbeHandler{
		Exec: &corev1.ExecAction{Command: []string{PgBackRestSidecarBinary, "health"}},
	}
}

// effectiveFSGroup lets the sidecar read group-owned projected TLS files.
func effectiveFSGroup(pool multigresv1alpha1.PoolSpec) int64 {
	if pool.FSGroup != nil {
		return *pool.FSGroup
	}
	_, runAsGroup := effectivePgctldIdentity(pool.Postgres)
	return *runAsGroup
}

// buildPgBackRestVolumes returns the volumes the pgBackRest sidecar needs.
func buildPgBackRestVolumes(shard *multigresv1alpha1.Shard) []corev1.Volume {
	stateLimit := pgbackrestStateSizeLimit(shard)
	volumes := []corev1.Volume{
		{
			Name:         PgBackRestWALVolumeName,
			VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
		},
		{
			Name:         PgBackRestControlVolumeName,
			VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
		},
		{
			Name: PgBackRestStateVolumeName,
			VolumeSource: corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: &stateLimit},
			},
		},
	}
	volumes = append(volumes, *buildPgBackRestCertVolume(shard))
	if cipherVol := buildPgBackRestCipherKeyVolume(shard); cipherVol != nil {
		volumes = append(volumes, *cipherVol)
	}
	if secret, _ := sidecarS3Credentials(shard); secret != "" {
		volumes = append(volumes, buildPgBackRestS3Volume(secret))
	}
	if s3 := sidecarS3(
		sidecarLocation(shard),
	); s3 != nil && s3.CA != nil &&
		!s3.SkipsTLSVerification() {
		volumes = append(volumes, buildPgBackRestS3CAVolume(s3.CA))
	}
	return volumes
}

// buildPgBackRestS3CAVolume projects one CA key under its topology filename.
// A missing CA must not block pod startup. Repository operations still need
// the configured file. Mount the directory so rotation can reach the sidecar.
func buildPgBackRestS3CAVolume(ca *multigresv1alpha1.S3CAReference) corev1.Volume {
	mode := int32(0o444)
	file := path.Base(multigresv1alpha1.S3CAFilePath)
	var source corev1.VolumeProjection
	switch {
	case ca.Secret != nil:
		source.Secret = &corev1.SecretProjection{
			LocalObjectReference: corev1.LocalObjectReference{Name: ca.Secret.Name},
			Optional:             ptr.To(true),
			Items:                []corev1.KeyToPath{{Key: ca.Secret.KeyOrDefault(), Path: file}},
		}
	case ca.ConfigMap != nil:
		source.ConfigMap = &corev1.ConfigMapProjection{
			LocalObjectReference: corev1.LocalObjectReference{Name: ca.ConfigMap.Name},
			Optional:             ptr.To(true),
			Items: []corev1.KeyToPath{
				{Key: ca.ConfigMap.KeyOrDefault(), Path: file},
			},
		}
	}
	return corev1.Volume{
		Name: PgBackRestS3CAVolumeName,
		VolumeSource: corev1.VolumeSource{
			Projected: &corev1.ProjectedVolumeSource{
				DefaultMode: &mode,
				Sources:     []corev1.VolumeProjection{source},
			},
		},
	}
}

// S3 static credential keys of the credentials Secret, which are also the
// file names pgbackrestd reads in --s3-static-key-dir.
const (
	s3AccessKeyIDKey     = "AWS_ACCESS_KEY_ID"
	s3SecretAccessKeyKey = "AWS_SECRET_ACCESS_KEY" //nolint:gosec // key name, not a credential
	s3SessionTokenKey    = "AWS_SESSION_TOKEN"     //nolint:gosec // key name, not a credential
)

// buildPgBackRestS3Volume projects the static S3 credential keys of the
// Secret and nothing else in it. The Secret is the cluster owner's and may
// hold other keys, which the sidecar has no use for and must not be given.
// The key id and the secret key are required, so a Secret without them
// keeps the pod from starting with the kubelet's event naming the key; the
// session token is projected when the Secret has one.
func buildPgBackRestS3Volume(secretName string) corev1.Volume {
	mode := int32(0o444)
	item := func(key string) corev1.KeyToPath { return corev1.KeyToPath{Key: key, Path: key} }
	ref := corev1.LocalObjectReference{Name: secretName}
	return corev1.Volume{
		Name: PgBackRestS3VolumeName,
		VolumeSource: corev1.VolumeSource{
			Projected: &corev1.ProjectedVolumeSource{
				DefaultMode: &mode,
				Sources: []corev1.VolumeProjection{
					{Secret: &corev1.SecretProjection{
						LocalObjectReference: ref,
						Items: []corev1.KeyToPath{
							item(s3AccessKeyIDKey), item(s3SecretAccessKeyKey),
						},
					}},
					{Secret: &corev1.SecretProjection{
						LocalObjectReference: ref,
						Items:                []corev1.KeyToPath{item(s3SessionTokenKey)},
						Optional:             ptr.To(true),
					}},
				},
			},
		},
	}
}

// skipContainersValue lists every container but the sidecar, sorted so the
// annotation is stable across reconciles.
func skipContainersValue(pod *corev1.Pod) string {
	var names []string
	for _, c := range pod.Spec.InitContainers {
		if c.Name != PgBackRestSidecarContainerName {
			names = append(names, c.Name)
		}
	}
	for _, c := range pod.Spec.Containers {
		if c.Name != PgBackRestSidecarContainerName {
			names = append(names, c.Name)
		}
	}
	slices.Sort(names)
	return strings.Join(names, ",")
}

// pgbackrestWALSocketMount is shared by postgres and the sidecar.
func pgbackrestWALSocketMount() corev1.VolumeMount {
	return corev1.VolumeMount{Name: PgBackRestWALVolumeName, MountPath: PgBackRestWALMountPath}
}

// pgbackrestControlSocketMount is shared by multipooler and the sidecar.
func pgbackrestControlSocketMount() corev1.VolumeMount {
	return corev1.VolumeMount{
		Name:      PgBackRestControlVolumeName,
		MountPath: PgBackRestControlMountPath,
	}
}

// pgbackrestControlSocketArg points multipooler and minigres at the sidecar.
func pgbackrestControlSocketArg() string {
	return "--pgbackrest-control-socket=" + PgBackRestControlSocketPath
}

// buildPoolInitContainers returns the pod's native sidecars. The
// pgBackRest sidecar starts first so its sockets exist before postgres runs
// archive_command or restore_command.
func buildPoolInitContainers(
	shard *multigresv1alpha1.Shard,
	pool multigresv1alpha1.PoolSpec,
) []corev1.Container {
	return []corev1.Container{
		buildPgBackRestSidecar(shard, pool),
		buildPgctldSidecar(shard, pool),
	}
}

// hashPgBackRestPodFields covers the fields the sidecar adds to the rollout
// contract: init-container restart policy and the
// credential-injection skip list.
func hashPgBackRestPodFields(h hash.Hash32, pod *corev1.Pod) {
	for _, c := range pod.Spec.InitContainers {
		if c.RestartPolicy != nil {
			_, _ = fmt.Fprintf(h, "initRestart=%s=%s", c.Name, *c.RestartPolicy)
		}
	}
	if v := pod.Annotations[SkipContainersAnnotation]; v != "" {
		_, _ = fmt.Fprintf(h, "skipContainers=%s", v)
	}
}

// applyPgBackRestPodSpec runs after the final container lists are assembled.
func applyPgBackRestPodSpec(shard *multigresv1alpha1.Shard, pod *corev1.Pod) {
	_, pod.Spec.ServiceAccountName = sidecarS3Credentials(shard)
	pod.Annotations[SkipContainersAnnotation] = skipContainersValue(pod)
}
