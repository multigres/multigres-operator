package shard

import (
	"fmt"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/postgresconfig"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
	nameutil "github.com/multigres/multigres-operator/pkg/util/name"
)

const (
	// DataVolumeName is the name of the data volume for PostgreSQL
	DataVolumeName = "pgdata"

	// DataMountPath is where the PVC is mounted
	// Mounted at parent directory because mounting directly at pg_data/ prevents
	// initdb from setting directory permissions (non-root can't chmod mount points).
	// pgctld creates pg_data/ subdirectory with proper 0700/0750 permissions.
	DataMountPath = "/var/lib/pooler"

	// PgDataPath is the actual postgres data directory (PGDATA env var value)
	// pgctld expects postgres data at <pooler-dir>/pg_data
	PgDataPath = "/var/lib/pooler/pg_data"

	// PoolerDirMountPath must equal DataMountPath because both containers share the PVC
	// and pgctld derives postgres data directory as <pooler-dir>/pg_data
	PoolerDirMountPath = "/var/lib/pooler"

	// PostgresSocketDir is pgctld's canonical Unix socket directory. pgctld
	// derives it from --pooler-dir and passes it to PostgreSQL as
	// unix_socket_directories, independently of the base image's defaults.
	PostgresSocketDir  = PoolerDirMountPath + "/pg_sockets"
	PostgresSocketPath = PostgresSocketDir + "/.s.PGSQL.5432"

	// SocketDirVolumeName is the name of the shared volume for unix sockets
	SocketDirVolumeName = "socket-dir"

	// SocketDirMountPath preserves the conventional PostgreSQL runtime directory
	// for image compatibility. pgctld places its managed PostgreSQL socket under
	// PostgresSocketDir instead.
	SocketDirMountPath = "/var/run/postgresql"

	// BackupVolumeName is the name of the backup volume for pgbackrest
	BackupVolumeName = "backup-data"

	// BackupMountPath is where the backup volume is mounted
	// pgbackrest stores backups here via --repo1-path
	BackupMountPath = "/backups"

	// PgHbaVolumeName is the name of the volume for pg_hba template
	PgHbaVolumeName = "pg-hba-template"

	// PgHbaMountPath is where the pg_hba template is mounted
	PgHbaMountPath = "/etc/pgctld"

	// PgHbaTemplatePath is the full path to the pg_hba template file
	PgHbaTemplatePath = PgHbaMountPath + "/pg_hba_template.conf"

	// PostgresConfigVolumeName is the name of the volume for the extra postgresql.conf
	PostgresConfigVolumeName = "postgres-config"

	// PostgresConfigMountPath is where the extra postgresql.conf is mounted
	PostgresConfigMountPath = "/etc/pgctld/postgres-config"

	// PostgresConfigFilePath is the full path to the extra postgresql.conf file
	// passed to pgctld via POSTGRES_INITDB_EXTRA_CONF.
	PostgresConfigFilePath = PostgresConfigMountPath + "/postgresql.conf"

	// PostgresConfigMapKey is the key under which the operator stores the
	// rendered postgresql.conf in its per-shard config ConfigMap.
	PostgresConfigMapKey = postgresconfig.ConfigFileName

	// PostgresPasswordSecretKey is the key within the Secret that holds the password
	PostgresPasswordSecretKey = "password"

	// PostgresPasswordVolumeName is the Secret volume containing the postgres password file.
	PostgresPasswordVolumeName = "postgres-password"

	// PostgresPasswordMountPath is where the postgres password Secret is mounted.
	//nolint:gosec // Mount path only; the password value is sourced from a Kubernetes Secret.
	PostgresPasswordMountPath = "/etc/postgres-password"

	// PostgresPasswordFilePath is consumed by pgctld and multipooler via POSTGRES_PASSWORD_FILE.
	PostgresPasswordFilePath = PostgresPasswordMountPath + "/" + PostgresPasswordSecretKey

	// PostgresInitSecretsFileName is the default Secret key and projected filename.
	PostgresInitSecretsFileName = "init-secrets.json"

	// PostgresInitSecretsVolumeName is the pgctld Secret volume name.
	//nolint:gosec // Name only: not a credential.
	PostgresInitSecretsVolumeName = "postgres-init-secrets"

	// PostgresInitSecretsMountPath is the pgctld Secret mount path.
	//nolint:gosec // Path only: Secret provides the payload.
	PostgresInitSecretsMountPath = "/etc/postgres-init-secrets"

	// PostgresMountsVolumeNamePrefix prefixes the volume names for
	// Spec.PostgresMountsSecretRef entries. The entry index follows the prefix.
	PostgresMountsVolumeNamePrefix = "postgres-mounts"

	// PostgresInitSecretsFilePath is passed to pgctld as POSTGRES_INIT_SECRETS_FILE.
	PostgresInitSecretsFilePath = PostgresInitSecretsMountPath + "/" + PostgresInitSecretsFileName

	// PgBackRestCertVolumeName is the name of the volume for pgBackRest TLS certificates
	PgBackRestCertVolumeName = "pgbackrest-certs"

	// PgBackRestCertMountPath is where pgBackRest TLS certificates are mounted
	PgBackRestCertMountPath = "/certs/pgbackrest"

	// PgBackRestPort is the port for the pgBackRest TLS server
	PgBackRestPort = 8432

	// PgBackRestCipherKeyVolumeName is the name of the volume for the pgBackRest
	// backup encryption cipher key.
	PgBackRestCipherKeyVolumeName = "pgbackrest-cipher"

	// PgBackRestCipherKeyMountPath is where the pgBackRest cipher key Secret is mounted.
	PgBackRestCipherKeyMountPath = "/secrets/pgbackrest-cipher"

	// PgBackRestCipherKeyDataKey is the key within the cipher Secret holding the
	// JSON document that maps pgBackRest repository generation to passphrase,
	// e.g. {"1": "<passphrase>"}.
	PgBackRestCipherKeyDataKey = "keys.json"

	// PgBackRestCipherKeyFilePath is the full path to the mounted cipher key
	// file, passed to multipooler via --pgbackrest-cipher-key-file.
	PgBackRestCipherKeyFilePath = PgBackRestCipherKeyMountPath + "/" + PgBackRestCipherKeyDataKey
	// ShardTLSVolumeName is the volume for the generated shard-side mTLS Secret.
	ShardTLSVolumeName = "tls-certs"

	// ShardTLSMountPath is where shard-side mTLS certificates are mounted.
	ShardTLSMountPath = "/etc/multigres/tls"

	// ShardTLSCertFile is the mounted certificate path from the generated Secret.
	ShardTLSCertFile = ShardTLSMountPath + "/tls.crt"

	// ShardTLSKeyFile is the mounted private key path from the generated Secret.
	ShardTLSKeyFile = ShardTLSMountPath + "/tls.key"

	// ShardTLSCAFile is the mounted CA certificate path from the generated Secret.
	ShardTLSCAFile = ShardTLSMountPath + "/ca.crt"

	// PostgresExporterQueriesVolumeName is the volume for the custom
	// postgres_exporter queries ConfigMap.
	PostgresExporterQueriesVolumeName = "postgres-exporter-queries"

	// PostgresExporterQueriesMountPath is where the custom queries file is
	// mounted in the postgres-exporter container.
	PostgresExporterQueriesMountPath = "/etc/postgres-exporter"

	// PostgresExporterQueriesConfigMapKey is the key under which the operator
	// stores the custom queries in its per-shard ConfigMap.
	PostgresExporterQueriesConfigMapKey = "queries.yml"

	// PostgresExporterQueriesFilePath is the full path passed to the exporter
	// via --extend.query-path.
	PostgresExporterQueriesFilePath = PostgresExporterQueriesMountPath + "/" + PostgresExporterQueriesConfigMapKey
)

// PgHbaConfigMapName returns the per-shard ConfigMap name for the pg_hba template.
func PgHbaConfigMapName(shardName string) string {
	return shardName + "-pg-hba"
}

// PostgresConfigMapName returns the per-shard ConfigMap name for the
// operator-rendered postgresql.conf. Config is rendered once per shard and
// mounted into every pod of the shard (see the design doc for why it is
// shard-level and not per-pool).
func PostgresConfigMapName(shardName string) string {
	return shardName + "-postgres-config"
}

// PostgresExporterQueriesConfigMapName returns the per-shard ConfigMap name
// for the custom postgres_exporter queries. Shared across all pools in the
// shard and mounted into every pool pod's exporter sidecar.
func PostgresExporterQueriesConfigMapName(shardName string) string {
	return shardName + "-exporter-queries"
}

func postgresPasswordSecretRef(shard *multigresv1alpha1.Shard) (name, key string) {
	return shard.Spec.PostgresPasswordSecretRef.Name, shard.Spec.PostgresPasswordSecretRef.Key
}

// buildSocketDirVolume creates the shared emptyDir volume for unix sockets.
func buildSocketDirVolume() corev1.Volume {
	return corev1.Volume{
		Name: SocketDirVolumeName,
		VolumeSource: corev1.VolumeSource{
			EmptyDir: &corev1.EmptyDirVolumeSource{},
		},
	}
}

// buildPgHbaVolume creates the volume for pg_hba template from ConfigMap.
func buildPgHbaVolume(shardName string) corev1.Volume {
	return corev1.Volume{
		Name: PgHbaVolumeName,
		VolumeSource: corev1.VolumeSource{
			ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{
					Name: PgHbaConfigMapName(shardName),
				},
			},
		},
	}
}

func buildPostgresPasswordVolume(shard *multigresv1alpha1.Shard) corev1.Volume {
	// Keep the Secret world-readable inside the pod because the default pool
	// pod may not set fsGroup, while containers still run as non-root users.
	defaultMode := int32(0o444)
	secretName, secretKey := postgresPasswordSecretRef(shard)
	return corev1.Volume{
		Name: PostgresPasswordVolumeName,
		VolumeSource: corev1.VolumeSource{
			Secret: &corev1.SecretVolumeSource{
				SecretName:  secretName,
				DefaultMode: &defaultMode,
				Items: []corev1.KeyToPath{
					{
						Key:  secretKey,
						Path: PostgresPasswordSecretKey,
					},
				},
			},
		},
	}
}

func postgresPasswordVolumeMount() corev1.VolumeMount {
	return corev1.VolumeMount{
		Name:      PostgresPasswordVolumeName,
		MountPath: PostgresPasswordMountPath,
		ReadOnly:  true,
	}
}

func initSecretsConfigured(shard *multigresv1alpha1.Shard) bool {
	ref := shard.Spec.PostgresInitSecretsRef
	return ref != nil && ref.Name != ""
}

func postgresInitSecretsRef(shard *multigresv1alpha1.Shard) (name, key string) {
	ref := shard.Spec.PostgresInitSecretsRef
	key = ref.Key
	if key == "" {
		key = PostgresInitSecretsFileName
	}
	return ref.Name, key
}

func buildPostgresInitSecretsVolume(shard *multigresv1alpha1.Shard) *corev1.Volume {
	if !initSecretsConfigured(shard) {
		return nil
	}

	// Keep readable when fsGroup is unset.
	defaultMode := int32(0o444)
	secretName, secretKey := postgresInitSecretsRef(shard)
	return &corev1.Volume{
		Name: PostgresInitSecretsVolumeName,
		VolumeSource: corev1.VolumeSource{
			Secret: &corev1.SecretVolumeSource{
				SecretName:  secretName,
				DefaultMode: &defaultMode,
				Items: []corev1.KeyToPath{
					{
						Key:  secretKey,
						Path: PostgresInitSecretsFileName,
					},
				},
			},
		},
	}
}

func postgresInitSecretsVolumeMount() corev1.VolumeMount {
	return corev1.VolumeMount{
		Name:      PostgresInitSecretsVolumeName,
		MountPath: PostgresInitSecretsMountPath,
		ReadOnly:  true,
	}
}

// postgresMountVolumeName returns the pod volume name for the i-th entry of
// Spec.PostgresMountsSecretRef.
func postgresMountVolumeName(i int) string {
	return fmt.Sprintf("%s-%d", PostgresMountsVolumeNamePrefix, i)
}

// buildPostgresMountsVolumes returns one Secret volume for each entry of
// Spec.PostgresMountsSecretRef. The operator does not create or check the
// Secrets.
func buildPostgresMountsVolumes(shard *multigresv1alpha1.Shard) []corev1.Volume {
	volumes := make([]corev1.Volume, 0, len(shard.Spec.PostgresMountsSecretRef))
	for i, m := range shard.Spec.PostgresMountsSecretRef {
		// Keep readable when fsGroup is unset.
		defaultMode := int32(0o444)
		src := &corev1.SecretVolumeSource{
			SecretName:  m.Name,
			DefaultMode: &defaultMode,
		}
		if m.Key != "" {
			src.Items = []corev1.KeyToPath{{Key: m.Key, Path: m.Key}}
		}
		volumes = append(volumes, corev1.Volume{
			Name:         postgresMountVolumeName(i),
			VolumeSource: corev1.VolumeSource{Secret: src},
		})
	}
	return volumes
}

// buildPostgresMountsVolumeMounts returns the read-only mounts for the volumes
// from buildPostgresMountsVolumes. With a Key, the mount is a single file
// (subPath), so other files in the same directory stay visible.
func buildPostgresMountsVolumeMounts(shard *multigresv1alpha1.Shard) []corev1.VolumeMount {
	mounts := make([]corev1.VolumeMount, 0, len(shard.Spec.PostgresMountsSecretRef))
	for i, m := range shard.Spec.PostgresMountsSecretRef {
		mount := corev1.VolumeMount{
			Name:      postgresMountVolumeName(i),
			MountPath: m.MountPath,
			ReadOnly:  true,
		}
		if m.Key != "" {
			mount.SubPath = m.Key
		}
		mounts = append(mounts, mount)
	}
	return mounts
}

func shardTLSConfigured(shard *multigresv1alpha1.Shard) bool {
	return shard.Spec.InternalTLS.IsEnabled()
}

// multipoolerClientTLSArgs returns the flags with which a component dials
// poolers over the shard's internal mTLS: the mounted certificate as its
// client identity, the CA to verify a pooler with, and the name a pooler's
// certificate carries. Without them the dial is plaintext, which a pooler
// serving TLS refuses.
func multipoolerClientTLSArgs(shard *multigresv1alpha1.Shard) []string {
	return []string{
		"--multipooler-grpc-cert", ShardTLSCertFile,
		"--multipooler-grpc-key", ShardTLSKeyFile,
		"--multipooler-grpc-ca", ShardTLSCAFile,
		"--multipooler-grpc-server-name",
		multigresv1alpha1.ComponentCertCommonName(
			multigresv1alpha1.ComponentMultiPoolerTLS,
			shard.Labels[metadata.LabelMultigresCluster],
			shard.Namespace,
		),
		"--multipooler-grpc-require-tls",
	}
}

// defaultReservedInactivityTimeout replaces multipooler's 30s default, which
// kills reserved connections while a statement is still running.
const defaultReservedInactivityTimeout = 24 * time.Hour

func reservedInactivityTimeout(shard *multigresv1alpha1.Shard) time.Duration {
	if d := shard.Spec.ReservedInactivityTimeout; d != nil {
		return d.Duration
	}
	return defaultReservedInactivityTimeout
}

func buildShardTLSVolume(shard *multigresv1alpha1.Shard, component string) corev1.Volume {
	defaultMode := int32(0o444)
	return corev1.Volume{
		Name: ShardTLSVolumeName,
		VolumeSource: corev1.VolumeSource{
			Secret: &corev1.SecretVolumeSource{
				SecretName: multigresv1alpha1.ComponentCertSecretName(
					component,
					shard.Labels[metadata.LabelMultigresCluster],
					shard.Namespace,
				),
				DefaultMode: &defaultMode,
			},
		},
	}
}

func shardTLSVolumeMount() corev1.VolumeMount {
	return corev1.VolumeMount{
		Name:      ShardTLSVolumeName,
		MountPath: ShardTLSMountPath,
		ReadOnly:  true,
	}
}

// sidecarRestartPolicy is the restart policy for native sidecar containers
var sidecarRestartPolicy = corev1.ContainerRestartPolicyAlways

// buildPgctldSidecar creates the postgres container spec using the pgctld image.
// Runs as a native sidecar so it outlives multipooler on pod termination;
// see docs/development/pod-management-design.md §6 for the full rationale.
//
// Uses DefaultPostgresImage which includes:
//   - PostgreSQL 17
//   - pgctld binary at /usr/local/bin/pgctld
//   - pgbackrest for backup/restore operations
//   - POSTGRES_PASSWORD_FILE support for file-backed superuser credentials
func buildPgctldSidecar(
	shard *multigresv1alpha1.Shard,
	pool multigresv1alpha1.PoolSpec,
) corev1.Container {
	image := multigresv1alpha1.DefaultPostgresImage
	if shard.Spec.Images.Postgres != "" {
		image = string(shard.Spec.Images.Postgres)
	}

	args := []string{
		"server",
		"--pooler-dir=" + PoolerDirMountPath,
		"--grpc-port=15470",
		"--pg-port=5432",
		"--pg-listen-addresses=*",
		"--log-level=" + string(shard.Spec.LogLevels.Pgctld),
		"--grpc-socket-file=" + PoolerDirMountPath + "/pgctld.sock",
		"--pg-hba-template=" + PgHbaTemplatePath,
		"--http-port=15400",
	}

	if shard.Spec.Backup != nil {
		// pgBackRest TLS cert dir and port (enables the pgBackRest TLS server).
		// Backup type/path/S3 config is resolved by multipooler from the etcd
		// topology Database record, not via pgctld CLI flags.
		args = append(args,
			fmt.Sprintf("--pgbackrest-cert-dir=%s", PgBackRestCertMountPath),
			fmt.Sprintf("--pgbackrest-port=%d", PgBackRestPort),
		)
	}

	env := []corev1.EnvVar{
		{
			Name:  "PGDATA",
			Value: PgDataPath,
		},
		pgUserEnvVar(shard.Spec.PostgresSuperuser),
		pgPasswordFileEnvVar(),
	}
	if shard.Spec.InitdbArgs != "" {
		env = append(env, corev1.EnvVar{
			Name:  "POSTGRES_INITDB_ARGS",
			Value: string(shard.Spec.InitdbArgs),
		})
	}
	if initSecretsConfigured(shard) {
		env = append(env, pgInitSecretsFileEnvVar())
	}
	// The operator always renders postgresql.conf (baseline + overrides), so
	// pgctld always reads the operator-owned config file.
	env = append(env, corev1.EnvVar{
		Name:  "POSTGRES_INITDB_EXTRA_CONF",
		Value: PostgresConfigFilePath,
	})
	env = append(env, s3EnvVars(shard.Spec.Backup)...)
	if otelVars := buildRuntimeOTELEnvVars(shard, "pgctld"); len(otelVars) > 0 {
		env = append(env, otelVars...)
	}

	volumeMounts := []corev1.VolumeMount{
		{
			Name:      DataVolumeName,
			MountPath: DataMountPath,
		},
		{
			Name:      BackupVolumeName,
			MountPath: BackupMountPath,
		},
		{
			Name:      SocketDirVolumeName,
			MountPath: SocketDirMountPath,
		},
		{
			Name:      PgHbaVolumeName,
			MountPath: PgHbaMountPath,
			ReadOnly:  true,
		},
		postgresPasswordVolumeMount(),
		{
			Name:      PostgresConfigVolumeName,
			MountPath: PostgresConfigMountPath,
			ReadOnly:  true,
		},
	}
	if shard.Spec.Backup != nil {
		volumeMounts = append(volumeMounts, corev1.VolumeMount{
			Name:      PgBackRestCertVolumeName,
			MountPath: PgBackRestCertMountPath,
			ReadOnly:  true,
		})
	}
	if initSecretsConfigured(shard) {
		volumeMounts = append(volumeMounts, postgresInitSecretsVolumeMount())
	}
	volumeMounts = append(volumeMounts, buildPostgresMountsVolumeMounts(shard)...)
	if _, otelMount := multigresv1alpha1.BuildOTELSamplingVolume(
		shard.Spec.Observability,
	); otelMount != nil {
		volumeMounts = append(volumeMounts, *otelMount)
	}

	return corev1.Container{
		Name:            "postgres",
		Image:           image,
		ImagePullPolicy: shard.Spec.Images.ImagePullPolicy,
		Command:         []string{"/usr/local/bin/pgctld"},
		Args:            args,
		Resources:       pool.Postgres.Resources,
		RestartPolicy:   &sidecarRestartPolicy,
		Env:             env,
		SecurityContext: buildPgctldSecurityContext(pool.Postgres),
		VolumeMounts:    volumeMounts,
		StartupProbe: &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{
				HTTPGet: &corev1.HTTPGetAction{
					Path: "/live",
					Port: intstr.FromInt32(DefaultPgctldHTTPPort),
				},
			},
			PeriodSeconds:    5,
			FailureThreshold: 30,
		},
		LivenessProbe: &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{
				HTTPGet: &corev1.HTTPGetAction{
					Path: "/live",
					Port: intstr.FromInt32(DefaultPgctldHTTPPort),
				},
			},
			PeriodSeconds: 10,
		},
		ReadinessProbe: &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{
				Exec: &corev1.ExecAction{
					Command: []string{
						"pg_isready",
						"-h", PostgresSocketDir,
						"-p", "5432",
					},
				},
			},
			PeriodSeconds: 5,
		},
	}
}

// buildPostgresExporterContainer creates the postgres_exporter sidecar for scraping local postgres metrics.
func buildPostgresExporterContainer(
	shard *multigresv1alpha1.Shard,
) corev1.Container {
	return corev1.Container{
		Name:            "postgres-exporter",
		Image:           multigresv1alpha1.DefaultPostgresExporterImage,
		ImagePullPolicy: shard.Spec.Images.ImagePullPolicy,
		Args: []string{
			"--web.listen-address=:9187",
			"--extend.query-path=" + PostgresExporterQueriesFilePath,
		},
		Ports: buildPostgresExporterContainerPorts(),
		Env: []corev1.EnvVar{
			{
				Name:  "DATA_SOURCE_URI",
				Value: "localhost:5432/postgres?sslmode=disable&connect_timeout=5&options=-c%20statement_timeout%3D8s",
			},
			{
				Name:  "DATA_SOURCE_USER",
				Value: postgresSuperuserOrDefault(shard.Spec.PostgresSuperuser),
			},
			{
				Name:  "DATA_SOURCE_PASS_FILE",
				Value: PostgresPasswordFilePath,
			},
		},
		SecurityContext: buildContainerSecurityContext(
			ptr.To(DefaultPostgresExporterUID),
			ptr.To(DefaultPostgresExporterGID),
		),
		VolumeMounts: []corev1.VolumeMount{
			postgresPasswordVolumeMount(),
			{
				Name:      PostgresExporterQueriesVolumeName,
				MountPath: PostgresExporterQueriesMountPath,
				ReadOnly:  true,
			},
		},
	}
}

// BuildPoolServiceID generates a short, deterministic service ID for a
// multipooler from its pod name. The pod name is already guaranteed unique
// (via JoinWithConstraints), so hashing it produces a collision-free short ID.
//
// Format: p-{fnv32a_hex} (e.g. "p-a1b2c3d4", always 10 chars).
// The "p" prefix follows the multigres component naming convention (p=pooler).
func BuildPoolServiceID(podName string) string {
	return "p-" + nameutil.Hash([]string{podName})
}

const (
	multipoolerContainerName = "multipooler"

	topoGlobalAddressFlag = "--topo-global-server-addresses="
	topoGlobalRootFlag    = "--topo-global-root="
)

// buildMultipoolerContainer creates the multipooler container spec.
// Runs as a regular (non-sidecar) container so it receives SIGTERM before
// pgctld and can call pgctld.Stop() during its graceful shutdown; see
// docs/development/pod-management-design.md §6 for the full rationale.
func buildMultipoolerContainer(
	shard *multigresv1alpha1.Shard,
	pool multigresv1alpha1.PoolSpec,
	poolName string,
	cellName string,
	serviceID string,
) corev1.Container {
	image := multigresv1alpha1.DefaultMultipoolerImage
	if shard.Spec.Images.Multipooler != "" {
		image = string(shard.Spec.Images.Multipooler)
	}

	args := []string{
		"multipooler", // Subcommand
		"--http-port=15200",
		"--grpc-port=15270",
		"--pooler-dir=" + PoolerDirMountPath,
		"--socket-file=" + PostgresSocketPath, // Unix socket path; auth is controlled by pg_hba.
		"--service-map=grpc-pooler",           // Only enable grpc-pooler service (disables auto-restore service)
		topoGlobalAddressFlag + shard.Spec.GlobalTopoServer.Address,
		topoGlobalRootFlag + shard.Spec.GlobalTopoServer.RootPath,
		"--cell=" + cellName,
		"--database=" + string(shard.Spec.DatabaseName),
		"--table-group=" + string(shard.Spec.TableGroupName),
		"--shard=" + string(shard.Spec.ShardName),
		"--service-id=" + serviceID,
		"--pgctld-addr=localhost:15470",
		"--pg-port=5432",
		"--log-level=" + string(shard.Spec.LogLevels.Multipooler),
		// Without this flag, multipooler's default gRPC keepalive enforcement policy
		// rejects pings sent with no active RPC stream, and tears down the connection
		// after a few strikes
		"--grpc-server-keepalive-enforcement-policy-permit-without-stream=true",
		"--connpool-user-reserved-inactivity-timeout=" + reservedInactivityTimeout(shard).String(),
	}

	// A dynamic tablegroup's poolers register with its catalog id, which is
	// what CREATE TABLEGROUP's completion check keys on.
	// Emitted only for dynamic shards, so other shards keep their args and
	// pooler images without the flag keep starting.
	if id := multigresv1alpha1.TableGroupIDOf(shard); id > 0 {
		args = append(args, "--tablegroup-id="+strconv.FormatInt(id, 10))
	}

	if shard.Spec.Backup != nil {
		args = append(args,
			"--pgbackrest-cert-file="+PgBackRestCertMountPath+"/pgbackrest.crt",
			"--pgbackrest-key-file="+PgBackRestCertMountPath+"/pgbackrest.key",
			"--pgbackrest-ca-file="+PgBackRestCertMountPath+"/ca.crt",
		)
	}
	if shardTLSConfigured(shard) {
		args = append(args,
			"--grpc-cert", ShardTLSCertFile,
			"--grpc-key", ShardTLSKeyFile,
			"--grpc-ca", ShardTLSCAFile,
			"--grpc-server-ca", ShardTLSCAFile,
		)
		// A pooler also dials other poolers: a primary other than the catalog
		// primary reads its admission fences from the catalog primary, and a
		// pooler of a non-default tablegroup asks the default primary how its
		// tablegroup is served at startup.
		args = append(args, multipoolerClientTLSArgs(shard)...)
	}
	if multigresv1alpha1.TopoClientTLSConfigured(shard.Spec.GlobalTopoServer) {
		args = append(args, multigresv1alpha1.TopoClientTLSArgs()...)
	}

	if shard.Spec.Backup != nil && shard.Spec.Backup.Encryption != nil {
		args = append(args,
			"--pgbackrest-cipher-key-file="+PgBackRestCipherKeyFilePath,
		)
	}

	c := corev1.Container{
		Name:            multipoolerContainerName,
		Image:           image,
		ImagePullPolicy: shard.Spec.Images.ImagePullPolicy,
		Args:            args,
		Ports:           buildMultipoolerContainerPorts(),
		Resources:       pool.Multipooler.Resources,
		SecurityContext: buildMultipoolerSecurityContext(pool),
		StartupProbe: &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{
				HTTPGet: &corev1.HTTPGetAction{
					Path: "/live",
					Port: intstr.FromInt32(DefaultMultipoolerHTTPPort),
				},
			},
			PeriodSeconds:    5,
			FailureThreshold: 30,
		},
		LivenessProbe: &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{
				HTTPGet: &corev1.HTTPGetAction{
					Path: "/live",
					Port: intstr.FromInt32(DefaultMultipoolerHTTPPort),
				},
			},
			PeriodSeconds: 10,
		},
		ReadinessProbe: &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{
				HTTPGet: &corev1.HTTPGetAction{
					Path: "/ready",
					Port: intstr.FromInt32(DefaultMultipoolerHTTPPort),
				},
			},
			PeriodSeconds: 5,
		},
	}

	env := []corev1.EnvVar{
		{
			Name:  "PGDATA",
			Value: PgDataPath,
		},
		pgUserEnvVar(shard.Spec.PostgresSuperuser),
		pgPasswordFileEnvVar(),
	}
	env = append(env, s3EnvVars(shard.Spec.Backup)...)
	if otelVars := buildRuntimeOTELEnvVars(shard, "multipooler"); len(otelVars) > 0 {
		env = append(env, otelVars...)
	}
	c.Env = env

	c.VolumeMounts = []corev1.VolumeMount{
		{
			Name:      DataVolumeName, // Shares PVC with postgres for pgbackrest configs and sockets
			MountPath: PoolerDirMountPath,
		},
		{
			Name:      BackupVolumeName,
			MountPath: BackupMountPath,
		},
		{
			Name:      SocketDirVolumeName,
			MountPath: SocketDirMountPath,
		},
		postgresPasswordVolumeMount(),
	}
	if shard.Spec.Backup != nil {
		c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{
			Name:      PgBackRestCertVolumeName,
			MountPath: PgBackRestCertMountPath,
			ReadOnly:  true,
		})
	}
	if shard.Spec.Backup != nil && shard.Spec.Backup.Encryption != nil {
		c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{
			Name:      PgBackRestCipherKeyVolumeName,
			MountPath: PgBackRestCipherKeyMountPath,
			ReadOnly:  true,
		})
	}

	if shardTLSConfigured(shard) {
		c.VolumeMounts = append(c.VolumeMounts, shardTLSVolumeMount())
	}
	if multigresv1alpha1.TopoClientTLSConfigured(shard.Spec.GlobalTopoServer) {
		c.VolumeMounts = append(c.VolumeMounts, multigresv1alpha1.TopoClientTLSVolumeMount())
	}
	if _, otelMount := multigresv1alpha1.BuildOTELSamplingVolume(
		shard.Spec.Observability,
	); otelMount != nil {
		c.VolumeMounts = append(c.VolumeMounts, *otelMount)
	}
	return c
}

// buildLiteContainer creates the main container of a Lite pod. It runs
// minigres, which serves the cell's gateway and the shard's only pooler, as a
// static leader, in one process. Its flags are the multipooler container's
// with two exceptions: --pg-port is the gateway's client-facing port, because
// the minigres pooler adopts the PostgreSQL port from pgctld, and
// --service-map is not passed. The pod has no headless Service, so the
// process advertises the pod IP as its hostname.
func buildLiteContainer(
	shard *multigresv1alpha1.Shard,
	pool multigresv1alpha1.PoolSpec,
	poolName string,
	cellName string,
	serviceID string,
) corev1.Container {
	image := multigresv1alpha1.DefaultMultipoolerImage
	if shard.Spec.Images.Multipooler != "" {
		image = string(shard.Spec.Images.Multipooler)
	}

	args := []string{
		"minigres", // Subcommand
		fmt.Sprintf("--http-port=%d", DefaultMultipoolerHTTPPort),
		fmt.Sprintf("--grpc-port=%d", DefaultMultipoolerGRPCPort),
		fmt.Sprintf("--pg-port=%d", DefaultLitePostgresPort),
		"--pooler-dir=" + PoolerDirMountPath,
		"--socket-file=" + PostgresSocketPath, // Unix socket path; auth is controlled by pg_hba.
		"--topo-global-server-addresses=" + shard.Spec.GlobalTopoServer.Address,
		"--topo-global-root=" + shard.Spec.GlobalTopoServer.RootPath,
		"--cell=" + cellName,
		"--database=" + string(shard.Spec.DatabaseName),
		"--table-group=" + string(shard.Spec.TableGroupName),
		"--shard=" + string(shard.Spec.ShardName),
		"--service-id=" + serviceID,
		"--pgctld-addr=localhost:15470",
		// Lite has no replacement primary; keep retrying after recoverable failures.
		"--postgres-unrecoverable-timeout=0",
		"--log-level=" + string(shard.Spec.LogLevels.Multipooler),
		// See buildMultipoolerContainer.
		"--grpc-server-keepalive-enforcement-policy-permit-without-stream=true",
		"--connpool-user-reserved-inactivity-timeout=" + reservedInactivityTimeout(shard).String(),
	}

	if cv := shard.Spec.GatewayClusterViews; cv != nil && ptr.Deref(cv.Enabled, false) {
		args = append(args, "--enable-cluster-views=true")
	}
	if shard.Spec.CertCommonName != "" {
		args = append(args,
			"--pg-tls-cert-file", litePublicTLSCertFile,
			"--pg-tls-key-file", litePublicTLSKeyFile,
		)
	}
	args = append(args, shard.Spec.PostgresProxy.Args()...)
	if shard.Spec.Backup != nil {
		args = append(args,
			"--pgbackrest-cert-file="+PgBackRestCertMountPath+"/pgbackrest.crt",
			"--pgbackrest-key-file="+PgBackRestCertMountPath+"/pgbackrest.key",
			"--pgbackrest-ca-file="+PgBackRestCertMountPath+"/ca.crt",
		)
	}
	// Only the external admin server uses TLS. Minigres reaches its local
	// pooler in memory and rejects the gateway's --multipooler-grpc-* flags.
	if shardTLSConfigured(shard) {
		args = append(args,
			"--grpc-cert", ShardTLSCertFile,
			"--grpc-key", ShardTLSKeyFile,
			"--grpc-ca", ShardTLSCAFile,
			"--grpc-server-ca", ShardTLSCAFile,
		)
	}
	if multigresv1alpha1.TopoClientTLSConfigured(shard.Spec.GlobalTopoServer) {
		args = append(args, multigresv1alpha1.TopoClientTLSArgs()...)
	}
	if shard.Spec.Backup != nil && shard.Spec.Backup.Encryption != nil {
		args = append(args,
			"--pgbackrest-cipher-key-file="+PgBackRestCipherKeyFilePath,
		)
	}
	args = append(args, "--hostname=$(POD_IP)")

	c := corev1.Container{
		Name:            "minigres",
		Image:           image,
		ImagePullPolicy: shard.Spec.Images.ImagePullPolicy,
		Args:            args,
		Ports:           buildLiteContainerPorts(),
		Resources:       pool.Multipooler.Resources,
		SecurityContext: buildMultipoolerSecurityContext(pool),
		StartupProbe: &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{
				HTTPGet: &corev1.HTTPGetAction{
					Path: "/live",
					Port: intstr.FromInt32(DefaultMultipoolerHTTPPort),
				},
			},
			PeriodSeconds:    5,
			FailureThreshold: 30,
		},
		LivenessProbe: &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{
				HTTPGet: &corev1.HTTPGetAction{
					Path: "/live",
					Port: intstr.FromInt32(DefaultMultipoolerHTTPPort),
				},
			},
			PeriodSeconds: 10,
		},
		// /ready is the gateway half's readiness: the pooler is discovered and
		// the gateway is serving. The pooler's PRIMARY role is reported by the
		// Shard's Primary condition.
		ReadinessProbe: &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{
				HTTPGet: &corev1.HTTPGetAction{
					Path: "/ready",
					Port: intstr.FromInt32(DefaultMultipoolerHTTPPort),
				},
			},
			PeriodSeconds: 5,
		},
	}

	env := []corev1.EnvVar{
		{
			Name: "POD_IP",
			ValueFrom: &corev1.EnvVarSource{
				FieldRef: &corev1.ObjectFieldSelector{FieldPath: "status.podIP"},
			},
		},
		{
			Name:  "PGDATA",
			Value: PgDataPath,
		},
		pgUserEnvVar(shard.Spec.PostgresSuperuser),
		pgPasswordFileEnvVar(),
	}
	env = append(env, s3EnvVars(shard.Spec.Backup)...)
	if otelVars := buildRuntimeOTELEnvVars(shard, "minigres"); len(otelVars) > 0 {
		env = append(env, otelVars...)
	}
	c.Env = env

	c.VolumeMounts = []corev1.VolumeMount{
		{
			Name:      DataVolumeName,
			MountPath: PoolerDirMountPath,
		},
		{
			Name:      BackupVolumeName,
			MountPath: BackupMountPath,
		},
		{
			Name:      SocketDirVolumeName,
			MountPath: SocketDirMountPath,
		},
		postgresPasswordVolumeMount(),
	}
	if shard.Spec.CertCommonName != "" {
		c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{
			Name:      litePublicTLSVolumeName,
			MountPath: litePublicTLSMountPath,
			ReadOnly:  true,
		})
	}
	if shard.Spec.Backup != nil {
		c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{
			Name:      PgBackRestCertVolumeName,
			MountPath: PgBackRestCertMountPath,
			ReadOnly:  true,
		})
	}
	if shard.Spec.Backup != nil && shard.Spec.Backup.Encryption != nil {
		c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{
			Name:      PgBackRestCipherKeyVolumeName,
			MountPath: PgBackRestCipherKeyMountPath,
			ReadOnly:  true,
		})
	}
	if shardTLSConfigured(shard) {
		c.VolumeMounts = append(c.VolumeMounts, shardTLSVolumeMount())
	}
	if multigresv1alpha1.TopoClientTLSConfigured(shard.Spec.GlobalTopoServer) {
		c.VolumeMounts = append(c.VolumeMounts, multigresv1alpha1.TopoClientTLSVolumeMount())
	}
	if _, otelMount := multigresv1alpha1.BuildOTELSamplingVolume(
		shard.Spec.Observability,
	); otelMount != nil {
		c.VolumeMounts = append(c.VolumeMounts, *otelMount)
	}
	return c
}

// buildMultiorchContainer creates the Multiorch container spec for a specific cell.
func buildMultiorchContainer(shard *multigresv1alpha1.Shard, cellName string) corev1.Container {
	image := multigresv1alpha1.DefaultMultiorchImage
	if shard.Spec.Images.Multiorch != "" {
		image = string(shard.Spec.Images.Multiorch)
	}

	watchTarget := fmt.Sprintf("%s/%s/%s",
		shard.Spec.DatabaseName, shard.Spec.TableGroupName, shard.Spec.ShardName)

	args := []string{
		"multiorch", // Subcommand
		"--http-port=15300",
		"--grpc-port=15370",
		topoGlobalAddressFlag + shard.Spec.GlobalTopoServer.Address,
		topoGlobalRootFlag + shard.Spec.GlobalTopoServer.RootPath,
		"--cell=" + cellName,
		"--watch-targets=" + watchTarget,
		"--log-level=" + string(shard.Spec.LogLevels.Multiorch),
	}
	if shardTLSConfigured(shard) {
		args = append(args,
			"--grpc-cert", ShardTLSCertFile,
			"--grpc-key", ShardTLSKeyFile,
			"--grpc-ca", ShardTLSCAFile,
			"--grpc-server-ca", ShardTLSCAFile,
		)
		args = append(args, multipoolerClientTLSArgs(shard)...)
	}
	if multigresv1alpha1.TopoClientTLSConfigured(shard.Spec.GlobalTopoServer) {
		args = append(args, multigresv1alpha1.TopoClientTLSArgs()...)
	}

	c := corev1.Container{
		Name:            "multiorch",
		Image:           image,
		ImagePullPolicy: shard.Spec.Images.ImagePullPolicy,
		Args:            args,
		Ports:           buildMultiorchContainerPorts(),
		Resources:       shard.Spec.Multiorch.Resources,
		StartupProbe: &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{
				HTTPGet: &corev1.HTTPGetAction{
					Path: "/ready",
					Port: intstr.FromInt32(DefaultMultiorchHTTPPort),
				},
			},
			PeriodSeconds:    5,
			FailureThreshold: 30,
		},
		LivenessProbe: &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{
				HTTPGet: &corev1.HTTPGetAction{
					Path: "/live",
					Port: intstr.FromInt32(DefaultMultiorchHTTPPort),
				},
			},
			PeriodSeconds: 10,
		},
		ReadinessProbe: &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{
				HTTPGet: &corev1.HTTPGetAction{
					Path: "/ready",
					Port: intstr.FromInt32(DefaultMultiorchHTTPPort),
				},
			},
			PeriodSeconds: 5,
		},
	}
	if envVars := buildRuntimeOTELEnvVars(shard, MultiorchComponentName); len(envVars) > 0 {
		c.Env = append(c.Env, envVars...)
	}
	if _, otelMount := multigresv1alpha1.BuildOTELSamplingVolume(
		shard.Spec.Observability,
	); otelMount != nil {
		c.VolumeMounts = append(c.VolumeMounts, *otelMount)
	}
	if shardTLSConfigured(shard) {
		c.VolumeMounts = append(c.VolumeMounts, shardTLSVolumeMount())
	}
	if multigresv1alpha1.TopoClientTLSConfigured(shard.Spec.GlobalTopoServer) {
		c.VolumeMounts = append(c.VolumeMounts, multigresv1alpha1.TopoClientTLSVolumeMount())
	}
	return c
}

func buildRuntimeOTELEnvVars(
	shard *multigresv1alpha1.Shard,
	component string,
) []corev1.EnvVar {
	clusterName := shard.Labels[metadata.LabelMultigresCluster]
	return multigresv1alpha1.BuildOTELEnvVarsWithResourceAttributes(
		shard.Spec.Observability,
		map[string]string{
			"multigres.project":   metadata.ResolveProjectRef(shard.Annotations, clusterName),
			"multigres.cluster":   clusterName,
			"multigres.component": component,
		},
	)
}

// buildPoolVolumes assembles the complete list of volumes for a pool pod.
// Conditionally includes the pgBackRest cert volume when backup is configured.
// buildPostgresConfigVolume projects the operator-rendered postgresql.conf from
// the per-shard config ConfigMap to the expected filename so pgctld picks it up
// via POSTGRES_INITDB_EXTRA_CONF.
func buildPostgresConfigVolume(shard *multigresv1alpha1.Shard) corev1.Volume {
	return corev1.Volume{
		Name: PostgresConfigVolumeName,
		VolumeSource: corev1.VolumeSource{
			ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{
					Name: PostgresConfigMapName(shard.Name),
				},
				Items: []corev1.KeyToPath{
					{Key: PostgresConfigMapKey, Path: "postgresql.conf"},
				},
			},
		},
	}
}

// buildPostgresExporterQueriesVolume projects the operator-owned custom
// queries ConfigMap into the pod for the postgres-exporter sidecar.
func buildPostgresExporterQueriesVolume(shard *multigresv1alpha1.Shard) corev1.Volume {
	return corev1.Volume{
		Name: PostgresExporterQueriesVolumeName,
		VolumeSource: corev1.VolumeSource{
			ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{
					Name: PostgresExporterQueriesConfigMapName(shard.Name),
				},
			},
		},
	}
}

func buildPoolVolumes(shard *multigresv1alpha1.Shard, cellName string) []corev1.Volume {
	volumes := []corev1.Volume{
		buildSharedBackupVolume(shard),
		buildSocketDirVolume(),
		buildPgHbaVolume(shard.Name),
		buildPostgresPasswordVolume(shard),
		buildPostgresConfigVolume(shard),
		buildPostgresExporterQueriesVolume(shard),
	}
	if initSecretsVol := buildPostgresInitSecretsVolume(shard); initSecretsVol != nil {
		volumes = append(volumes, *initSecretsVol)
	}
	volumes = append(volumes, buildPostgresMountsVolumes(shard)...)
	if certVol := buildPgBackRestCertVolume(shard); certVol != nil {
		volumes = append(volumes, *certVol)
	}
	if cipherVol := buildPgBackRestCipherKeyVolume(shard); cipherVol != nil {
		volumes = append(volumes, *cipherVol)
	}
	if shardTLSConfigured(shard) {
		volumes = append(volumes, buildShardTLSVolume(
			shard,
			multigresv1alpha1.ComponentMultiPoolerTLS,
		))
	}
	if multigresv1alpha1.TopoClientTLSConfigured(shard.Spec.GlobalTopoServer) {
		volumes = append(
			volumes,
			multigresv1alpha1.BuildTopoClientTLSVolume(shard.Spec.GlobalTopoServer),
		)
	}
	if otelVol, _ := multigresv1alpha1.BuildOTELSamplingVolume(
		shard.Spec.Observability,
	); otelVol != nil {
		volumes = append(volumes, *otelVol)
	}
	return volumes
}

// buildSharedBackupVolume creates the backup volume for pgbackrest.
// If type is Filesystem, references the shared PVC (per-shard).
// If type is S3 (or nil), uses an emptyDir for local scratch/spool.
func buildSharedBackupVolume(shard *multigresv1alpha1.Shard) corev1.Volume {
	// Default to EmptyDir (for S3 or no backup config)
	source := corev1.VolumeSource{
		EmptyDir: &corev1.EmptyDirVolumeSource{},
	}

	if shard.Spec.Backup != nil &&
		shard.Spec.Backup.Type == multigresv1alpha1.BackupTypeFilesystem {
		source = corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
				ClaimName: BuildSharedBackupPVCName(shard),
			},
		}
	}

	return corev1.Volume{
		Name:         BackupVolumeName,
		VolumeSource: source,
	}
}

// buildPgBackRestCertVolume creates the volume for pgBackRest TLS certificates.
// Returns nil if backup is not configured.
//
// Both modes use a projected volume to rename tls.crt → pgbackrest.crt and
// tls.key → pgbackrest.key, matching upstream pgctld/multipooler expectations.
// This makes the user-provided mode directly compatible with cert-manager's
// standard Secret output (ca.crt, tls.crt, tls.key).
//
//   - User-provided: projects from the single Secret specified in PgBackRestTLS.SecretName.
//   - Auto-generated: projects from two operator-managed Secrets
//     ({shard}-pgbackrest-ca and {shard}-pgbackrest-tls).
func buildPgBackRestCertVolume(shard *multigresv1alpha1.Shard) *corev1.Volume {
	if shard.Spec.Backup == nil {
		return nil
	}

	defaultMode := int32(0o440)

	// User-provided Secret: project with key renaming for cert-manager compatibility.
	// Cert-manager outputs ca.crt, tls.crt, tls.key — we rename to match upstream.
	if shard.Spec.Backup.PgBackRestTLS != nil &&
		shard.Spec.Backup.PgBackRestTLS.SecretName != "" {
		secretName := shard.Spec.Backup.PgBackRestTLS.SecretName
		return &corev1.Volume{
			Name: PgBackRestCertVolumeName,
			VolumeSource: corev1.VolumeSource{
				Projected: &corev1.ProjectedVolumeSource{
					DefaultMode: &defaultMode,
					Sources: []corev1.VolumeProjection{
						{
							Secret: &corev1.SecretProjection{
								LocalObjectReference: corev1.LocalObjectReference{
									Name: secretName,
								},
								Items: []corev1.KeyToPath{
									{Key: "ca.crt", Path: "ca.crt"},
									{Key: "tls.crt", Path: "pgbackrest.crt"},
									{Key: "tls.key", Path: "pgbackrest.key"},
								},
							},
						},
					},
				},
			},
		}
	}

	// Auto-generated: projected volume combining CA and server cert Secrets.
	// Renames tls.crt → pgbackrest.crt and tls.key → pgbackrest.key to match upstream.
	return &corev1.Volume{
		Name: PgBackRestCertVolumeName,
		VolumeSource: corev1.VolumeSource{
			Projected: &corev1.ProjectedVolumeSource{
				DefaultMode: &defaultMode,
				Sources: []corev1.VolumeProjection{
					{
						Secret: &corev1.SecretProjection{
							LocalObjectReference: corev1.LocalObjectReference{
								Name: shard.Name + "-pgbackrest-ca",
							},
							Items: []corev1.KeyToPath{
								{Key: "ca.crt", Path: "ca.crt"},
							},
						},
					},
					{
						Secret: &corev1.SecretProjection{
							LocalObjectReference: corev1.LocalObjectReference{
								Name: shard.Name + "-pgbackrest-tls",
							},
							Items: []corev1.KeyToPath{
								{Key: "tls.crt", Path: "pgbackrest.crt"},
								{Key: "tls.key", Path: "pgbackrest.key"},
							},
						},
					},
				},
			},
		},
	}
}

// buildPgBackRestCipherKeyVolume creates the volume for the pgBackRest backup
// encryption cipher key file. Returns nil if encryption is not configured.
func buildPgBackRestCipherKeyVolume(shard *multigresv1alpha1.Shard) *corev1.Volume {
	if shard.Spec.Backup == nil || shard.Spec.Backup.Encryption == nil {
		return nil
	}

	secretName := shard.Spec.Backup.Encryption.SecretName

	// secret must be readable by users.
	defaultMode := int32(0o444)
	return &corev1.Volume{
		Name: PgBackRestCipherKeyVolumeName,
		VolumeSource: corev1.VolumeSource{
			Secret: &corev1.SecretVolumeSource{
				SecretName:  secretName,
				DefaultMode: &defaultMode,
			},
		},
	}
}

// pgPasswordFileEnvVar returns a POSTGRES_PASSWORD_FILE env var pointing at the mounted
// postgres password Secret. pgctld reads this during initdb to set the
// superuser password in pg_authid, and multipooler uses it for admin connections.
func pgPasswordFileEnvVar() corev1.EnvVar {
	return corev1.EnvVar{
		Name:  "POSTGRES_PASSWORD_FILE",
		Value: PostgresPasswordFilePath,
	}
}

func pgInitSecretsFileEnvVar() corev1.EnvVar {
	return corev1.EnvVar{
		Name:  "POSTGRES_INIT_SECRETS_FILE",
		Value: PostgresInitSecretsFilePath,
	}
}

// pgUserEnvVar returns a POSTGRES_USER env var. pgctld uses it during initdb
// to set the superuser name; multipooler uses it to authenticate as admin.
func pgUserEnvVar(user string) corev1.EnvVar {
	return corev1.EnvVar{Name: "POSTGRES_USER", Value: postgresSuperuserOrDefault(user)}
}

// postgresSuperuserOrDefault returns the configured superuser name, or the
// upstream default "postgres" when unset.
func postgresSuperuserOrDefault(user string) string {
	if user == "" {
		return "postgres"
	}
	return user
}

// s3EnvVars returns the AWS environment variables needed for S3 backup.
// Returns nil if backup is not configured for S3.
func s3EnvVars(backup *multigresv1alpha1.BackupConfig) []corev1.EnvVar {
	if backup == nil ||
		backup.Type != multigresv1alpha1.BackupTypeS3 ||
		backup.S3 == nil {
		return nil
	}

	var envs []corev1.EnvVar

	if backup.S3.Region != "" {
		envs = append(envs, corev1.EnvVar{
			Name:  "AWS_REGION",
			Value: backup.S3.Region,
		})
	}

	if backup.S3.CredentialsSecret != "" {
		envs = append(envs, corev1.EnvVar{
			Name: "AWS_ACCESS_KEY_ID",
			ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{
						Name: backup.S3.CredentialsSecret,
					},
					Key: "AWS_ACCESS_KEY_ID",
				},
			},
		})
		envs = append(envs, corev1.EnvVar{
			Name: "AWS_SECRET_ACCESS_KEY",
			ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{
						Name: backup.S3.CredentialsSecret,
					},
					Key: "AWS_SECRET_ACCESS_KEY",
				},
			},
		})
	}

	return envs
}
