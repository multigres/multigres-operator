package shard

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"hash/fnv"
	"path"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
	nameutil "github.com/multigres/multigres-operator/pkg/util/name"
)

const (
	// defaultTerminationGracePeriod gives multipooler time to gracefully close
	// connections and set NOT_SERVING in etcd before SIGKILL.
	defaultTerminationGracePeriod int64 = 30

	// DefaultPoolReplicas is the default number of replicas for a pool cell if not specified.
	DefaultPoolReplicas int32 = 1

	// PoolerDataReadyCondition is the readiness-gate condition maintained from
	// multipooler's PostgreSQL and consensus status. The headless Service
	// publishes not-ready addresses, so making data health truthful does not
	// make the control plane or pod DNS unreachable.
	PoolerDataReadyCondition corev1.PodConditionType = "multigres.com/pooler-data-ready"
)

// BuildPoolPodName constructs the deterministic name for a pool pod at the
// given index. The base name is generated using PodConstraints (60 chars) and
// the index is appended as a suffix.
func BuildPoolPodName(shard *multigresv1alpha1.Shard, poolName, cellName string, index int) string {
	clusterName := shard.Labels["multigres.com/cluster"]
	baseName := nameutil.JoinWithConstraints(
		nameutil.PodConstraints,
		clusterName,
		string(shard.Spec.DatabaseName),
		string(shard.Spec.TableGroupName),
		string(shard.Spec.ShardName),
		"pool",
		poolName,
		cellName,
	)
	return fmt.Sprintf("%s-%d", baseName, index)
}

// BuildPoolPod creates a Pod for a shard pool in a specific cell at the given
// replica index. It reuses the existing container and volume builders from
// containers.go and sets operator-specific metadata (finalizer, spec-hash).
func BuildPoolPod(
	shard *multigresv1alpha1.Shard,
	poolName string,
	cellName string,
	poolSpec multigresv1alpha1.PoolSpec,
	index int,
	scheme *runtime.Scheme,
) (*corev1.Pod, error) {
	if err := validatePoolRuntimeIdentity(poolSpec); err != nil {
		return nil, err
	}

	podName := BuildPoolPodName(shard, poolName, cellName, index)
	clusterName := shard.Labels["multigres.com/cluster"]
	labels := buildPoolLabelsWithCell(shard, poolName, cellName)

	// Construct volumes: reuse shared volumes and prepend the per-pod data PVC.
	dataPVCName := BuildPoolDataPVCName(shard, poolName, cellName, index)
	volumes := buildPoolVolumes(shard, cellName)
	volumes = append([]corev1.Volume{{
		Name: DataVolumeName,
		VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
				ClaimName: dataPVCName,
			},
		},
	}}, volumes...)

	serviceID := BuildPoolServiceID(podName)
	headlessServiceName := buildHeadlessServiceName(shard, poolName, cellName)
	multipooler := buildMultipoolerContainer(shard, poolSpec, poolName, cellName, serviceID)
	// Supply the advertised address so failed hostname discovery cannot register
	// a short pod name that other pods cannot resolve. The cluster.local suffix
	// matches the operator's topology addresses and pgBackRest certificate SANs.
	multipooler.Args = append(
		multipooler.Args,
		fmt.Sprintf(
			"--hostname=%s.%s.%s.svc.cluster.local",
			podName,
			headlessServiceName,
			shard.Namespace,
		),
	)

	annotations := map[string]string{
		metadata.AnnotationSpecHash: "", // placeholder, computed below
		metadata.AnnotationProjectRef: metadata.ResolveProjectRef(
			shard.Annotations,
			clusterName,
		),
		metadata.AnnotationPrometheusScrape: "true",
		metadata.AnnotationPrometheusPort:   "9187",
		metadata.AnnotationPrometheusPath:   "/metrics",
	}
	if h := shard.Annotations[metadata.AnnotationPostgresConfigHash]; h != "" {
		annotations[metadata.AnnotationPostgresConfigHash] = h
	}
	if h := shard.Annotations[metadata.AnnotationPostgresReloadHash]; h != "" {
		annotations[metadata.AnnotationPostgresReloadHash] = h
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        podName,
			Namespace:   shard.Namespace,
			Labels:      labels,
			Annotations: annotations,
		},
		Spec: corev1.PodSpec{
			ImagePullSecrets:              shard.Spec.Images.ImagePullSecrets,
			SecurityContext:               buildPoolPodSecurityContext(poolSpec),
			TerminationGracePeriodSeconds: ptr.To(defaultTerminationGracePeriod),
			ReadinessGates: []corev1.PodReadinessGate{
				{ConditionType: PoolerDataReadyCondition},
			},
			// pgctld is the native sidecar so it outlives multipooler on pod
			// termination, see docs/development/pod-management-design.md §6.
			InitContainers: []corev1.Container{
				buildPgctldSidecar(shard, poolSpec),
			},
			Containers: []corev1.Container{
				multipooler,
				buildPostgresExporterContainer(shard),
			},
			Volumes:      volumes,
			Affinity:     poolSpec.Affinity,
			Tolerations:  poolSpec.Tolerations,
			NodeSelector: shard.Spec.CellTopologyLabels[multigresv1alpha1.CellName(cellName)],
			// Hostname is set to the pod name for DNS resolution via headless service.
			Hostname:  podName,
			Subdomain: headlessServiceName,
		},
	}

	if shard.Spec.Backup != nil &&
		shard.Spec.Backup.S3 != nil &&
		shard.Spec.Backup.S3.ServiceAccountName != "" {
		pod.Spec.ServiceAccountName = shard.Spec.Backup.S3.ServiceAccountName
	}

	pod.Annotations[metadata.AnnotationSpecHash] = ComputeSpecHash(pod)

	if err := ctrl.SetControllerReference(shard, pod, scheme); err != nil {
		return nil, fmt.Errorf("failed to set controller reference: %w", err)
	}

	return pod, nil
}

func buildPoolPodSecurityContext(poolSpec multigresv1alpha1.PoolSpec) *corev1.PodSecurityContext {
	if poolSpec.FSGroup == nil {
		return nil
	}

	fsGroup := *poolSpec.FSGroup
	// With the default policy (Always), kubelet walks the whole volume and ORs
	// in g+rw on every mount, including the remount it does after its own
	// restart while the pod keeps running. That turns the 0600 libpq pgpass
	// file into 0660, libpq then ignores it, and replication stops
	// authenticating. OnRootMismatch applies ownership once, on first mount,
	// and also avoids a full recursive walk of pg_data on every pod start.
	return &corev1.PodSecurityContext{
		FSGroup:             &fsGroup,
		FSGroupChangePolicy: ptr.To(corev1.FSGroupChangeOnRootMismatch),
	}
}

const (
	// DefaultPostgresUID and DefaultPostgresGID identify the postgres user in
	// the pgctld image. That image declares USER postgres by name, so
	// Kubernetes needs the numeric identity to enforce RunAsNonRoot. This is a
	// property of every pgctld build, not of any one tag, so it is applied
	// whenever the spec leaves the identity unset — see effectivePgctldIdentity.
	DefaultPostgresUID int64 = 999
	DefaultPostgresGID int64 = 999

	// DefaultMultipoolerUID and DefaultMultipoolerGID preserve the operator's
	// existing default pool container identity. fsGroup must not override them.
	DefaultMultipoolerUID int64 = DefaultPostgresUID
	DefaultMultipoolerGID int64 = DefaultPostgresGID

	// DefaultPostgresExporterUID and DefaultPostgresExporterGID preserve the
	// operator's existing exporter identity. fsGroup must not override them.
	DefaultPostgresExporterUID int64 = DefaultPostgresUID
	DefaultPostgresExporterGID int64 = DefaultPostgresGID
)

// buildContainerSecurityContext returns a non-root SecurityContext with
// optional, independently configured process identity. Pod-level fsGroup is
// deliberately not accepted here because it only controls supplementary volume
// access.
func buildContainerSecurityContext(runAsUser, runAsGroup *int64) *corev1.SecurityContext {
	sc := &corev1.SecurityContext{
		RunAsNonRoot: ptr.To(true),
	}
	if runAsUser != nil {
		sc.RunAsUser = ptr.To(*runAsUser)
	}
	if runAsGroup != nil {
		sc.RunAsGroup = ptr.To(*runAsGroup)
	}
	return sc
}

func buildPgctldSecurityContext(
	config multigresv1alpha1.ContainerConfig,
) *corev1.SecurityContext {
	runAsUser, runAsGroup := effectivePgctldIdentity(config)
	return buildContainerSecurityContext(runAsUser, runAsGroup)
}

func effectivePgctldIdentity(
	config multigresv1alpha1.ContainerConfig,
) (runAsUser, runAsGroup *int64) {
	runAsUser = config.RunAsUser
	runAsGroup = config.RunAsGroup
	if runAsUser == nil {
		runAsUser = ptr.To(DefaultPostgresUID)
	}
	if runAsGroup == nil {
		runAsGroup = ptr.To(DefaultPostgresGID)
	}
	return runAsUser, runAsGroup
}

func effectiveMultipoolerIdentity(
	pool multigresv1alpha1.PoolSpec,
) (runAsUser, runAsGroup *int64) {
	runAsUser = pool.Multipooler.RunAsUser
	runAsGroup = pool.Multipooler.RunAsGroup
	if runAsUser == nil && pool.Postgres.RunAsUser != nil {
		runAsUser = ptr.To(*pool.Postgres.RunAsUser)
	}
	// The group must match too: replacing a file in PGDATA preserves its group,
	// which only a member of that group may do.
	if runAsGroup == nil && pool.Postgres.RunAsGroup != nil {
		runAsGroup = ptr.To(*pool.Postgres.RunAsGroup)
	}
	if runAsUser == nil {
		runAsUser = ptr.To(DefaultMultipoolerUID)
	}
	if runAsGroup == nil {
		runAsGroup = ptr.To(DefaultMultipoolerGID)
	}
	return runAsUser, runAsGroup
}

func buildMultipoolerSecurityContext(
	pool multigresv1alpha1.PoolSpec,
) *corev1.SecurityContext {
	runAsUser, runAsGroup := effectiveMultipoolerIdentity(pool)
	return buildContainerSecurityContext(runAsUser, runAsGroup)
}

func validatePoolRuntimeIdentity(pool multigresv1alpha1.PoolSpec) error {
	if pool.Multipooler.RunAsUser == nil {
		return nil
	}
	if pool.Postgres.RunAsUser == nil {
		return fmt.Errorf(
			"multipooler runAsUser %d requires matching postgres runAsUser because both access PGDATA",
			*pool.Multipooler.RunAsUser,
		)
	}
	if *pool.Postgres.RunAsUser != *pool.Multipooler.RunAsUser {
		return fmt.Errorf(
			"postgres runAsUser %d and multipooler runAsUser %d must match because both access PGDATA",
			*pool.Postgres.RunAsUser,
			*pool.Multipooler.RunAsUser,
		)
	}
	return nil
}

// buildHeadlessServiceName constructs the headless service name for DNS
// resolution. Matches the naming used by pool_service.go.
func buildHeadlessServiceName(shard *multigresv1alpha1.Shard, poolName, cellName string) string {
	clusterName := shard.Labels["multigres.com/cluster"]
	return nameutil.JoinWithConstraints(
		nameutil.ServiceConstraints,
		clusterName,
		string(shard.Spec.DatabaseName),
		string(shard.Spec.TableGroupName),
		string(shard.Spec.ShardName),
		"pool",
		poolName,
		cellName,
		"headless",
	)
}

// ComputeSpecHash produces a deterministic FNV-1a hex string over the operator-
// managed pod spec fields that should trigger a rolling update when changed.
//
// Fields include images, pull policies and secret references, commands, args,
// env vars, resources, volume mounts, probes, security contexts, readiness
// gates, affinity, node selector and priority class.
//
// Hash write errors are discarded throughout because hash.Hash.Write never returns an error
// per the hash.Hash interface contract (it panics on failure instead).
func ComputeSpecHash(pod *corev1.Pod) string {
	h := fnv.New32a()
	spec := &pod.Spec

	hashContainers(h, spec.InitContainers)
	hashContainers(h, spec.Containers)

	for _, secret := range spec.ImagePullSecrets {
		_, _ = fmt.Fprintf(h, "imagePullSecret=%s", secret.Name)
	}

	if len(spec.ReadinessGates) > 0 {
		if b, err := json.Marshal(spec.ReadinessGates); err == nil {
			_, _ = fmt.Fprintf(h, "readinessGates=%s", b)
		}
	}

	for _, v := range spec.Volumes {
		if b, err := json.Marshal(v); err == nil {
			_, _ = h.Write(b)
		}
	}

	if spec.Affinity != nil {
		if b, err := json.Marshal(spec.Affinity); err == nil {
			_, _ = h.Write(b)
		}
	}

	if len(spec.Tolerations) > 0 {
		if b, err := json.Marshal(spec.Tolerations); err == nil {
			_, _ = h.Write(b)
		}
	}

	if spec.NodeSelector != nil {
		keys := sortedKeys(spec.NodeSelector)
		for _, k := range keys {
			_, _ = fmt.Fprintf(h, "%s=%s", k, spec.NodeSelector[k])
		}
	}

	if spec.TerminationGracePeriodSeconds != nil {
		_, _ = fmt.Fprintf(h, "tgp=%d", *spec.TerminationGracePeriodSeconds)
	}

	if spec.PriorityClassName != "" {
		_, _ = fmt.Fprintf(h, "priorityClass=%s", spec.PriorityClassName)
	}

	if spec.ServiceAccountName != "" {
		_, _ = fmt.Fprintf(h, "sa=%s", spec.ServiceAccountName)
	}

	if spec.SecurityContext != nil {
		if b, err := json.Marshal(spec.SecurityContext); err == nil {
			_, _ = fmt.Fprintf(h, "podsc=%s", b)
		}
	}

	if v := pod.Annotations[metadata.AnnotationPostgresConfigHash]; v != "" {
		_, _ = fmt.Fprintf(h, "pgcfg=%s", v)
	}

	return hex.EncodeToString(h.Sum(nil))
}

// Older operators left the pull policy to Kubernetes and omitted it from
// the hash. Preserve that hash when the requested policy matches the one
// Kubernetes already assigned, so upgrading alone does not roll those pods.
func defaultImagePullPolicy(image string) corev1.PullPolicy {
	name, _, hasDigest := strings.Cut(image, "@")
	_, tag, hasTag := strings.Cut(path.Base(name), ":")
	if tag == "latest" || (!hasTag && !hasDigest) {
		return corev1.PullAlways
	}
	return corev1.PullIfNotPresent
}

func hashContainers(h hash.Hash32, containers []corev1.Container) {
	for _, c := range containers {
		_, _ = fmt.Fprintf(h, "name=%s", c.Name)
		_, _ = fmt.Fprintf(h, "image=%s", c.Image)
		if c.ImagePullPolicy != "" && c.ImagePullPolicy != defaultImagePullPolicy(c.Image) {
			_, _ = fmt.Fprintf(h, "imagePullPolicy=%s", c.ImagePullPolicy)
		}
		for _, cmd := range c.Command {
			_, _ = fmt.Fprintf(h, "cmd=%s", cmd)
		}
		for _, arg := range c.Args {
			_, _ = fmt.Fprintf(h, "arg=%s", arg)
		}
		for _, e := range c.Env {
			_, _ = fmt.Fprintf(h, "env=%s=%s", e.Name, e.Value)
			if e.ValueFrom != nil {
				if b, err := json.Marshal(e.ValueFrom); err == nil {
					_, _ = fmt.Fprintf(h, "envValFrom=%s=%s", e.Name, b)
				}
			}
		}
		for _, ef := range c.EnvFrom {
			if b, err := json.Marshal(ef); err == nil {
				_, _ = fmt.Fprintf(h, "envFromSrc=%s", b)
			}
		}
		if b, err := json.Marshal(c.Resources); err == nil {
			_, _ = fmt.Fprintf(h, "res=%s", b)
		}
		for _, vm := range c.VolumeMounts {
			if b, err := json.Marshal(vm); err == nil {
				_, _ = fmt.Fprintf(h, "vm=%s", b)
			}
		}
		if c.SecurityContext != nil {
			if b, err := json.Marshal(c.SecurityContext); err == nil {
				_, _ = fmt.Fprintf(h, "sc=%s", b)
			}
		}
		for _, probe := range []struct {
			name  string
			value *corev1.Probe
		}{
			{name: "startup", value: c.StartupProbe},
			{name: "liveness", value: c.LivenessProbe},
			{name: "readiness", value: c.ReadinessProbe},
		} {
			if probe.value == nil {
				continue
			}
			if b, err := json.Marshal(probe.value); err == nil {
				_, _ = fmt.Fprintf(h, "%sProbe=%s", probe.name, b)
			}
		}
	}
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
