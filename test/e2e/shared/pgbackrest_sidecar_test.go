//go:build e2e

package shared_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/multigres/multigres-operator/api/v1alpha1"
	shardctl "github.com/multigres/multigres-operator/pkg/resource-handler/controller/shard"
	"github.com/multigres/multigres-operator/test/e2e/framework"
)

const (
	pgbrFixture      = "test/e2e/fixtures/pgbackrest-sidecar/cluster.yaml"
	pgbrSidecar      = shardctl.PgBackRestSidecarContainerName
	pgbrPostgres     = "postgres"
	pgbrCipherSecret = "e2e-pgbr-cipher" //nolint:gosec // Test Secret object name.
)

func TestPgBackRestSidecar(t *testing.T) {
	for _, key := range []string{
		"OPERATOR_IMG", "E2E_POSTGRES_IMAGE", "E2E_MULTIADMIN_IMAGE",
		"E2E_MULTIADMIN_WEB_IMAGE", "E2E_MULTIPOOLER_IMAGE", "E2E_MULTIORCH_IMAGE", "E2E_MULTIGATEWAY_IMAGE",
	} {
		require.NotEmpty(t, os.Getenv(key), "load candidate image overrides: %s", key)
	}
	name := os.Getenv("E2E_PGBR_CLUSTER")
	if name == "" {
		name = fmt.Sprintf("e2e-pgbr-w6-%d-%x", os.Getpid(), time.Now().UnixNano())
	}
	require.True(t, strings.HasPrefix(name, "e2e-pgbr-w6-"), "use a distinct W6 Kind cluster name")
	out, err := exec.CommandContext(t.Context(), "kind", "get", "clusters").CombinedOutput()
	require.NoError(t, err, "%s", out)
	require.NotContains(t, strings.Fields(string(out)), name, "do not reuse an existing cluster")
	cluster, err := framework.NewDedicatedCluster(name)
	if err != nil {
		if !framework.ShouldKeepCluster(true) {
			// #nosec G204 G702 -- Kind's target is the unique test cluster checked above.
			_ = exec.Command("kind", "delete", "cluster", "--name", name).Run()
		}
		t.Fatalf("create dedicated Kind: %v", err)
	}
	t.Cleanup(func() {
		if !framework.ShouldKeepCluster(t.Failed()) {
			cluster.Destroy()
		}
	})

	ns := cluster.CreateNamespace(t)
	c, err := cluster.CRClient()
	require.NoError(t, err)
	p := &pgbr{cluster: cluster, c: c, ns: ns}
	p.createRepo(t)
	p.createCollector(t)
	p.cr = framework.MustLoadCluster(pgbrFixture, ns)
	require.Equal(t, os.Getenv("E2E_MULTIPOOLER_IMAGE"), string(p.cr.Spec.Images.Multipooler))
	require.Equal(t, os.Getenv("E2E_POSTGRES_IMAGE"), string(p.cr.Spec.Images.Postgres))
	require.NoError(t, c.Create(t.Context(), p.cr))
	s := p.waitShard(t, 3)
	primary, _ := p.livePods(t, s)

	// Candidate tag and image identity come from the live pod, not the fixture.
	p.savePodEvidence(t, primary)
	pgVersion := p.mustExec(t, primary.Name, pgbrPostgres, "pgbackrest", "version")
	sidecarVersion := p.mustExec(t, primary.Name, pgbrSidecar, "pgbackrest", "version")
	require.Regexp(t, `^pgBackRest [0-9]`, pgVersion)
	require.Equal(t, pgVersion, sidecarVersion)
	p.mustExec(t, primary.Name, pgbrSidecar, shardctl.PgBackRestSidecarBinary, "health")
	t.Logf("candidate binaries: %s", pgVersion)
	p.waitUpMetric(t)

	p.sql(t, primary.Name, `CREATE TABLE w6_restore (id int PRIMARY KEY, payload text);
INSERT INTO w6_restore VALUES (1, 'from backup'), (2, 'same repository');`)
	p.backup(t)
	// An additional replica has a fresh data claim, so it must restore instead
	// of starting from a previously replicated PGDATA directory.
	before := p.cr.DeepCopy()
	pool := p.cr.Spec.Databases[0].TableGroups[0].Shards[0].Spec.Pools["default"]
	pool.ReplicasPerCell = new(int32(4))
	p.cr.Spec.Databases[0].TableGroups[0].Shards[0].Spec.Pools["default"] = pool
	require.NoError(t, c.Patch(t.Context(), p.cr, client.MergeFrom(before)))
	s = p.waitShard(t, 4)
	fresh := shardctl.BuildPoolPodName(s, "default", "zone-a", 3)
	logs, err := cluster.Clientset.CoreV1().
		Pods(ns).
		GetLogs(fresh, &corev1.PodLogOptions{Container: "multipooler"}).
		DoRaw(t.Context())
	require.NoError(t, err)
	require.Contains(t, string(logs), "restoring from backup")
	require.Equal(t, "1:from backup,2:same repository", p.sql(t, fresh,
		`SELECT string_agg(id || ':' || payload, ',' ORDER BY id) FROM w6_restore`))
	t.Logf("fresh pod %s restored and served both expected rows", fresh)
	primary, standby := p.livePods(t, s)
	p.drain(t, primary, standby)
}

type pgbr struct {
	cluster *framework.Cluster
	c       client.Client
	cr      *api.MultigresCluster
	ns      string
}

func (p *pgbr) createRepo(t *testing.T) {
	t.Helper()
	name := "e2e-rwx-" + p.ns
	// hostPath does not apply the pod's fsGroup, so set the repository owner.
	path := p.cluster.PrepareStaticRWXHostPath(t, p.ns, "chown", "999:999")
	_, err := p.cluster.Clientset.CoreV1().
		PersistentVolumes().
		Create(t.Context(), &corev1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: corev1.PersistentVolumeSpec{
				Capacity: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse("1Gi"),
				},
				AccessModes: []corev1.PersistentVolumeAccessMode{
					corev1.ReadWriteMany,
				},
				PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
				StorageClassName:              "e2e-rwx",
				PersistentVolumeSource: corev1.PersistentVolumeSource{
					HostPath: &corev1.HostPathVolumeSource{Path: path},
				},
			},
		}, metav1.CreateOptions{})
	require.NoError(t, err)
	_, err = p.cluster.Clientset.CoreV1().Secrets(p.ns).Create(t.Context(), &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: pgbrCipherSecret},
		Data: map[string][]byte{
			shardctl.PgBackRestCipherKeyDataKey: []byte(`{"1":"test-only-passphrase"}`),
		},
	}, metav1.CreateOptions{})
	require.NoError(t, err)
}

func (p *pgbr) waitShard(t *testing.T, count int) *api.Shard {
	t.Helper()
	var shard *api.Shard
	var last string
	err := wait.PollUntilContextTimeout(
		t.Context(),
		2*time.Second,
		10*time.Minute,
		true,
		func(ctx context.Context) (bool, error) {
			var items api.ShardList
			if err := p.c.List(ctx, &items, client.InNamespace(p.ns)); err != nil {
				return false, err
			}
			if len(items.Items) != 1 {
				last = fmt.Sprintf("%d shards", len(items.Items))
				return false, nil
			}
			shard = &items.Items[0]
			last = fmt.Sprintf("phase %s, roles %v", shard.Status.Phase, shard.Status.PodRoles)
			if shard.Status.Phase != api.PhaseHealthy || !shard.Status.OrchReady {
				return false, nil
			}
			primaries, ready := 0, 0
			for name, role := range shard.Status.PodRoles {
				if role != "PRIMARY" && role != "REPLICA" {
					continue
				}
				if role == "PRIMARY" {
					primaries++
				}
				pod, err := p.cluster.Clientset.CoreV1().
					Pods(p.ns).
					Get(ctx, name, metav1.GetOptions{})
				if apierrors.IsNotFound(err) {
					continue
				}
				if err != nil {
					return false, err
				}
				if pod.DeletionTimestamp == nil &&
					slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
						return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
					}) {
					ready++
				}
			}
			return primaries == 1 && ready == count, nil
		},
	)
	require.NoError(t, err, "settle shard: %s", last)
	return shard
}

func (p *pgbr) livePods(t *testing.T, s *api.Shard) (primary, standby *corev1.Pod) {
	t.Helper()
	for name, role := range s.Status.PodRoles {
		if role != "PRIMARY" && role != "REPLICA" {
			continue
		}
		pod, err := p.cluster.Clientset.CoreV1().
			Pods(p.ns).
			Get(t.Context(), name, metav1.GetOptions{})
		require.NoError(t, err)
		if role == "PRIMARY" {
			primary = pod
		} else {
			standby = pod
		}
	}
	require.NotNil(t, primary)
	require.NotNil(t, standby)
	return primary, standby
}

func (p *pgbr) exec(ctx context.Context, pod, container string, args ...string) (string, error) {
	cmd := append(
		[]string{
			"--kubeconfig",
			p.cluster.Kubeconfig,
			"-n",
			p.ns,
			"exec",
			pod,
			"-c",
			container,
			"--",
		},
		args...)
	// #nosec G204 G702 -- Commands and the Kubernetes context are specific to this Kind test.
	out, err := exec.CommandContext(ctx, "kubectl", cmd...).CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

func (p *pgbr) mustExec(t *testing.T, pod, container string, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	out, err := p.exec(ctx, pod, container, args...)
	require.NoError(t, err, "%s/%s: %s", pod, container, out)
	return out
}

func (p *pgbr) sql(t *testing.T, pod, query string) string {
	t.Helper()
	return p.mustExec(t, pod, pgbrPostgres, "sh", "-ec",
		`PGPASSWORD=$(cat "$POSTGRES_PASSWORD_FILE"); export PGPASSWORD; exec psql "$@"`,
		"psql", "-wXAt", "-v", "ON_ERROR_STOP=1",
		"-h", shardctl.PostgresSocketDir, "-U", "postgres", "-d", "postgres", "-c", query)
}

func (p *pgbr) backup(t *testing.T) {
	t.Helper()
	svc := "http:" + p.cr.Name + "-multiadmin:http"
	rest := p.cluster.Clientset.CoreV1().RESTClient()
	body := `{"database":"postgres","tableGroup":"default","shard":"0-inf","type":"full","forcePrimary":false}`
	var job struct {
		JobID string `json:"jobId"`
	}
	raw, err := rest.Post().Namespace(p.ns).Resource("services").Name(svc).SubResource("proxy").
		Suffix("api", "v1", "backups").
		SetHeader("Content-Type", "application/json").Body([]byte(body)).DoRaw(t.Context())
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &job))
	require.NotEmpty(t, job.JobID)
	var result struct{ Status, BackupID, ErrorMessage string }
	err = wait.PollUntilContextTimeout(
		t.Context(),
		3*time.Second,
		6*time.Minute,
		true,
		func(ctx context.Context) (bool, error) {
			raw, err := rest.Get().
				Namespace(p.ns).
				Resource("services").
				Name(svc).
				SubResource("proxy").
				Suffix("api", "v1", "jobs", job.JobID).
				Param("database", "postgres").
				Param("table_group", "default").
				Param("shard", "0-inf").
				DoRaw(ctx)
			if err != nil {
				return false, nil
			}
			if err := json.Unmarshal(raw, &result); err != nil {
				return false, err
			}
			if strings.HasSuffix(result.Status, "FAILED") {
				return false, fmt.Errorf("backup %s failed: %s", job.JobID, result.ErrorMessage)
			}
			return strings.HasSuffix(result.Status, "COMPLETED"), nil
		},
	)
	require.NoError(t, err)
	require.NotEmpty(t, result.BackupID)
	t.Logf("completed standby backup job=%s backup=%s", job.JobID, result.BackupID)
}

func (p *pgbr) drain(t *testing.T, primary, standby *corev1.Pod) {
	t.Helper()
	p.sql(t, primary.Name, `CREATE TABLE w6_drain AS SELECT generate_series(1,5000) AS i`)
	segment := p.sql(t, primary.Name, `SELECT pg_walfile_name(pg_current_wal_lsn())`)
	require.Regexp(t, `^[0-9A-F]{24}$`, segment)
	archived := regexp.MustCompile(`/` + segment + `(?:\.partial)?-[0-9a-fA-F]{40}`)
	require.NotRegexp(
		t,
		archived,
		p.mustExec(t, standby.Name, pgbrSidecar, "find", shardctl.BackupMountPath, "-type", "f"),
		"segment must still be open before termination",
	)
	pods := p.cluster.Clientset.CoreV1().Pods(p.ns)
	require.NoError(
		t,
		pods.Delete(
			t.Context(),
			primary.Name,
			metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &primary.UID}},
		),
	)
	require.NoError(
		t,
		wait.PollUntilContextTimeout(
			t.Context(),
			time.Second,
			5*time.Minute,
			true,
			func(ctx context.Context) (bool, error) {
				pod, err := pods.Get(ctx, primary.Name, metav1.GetOptions{})
				if apierrors.IsNotFound(err) {
					return true, nil
				}
				if err != nil {
					return false, err
				}
				return pod.UID != primary.UID, nil
			},
		),
	)
	files := p.mustExec(
		t,
		standby.Name,
		pgbrSidecar,
		"find",
		shardctl.BackupMountPath,
		"-type",
		"f",
	)
	require.Regexp(
		t,
		archived,
		files,
		"final WAL segment must be present after graceful termination",
	)
	t.Logf("archive at primary termination: %s", archived.FindString(files))
	p.waitShard(t, 4)
}

func (p *pgbr) savePodEvidence(t *testing.T, pod *corev1.Pod) {
	t.Helper()
	statuses := map[string]corev1.ContainerStatus{}
	for _, s := range pod.Status.InitContainerStatuses {
		statuses[s.Name] = s
	}
	for i, role := range []struct{ name, key string }{{pgbrSidecar, "E2E_MULTIPOOLER_IMAGE"}, {pgbrPostgres, "E2E_POSTGRES_IMAGE"}} {
		s := statuses[role.name]
		require.Equal(t, role.name, pod.Spec.InitContainers[i].Name)
		require.Equal(t, os.Getenv(role.key), pod.Spec.InitContainers[i].Image)
		require.NotNil(t, s.State.Running)
		require.NotEmpty(t, s.ImageID)
		t.Logf("%s/%s: tag=%s imageID=%s", pod.Name, s.Name, s.Image, s.ImageID)
	}
	data, err := json.MarshalIndent(pod, "", "  ")
	require.NoError(t, err)
	p.save(t, "pod.json", data)
}

func (p *pgbr) save(t *testing.T, name string, data []byte) {
	t.Helper()
	dir := os.Getenv("E2E_PGBR_EVIDENCE_DIR")
	if dir == "" {
		t.Logf("%s: %s", name, data)
		return
	}
	// #nosec G703 -- The local test runner explicitly selects the artifact directory.
	require.NoError(t, os.MkdirAll(dir, 0o700))
	file := filepath.Join(dir, name)
	// #nosec G703 -- The only names are fixed artifacts in the requested test directory.
	require.NoError(t, os.WriteFile(file, data, 0o600))
	t.Logf("saved %s", file)
}

func (p *pgbr) createCollector(t *testing.T) {
	t.Helper()
	// A namespaced OTLP sink exposes the received gauge for this test, without
	// giving pgbackrestd an HTTP listener.
	manifest := `apiVersion: v1
kind: ConfigMap
metadata: {name: w6-otel}
data:
  collector.yaml: |
    receivers:
      otlp:
        protocols:
          http: {endpoint: '0.0.0.0:4318'}
    exporters:
      prometheus:
        endpoint: '0.0.0.0:8889'
        resource_to_telemetry_conversion: {enabled: true}
    service:
      pipelines:
        metrics: {receivers: [otlp], exporters: [prometheus]}
---
apiVersion: v1
kind: Service
metadata: {name: w6-otel}
spec:
  selector: {app: w6-otel}
  ports:
    - {name: otlp, port: 4318}
    - {name: metrics, port: 8889}
---
apiVersion: v1
kind: Pod
metadata:
  name: w6-otel
  labels: {app: w6-otel}
spec:
  containers:
    - name: collector
      image: otel/opentelemetry-collector-contrib:0.120.0
      args: ['--config=/config/collector.yaml']
      volumeMounts: [{name: config, mountPath: /config, readOnly: true}]
  volumes: [{name: config, configMap: {name: w6-otel}}]
`
	// #nosec G204 G702 -- Apply only to the test namespace in the local Kind cluster.
	cmd := exec.CommandContext(
		t.Context(),
		"kubectl",
		"--kubeconfig",
		p.cluster.Kubeconfig,
		"-n",
		p.ns,
		"apply",
		"-f",
		"-",
	)
	cmd.Stdin = strings.NewReader(manifest)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", out)
}

func (p *pgbr) waitUpMetric(t *testing.T) {
	t.Helper()
	var sample string
	err := wait.PollUntilContextTimeout(
		t.Context(),
		3*time.Second,
		2*time.Minute,
		true,
		func(ctx context.Context) (bool, error) {
			out, err := p.cluster.Clientset.CoreV1().Services(p.ns).
				ProxyGet("http", "w6-otel", "metrics", "/metrics", nil).DoRaw(ctx)
			if err != nil {
				return false, nil
			}
			for line := range strings.SplitSeq(string(out), "\n") {
				if strings.HasPrefix(line, "pgbackrest_server_up{") &&
					strings.Contains(line, `multigres_component="pgbackrestd"`) &&
					strings.HasSuffix(line, " 1") {
					sample = line
					return true, nil
				}
			}
			return false, nil
		},
	)
	require.NoError(t, err, "collector must observe pgbackrest.server.up=1 from pgbackrestd")
	t.Log(sample)
	p.save(t, "up.prom", []byte(sample+"\n"))
}
