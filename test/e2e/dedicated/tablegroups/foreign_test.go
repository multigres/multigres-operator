//go:build e2e

package tablegroups_test

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
	"github.com/multigres/multigres-operator/test/e2e/framework"
)

const (
	foreignTablegroup = "legacy"
	foreignConnection = "legacy_db"
	externalName      = "external-db"
	externalPassword  = "external-secret"
	appRole           = "app_user"
	appPassword       = "app-secret"
	readOrder         = "SELECT served_by FROM app.orders WHERE id = 1"

	// externalScript runs a PostgreSQL that can be stopped and started again
	// without losing its pod, its address or its data: while /data/stop exists,
	// the server is not started again.
	externalScript = `
initdb -D /data/pg -U postgres --auth-local=trust --auth-host=scram-sha-256 --pwfile=<(echo "$EXTERNAL_PASSWORD")
echo "host all all all scram-sha-256" >> /data/pg/pg_hba.conf
while true; do
  if [ ! -e /data/stop ]; then postgres -D /data/pg -c listen_addresses='*' -c unix_socket_directories=/tmp || true; fi
  sleep 1
done`
)

// TestForeignTablegroupLifecycle takes a foreign tablegroup through its life on
// a real cluster: CREATE FOREIGN TABLEGROUP makes the operator run one pooler
// for an external PostgreSQL, the pooler survives an outage of that database,
// and DROP FOREIGN TABLEGROUP removes the pooler and leaves the database alone.
func TestForeignTablegroupLifecycle(t *testing.T) {
	ns := cluster.CreateNamespace(t)
	c, err := cluster.CRClient()
	require.NoError(t, err)
	external := startExternalPostgres(t, c, ns)

	cr := framework.MustLoadCluster("test/e2e/fixtures/base.yaml", ns)
	cr.Annotations = map[string]string{multigresv1alpha1.AnnotationDynamicTableGroups: "true"}
	ctx, cancel := context.WithTimeout(t.Context(), requestTimeout)
	require.NoError(t, c.Create(ctx, cr), "create opted-in cluster")
	cancel()
	cluster.WaitForAllPodsReady(t, ns)
	gw := framework.FindGatewayService(t, cluster, ns)
	framework.WaitForQueryServing(t, cluster, ns, gw)

	check := foreignCheck{
		lifecycleCheck: lifecycleCheck{
			client:    c,
			namespace: ns,
			name:      cr.Name,
			cell:      string(cr.Spec.Cells[0].Name),
		},
		external: external,
	}
	ctx, cancel = context.WithTimeout(t.Context(), requestTimeout)
	var defaultPods corev1.PodList
	err = c.List(ctx, &defaultPods, client.InNamespace(ns), client.MatchingLabels{
		metadata.LabelMultigresCluster: cr.Name, metadata.LabelMultigresDatabase: database,
		metadata.LabelMultigresTableGroup: "default", metadata.LabelMultigresPool: "default",
	})
	cancel()
	require.NoError(t, err, "list default pool pods for gateway SQL client")
	require.NotEmpty(t, defaultPods.Items, "default pool psql client")
	check.gateway = endpoint{namespace: ns, pod: defaultPods.Items[0].Name, host: gw}

	var topo multigresv1alpha1.TopoServer
	ctx, cancel = context.WithTimeout(t.Context(), requestTimeout)
	err = c.Get(ctx, client.ObjectKey{Namespace: ns, Name: check.topoName()}, &topo)
	cancel()
	require.NoError(t, err, "read the cluster's global topology configuration")
	require.NotNil(t, topo.Spec.Etcd)
	require.NotEmpty(t, topo.Spec.Etcd.RootPath)
	check.topoRoot = topo.Spec.Etcd.RootPath

	check.gateway.query(t, "CREATE TABLE default_probe (marker text PRIMARY KEY, checks integer)")
	check.gateway.query(t, "INSERT INTO default_probe VALUES ('still serving', 0)")
	external.query(t, "CREATE SCHEMA app")
	external.query(t, "CREATE TABLE app.orders (id int PRIMARY KEY, served_by text)")
	external.query(t, "INSERT INTO app.orders VALUES (1, 'external')")

	check.gateway.query(t, fmt.Sprintf(
		"CREATE CONNECTION %s OPTIONS (host '%s', port '5432', dbname '%s', user 'postgres', password '%s', sslmode 'disable')",
		foreignConnection,
		externalName,
		database,
		externalPassword,
	))
	id := check.create(t)
	check.requireClaim(t, id)
	pod := check.requirePoolerPod(t)
	check.waitForServing(t, id, clustermetadatapb.PoolerServingStatus_SERVING)
	require.NotEqual(t, "0", external.query(
		t,
		fmt.Sprintf(
			"SELECT count(*) FROM pg_stat_activity WHERE client_addr = '%s'",
			pod.Status.PodIP,
		),
	),
		"the pooler has no connection to the external database")
	check.gateway.checkDefault(t, 1)
	check.routeTables(t)

	// While the external database is down, the pooler says so and stays: neither
	// restarted nor replaced. The default tablegroup is not affected.
	external.stop(t)
	check.waitForServing(t, id, clustermetadatapb.PoolerServingStatus_DISABLED)
	check.gateway.checkDefault(t, 2)
	ctx, cancel = context.WithTimeout(t.Context(), requestTimeout)
	_, err = check.appPsql(ctx, readOrder)
	cancel()
	require.Error(t, err, "a statement on an external table while the external database is down")
	external.start(t)
	check.waitForServing(t, id, clustermetadatapb.PoolerServingStatus_SERVING)
	after := check.requirePoolerPod(t)
	require.Equal(t, pod.UID, after.UID, "the outage replaced the pooler pod")
	require.Zero(
		t,
		after.Status.ContainerStatuses[0].RestartCount,
		"the outage restarted the pooler",
	)
	check.waitForOrder(t)
	check.gateway.query(t, "ALTER FOREIGN TABLEGROUP "+foreignTablegroup+" DROP ALL TABLES")

	check.drop(t, id)
	require.Equal(
		t,
		"2",
		external.query(t, "SELECT count(*) FROM app.orders"),
		"the external table stays",
	)

	// A tablegroup created again under the same name is a new one, with a pooler
	// of its own.
	secondID := check.create(t)
	require.NotEqual(t, id, secondID, "recreated catalog ID")
	check.requireClaim(t, secondID)
	second := check.requirePoolerPod(t)
	require.NotEqual(
		t,
		pod.Name,
		second.Name,
		"the recreated tablegroup reuses the pooler's identity",
	)
	check.waitForServing(t, secondID, clustermetadatapb.PoolerServingStatus_SERVING)
	check.drop(t, secondID)

	check.gateway.query(t, "DROP CONNECTION "+foreignConnection)
	check.gateway.checkDefault(t, 3)
}

type foreignCheck struct {
	lifecycleCheck
	external externalPostgres
}

// create runs CREATE FOREIGN TABLEGROUP, which returns once the pooler that the
// operator started serves, and returns the tablegroup's catalog ID.
func (c foreignCheck) create(t *testing.T) int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 9*time.Minute)
	defer cancel()
	_, err := c.gateway.psql(
		ctx,
		"SET statement_timeout = '8min'",
		fmt.Sprintf(
			"CREATE FOREIGN TABLEGROUP %s CONNECTION %s",
			foreignTablegroup,
			foreignConnection,
		),
	)
	require.NoError(t, err, "CREATE FOREIGN TABLEGROUP")
	idText, state, _ := strings.Cut(c.gateway.query(t, c.catalogQuery()), "|")
	require.Equal(t, "active", state)
	id, err := strconv.ParseInt(idText, 10, 64)
	require.NoError(t, err)
	t.Logf("foreign tablegroup %s is active with catalog ID %d", foreignTablegroup, id)
	return id
}

func (c foreignCheck) catalogQuery() string {
	return fmt.Sprintf(
		"SELECT tablegroup_id, state FROM multigres.tablegroup WHERE name = '%s'",
		foreignTablegroup,
	)
}

// pods lists every pod of the tablegroup, whatever its component.
func (c foreignCheck) pods(ctx context.Context) ([]corev1.Pod, error) {
	var pods corev1.PodList
	err := c.client.List(ctx, &pods, client.InNamespace(c.namespace), client.MatchingLabels{
		metadata.LabelMultigresCluster: c.name, metadata.LabelMultigresDatabase: database,
		metadata.LabelMultigresTableGroup: foreignTablegroup,
	})
	return pods.Items, err
}

// requirePoolerPod waits for the tablegroup's only pod to be ready and checks
// that it is a pooler and nothing else: no PostgreSQL and no storage.
func (c foreignCheck) requirePoolerPod(t *testing.T) corev1.Pod {
	t.Helper()
	var pod corev1.Pod
	waitForCheck(t, "one ready foreign pooler pod", func(ctx context.Context) error {
		pods, err := c.pods(ctx)
		if err != nil {
			return err
		}
		if len(pods) != 1 {
			return fmt.Errorf("the foreign tablegroup has %d pods, want 1", len(pods))
		}
		pod = pods[0]
		for _, cond := range pod.Status.Conditions {
			if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
				return nil
			}
		}
		return fmt.Errorf("pod %s is not ready", pod.Name)
	})
	require.Equal(t, "foreign-pooler", pod.Labels[metadata.LabelAppComponent])
	require.Empty(t, pod.Spec.InitContainers)
	require.Len(t, pod.Spec.Containers, 1)
	require.Equal(t, "multipooler", pod.Spec.Containers[0].Name)
	for _, volume := range pod.Spec.Volumes {
		require.Nil(t, volume.PersistentVolumeClaim, "volume %s", volume.Name)
	}
	return pod
}

func (c foreignCheck) registrations(
	ctx context.Context,
	id int64,
) ([]*clustermetadatapb.Multipooler, error) {
	poolers, err := c.poolers(ctx)
	if err != nil {
		return nil, err
	}
	var found []*clustermetadatapb.Multipooler
	for _, pooler := range poolers {
		if pooler.GetShardRef().GetTableGroup() == foreignTablegroup ||
			pooler.GetTablegroupId() == id {
			found = append(found, pooler)
		}
	}
	return found, nil
}

// waitForServing waits until the tablegroup's only registered pooler is the
// primary of shard 0-inf and reports the given serving status.
func (c foreignCheck) waitForServing(
	t *testing.T,
	id int64,
	want clustermetadatapb.PoolerServingStatus,
) {
	t.Helper()
	waitForCheck(t, fmt.Sprintf("foreign pooler %s", want), func(ctx context.Context) error {
		poolers, err := c.registrations(ctx, id)
		if err != nil {
			return err
		}
		if len(poolers) != 1 {
			return fmt.Errorf("%d poolers are registered, want 1", len(poolers))
		}
		pooler := poolers[0]
		if pooler.GetTablegroupId() != id || pooler.GetShardRef().GetShard() != "0-inf" ||
			pooler.GetRoutingState().
				GetRole() !=
				clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY ||
			pooler.GetServingStatus() != want {
			return fmt.Errorf("observed %s", pooler)
		}
		return nil
	})
}

func (c foreignCheck) claimKey(id int64) string {
	return path.Join(c.databaseRoot(), topoclient.TableGroupClaimsDir, strconv.FormatInt(id, 10))
}

// requireClaim checks that the operator holds the tablegroup's provision claim.
func (c foreignCheck) requireClaim(t *testing.T, id int64) {
	t.Helper()
	waitForCheck(
		t,
		fmt.Sprintf("provision claim of catalog ID %d", id),
		func(ctx context.Context) error {
			keys, err := c.claimKeys(ctx)
			if err != nil {
				return err
			}
			data, ok := keys[c.claimKey(id)]
			if !ok {
				return fmt.Errorf("claim %s is missing", c.claimKey(id))
			}
			var claim clustermetadatapb.TableGroupProvisionClaim
			if err := proto.Unmarshal(data, &claim); err != nil {
				return err
			}
			owner := fmt.Sprintf("multigres-operator/%s/%s", c.namespace, c.name)
			if claim.GetProvisioner() != owner || claim.GetTablegroupId() != id {
				return fmt.Errorf("want a claim of %s for ID %d, got %s", owner, id, &claim)
			}
			return nil
		},
	)
}

// drop runs DROP FOREIGN TABLEGROUP and waits until the catalog row, the pod, the
// pooler's registration and the tablegroup's records in the global topology are
// gone.
func (c foreignCheck) drop(t *testing.T, id int64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 9*time.Minute)
	defer cancel()
	_, err := c.gateway.psql(
		ctx,
		"SET statement_timeout = '8min'",
		"DROP FOREIGN TABLEGROUP "+foreignTablegroup,
	)
	require.NoError(t, err, "DROP FOREIGN TABLEGROUP")
	waitForCheck(t, "foreign tablegroup removed", func(ctx context.Context) error {
		var pending []error
		if row, err := c.gateway.psql(ctx, c.catalogQuery()); err != nil || row != "" {
			pending = append(pending, fmt.Errorf("catalog entry %q (error: %v)", row, err))
		}
		if pods, err := c.pods(ctx); err != nil || len(pods) > 0 {
			pending = append(pending, fmt.Errorf("%d pods remain (error: %v)", len(pods), err))
		}
		if poolers, err := c.registrations(ctx, id); err != nil || len(poolers) > 0 {
			pending = append(
				pending,
				fmt.Errorf("%d registrations remain (error: %v)", len(poolers), err),
			)
		}
		keys, err := c.claimKeys(ctx)
		if err != nil {
			pending = append(pending, err)
		}
		for key := range keys {
			if key == c.claimKey(id) ||
				strings.HasPrefix(key, path.Join(c.databaseRoot(), foreignTablegroup)+"/") {
				pending = append(pending, fmt.Errorf("topology record remains: %s", key))
			}
		}
		return errors.Join(pending...)
	})
}

// routeTables registers the external database's tables and uses them through the
// gateway as an application role. The role has the same SCRAM verifier on both
// sides: the pooler logs in to the external database as the client, with keys
// that only work against that verifier.
func (c foreignCheck) routeTables(t *testing.T) {
	t.Helper()
	c.gateway.query(t, fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD '%s'", appRole, appPassword))
	verifier := c.gateway.query(
		t,
		fmt.Sprintf("SELECT rolpassword FROM pg_authid WHERE rolname = '%s'", appRole),
	)
	c.external.query(t, fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD '%s'", appRole, verifier))
	c.external.query(t, "GRANT USAGE ON SCHEMA app TO "+appRole)
	c.external.query(t, "GRANT ALL ON ALL TABLES IN SCHEMA app TO "+appRole)

	c.gateway.query(t, "ALTER FOREIGN TABLEGROUP "+foreignTablegroup+" ADD TABLES IN SCHEMA app")
	c.waitForOrder(t)
	ctx, cancel := context.WithTimeout(t.Context(), requestTimeout)
	defer cancel()
	_, err := c.appPsql(ctx, "INSERT INTO app.orders VALUES (2, 'gateway')")
	require.NoError(t, err, "write to the external table through the gateway")
	require.Equal(
		t,
		"gateway",
		c.external.query(t, "SELECT served_by FROM app.orders WHERE id = 2"),
	)
}

func (c foreignCheck) waitForOrder(t *testing.T) {
	t.Helper()
	waitForCheck(
		t,
		"the external table is read through the gateway",
		func(ctx context.Context) error {
			out, err := c.appPsql(ctx, readOrder)
			if err != nil {
				return err
			}
			if out != "external" {
				return fmt.Errorf("read %q", out)
			}
			return nil
		},
	)
}

// appPsql runs a statement through the gateway as the application role.
func (c foreignCheck) appPsql(ctx context.Context, stmt string) (string, error) {
	return kubectl(
		ctx,
		c.namespace,
		"exec",
		c.gateway.pod,
		"-c",
		"postgres",
		"--",
		"env",
		"PGPASSWORD="+appPassword,
		"PGCONNECT_TIMEOUT=5",
		"psql",
		"-XqAtw",
		"-v",
		"ON_ERROR_STOP=1",
		"-h",
		c.gateway.host,
		"-U",
		appRole,
		"-d",
		database,
		"-c",
		stmt,
	)
}

// externalPostgres is a PostgreSQL that no Multigres component manages.
type externalPostgres struct{ namespace string }

// startExternalPostgres runs one behind the service external-db. It uses the
// cluster's own PostgreSQL image, which the framework has already loaded.
func startExternalPostgres(t *testing.T, c client.Client, ns string) externalPostgres {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), requestTimeout)
	defer cancel()
	labels := map[string]string{"app": externalName}
	require.NoError(t, c.Create(ctx, &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: externalName, Namespace: ns},
		Spec:       corev1.ServiceSpec{Selector: labels, Ports: []corev1.ServicePort{{Port: 5432}}},
	}))
	require.NoError(t, c.Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: externalName, Namespace: ns, Labels: labels},
		Spec: corev1.PodSpec{
			SecurityContext: &corev1.PodSecurityContext{
				RunAsUser: ptr.To[int64](999),
				FSGroup:   ptr.To[int64](999),
			},
			TerminationGracePeriodSeconds: ptr.To[int64](0),
			Containers: []corev1.Container{{
				// Not "postgres": the framework runs its psql in a container of that name.
				Name:         externalName,
				Image:        multigresv1alpha1.DefaultPostgresImage,
				Command:      []string{"bash", "-ec", externalScript},
				Env:          []corev1.EnvVar{{Name: "EXTERNAL_PASSWORD", Value: externalPassword}},
				VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/data"}},
			}},
			Volumes: []corev1.Volume{
				{
					Name:         "data",
					VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
				},
			},
		},
	}))
	e := externalPostgres{ns}
	e.waitReady(t)
	return e
}

func (e externalPostgres) exec(ctx context.Context, command ...string) (string, error) {
	return kubectl(
		ctx,
		e.namespace,
		append([]string{"exec", externalName, "-c", externalName, "--"}, command...)...)
}

func (e externalPostgres) psql(ctx context.Context, stmt string) (string, error) {
	return e.exec(
		ctx,
		"psql",
		"-XqAtw",
		"-v",
		"ON_ERROR_STOP=1",
		"-h",
		"/tmp",
		"-U",
		"postgres",
		"-d",
		database,
		"-c",
		stmt,
	)
}

func (e externalPostgres) query(t *testing.T, stmt string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), requestTimeout)
	defer cancel()
	out, err := e.psql(ctx, stmt)
	require.NoError(t, err, "%s on the external database", stmt)
	return out
}

func (e externalPostgres) waitReady(t *testing.T) {
	t.Helper()
	waitForCheck(t, "external database accepts connections", func(ctx context.Context) error {
		_, err := e.psql(ctx, "SELECT 1")
		return err
	})
}

func (e externalPostgres) stop(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), requestTimeout)
	defer cancel()
	_, err := e.exec(
		ctx,
		"bash",
		"-ec",
		"touch /data/stop; pg_ctl -D /data/pg -m immediate -w stop",
	)
	require.NoError(t, err, "stop the external database")
}

func (e externalPostgres) start(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), requestTimeout)
	defer cancel()
	_, err := e.exec(ctx, "rm", "/data/stop")
	require.NoError(t, err, "start the external database")
	e.waitReady(t)
}
