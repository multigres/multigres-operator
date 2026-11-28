//go:build e2e

package deletion_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	shardcontroller "github.com/multigres/multigres-operator/pkg/resource-handler/controller/shard"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
	"github.com/multigres/multigres-operator/test/e2e/framework"
)

// TestClusterDeletion verifies that deleting a MultigresCluster triggers
// cascading deletion of all child resources (CRDs and Kubernetes resources).
func TestClusterDeletion(t *testing.T) {
	t.Parallel()
	ns := cluster.CreateNamespace(t)
	c, err := cluster.CRClient()
	if err != nil {
		t.Fatalf("create CR client: %v", err)
	}
	ctx := context.Background()

	// Load and create the minimal sample.
	cr := framework.MustLoadCluster("config/samples/minimal.yaml", ns)
	cr.Name = "delete-me" // distinct name for clarity in logs
	if err := c.Create(ctx, cr); err != nil {
		t.Fatalf("create MultigresCluster: %v", err)
	}

	// Wait for full provisioning.
	cluster.WaitForAllPodsReady(t, ns)
	t.Log("cluster fully provisioned, initiating deletion...")

	// Delete the cluster.
	clusterKey := client.ObjectKeyFromObject(cr)
	if err := c.Delete(ctx, cr); err != nil {
		t.Fatalf("delete MultigresCluster: %v", err)
	}

	// Wait for the MultigresCluster object to disappear.
	pollCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	err = wait.PollUntilContextCancel(pollCtx, 3*time.Second, true, func(ctx context.Context) (bool, error) {
		err := c.Get(ctx, clusterKey, &multigresv1alpha1.MultigresCluster{})
		return apierrors.IsNotFound(err), nil
	})
	if err != nil {
		t.Fatalf("MultigresCluster not deleted: %v", err)
	}

	// Verify child CRDs are cleaned up.
	framework.WaitForEmpty(t, c, ns,
		&multigresv1alpha1.CellList{},
		func(l *multigresv1alpha1.CellList) int { return len(l.Items) },
		"Cells", 3*time.Minute,
	)
	framework.WaitForEmpty(t, c, ns,
		&multigresv1alpha1.TopoServerList{},
		func(l *multigresv1alpha1.TopoServerList) int { return len(l.Items) },
		"TopoServers", 3*time.Minute,
	)

	// Verify Kubernetes resources are cleaned up.
	framework.WaitForEmpty(t, c, ns,
		&appsv1.DeploymentList{},
		func(l *appsv1.DeploymentList) int { return len(l.Items) },
		"Deployments", 3*time.Minute,
	)
	framework.WaitForEmpty(t, c, ns,
		&appsv1.StatefulSetList{},
		func(l *appsv1.StatefulSetList) int { return len(l.Items) },
		"StatefulSets", 3*time.Minute,
	)
	framework.WaitForEmpty(t, c, ns,
		&corev1.ServiceList{},
		func(l *corev1.ServiceList) int { return len(l.Items) },
		"Services", 3*time.Minute,
	)
}

// TestClusterDeletionAfterSwitchingToExternalTopo verifies that retained PVCs
// from a previously managed topology server are still cleaned up when the
// cluster is later deleted. This covers the case where the TopoServer and its
// StatefulSet were retired by a finished move to an external topology before
// cluster deletion starts.
func TestClusterDeletionAfterSwitchingToExternalTopo(t *testing.T) {
	t.Parallel()
	ns := cluster.CreateNamespace(t)
	c, err := cluster.CRClient()
	if err != nil {
		t.Fatalf("create CR client: %v", err)
	}
	ctx := context.Background()

	cr := framework.MustLoadCluster("config/samples/minimal.yaml", ns)
	cr.Name = "delete-external-topo"
	cr.Spec.PVCDeletionPolicy = &multigresv1alpha1.PVCDeletionPolicy{
		WhenDeleted: multigresv1alpha1.RetainPVCRetentionPolicy,
		WhenScaled:  multigresv1alpha1.RetainPVCRetentionPolicy,
	}
	if err := c.Create(ctx, cr); err != nil {
		t.Fatalf("create MultigresCluster: %v", err)
	}

	cluster.WaitForAllPodsReady(t, ns)
	topoStatefulSet := framework.WaitForStatefulSet(t, c, ns, "etcd")

	topoPVCNames := waitForBoundTopoPVCs(t, c, ns, cr.Name)
	nonTopoPVCNames := listNonTopoPVCNames(t, c, ns, topoPVCNames)
	if len(nonTopoPVCNames) == 0 {
		t.Fatal("expected at least one non-topo PVC to verify the Retain policy")
	}

	// The managed TopoServer is retired only once the move has finished: every
	// cell registered in the external topology, every pod restarted against
	// it, and the external server shown to be a different etcd. So the
	// external endpoint has to be a real, separate etcd.
	externalEndpoint := createExternalEtcd(t, c, ns)
	cluster.WaitForAllPodsReady(t, ns)

	if err := c.Patch(ctx, cr, client.RawPatch(types.MergePatchType, []byte(fmt.Sprintf(`{
		"spec": {
			"globalTopoServer": {
				"etcd": null,
				"templateRef": null,
				"external": {
					"endpoints": [%q]
				}
			}
		}
	}`, externalEndpoint)))); err != nil {
		t.Fatalf("switch cluster to external topology: %v", err)
	}

	retireOldCohortForCutover(t, c, ns, cr.Name)

	waitForObjectsDeleted(t, c, 10*time.Minute,
		objectToDelete{
			key:         client.ObjectKey{Namespace: ns, Name: topoStatefulSet.Name},
			object:      &appsv1.StatefulSet{},
			description: "managed topology StatefulSet",
		},
		objectToDelete{
			key:         client.ObjectKey{Namespace: ns, Name: topoStatefulSet.Name},
			object:      &multigresv1alpha1.TopoServer{},
			description: "managed TopoServer",
		},
	)

	// Retain must leave the old managed-topology PVCs behind during the switch.
	for _, name := range topoPVCNames {
		pvc := &corev1.PersistentVolumeClaim{}
		if err := c.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, pvc); err != nil {
			t.Fatalf("expected retained topo PVC %q after switching to external topo: %v", name, err)
		}
		if !pvc.DeletionTimestamp.IsZero() {
			t.Fatalf("topo PVC %q is unexpectedly terminating after switching to external topo", name)
		}
	}

	liveCluster := &multigresv1alpha1.MultigresCluster{}
	clusterKey := client.ObjectKeyFromObject(cr)
	if err := c.Get(ctx, clusterKey, liveCluster); err != nil {
		t.Fatalf("get MultigresCluster before deletion: %v", err)
	}
	if err := c.Delete(ctx, liveCluster); err != nil {
		t.Fatalf("delete MultigresCluster: %v", err)
	}

	objects := []objectToDelete{{
		key:         clusterKey,
		object:      &multigresv1alpha1.MultigresCluster{},
		description: "MultigresCluster",
	}}
	for _, name := range topoPVCNames {
		objects = append(objects, objectToDelete{
			key:         client.ObjectKey{Namespace: ns, Name: name},
			object:      &corev1.PersistentVolumeClaim{},
			description: fmt.Sprintf("stale topo PVC %q", name),
		})
	}
	waitForObjectsDeleted(t, c, 5*time.Minute, objects...)
	framework.WaitForEmpty(t, c, ns,
		&appsv1.StatefulSetList{},
		func(l *appsv1.StatefulSetList) int { return len(l.Items) },
		"StatefulSets", 3*time.Minute,
	)

	// Cluster cleanup must remain scoped to topology PVCs.
	for _, name := range nonTopoPVCNames {
		pvc := &corev1.PersistentVolumeClaim{}
		if err := c.Get(
			ctx,
			client.ObjectKey{Namespace: ns, Name: name},
			pvc,
		); err != nil {
			t.Errorf("expected retained non-topo PVC %q after cluster deletion: %v", name, err)
			continue
		}
		if !pvc.DeletionTimestamp.IsZero() {
			t.Errorf("retained non-topo PVC %q is unexpectedly terminating", name)
		}
	}
}

// This isolated test cluster has no client writes. The fixture stops the old
// multiorch election process and gracefully retires the pool pods as the
// supervised part of the cutover. The operator waits for the old pods to go.
func retireOldCohortForCutover(t *testing.T, c client.Client, ns, clusterName string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	if err := wait.PollUntilContextCancel(
		ctx,
		time.Second,
		true,
		func(ctx context.Context) (bool, error) {
			shards := &multigresv1alpha1.ShardList{}
			if err := c.List(ctx, shards, client.InNamespace(ns)); err != nil {
				return false, err
			}
			if len(shards.Items) == 0 {
				return false, nil
			}
			for _, shard := range shards.Items {
				condition := meta.FindStatusCondition(shard.Status.Conditions, "RollingUpdate")
				if condition == nil || condition.Reason != "TopologyMigrationBlocked" {
					return false, nil
				}
			}
			return true, nil
		},
	); err != nil {
		t.Fatalf("wait for topology migration interlock: %v", err)
	}
	orchLabels := client.MatchingLabels{
		metadata.LabelMultigresCluster: clusterName,
		metadata.LabelAppComponent:     shardcontroller.MultiorchComponentName,
	}
	deployments := &appsv1.DeploymentList{}
	if err := c.List(
		ctx,
		deployments,
		client.InNamespace(ns),
		orchLabels,
	); err != nil ||
		len(deployments.Items) == 0 {
		t.Fatalf("list old multiorch deployments: count=%d err=%v", len(deployments.Items), err)
	}
	for i := range deployments.Items {
		d := &deployments.Items[i]
		base := d.DeepCopy()
		d.Spec.Replicas = ptr.To(int32(0))
		if err := c.Patch(ctx, d, client.MergeFrom(base)); err != nil {
			t.Fatalf("stop old multiorch %s: %v", d.Name, err)
		}
	}
	if err := wait.PollUntilContextCancel(
		ctx,
		time.Second,
		true,
		func(ctx context.Context) (bool, error) {
			pods := &corev1.PodList{}
			err := c.List(ctx, pods, client.InNamespace(ns), orchLabels)
			return len(pods.Items) == 0, err
		},
	); err != nil {
		t.Fatalf("wait for old multiorch pods to stop: %v", err)
	}
	pods := &corev1.PodList{}
	if err := c.List(ctx, pods, client.InNamespace(ns), client.MatchingLabels{
		metadata.LabelMultigresCluster: clusterName,
		metadata.LabelAppComponent:     shardcontroller.PoolComponentName,
	}); err != nil || len(pods.Items) == 0 {
		t.Fatalf("list old pool pods: count=%d err=%v", len(pods.Items), err)
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.Annotations[metadata.AnnotationDrainState] != "" {
			t.Fatalf("old pool pod %s has a drain before supervised cutover", pod.Name)
		}
		if err := c.Delete(ctx, pod, client.Preconditions{UID: &pod.UID}); err != nil {
			t.Fatalf("retire old pool pod %s: %v", pod.Name, err)
		}
	}
}

func waitForBoundTopoPVCs(
	t testing.TB,
	c client.Client,
	ns string,
	clusterName string,
) []string {
	t.Helper()
	var names []string
	pollCtx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	err := wait.PollUntilContextCancel(pollCtx, 2*time.Second, true, func(ctx context.Context) (bool, error) {
		list := &corev1.PersistentVolumeClaimList{}
		if err := c.List(
			ctx,
			list,
			client.InNamespace(ns),
			client.MatchingLabels{
				metadata.LabelMultigresCluster: clusterName,
				metadata.LabelAppComponent:     metadata.ComponentTopoServer,
			},
		); err != nil {
			return false, nil
		}
		if len(list.Items) == 0 {
			return false, nil
		}
		currentNames := make([]string, 0, len(list.Items))
		for _, pvc := range list.Items {
			if pvc.Status.Phase != corev1.ClaimBound {
				return false, nil
			}
			currentNames = append(currentNames, pvc.Name)
		}
		names = currentNames
		return true, nil
	})
	if err != nil {
		t.Fatalf("timed out waiting for bound managed-topology PVCs: %v", err)
	}
	return names
}

func listNonTopoPVCNames(
	t testing.TB,
	c client.Client,
	ns string,
	topoPVCNames []string,
) []string {
	t.Helper()
	topoPVCs := make(map[string]struct{}, len(topoPVCNames))
	for _, name := range topoPVCNames {
		topoPVCs[name] = struct{}{}
	}

	list := &corev1.PersistentVolumeClaimList{}
	if err := c.List(context.Background(), list, client.InNamespace(ns)); err != nil {
		t.Fatalf("list PVCs: %v", err)
	}
	var names []string
	for _, pvc := range list.Items {
		if _, isTopo := topoPVCs[pvc.Name]; !isTopo {
			names = append(names, pvc.Name)
		}
	}
	return names
}

type objectToDelete struct {
	key         client.ObjectKey
	object      client.Object
	description string
}

func waitForObjectsDeleted(
	t testing.TB,
	c client.Client,
	timeout time.Duration,
	objects ...objectToDelete,
) {
	t.Helper()
	pollCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	err := wait.PollUntilContextCancel(pollCtx, 2*time.Second, true, func(ctx context.Context) (bool, error) {
		for _, object := range objects {
			if err := c.Get(ctx, object.key, object.object.DeepCopyObject().(client.Object)); !apierrors.IsNotFound(err) {
				return false, nil
			}
		}
		return true, nil
	})
	if err != nil {
		pending := make([]string, 0, len(objects))
		for _, object := range objects {
			if err := c.Get(
				context.Background(),
				object.key,
				object.object.DeepCopyObject().(client.Object),
			); !apierrors.IsNotFound(err) {
				pending = append(pending, object.description)
			}
		}
		t.Fatalf("timed out waiting for deletion of %v: %v", pending, err)
	}
}

// createExternalEtcd starts a single-member etcd in ns, outside anything the
// operator manages, and returns its client endpoint. Its member name and peer
// URL share nothing with the managed TopoServer's, so the operator's identity
// check accepts it as a different etcd.
func createExternalEtcd(t testing.TB, c client.Client, ns string) string {
	t.Helper()
	const name = "external-etcd"
	labels := map[string]string{"app": name}
	endpoint := fmt.Sprintf("http://%s.%s.svc:2379", name, ns)

	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: corev1.ServiceSpec{
			Selector: labels,
			Ports:    []corev1.ServicePort{{Name: "client", Port: 2379}},
		},
	}
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To[int32](1),
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:  "etcd",
						Image: multigresv1alpha1.DefaultEtcdImage,
						Command: []string{
							"etcd",
							"--name=" + name,
							"--data-dir=/var/run/etcd",
							"--listen-client-urls=http://0.0.0.0:2379",
							"--advertise-client-urls=" + endpoint,
							"--listen-peer-urls=http://127.0.0.1:2380",
							"--initial-advertise-peer-urls=http://127.0.0.1:2380",
							"--initial-cluster=" + name + "=http://127.0.0.1:2380",
						},
						Ports: []corev1.ContainerPort{{Name: "client", ContainerPort: 2379}},
						ReadinessProbe: &corev1.Probe{
							ProbeHandler: corev1.ProbeHandler{
								HTTPGet: &corev1.HTTPGetAction{
									Path: "/health",
									Port: intstr.FromInt32(2379),
								},
							},
						},
						Resources: framework.CIResources(),
						VolumeMounts: []corev1.VolumeMount{{
							Name:      "data",
							MountPath: "/var/run/etcd",
						}},
					}},
					Volumes: []corev1.Volume{{
						Name:         "data",
						VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
					}},
				},
			},
		},
	}
	for _, obj := range []client.Object{svc, deploy} {
		if err := c.Create(context.Background(), obj); err != nil {
			t.Fatalf("create external etcd %T: %v", obj, err)
		}
	}
	return endpoint
}
