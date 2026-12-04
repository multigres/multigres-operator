//go:build e2e

package postgresproxy_test

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/test/e2e/framework"
)

const (
	proxyImage = "multigres-e2e-postgres-proxy:local"
	proxyPort  = 15433
)

func TestPostgresProxy(t *testing.T) {
	issuer := cluster.EnsureTopoTLSIssuer(t)
	loadProxyImage(t)

	for _, mode := range []struct {
		name      string
		lite      bool
		container string
	}{
		{name: "distributed", container: "multigateway"},
		{name: "lite", lite: true, container: "minigres"},
	} {
		t.Run(mode.name, func(t *testing.T) {
			ns := cluster.CreateNamespace(t)
			c, err := cluster.CRClient()
			require.NoError(t, err)
			cr := framework.MustLoadCluster("test/e2e/fixtures/base.yaml", ns)
			cr.Spec.CertCommonName = "db." + ns + ".example.com"
			cr.Spec.IssuerName = issuer
			cr.Spec.GlobalTopoServer.Etcd.Replicas = ptr.To(int32(1))
			cr.Spec.Multiadmin.Spec.Replicas = ptr.To(int32(0))
			cr.Spec.MultiadminWeb.Spec.Replicas = ptr.To(int32(0))
			if mode.lite {
				cr.Spec.Mode = multigresv1alpha1.ModeLite
				cr.Spec.Cells[0].Spec = nil
				shard := cr.Spec.Databases[0].TableGroups[0].Shards[0].Spec
				shard.Multiorch.Replicas = nil
				pool := shard.Pools["default"]
				pool.ReplicasPerCell = ptr.To(int32(1))
				shard.Pools["default"] = pool
			} else {
				cr.Spec.Cells[0].Spec.Multigateway.Replicas = ptr.To(int32(1))
			}

			service := cr.Name + "-multigateway"
			backend := net.JoinHostPort(service+"."+ns+".svc", "5432")
			first := startProxy(t, ns, "proxy-a", backend, cr.Spec.PostgresPasswordSecretRef)
			second := startProxy(t, ns, "proxy-b", backend, cr.Spec.PostgresPasswordSecretRef)
			require.NotEqual(t, first.Status.PodIP, second.Status.PodIP)
			firstCIDR, secondCIDR := podCIDR(t, first), podCIDR(t, second)
			cr.Spec.PostgresProxy = &multigresv1alpha1.PostgresProxyConfig{
				TLSOffload: ptr.To(true), TrustedCIDRs: []string{firstCIDR},
			}
			require.NoError(t, c.Create(t.Context(), cr))
			gateway := waitForGateway(t, ns, service, mode.container, firstCIDR, "")
			secret, err := cluster.Clientset.CoreV1().Secrets(ns).Get(
				t.Context(), multigresv1alpha1.CertSecretName, metav1.GetOptions{},
			)
			require.NoError(t, err)
			ca := secret.Data["ca.crt"]
			require.NotEmpty(t, ca, "gateway certificate CA")

			// Run both probes from the same client pod. The allowlist must match
			// the connecting proxy pod, regardless of the original client IP.
			probe := sqlProbe{
				namespace: ns,
				clientPod: second.Name,
				hostname:  cr.Spec.CertCommonName,
				ca:        ca,
			}
			firstRelay := net.JoinHostPort(first.Status.PodIP, strconv.Itoa(proxyPort))
			secondRelay := net.JoinHostPort(second.Status.PodIP, strconv.Itoa(proxyPort))
			probe.waitForQuery(t, firstRelay, "-write")
			probe.requireRelayRejected(t, gateway, mode.container, secondRelay, firstRelay)

			// Use the trusted peer for both headerless probes so the only
			// difference between them is the presence of PostgreSQL ALPN.
			direct := probe
			direct.clientPod = first.Name
			direct.waitForQuery(t, backend, "-direct", "-alpn=postgresql")
			direct.requireRejected(t, backend, "-direct")

			updated := cr.DeepCopy()
			updated.Spec.PostgresProxy.TrustedCIDRs = []string{secondCIDR}
			require.NoError(t, c.Patch(t.Context(), updated, client.MergeFrom(cr)))
			replacement := waitForGateway(t, ns, service, mode.container, secondCIDR, gateway.UID)
			probe.waitForQuery(t, secondRelay)
			probe.requireRelayRejected(t, replacement, mode.container, firstRelay, secondRelay)
		})
	}
}

func loadProxyImage(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	nodes, err := cluster.Clientset.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	require.NoError(t, err)
	require.Len(t, nodes.Items, 1, "dedicated Kind node")
	arch := nodes.Items[0].Status.NodeInfo.Architecture
	imageDir := t.TempDir()
	binary := filepath.Join(imageDir, "proxy")
	// #nosec G204 -- The paths are test-owned and the package is fixed.
	build := exec.CommandContext(
		ctx,
		"go",
		"build",
		"-tags=e2e",
		"-o",
		binary,
		"../../internal/postgresproxy",
	)
	build.Env = append(os.Environ(), "GOOS=linux", "GOARCH="+arch, "CGO_ENABLED=0")
	out, err := build.CombinedOutput()
	require.NoError(t, err, "build test proxy: %s", out)
	const dockerfile = "FROM scratch\nCOPY proxy /proxy\nUSER 65532:65532\nENTRYPOINT [\"/proxy\"]\n"
	require.NoError(
		t,
		os.WriteFile(filepath.Join(imageDir, "Dockerfile"), []byte(dockerfile), 0o600),
	)
	// #nosec G204 -- The context directory and image name are test-owned.
	out, err = exec.CommandContext(ctx, "docker", "build", "--platform=linux/"+arch, "-t", proxyImage, imageDir).
		CombinedOutput()
	require.NoError(t, err, "package test proxy: %s", out)
	require.NoError(t, framework.LoadImages(ctx, cluster.Name, []string{proxyImage}))
}

func startProxy(
	t *testing.T, ns, name, backend string, password multigresv1alpha1.PostgresPasswordSecretRef,
) *corev1.Pod {
	t.Helper()
	pods := cluster.Clientset.CoreV1().Pods(ns)
	_, err := pods.Create(t.Context(), &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name: "proxy", Image: proxyImage, ImagePullPolicy: corev1.PullNever,
				Args:      []string{"-listen", ":" + strconv.Itoa(proxyPort), "-backend", backend},
				Resources: framework.CIResources(),
				Env: []corev1.EnvVar{{Name: "PGPASSWORD", ValueFrom: &corev1.EnvVarSource{
					SecretKeyRef: &corev1.SecretKeySelector{
						LocalObjectReference: corev1.LocalObjectReference{
							Name: password.Name,
						},
						Key: password.Key,
					},
				}}},
			}},
		},
	}, metav1.CreateOptions{})
	require.NoError(t, err)
	var pod *corev1.Pod
	err = wait.PollUntilContextTimeout(
		t.Context(),
		time.Second,
		time.Minute,
		true,
		func(ctx context.Context) (bool, error) {
			current, err := pods.Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				return false, err
			}
			pod = current
			return pod.Status.PodIP != "" &&
				slices.ContainsFunc(pod.Status.Conditions, func(cond corev1.PodCondition) bool {
					return cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue
				}), nil
		},
	)
	require.NoError(t, err, "wait for proxy %s", name)
	return pod
}

func podCIDR(t *testing.T, pod *corev1.Pod) string {
	t.Helper()
	addr, err := netip.ParseAddr(pod.Status.PodIP)
	require.NoError(t, err)
	return netip.PrefixFrom(addr, addr.BitLen()).String()
}

func waitForGateway(
	t *testing.T,
	ns, service, container, cidr string,
	previousUID types.UID,
) *corev1.Pod {
	t.Helper()
	var gateway *corev1.Pod
	selector := discoveryv1.LabelServiceName + "=" + service
	err := wait.PollUntilContextTimeout(t.Context(), 2*time.Second, 5*time.Minute, true,
		func(ctx context.Context) (bool, error) {
			endpoints, err := cluster.Clientset.DiscoveryV1().
				EndpointSlices(ns).
				List(ctx, metav1.ListOptions{LabelSelector: selector})
			if err != nil {
				return false, err
			}
			// Require one serving endpoint so an old Deployment replica cannot
			// receive a connection after the allowlist rotates.
			var targets []corev1.ObjectReference
			for _, slice := range endpoints.Items {
				for _, ep := range slice.Endpoints {
					if ptr.Deref(ep.Conditions.Ready, false) && ep.TargetRef != nil {
						targets = append(targets, *ep.TargetRef)
					}
				}
			}
			if len(targets) != 1 || targets[0].UID == previousUID {
				return false, nil
			}
			pod, err := cluster.Clientset.CoreV1().
				Pods(ns).
				Get(ctx, targets[0].Name, metav1.GetOptions{})
			if err != nil {
				return false, client.IgnoreNotFound(err)
			}
			gateway = pod
			return slices.ContainsFunc(pod.Spec.Containers, func(c corev1.Container) bool {
				return c.Name == container && slices.Contains(c.Args, "--pg-tls-offload") &&
					slices.Contains(c.Args, "--pg-trusted-proxy-cidrs="+cidr)
			}), nil
		},
	)
	require.NoError(
		t,
		err,
		"wait for %s with trusted proxy %s on the gateway Service",
		container,
		cidr,
	)
	return gateway
}

type sqlProbe struct {
	namespace, clientPod, hostname string
	ca                             []byte
}

func (p sqlProbe) requireRelayRejected(
	t *testing.T, gateway *corev1.Pod, container, untrusted, trusted string,
) {
	t.Helper()
	// A gateway shutdown can also close a connection during startup. Require
	// the same ready process around the rejection and verify it still serves SQL.
	before := requireReadyGateway(t, gateway, container)
	p.requireRejected(t, untrusted)
	output, err := p.run(t.Context(), trusted)
	require.NoError(t, err, "trusted proxy after rejection: %s", output)
	after := requireReadyGateway(t, gateway, container)
	require.Equal(t, before.ContainerID, after.ContainerID, "gateway container changed")
	require.Equal(t, before.RestartCount, after.RestartCount, "gateway restarted during probe")
}

func requireReadyGateway(
	t *testing.T,
	gateway *corev1.Pod,
	container string,
) corev1.ContainerStatus {
	t.Helper()
	current, err := cluster.Clientset.CoreV1().Pods(gateway.Namespace).Get(
		t.Context(), gateway.Name, metav1.GetOptions{},
	)
	require.NoError(t, err)
	require.Equal(t, gateway.UID, current.UID, "gateway Pod changed during probe")
	require.Nil(t, current.DeletionTimestamp, "gateway Pod is terminating")
	require.True(
		t,
		slices.ContainsFunc(current.Status.Conditions, func(c corev1.PodCondition) bool {
			return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
		}),
		"gateway Pod is not Ready",
	)
	index := slices.IndexFunc(
		current.Status.ContainerStatuses,
		func(c corev1.ContainerStatus) bool {
			return c.Name == container
		},
	)
	require.NotEqual(t, -1, index, "gateway container status")
	status := current.Status.ContainerStatuses[index]
	require.NotEmpty(t, status.ContainerID, "gateway container ID")
	require.True(t, status.Ready, "gateway container is not Ready")
	return status
}

func (p sqlProbe) run(ctx context.Context, address string, options ...string) (string, error) {
	args := []string{
		"--kubeconfig", cluster.Kubeconfig, "-n", p.namespace,
		"exec", "-i", p.clientPod, "--", "/proxy", "-address", address, "-hostname", p.hostname,
	}
	// #nosec G204 -- The executable and flags are fixed and values come from test-owned pods.
	cmd := exec.CommandContext(ctx, "kubectl", append(args, options...)...)
	cmd.Stdin = bytes.NewReader(p.ca)
	out, err := cmd.CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

func (p sqlProbe) waitForQuery(t *testing.T, address string, options ...string) {
	t.Helper()
	var output string
	err := wait.PollUntilContextTimeout(t.Context(), 2*time.Second, 3*time.Minute, true,
		func(ctx context.Context) (bool, error) {
			out, err := p.run(ctx, address, options...)
			output = out
			return err == nil, nil
		},
	)
	require.NoError(t, err, "connect and run SQL through %s: %s", address, output)
	t.Logf("%s: %s", address, output)
}

func (p sqlProbe) requireRejected(t *testing.T, address string, options ...string) {
	t.Helper()
	const probeUnavailableExitCode = 75 // The probe did not reach TLS.
	var output string
	err := wait.PollUntilContextTimeout(t.Context(), time.Second, 30*time.Second, true,
		func(ctx context.Context) (bool, error) {
			out, err := p.run(ctx, address, append(options, "-reject")...)
			output = out
			var status *exec.ExitError
			if errors.As(err, &status) && status.ExitCode() == probeUnavailableExitCode {
				// The Service may still be converging after workload replacement.
				return false, nil
			}
			return err == nil, err
		},
	)
	require.NoError(t, err, "expected gateway to reject startup through %s: %s", address, output)
	t.Logf("%s: %s", address, output)
}
