//go:build integration

package toposerver

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/go-ldap/ldap/v3"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"

	api "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/topology"
	"github.com/multigres/multigres-operator/pkg/util/certs"
)

// topologyCA stands in for cert-manager and signs the Certificates the operator
// builds, reading the subject from literalSubject as cert-manager does.
type topologyCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

func newTopologyCA(t *testing.T) *topologyCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "topology-ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return &topologyCA{
		cert: cert, key: key,
		pem: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
	}
}

func (ca *topologyCA) issue(
	t *testing.T, request *unstructured.Unstructured, ips ...net.IP,
) (certPEM, keyPEM []byte) {
	t.Helper()
	subject, _, err := unstructured.NestedString(request.Object, "spec", "literalSubject")
	require.NoError(t, err)
	dn, err := ldap.ParseDN(subject)
	require.NoError(t, err)
	oids := map[string]asn1.ObjectIdentifier{
		"C": {2, 5, 4, 6}, "ST": {2, 5, 4, 8}, "L": {2, 5, 4, 7},
		"O": {2, 5, 4, 10}, "CN": {2, 5, 4, 3},
	}
	var sequence pkix.RDNSequence
	for _, rdn := range slices.Backward(dn.RDNs) {
		var set pkix.RelativeDistinguishedNameSET
		for _, attribute := range rdn.Attributes {
			require.Contains(t, oids, attribute.Type)
			set = append(set, pkix.AttributeTypeAndValue{
				Type: oids[attribute.Type], Value: attribute.Value,
			})
		}
		sequence = append(sequence, set)
	}
	rawSubject, err := asn1.Marshal(sequence)
	require.NoError(t, err)
	dnsNames, _, err := unstructured.NestedStringSlice(request.Object, "spec", "dnsNames")
	require.NoError(t, err)

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	serial, err := rand.Int(rand.Reader, big.NewInt(1<<62))
	require.NoError(t, err)
	der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
		SerialNumber: serial, RawSubject: rawSubject, DNSNames: dnsNames, IPAddresses: ips,
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{
			x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth,
		},
	}, ca.cert, key.Public(), ca.key)
	require.NoError(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
}

// clientTLS presents a certificate issued for request.
func (ca *topologyCA) clientTLS(t *testing.T, request *unstructured.Unstructured) *tls.Config {
	t.Helper()
	pair, err := tls.X509KeyPair(ca.issue(t, request))
	require.NoError(t, err)
	roots := x509.NewCertPool()
	roots.AddCert(ca.cert)
	return &tls.Config{
		MinVersion: tls.VersionTLS12, RootCAs: roots, Certificates: []tls.Certificate{pair},
		NextProtos: []string{"h2"},
	}
}

func etcdTestClient(t *testing.T, endpoint string, config *tls.Config) *clientv3.Client {
	t.Helper()
	c, err := clientv3.New(clientv3.Config{
		Endpoints: []string{endpoint}, DialTimeout: time.Second, TLS: config,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// listenerError returns why the server drops a connection. With TLS 1.3 the
// client learns of a rejected certificate only when it reads.
func listenerError(t *testing.T, address string, config *tls.Config) error {
	t.Helper()
	conn, err := tls.Dial("tcp", address, config)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(10*time.Second)))
	_, err = conn.Read(make([]byte, 1))
	return err
}

// The envtest etcd is older than the version activation requires, so this drives
// reconcileEtcdAuth, which has no version check, with grants discovery made.
func TestLiveEtcdLimitsEachClusterToItsProject(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	ca := newTopologyCA(t)
	ts := &api.TopoServer{
		ObjectMeta: metav1.ObjectMeta{Name: "shared", Namespace: "stores"},
		Spec:       api.TopoServerSpec{TLS: &api.TopoTLSConfig{Enabled: ptr.To(true)}},
	}
	serving, err := BuildServingCertificate(ts, certScheme())
	require.NoError(t, err)
	servingCert, servingKey := ca.issue(t, serving, net.ParseIP("127.0.0.1"))
	dir := t.TempDir()
	write := func(name string, data []byte) string {
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, data, 0o600))
		return path
	}
	caFile := write("ca.crt", ca.pem)
	certFile, keyFile := write("tls.crt", servingCert), write("tls.key", servingKey)
	address, peer := freeLocalAddress(t), "http://"+freeLocalAddress(t)
	endpoint := "https://" + address
	binary := etcdBinary(t)
	adminTLS := ca.clientTLS(t, BuildAdminCertificate("operator-system", "topology-ca", ""))
	admin := etcdTestClient(t, endpoint, adminTLS)

	start := func(env ...string) (stop func()) {
		cmd := exec.Command(binary, //nolint:gosec // the envtest etcd
			"--data-dir", filepath.Join(dir, "data"),
			"--listen-client-urls", endpoint, "--advertise-client-urls", endpoint,
			"--listen-peer-urls", peer, "--initial-advertise-peer-urls", peer,
			"--initial-cluster", "default="+peer,
			"--cert-file", certFile, "--key-file", keyFile,
			"--trusted-ca-file", caFile, "--client-cert-auth",
			"--log-level", "error",
		)
		cmd.Env = append(os.Environ(), env...)
		require.NoError(t, cmd.Start())
		stop = func() {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
		t.Cleanup(stop)
		require.Eventually(t, func() bool {
			ctx, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			_, err := admin.AuthStatus(ctx)
			return err == nil
		}, 30*time.Second, 100*time.Millisecond, "etcd did not admit the administrator")
		return stop
	}
	put := func(c *clientv3.Client, key string) error {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		_, err := c.Put(ctx, key, "value")
		return err
	}

	projects := []string{"proj_1", "proj_12"}
	one, twelve := authGrantCluster("proj_1", "one"), authGrantCluster("proj_12", "twelve")
	tenants := map[string]*tls.Config{}
	for i, cluster := range []*api.MultigresCluster{one, twelve} {
		roots, err := topology.ForCluster(cluster)
		require.NoError(t, err)
		tenants[projects[i]] = ca.clientTLS(t, certs.BuildShared(
			cluster.Namespace, certs.Spec{CommonName: roots.ClusterRoot()},
		))
	}
	grants, refused, err := discoverEtcdGrants(
		ctx, authGrantReconciler(t, one, twelve).Client, ts, false,
	)
	require.NoError(t, err)
	require.Empty(t, refused)

	stop := start(etcdClientAllowedHostname + "=" + adminBootstrapDNSName)
	require.NoError(t, listenerError(t, address, adminTLS))
	for project, config := range tenants {
		require.ErrorContains(t, listenerError(t, address, config), "bad certificate",
			"%s on the restricted listener", project)
	}
	_, err = reconcileEtcdAuth(ctx, admin, grants, nil, authPassOptions{})
	require.NoError(t, err)
	stop()
	start()

	for project, config := range tenants {
		tenant := etcdTestClient(t, endpoint, config)
		for _, target := range projects {
			err := put(tenant, "/multigres/"+target+"/global/k")
			if target == project {
				require.NoError(t, err, "%s writing its own prefix", project)
			} else {
				require.ErrorIs(t, err, rpctypes.ErrPermissionDenied,
					"%s writing under %s", project, target)
			}
			_, err = tenant.Get(ctx, "/multigres/"+target+"/global/", clientv3.WithPrefix())
			if target == project {
				require.NoError(t, err, "%s reading its own prefix", project)
			} else {
				require.ErrorIs(t, err, rpctypes.ErrPermissionDenied,
					"%s reading %s", project, target)
			}
		}
		for _, key := range []string{"/multigres/" + project, "/multigres/other", "/k"} {
			require.ErrorIs(t, put(tenant, key), rpctypes.ErrPermissionDenied,
				"%s writing %s", project, key)
		}
		_, err := tenant.UserList(ctx)
		require.ErrorIs(t, err, rpctypes.ErrPermissionDenied, "%s listing users", project)
	}

	// The cache survives a pass's own writes only if real etcd raises its
	// revision exactly once for each of them.
	h := newVerifyHarness(t)
	pass := func(desired []etcdIdentityGrant, previous ...string) {
		t.Helper()
		_, err := reconcileEtcdAuth(ctx, admin, desired, previous, authPassOptions{
			verified: h.cache, server: h.server, uid: h.uid,
		})
		require.NoError(t, err)
	}
	pass(grants)
	require.True(t, h.cached(grants[0].Name, grants))
	const extra = "/multigres/proj_3"
	pass(append(slices.Clone(grants), prefixGrant(extra, nil, extra+"/global/")))
	require.True(t, h.cached(grants[0].Name, grants), "kept across added users and roles")
	name := grants[1].Name
	grants[1] = prefixGrant(name, nil, name+"/moved/")
	pass(grants, extra)
	for _, grant := range grants {
		require.True(t, h.cached(grant.Name, grants), grant.Name)
	}
	status, err := admin.AuthStatus(ctx)
	require.NoError(t, err)
	require.Equal(t, status.AuthRevision, h.cache.servers[h.uid].revision)
}
