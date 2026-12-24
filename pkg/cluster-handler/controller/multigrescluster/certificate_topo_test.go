package multigrescluster

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/multigres/multigres/go/common/topoclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/resolver"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
)

func TestTopologyTLSLongFallbackUsesSameRoot(t *testing.T) {
	cluster := topoTLSCluster("cluster-abcdefghijklmnop", "namespace-abcdefghijklmnopqrstu", nil)
	cluster.Spec.Cells = []multigresv1alpha1.CellConfig{{Name: "zone-a"}}
	scheme := setupScheme()
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster).Build()
	store := newClusterTopologyMemoryStore(t)
	r := &MultigresClusterReconciler{
		Client: c, Scheme: scheme, Recorder: record.NewFakeRecorder(10),
		CreateTopoStore: func(ref multigresv1alpha1.GlobalTopoServerRef) (topoclient.Store, error) {
			assert.Equal(
				t,
				"/multigres-fallback/b-Tmo_r9oWzDWEuz_6f6LFOAmYO7ve1i4ksIy7qa9ac/global",
				ref.RootPath,
			)
			return noCloseStore{Store: store}, nil
		},
	}
	require.NoError(t, r.reconcileCertificate(t.Context(), cluster))
	cert := &unstructured.Unstructured{}
	cert.SetGroupVersionKind(certGVK)
	require.NoError(t, c.Get(t.Context(), client.ObjectKey{
		Namespace: cluster.Namespace, Name: multigresv1alpha1.TopoClientCertName(cluster.Name),
	}, cert))
	subject, _, err := unstructured.NestedString(cert.Object, "spec", "literalSubject")
	require.NoError(t, err)
	cn, ok := parseCommonName(subject)
	require.True(t, ok)
	assert.Equal(t, "/multigres-fallback/b-Tmo_r9oWzDWEuz_6f6LFOAmYO7ve1i4ksIy7qa9ac", cn)

	res := resolver.NewResolver(c, cluster.Namespace)
	result, err := r.reconcileTopology(t.Context(), cluster, res)
	require.NoError(t, err)
	assert.Zero(t, result.RequeueAfter)
	cell, err := store.GetCell(t.Context(), "zone-a")
	require.NoError(t, err)
	assert.Equal(t, cn+"/global", cell.Root)

	cluster.Spec.Cells[0].Spec = &multigresv1alpha1.CellInlineSpec{
		LocalTopoServer: &multigresv1alpha1.LocalTopoServerSpec{
			Etcd: &multigresv1alpha1.EtcdSpec{},
		},
	}
	_, _, local, err := res.ResolveCell(t.Context(), cluster, &cluster.Spec.Cells[0])
	require.NoError(t, err)
	assert.Equal(t, cn+"/zone-a", local.Etcd.RootPath)
}

func TestReconcileOversizedProjectRefStatusAndRecovery(t *testing.T) {
	for _, ref := range []string{strings.Repeat("p", 55), strings.Repeat("/", 19)} {
		t.Run(ref, func(t *testing.T) {
			cluster := topoTLSCluster(
				"cluster",
				"default",
				map[string]string{metadata.AnnotationProjectRef: ref},
			)
			cluster.Generation = 3
			scheme := setupScheme()
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster).
				WithStatusSubresource(cluster).Build()
			r := &MultigresClusterReconciler{
				Client:   c,
				Scheme:   scheme,
				Recorder: record.NewFakeRecorder(100),
				CreateTopoStore: func(_ multigresv1alpha1.GlobalTopoServerRef) (topoclient.Store, error) {
					return noCloseStore{Store: newClusterTopologyMemoryStore(t)}, nil
				},
			}
			key := client.ObjectKeyFromObject(cluster)
			_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
			require.ErrorContains(t, err, "64 byte certificate common name limit")
			require.NoError(t, c.Get(t.Context(), key, cluster))
			assert.Equal(t, multigresv1alpha1.PhaseDegraded, cluster.Status.Phase)
			condition := meta.FindStatusCondition(cluster.Status.Conditions, conditionTopologyReady)
			require.NotNil(t, condition)
			assert.Equal(t, metav1.ConditionFalse, condition.Status)
			assert.Equal(t, "TopoCertificateFailed", condition.Reason)
			assert.Equal(t, cluster.Generation, condition.ObservedGeneration)
			assert.Contains(
				t,
				condition.Message,
				"shorten annotation multigres.com/project-ref to at most 53 bytes after path escaping",
			)

			cluster.Annotations[metadata.AnnotationProjectRef] = strings.Repeat("p", 53)
			require.NoError(t, c.Update(t.Context(), cluster))
			_, err = r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
			require.NoError(t, err)
			require.NoError(t, c.Get(t.Context(), key, cluster))
			condition = meta.FindStatusCondition(cluster.Status.Conditions, conditionTopologyReady)
			require.NotNil(t, condition)
			assert.Equal(t, metav1.ConditionTrue, condition.Status)
			assert.Equal(t, "TopoConnected", condition.Reason)
			assert.NotContains(t, cluster.Status.Message, "certificate common name limit")
		})
	}
}

func TestReconcileCertificatePreservesExplicitLongRoot(t *testing.T) {
	cluster := topoTLSCluster("cluster-abcdefghijklmnop", "namespace-abcdefghijklmnopqrstu", nil)
	const explicitRoot = "/multigres/namespace-abcdefghijklmnopqrstu/cluster-abcdefghijklmnop/global"
	cluster.Spec.GlobalTopoServer = &multigresv1alpha1.GlobalTopoServerSpec{
		Etcd: &multigresv1alpha1.EtcdSpec{RootPath: explicitRoot},
	}
	scheme := setupScheme()
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(cluster).
		WithStatusSubresource(cluster).
		Build()
	r := &MultigresClusterReconciler{
		Client:   c,
		Scheme:   scheme,
		Recorder: record.NewFakeRecorder(10),
	}
	require.ErrorContains(
		t,
		r.reconcileCertificate(t.Context(), cluster),
		"outside certificate identity",
	)
	require.NoError(t, c.Get(t.Context(), client.ObjectKeyFromObject(cluster), cluster))
	assert.Equal(t, explicitRoot, cluster.Spec.GlobalTopoServer.Etcd.RootPath)
	condition := meta.FindStatusCondition(cluster.Status.Conditions, conditionTopologyReady)
	require.NotNil(t, condition)
	assert.Equal(t, "TopoCertificateFailed", condition.Reason)
	assert.Contains(t, condition.Message, "migrate any existing topology data")

	cluster.Spec.GlobalTopoServer.Etcd.RootPath = ""
	cluster.Spec.Cells = []multigresv1alpha1.CellConfig{{
		Name: "zone-a",
		Spec: &multigresv1alpha1.CellInlineSpec{
			LocalTopoServer: &multigresv1alpha1.LocalTopoServerSpec{
				Etcd: &multigresv1alpha1.EtcdSpec{RootPath: explicitRoot + "/zone-a"},
			},
		},
	}}
	require.NoError(t, c.Update(t.Context(), cluster))
	require.ErrorContains(
		t,
		r.reconcileCertificate(t.Context(), cluster),
		`cell "zone-a" topology root`,
	)
}

func TestReconcileCertificateChecksRootsOnceTopoAuthStarted(t *testing.T) {
	const outside = "/custom/root"
	external := func(server, root string) *multigresv1alpha1.ExternalTopoServerSpec {
		return &multigresv1alpha1.ExternalTopoServerSpec{
			Endpoints: []multigresv1alpha1.EndpointUrl{
				multigresv1alpha1.EndpointUrl("https://" + server + ".stores.svc:2379"),
			},
			RootPath: root,
		}
	}
	cellOn := func(server, root string) []multigresv1alpha1.CellConfig {
		return []multigresv1alpha1.CellConfig{{
			Name: "zone-a",
			Spec: &multigresv1alpha1.CellInlineSpec{
				LocalTopoServer: &multigresv1alpha1.LocalTopoServerSpec{
					External: external(server, root),
				},
			},
		}}
	}
	tests := map[string]struct {
		global  *multigresv1alpha1.GlobalTopoServerSpec
		cells   []multigresv1alpha1.CellConfig
		wantErr string
	}{
		"global root on a server with auth on": {
			global: &multigresv1alpha1.GlobalTopoServerSpec{
				External: external("active", outside),
			},
			wantErr: `configured topology root "/custom/root" is outside`,
		},
		"global root on the cluster's own server with auth on": {
			global: &multigresv1alpha1.GlobalTopoServerSpec{
				Etcd: &multigresv1alpha1.EtcdSpec{RootPath: outside},
			},
			wantErr: `configured topology root "/custom/root" is outside`,
		},
		"cell root on a server with auth on": {
			global:  &multigresv1alpha1.GlobalTopoServerSpec{External: external("plain", outside)},
			cells:   cellOn("active", outside),
			wantErr: `cell "zone-a" topology root "/custom/root" is outside`,
		},
		"roots inside the project": {
			global: &multigresv1alpha1.GlobalTopoServerSpec{
				External: external("active", "/multigres/proj_123"),
			},
			cells: cellOn("active", "/multigres/proj_123/zone-a"),
		},
		"server where auth is only requested": {
			global: &multigresv1alpha1.GlobalTopoServerSpec{
				External: external("requested", outside),
			},
			cells: cellOn("requested", outside),
		},
		"server without auth": {
			global: &multigresv1alpha1.GlobalTopoServerSpec{External: external("plain", outside)},
			cells:  cellOn("plain", outside),
		},
		"unresolved cell template": {
			global: &multigresv1alpha1.GlobalTopoServerSpec{External: external("plain", outside)},
			cells: []multigresv1alpha1.CellConfig{{
				Name: "zone-a", CellTemplate: "missing",
			}},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			cluster := topoTLSCluster("cluster", "default", map[string]string{
				metadata.AnnotationProjectRef: "proj_123",
			})
			cluster.Spec.GlobalTopoServer, cluster.Spec.Cells = tc.global, tc.cells
			requested := multigresv1alpha1.TopoServerSpec{
				Auth: &multigresv1alpha1.TopoServerAuthSpec{Enabled: true},
			}
			active := authTopoServer("active", "stores", requested)
			active.Status.AuthEnabled = true
			own := authTopoServer("cluster-global-topo", "default", requested)
			own.Status.AuthEnabled = true
			scheme := setupScheme()
			r := &MultigresClusterReconciler{
				Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(
					cluster, active, own,
					authTopoServer("requested", "stores", requested),
					authTopoServer("plain", "stores", multigresv1alpha1.TopoServerSpec{}),
				).WithStatusSubresource(cluster).Build(),
				Scheme:   scheme,
				Recorder: record.NewFakeRecorder(10),
			}

			err := r.reconcileCertificate(t.Context(), cluster)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}

func topoTLSCluster(
	name, namespace string,
	annotations map[string]string,
) *multigresv1alpha1.MultigresCluster {
	return &multigresv1alpha1.MultigresCluster{
		TypeMeta: metav1.TypeMeta{
			APIVersion: "multigres.com/v1alpha1",
			Kind:       "MultigresCluster",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Namespace:   namespace,
			UID:         "cluster-uid",
			Annotations: annotations,
		},
		Spec: multigresv1alpha1.MultigresClusterSpec{
			// A cluster issuer distinct from the topology issuer, so a
			// credential signed by the wrong CA is visible in tests.
			IssuerName: "cluster-issuer",
			TopoTLS: &multigresv1alpha1.TopoTLSConfig{
				Enabled:    ptr.To(true),
				IssuerName: "multigres-infra-issuer",
			},
		},
	}
}

func TestBuildTopoClientCertificate(t *testing.T) {
	tests := map[string]struct {
		cluster     *multigresv1alpha1.MultigresCluster
		wantSubject string
		wantURI     string
	}{
		"project ref annotation is the cluster identity": {
			cluster: topoTLSCluster("test-cluster", "supabase", map[string]string{
				metadata.AnnotationProjectRef: "proj_123",
			}),
			wantSubject: "/multigres/proj_123",
			wantURI:     "spiffe://example.test/project/proj_123",
		},
		"empty project ref falls back to namespace and cluster name": {
			cluster: topoTLSCluster("test-cluster", "supabase", map[string]string{
				metadata.AnnotationProjectRef: "",
			}),
			wantSubject: "/multigres/supabase/test-cluster",
			wantURI:     "spiffe://example.test/cluster/supabase/test-cluster",
		},
		"absent annotation falls back to namespace and cluster name": {
			cluster:     topoTLSCluster("test-cluster", "supabase", nil),
			wantSubject: "/multigres/supabase/test-cluster",
			wantURI:     "spiffe://example.test/cluster/supabase/test-cluster",
		},
		"long fallback hashes the CN but the SAN keeps the real namespace and name": {
			cluster: topoTLSCluster(
				"cluster-abcdefghijklmnop", "namespace-abcdefghijklmnopqrstu", nil,
			),
			wantSubject: "/multigres-fallback/b-Tmo_r9oWzDWEuz_6f6LFOAmYO7ve1i4ksIy7qa9ac",
			wantURI:     "spiffe://example.test/cluster/namespace-abcdefghijklmnopqrstu/cluster-abcdefghijklmnop",
		},
		"project ref stays in the project path even when it looks like a fallback": {
			cluster: topoTLSCluster("test-cluster", "supabase", map[string]string{
				metadata.AnnotationProjectRef: "supabase/test-cluster",
			}),
			wantSubject: "/multigres/supabase%2Ftest-cluster",
			wantURI:     "spiffe://example.test/encoded-project/73757061626173652f746573742d636c7573746572",
		},
		"safe punctuation stays in the project path": {
			cluster: topoTLSCluster("test-cluster", "supabase", map[string]string{
				metadata.AnnotationProjectRef: "proj_1.2-3",
			}),
			wantSubject: "/multigres/proj_1.2-3",
			wantURI:     "spiffe://example.test/project/proj_1.2-3",
		},
		"unsafe path characters are hex-encoded in the SPIFFE ID only": {
			cluster: topoTLSCluster("test-cluster", "supabase", map[string]string{
				metadata.AnnotationProjectRef: "proj/123",
			}),
			wantSubject: "/multigres/proj%2F123",
			wantURI:     "spiffe://example.test/encoded-project/70726f6a2f313233",
		},
		"a single dot ref is hex-encoded": {
			cluster: topoTLSCluster("test-cluster", "supabase", map[string]string{
				metadata.AnnotationProjectRef: ".",
			}),
			wantSubject: "/multigres/%2E",
			wantURI:     "spiffe://example.test/encoded-project/2e",
		},
		"a double dot ref is hex-encoded": {
			cluster: topoTLSCluster("test-cluster", "supabase", map[string]string{
				metadata.AnnotationProjectRef: "..",
			}),
			wantSubject: "/multigres/%2E%2E",
			wantURI:     "spiffe://example.test/encoded-project/2e2e",
		},
		"a unicode ref is hex-encoded from its UTF-8 bytes": {
			cluster: topoTLSCluster("test-cluster", "supabase", map[string]string{
				metadata.AnnotationProjectRef: "proj-é",
			}),
			wantSubject: "/multigres/proj-%C3%A9",
			wantURI:     "spiffe://example.test/encoded-project/70726f6a2dc3a9",
		},
		"a ref named encoded-project keeps the project path": {
			cluster: topoTLSCluster("test-cluster", "supabase", map[string]string{
				metadata.AnnotationProjectRef: "encoded-project",
			}),
			wantSubject: "/multigres/encoded-project",
			wantURI:     "spiffe://example.test/project/encoded-project",
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			scheme := setupScheme()
			got, err := buildTopoClientCertificate(tc.cluster, scheme, "example.test")
			if err != nil {
				t.Fatalf("buildTopoClientCertificate() error = %v", err)
			}

			wantName := tc.cluster.Name + "-topo-client-tls"
			if got.GetName() != wantName {
				t.Errorf("name = %q, want %q", got.GetName(), wantName)
			}
			if got.GetNamespace() != tc.cluster.Namespace {
				t.Errorf("namespace = %q, want %q", got.GetNamespace(), tc.cluster.Namespace)
			}

			ownerRefs := got.GetOwnerReferences()
			if len(ownerRefs) != 1 || ownerRefs[0].Kind != "MultigresCluster" {
				t.Fatalf("ownerReferences = %+v, want one MultigresCluster ref", ownerRefs)
			}

			spec, ok := got.Object["spec"].(map[string]any)
			if !ok {
				t.Fatal("spec is not a map")
			}
			wantSubject := fmt.Sprintf(CertLiteralSubjectTemplate, tc.wantSubject)
			if diff := cmp.Diff(wantSubject, spec["literalSubject"]); diff != "" {
				t.Errorf("literalSubject mismatch (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(wantName, spec["secretName"]); diff != "" {
				t.Errorf("secretName mismatch (-want +got):\n%s", diff)
			}
			// The CN stays the topology root, because etcd reads usernames from
			// it. The SPIFFE URI SAN has its own path per identity kind.
			if diff := cmp.Diff([]any{}, spec["dnsNames"]); diff != "" {
				t.Errorf("dnsNames mismatch (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff([]any{tc.wantURI}, spec["uris"]); diff != "" {
				t.Errorf("uris mismatch (-want +got):\n%s", diff)
			}
			wantUsages := []any{
				"digital signature",
				"key encipherment",
				"client auth",
			}
			if diff := cmp.Diff(wantUsages, spec["usages"]); diff != "" {
				t.Errorf("usages mismatch (-want +got):\n%s", diff)
			}
			// The credential is only useful if it chains to the CA the
			// topology server trusts, never to the cluster's own issuer.
			wantIssuerRef := map[string]any{
				"name":  "multigres-infra-issuer",
				"kind":  "ClusterIssuer",
				"group": "cert-manager.io",
			}
			if diff := cmp.Diff(wantIssuerRef, spec["issuerRef"]); diff != "" {
				t.Errorf("issuerRef mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// The CN is the identity a topology server authorizes against, so it has to
// be the string ClusterRoot() produces and not a re-derivation of it.
func TestBuildTopoClientCertificateCommonNameMatchesTopologyRoot(t *testing.T) {
	scheme := setupScheme()
	cluster := topoTLSCluster("test-cluster", "supabase", map[string]string{
		metadata.AnnotationProjectRef: "proj_123",
	})

	cert, err := buildTopoClientCertificate(cluster, scheme, "example.test")
	if err != nil {
		t.Fatalf("buildTopoClientCertificate() error = %v", err)
	}
	subject, _, _ := unstructured.NestedString(cert.Object, "spec", "literalSubject")

	globalRoot := "/multigres/proj_123/global"
	cn, ok := parseCommonName(subject)
	if !ok {
		t.Fatalf("no CN in literalSubject %q", subject)
	}
	if got := cn + "/global"; got != globalRoot {
		t.Errorf("CN %q does not prefix the global root: got %q, want %q", cn, got, globalRoot)
	}
}

func parseCommonName(subject string) (string, bool) {
	const marker = "CN="
	i := strings.LastIndex(subject, marker)
	if i < 0 {
		return "", false
	}
	return subject[i+len(marker):], true
}

func TestReconcileCertificateTopoTLS(t *testing.T) {
	certName := "test-cluster-topo-client-tls"

	t.Run("issues the client certificate when topology TLS is enabled", func(t *testing.T) {
		scheme := setupScheme()
		cluster := topoTLSCluster("test-cluster", "supabase", nil)
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster).Build()
		r := &MultigresClusterReconciler{
			Client:   c,
			Scheme:   scheme,
			Recorder: record.NewFakeRecorder(10),
		}

		if err := r.reconcileCertificate(context.Background(), cluster); err != nil {
			t.Fatalf("reconcileCertificate() error = %v", err)
		}

		got := &unstructured.Unstructured{}
		got.SetGroupVersionKind(certGVK)
		key := client.ObjectKey{Namespace: "supabase", Name: certName}
		if err := c.Get(context.Background(), key, got); err != nil {
			t.Fatalf("expected topology client Certificate, got error %v", err)
		}
	})

	t.Run("stores and updates the configured trust domain", func(t *testing.T) {
		scheme := setupScheme()
		cluster := topoTLSCluster("test-cluster", "supabase", map[string]string{
			metadata.AnnotationProjectRef: "proj_123",
		})
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster).Build()
		r := &MultigresClusterReconciler{
			Client:      c,
			Scheme:      scheme,
			Recorder:    record.NewFakeRecorder(10),
			TrustDomain: "prod.example.org",
		}
		storedURIs := func() []any {
			t.Helper()
			got := &unstructured.Unstructured{}
			got.SetGroupVersionKind(certGVK)
			key := client.ObjectKey{Namespace: "supabase", Name: certName}
			require.NoError(t, c.Get(t.Context(), key, got))
			uris, _, err := unstructured.NestedSlice(got.Object, "spec", "uris")
			require.NoError(t, err)
			return uris
		}

		require.NoError(t, r.reconcileCertificate(t.Context(), cluster))
		assert.Equal(t, []any{"spiffe://prod.example.org/project/proj_123"}, storedURIs())

		r.TrustDomain = "staging.example.org"
		require.NoError(t, r.reconcileCertificate(t.Context(), cluster))
		assert.Equal(t, []any{"spiffe://staging.example.org/project/proj_123"}, storedURIs())
	})

	t.Run("prunes the client certificate when topology TLS is disabled", func(t *testing.T) {
		scheme := setupScheme()
		cluster := topoTLSCluster("test-cluster", "supabase", nil)
		cluster.Spec.TopoTLS.Enabled = ptr.To(false)

		existing, err := buildTopoClientCertificate(
			topoTLSCluster("test-cluster", "supabase", nil), scheme, "example.test",
		)
		if err != nil {
			t.Fatalf("buildTopoClientCertificate() error = %v", err)
		}
		c := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(cluster, existing).
			Build()
		r := &MultigresClusterReconciler{
			Client:   c,
			Scheme:   scheme,
			Recorder: record.NewFakeRecorder(10),
		}

		if err := r.reconcileCertificate(context.Background(), cluster); err != nil {
			t.Fatalf("reconcileCertificate() error = %v", err)
		}

		got := &unstructured.Unstructured{}
		got.SetGroupVersionKind(certGVK)
		key := client.ObjectKey{Namespace: "supabase", Name: certName}
		err = c.Get(context.Background(), key, got)
		if err == nil {
			t.Fatal("expected topology client Certificate to be deleted")
		}
	})

	t.Run(
		"issues the client certificate for an external server that names no Secrets",
		func(t *testing.T) {
			scheme := setupScheme()
			cluster := topoTLSCluster(
				"test-cluster",
				"supabase",
				map[string]string{metadata.AnnotationProjectRef: "proj_123"},
			)
			// A shared topology server is signed by the topology issuer, so the
			// cluster's credential comes from that issuer, as for a managed one.
			cluster.Spec.GlobalTopoServer = &multigresv1alpha1.GlobalTopoServerSpec{
				External: &multigresv1alpha1.ExternalTopoServerSpec{
					Endpoints: []multigresv1alpha1.EndpointUrl{
						"https://topo.infra.svc:2379",
					},
				},
			}
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster).Build()
			r := &MultigresClusterReconciler{
				Client:   c,
				Scheme:   scheme,
				Recorder: record.NewFakeRecorder(10),
			}

			require.NoError(t, r.reconcileCertificate(context.Background(), cluster))

			got := &unstructured.Unstructured{}
			got.SetGroupVersionKind(certGVK)
			key := client.ObjectKey{Namespace: "supabase", Name: certName}
			require.NoError(t, c.Get(context.Background(), key, got))
			issuer, _, err := unstructured.NestedString(got.Object, "spec", "issuerRef", "name")
			require.NoError(t, err)
			assert.Equal(t, "multigres-infra-issuer", issuer)
			secretName, _, err := unstructured.NestedString(got.Object, "spec", "secretName")
			require.NoError(t, err)
			assert.Equal(t, "test-cluster-topo-client-tls", secretName)
			subject, _, err := unstructured.NestedString(got.Object, "spec", "literalSubject")
			require.NoError(t, err)
			cn, ok := parseCommonName(subject)
			require.True(t, ok)
			assert.Equal(t, "/multigres/proj_123", cn)
		},
	)

	t.Run("issues nothing when the external server names its own Secrets", func(t *testing.T) {
		scheme := setupScheme()
		cluster := topoTLSCluster("test-cluster", "supabase", nil)
		// Secrets the external server names take precedence, so the operator
		// does not issue a credential from the topology issuer.
		cluster.Spec.GlobalTopoServer = &multigresv1alpha1.GlobalTopoServerSpec{
			//nolint:gosec // K8s resource names, not credentials
			External: &multigresv1alpha1.ExternalTopoServerSpec{
				Endpoints:        []multigresv1alpha1.EndpointUrl{"https://etcd.example.com:2379"},
				CASecret:         "infra-etcd-ca",
				ClientCertSecret: "infra-etcd-client",
			},
		}
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster).Build()
		r := &MultigresClusterReconciler{
			Client:   c,
			Scheme:   scheme,
			Recorder: record.NewFakeRecorder(10),
		}

		if err := r.reconcileCertificate(context.Background(), cluster); err != nil {
			t.Fatalf("reconcileCertificate() error = %v", err)
		}

		got := &unstructured.Unstructured{}
		got.SetGroupVersionKind(certGVK)
		key := client.ObjectKey{Namespace: "supabase", Name: certName}
		if err := c.Get(context.Background(), key, got); err == nil {
			t.Fatal(
				"expected no topology client Certificate when the external server names its own Secrets",
			)
		}
	})

	t.Run("issues nothing when topology TLS is unset", func(t *testing.T) {
		scheme := setupScheme()
		cluster := topoTLSCluster("test-cluster", "supabase", nil)
		cluster.Spec.TopoTLS = nil
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster).Build()
		r := &MultigresClusterReconciler{
			Client:   c,
			Scheme:   scheme,
			Recorder: record.NewFakeRecorder(10),
		}

		if err := r.reconcileCertificate(context.Background(), cluster); err != nil {
			t.Fatalf("reconcileCertificate() error = %v", err)
		}

		list := &unstructured.UnstructuredList{}
		list.SetGroupVersionKind(certGVK)
		if err := c.List(context.Background(), list); err != nil {
			t.Fatalf("List() error = %v", err)
		}
		if len(list.Items) != 0 {
			t.Errorf("got %d Certificates, want 0", len(list.Items))
		}
	})
}

// A truncated common name would no longer name the prefix it is meant to
// authorize, so an over-long topology root fails loudly instead.
func TestBuildTopoClientCertificateRejectsOverLongRoot(t *testing.T) {
	scheme := setupScheme()
	cluster := topoTLSCluster("test-cluster", "supabase", map[string]string{
		metadata.AnnotationProjectRef: strings.Repeat("p", 64),
	})

	if _, err := buildTopoClientCertificate(cluster, scheme, "example.test"); err == nil {
		t.Fatal("buildTopoClientCertificate() = nil error, want a common name limit error")
	}
}

// Internal component certificates keep using the cluster's own issuer; only
// the topology credential follows the topology CA.
func TestInternalCertificatesKeepClusterIssuer(t *testing.T) {
	scheme := setupScheme()
	cluster := topoTLSCluster("test-cluster", "supabase", nil)
	cluster.Spec.InternalTLS = &multigresv1alpha1.InternalTLSConfig{Enabled: ptr.To(true)}

	built, err := buildInternalCertificates(cluster, scheme)
	if err != nil {
		t.Fatalf("buildInternalCertificates() error = %v", err)
	}
	for _, cert := range built {
		issuer, _, _ := unstructured.NestedString(cert.Object, "spec", "issuerRef", "name")
		if issuer != "cluster-issuer" {
			t.Errorf("%s issuerRef.name = %q, want cluster-issuer", cert.GetName(), issuer)
		}
	}
}

func TestTopoClientSPIFFEPathsDoNotOverlap(t *testing.T) {
	project := topoClientSPIFFEPath(topoTLSCluster("c", "ns", map[string]string{
		metadata.AnnotationProjectRef: "acme",
	}))
	fallback := topoClientSPIFFEPath(topoTLSCluster("acme", "ns", nil))
	assert.Equal(t, "project/acme", project)
	assert.Equal(t, "cluster/ns/acme", fallback)
	assert.NotContains(t, fallback, "project/")
}

func TestBuildTopoClientCertificateDefaultTrustDomain(t *testing.T) {
	cluster := topoTLSCluster("test-cluster", "supabase", map[string]string{
		metadata.AnnotationProjectRef: "proj_123",
	})
	cert, err := buildTopoClientCertificate(cluster, setupScheme(), "")
	if err != nil {
		t.Fatalf("buildTopoClientCertificate() error = %v", err)
	}
	uris, _, _ := unstructured.NestedSlice(cert.Object, "spec", "uris")
	want := []any{"spiffe://multigres.local/project/proj_123"}
	if diff := cmp.Diff(want, uris); diff != "" {
		t.Errorf("uris mismatch (-want +got):\n%s", diff)
	}
}

func TestTopoClientSPIFFEPathIsValidAndCollisionFree(t *testing.T) {
	refs := []string{
		"proj", "proj/123", "proj%2F123", ".", "..", "...", "proj-é", "encoded-project",
		"encoded-project/70726f6a2f313233", "70726f6a2f313233", "a b", "a\\b",
	}
	seen := map[string]string{}
	for _, ref := range refs {
		path := topoClientSPIFFEPath(topoTLSCluster("c", "ns", map[string]string{
			metadata.AnnotationProjectRef: ref,
		}))
		if other, ok := seen[path]; ok {
			t.Errorf("refs %q and %q share SPIFFE path %q", other, ref, path)
		}
		seen[path] = ref
		for segment := range strings.SplitSeq(path, "/") {
			if !spiffeSafeSegment.MatchString(segment) || segment == "." || segment == ".." {
				t.Errorf("ref %q gives SPIFFE path %q with invalid segment %q", ref, path, segment)
			}
		}
	}
	if got := topoClientSPIFFEPath(topoTLSCluster("c", "ns", map[string]string{
		metadata.AnnotationProjectRef: "proj/123",
	})); !strings.HasPrefix(got, "encoded-project/") {
		t.Errorf("proj/123 path = %q, want the encoded-project form", got)
	}
}
