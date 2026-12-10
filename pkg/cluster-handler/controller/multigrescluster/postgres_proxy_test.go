package multigrescluster

import (
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/utils/ptr"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
)

func TestResolvePostgresProxy(t *testing.T) {
	t.Parallel()

	defaults := []string{"fd00:10::/64"}
	tests := map[string]struct {
		proxy    *multigresv1alpha1.PostgresProxyConfig
		defaults []string
		want     *multigresv1alpha1.PostgresProxyConfig
		wantErr  string
	}{
		"no proxy and no default stays unset": {},
		"default fills a cluster with no proxy block": {
			defaults: defaults,
			want:     &multigresv1alpha1.PostgresProxyConfig{TrustedCIDRs: defaults},
		},
		"default fills offload without CIDRs": {
			proxy:    &multigresv1alpha1.PostgresProxyConfig{TLSOffload: ptr.To(true)},
			defaults: defaults,
			want: &multigresv1alpha1.PostgresProxyConfig{
				TLSOffload:   ptr.To(true),
				TrustedCIDRs: defaults,
			},
		},
		"explicit CIDRs win over the default": {
			proxy: &multigresv1alpha1.PostgresProxyConfig{
				TLSOffload:   ptr.To(true),
				TrustedCIDRs: []string{"10.0.0.0/8"},
			},
			defaults: defaults,
			want: &multigresv1alpha1.PostgresProxyConfig{
				TLSOffload:   ptr.To(true),
				TrustedCIDRs: []string{"10.0.0.0/8"},
			},
		},
		"offload without any CIDRs is refused": {
			proxy:   &multigresv1alpha1.PostgresProxyConfig{TLSOffload: ptr.To(true)},
			wantErr: "TLS offload requires trusted CIDRs",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cluster := &multigresv1alpha1.MultigresCluster{}
			cluster.Spec.PostgresProxy = tc.proxy.DeepCopy()
			r := &MultigresClusterReconciler{DefaultPostgresProxyTrustedCIDRs: tc.defaults}

			err := r.resolvePostgresProxy(cluster)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, cluster.Spec.PostgresProxy)
		})
	}
}

// The resolved CIDRs reach the Cell the cluster controller builds, which is
// where multigateway's flags are rendered from.
func TestResolvedPostgresProxyReachesCell(t *testing.T) {
	t.Parallel()

	cluster := &multigresv1alpha1.MultigresCluster{}
	cluster.Spec.PostgresProxy = &multigresv1alpha1.PostgresProxyConfig{TLSOffload: ptr.To(true)}
	r := &MultigresClusterReconciler{DefaultPostgresProxyTrustedCIDRs: []string{"fd00:10::/64"}}
	require.NoError(t, r.resolvePostgresProxy(cluster))

	cell := &multigresv1alpha1.Cell{}
	cell.Spec.PostgresProxy = cluster.Spec.PostgresProxy
	require.Equal(t,
		[]string{"--pg-tls-offload", "--pg-trusted-proxy-cidrs=fd00:10::/64"},
		cell.Spec.ForApply().PostgresProxy.Args(),
	)
}
