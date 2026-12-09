package multigrescluster

import (
	"errors"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
)

// errTLSOffloadWithoutTrustedCIDRs stops a cluster from rolling gateways that
// would refuse to start: multigateway requires trusted proxy CIDRs for TLS
// offload.
var errTLSOffloadWithoutTrustedCIDRs = errors.New(
	"spec.postgresProxy.tlsOffload requires trusted CIDRs: set spec.postgresProxy.trustedCIDRs " +
		"or start the operator with --default-postgres-proxy-trusted-cidrs",
)

// resolvePostgresProxy fills spec.postgresProxy.trustedCIDRs in memory from the
// operator's default when the cluster lists none, so the Cells and TableGroups
// built in this pass carry the effective ranges. Explicit CIDRs always win.
// Nothing is written into the spec, so changing the default reaches every
// cluster on its next reconcile.
func (r *MultigresClusterReconciler) resolvePostgresProxy(
	cluster *multigresv1alpha1.MultigresCluster,
) error {
	proxy := cluster.Spec.PostgresProxy.WithDefaultTrustedCIDRs(r.DefaultPostgresProxyTrustedCIDRs)
	if proxy.TLSOffloadEnabled() && len(proxy.TrustedCIDRs) == 0 {
		return errTLSOffloadWithoutTrustedCIDRs
	}
	cluster.Spec.PostgresProxy = proxy
	return nil
}
