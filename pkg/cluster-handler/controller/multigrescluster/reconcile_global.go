package multigrescluster

import (
	"context"
	stderrors "errors"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/ownership"
	"github.com/multigres/multigres-operator/pkg/resolver"
	"github.com/multigres/multigres-operator/pkg/topology"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
)

// Builder function variables to allow mocking in tests
var (
	buildMultiadminService                = BuildMultiadminService
	buildMultiadminWebDeployment          = BuildMultiadminWebDeployment
	buildMultiadminWebService             = BuildMultiadminWebService
	buildMultigatewayGlobalService        = BuildMultigatewayGlobalService
	buildMultigatewayGlobalReplicaService = BuildMultigatewayGlobalReplicaService
	buildAdminNetworkPolicies             = BuildAdminNetworkPolicies
)

func (r *MultigresClusterReconciler) reconcileGlobalComponents(
	ctx context.Context,
	cluster *multigresv1alpha1.MultigresCluster,
	res *resolver.Resolver,
) error {
	if err := r.reconcileGlobalTopoServer(ctx, cluster, res); err != nil {
		return err
	}
	if err := r.reconcileMultiadmin(ctx, cluster, res); err != nil {
		return err
	}
	if err := r.reconcileMultiadminWeb(ctx, cluster, res); err != nil {
		return err
	}
	if err := r.reconcileAdminNetworkPolicies(ctx, cluster); err != nil {
		return err
	}
	return nil
}

// reconcileAdminNetworkPolicies applies desired policies or removes them when disabled.
func (r *MultigresClusterReconciler) reconcileAdminNetworkPolicies(
	ctx context.Context,
	cluster *multigresv1alpha1.MultigresCluster,
) error {
	desired, err := buildAdminNetworkPolicies(cluster, r.Scheme)
	if err != nil {
		return fmt.Errorf("failed to build admin network policies: %w", err)
	}

	if desired == nil {
		for _, component := range networkPolicyComponents {
			stale := &networkingv1.NetworkPolicy{
				ObjectMeta: metav1.ObjectMeta{
					Name:      AdminNetworkPolicyName(cluster.Name, component),
					Namespace: cluster.Namespace,
				},
			}
			// Only a policy the cache holds is deleted: the controller owns
			// and watches these, so one created after this read reconciles
			// the cluster again.
			if err := r.Get(ctx, client.ObjectKeyFromObject(stale), stale); errors.IsNotFound(err) {
				continue
			} else if err != nil {
				return fmt.Errorf("failed to read stale network policy %s: %w", stale.Name, err)
			}
			if err := r.Delete(ctx, stale); err != nil && !errors.IsNotFound(err) {
				return fmt.Errorf(
					"failed to delete stale network policy %s: %w", stale.Name, err,
				)
			}
		}
		return nil
	}

	for _, policy := range desired {
		policy.SetGroupVersionKind(networkingv1.SchemeGroupVersion.WithKind("NetworkPolicy"))
		if err := r.Patch(
			ctx,
			policy,
			client.Apply,
			client.ForceOwnership,
			client.FieldOwner(ownership.ManagerChildWriter),
		); err != nil {
			return fmt.Errorf("failed to apply network policy %s: %w", policy.Name, err)
		}
	}

	return nil
}

// reconcileGlobalTopoServer reconciles the global TopoServer resource.
func (r *MultigresClusterReconciler) reconcileGlobalTopoServer(
	ctx context.Context,
	cluster *multigresv1alpha1.MultigresCluster,
	res *resolver.Resolver,
) error {
	spec, err := res.ResolveGlobalTopo(ctx, cluster)
	if err != nil {
		r.Recorder.Event(cluster, "Warning", "TemplateMissing", err.Error())
		return fmt.Errorf("failed to resolve global topo: %w", err)
	}

	existing, err := r.existingGlobalTopoServer(ctx, cluster)
	if err != nil {
		return err
	}
	if reason, message := resolvedTopoAuthProblem(cluster, spec, existing); reason != "" {
		return r.rejectTopology(ctx, cluster, reason, message)
	}
	if spec.External != nil {
		if reason, message, err := r.projectRefRequiredByReferencedTopo(
			ctx, cluster, spec.External.Endpoints,
		); err != nil {
			return err
		} else if reason != "" {
			return r.rejectTopology(ctx, cluster, reason, message)
		}
	}

	desired, err := BuildGlobalTopoServer(cluster, spec, r.Scheme)
	if err != nil {
		return fmt.Errorf("failed to build global topo server: %w", err)
	}

	// No managed TopoServer is wanted (the cluster uses an external one). One
	// left from before a move to external is retired by
	// retireManagedGlobalTopo, once the move has finished, not here.
	if desired == nil {
		return nil
	}

	// Server Side Apply
	desired.SetGroupVersionKind(multigresv1alpha1.GroupVersion.WithKind("TopoServer"))
	changed, err := ownership.Apply(ctx, r.Client, desired)
	if err != nil {
		return fmt.Errorf("failed to apply global topo server: %w", err)
	}

	if changed {
		r.Recorder.Eventf(
			cluster,
			"Normal",
			"Applied",
			"Applied Global TopoServer %s",
			desired.Name,
		)
	}

	return nil
}

const (
	reasonTopologyAuthRequiresTLS        = "TopologyAuthRequiresTLS"
	reasonTopologyAuthRequiresProjectRef = "TopologyAuthRequiresProjectRef"
	reasonTopologyAuthCannotBeDisabled   = "TopologyAuthCannotBeDisabled"
)

// rejectTopology records a topology problem the cluster cannot reconcile past
// and returns it as the reconcile error.
func (r *MultigresClusterReconciler) rejectTopology(
	ctx context.Context,
	cluster *multigresv1alpha1.MultigresCluster,
	reason, message string,
) error {
	problem := stderrors.New(message)
	r.Recorder.Event(cluster, "Warning", reason, message)
	r.markTopologyFailed(ctx, cluster, reason, problem, log.FromContext(ctx))
	return problem
}

// projectRefRequiredByReferencedTopo reports when the cluster has no project
// reference but one of endpoints addresses a TopoServer with managed
// authorization. Such a server grants no access to a cluster whose root is
// derived from its namespace and name. A request for authorization alone stops
// only a cluster that has no Cells yet: one already running keeps its access,
// and has to keep reconciling, until activation starts.
func (r *MultigresClusterReconciler) projectRefRequiredByReferencedTopo(
	ctx context.Context,
	cluster *multigresv1alpha1.MultigresCluster,
	endpoints []multigresv1alpha1.EndpointUrl,
) (reason, message string, err error) {
	if topology.HasProjectRef(cluster) {
		return "", "", nil
	}
	for _, ts := range r.referencedTopoServers(ctx, cluster.Namespace, endpoints) {
		if !topology.AuthManaged(ts) {
			continue
		}
		if !topology.AuthStarted(ts) {
			running, err := r.hasCells(ctx, cluster)
			if err != nil {
				return "", "", err
			}
			if running {
				continue
			}
		}
		return reasonTopologyAuthRequiresProjectRef,
			"TopoServer " + client.ObjectKeyFromObject(ts).String() +
				" has managed authorization on, which grants " +
				"access only to clusters with a project reference: set the " +
				metadata.AnnotationProjectRef + " annotation on the cluster, " +
				"or use a topology server without managed authorization", nil
	}
	return "", "", nil
}

func (r *MultigresClusterReconciler) hasCells(
	ctx context.Context,
	cluster *multigresv1alpha1.MultigresCluster,
) (bool, error) {
	cells := &multigresv1alpha1.CellList{}
	if err := r.List(
		ctx,
		cells,
		client.InNamespace(cluster.Namespace),
		client.MatchingLabels{metadata.LabelMultigresCluster: cluster.Name},
	); err != nil {
		return false, fmt.Errorf("failed to list existing cells: %w", err)
	}
	return len(cells.Items) != 0, nil
}

// referencedTopoServers returns the TopoServers that endpoints address, found
// with cached Gets. A server the cache cannot read is skipped rather than
// failing the cluster, because the TopoServer controller refuses a grant that
// is not allowed either way.
func (r *MultigresClusterReconciler) referencedTopoServers(
	ctx context.Context,
	namespace string,
	endpoints []multigresv1alpha1.EndpointUrl,
) []*multigresv1alpha1.TopoServer {
	var servers []*multigresv1alpha1.TopoServer
	for _, endpoint := range endpoints {
		for _, key := range topology.EndpointTopoServerKeys(namespace, string(endpoint)) {
			ts := &multigresv1alpha1.TopoServer{}
			if err := r.Get(ctx, key, ts); err != nil {
				if !errors.IsNotFound(err) {
					log.FromContext(ctx).V(1).Info(
						"Could not read the referenced TopoServer to check for managed authorization",
						"topoServer", key, "error", err.Error(),
					)
				}
				continue
			}
			if topology.EndpointMatchesTopoServer(ts, namespace, string(endpoint)) {
				servers = append(servers, ts)
			}
		}
	}
	return servers
}

// resolvedTopoAuthProblem checks the resolved global topology spec against the
// rules the child TopoServer enforces. Admission only sees the inline value, so
// an auth setting inherited from a CoreTemplate reaches here unchecked. An empty
// reason means the spec is valid.
func resolvedTopoAuthProblem(
	cluster *multigresv1alpha1.MultigresCluster,
	spec *multigresv1alpha1.GlobalTopoServerSpec,
	existing *multigresv1alpha1.TopoServer,
) (reason, message string) {
	if spec == nil || spec.Etcd == nil {
		return "", ""
	}
	if spec.Auth.IsEnabled() {
		if !cluster.Spec.TopoTLS.IsEnabled() {
			return reasonTopologyAuthRequiresTLS,
				"spec.globalTopoServer.auth is enabled (possibly by the CoreTemplate default) " +
					"but spec.topoTLS is not: set spec.globalTopoServer.auth.enabled to false, " +
					"or create the cluster with spec.topoTLS.enabled, which is immutable"
		}
		if !topology.HasProjectRef(cluster) {
			return reasonTopologyAuthRequiresProjectRef,
				"spec.globalTopoServer.auth is enabled (possibly by the CoreTemplate default) " +
					"but the cluster has no project reference: set the " +
					metadata.AnnotationProjectRef + " annotation, or set " +
					"spec.globalTopoServer.auth.enabled to false"
		}
		return "", ""
	}
	if existing != nil && (existing.Spec.Auth.IsEnabled() || existing.Status.AuthEnabled) {
		return reasonTopologyAuthCannotBeDisabled,
			"spec.globalTopoServer.auth is no longer enabled (possibly through the " +
				"CoreTemplate default) but TopoServer " + existing.Name + " already has " +
				"authorization on: set spec.globalTopoServer.auth.enabled to true, " +
				"or move to an external topology server"
	}
	return "", ""
}

func (r *MultigresClusterReconciler) existingGlobalTopoServer(
	ctx context.Context,
	cluster *multigresv1alpha1.MultigresCluster,
) (*multigresv1alpha1.TopoServer, error) {
	existing := &multigresv1alpha1.TopoServer{}
	err := r.Get(ctx, client.ObjectKey{
		Name:      cluster.Name + "-global-topo",
		Namespace: cluster.Namespace,
	}, existing)
	if errors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get global topo server: %w", err)
	}
	return existing, nil
}

// reconcileMultiadmin reconciles the Multiadmin Deployment.
func (r *MultigresClusterReconciler) reconcileMultiadmin(
	ctx context.Context,
	cluster *multigresv1alpha1.MultigresCluster,
	res *resolver.Resolver,
) error {
	spec, placement, err := res.ResolveMultiadmin(ctx, cluster)
	if err != nil {
		r.Recorder.Event(cluster, "Warning", "TemplateMissing", err.Error())
		return fmt.Errorf("failed to resolve multiadmin: %w", err)
	}
	globalTopo, err := r.globalTopoRef(ctx, cluster, res)
	if err != nil {
		return fmt.Errorf("failed to resolve global topology for multiadmin: %w", err)
	}

	desired, err := BuildMultiadminDeployment(cluster, spec, placement, globalTopo, r.Scheme)
	if err != nil {
		return fmt.Errorf("failed to build multiadmin deployment: %w", err)
	}

	// Server Side Apply
	desired.SetGroupVersionKind(appsv1.SchemeGroupVersion.WithKind("Deployment"))
	changed, err := ownership.Apply(ctx, r.Client, desired)
	if err != nil {
		return fmt.Errorf("failed to apply multiadmin deployment: %w", err)
	}

	if changed {
		r.Recorder.Eventf(
			cluster,
			"Normal",
			"Applied",
			"Applied Multiadmin Deployment %s",
			desired.Name,
		)
	}

	// Reconcile Service
	desiredSvc, err := buildMultiadminService(cluster, r.Scheme)
	if err != nil {
		return fmt.Errorf("failed to build multiadmin service: %w", err)
	}

	desiredSvc.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Service"))
	if err := r.Patch(
		ctx,
		desiredSvc,
		client.Apply,
		client.ForceOwnership,
		client.FieldOwner(ownership.ManagerChildWriter),
	); err != nil {
		return fmt.Errorf("failed to apply multiadmin service: %w", err)
	}

	return nil
}

// globalTopoRef resolves the topology server reference, shared by Cells and Databases reconciliation.
func (r *MultigresClusterReconciler) globalTopoRef(
	ctx context.Context,
	cluster *multigresv1alpha1.MultigresCluster,
	res *resolver.Resolver,
) (multigresv1alpha1.GlobalTopoServerRef, error) {
	spec, err := res.ResolveGlobalTopo(ctx, cluster)
	if err != nil {
		r.Recorder.Event(cluster, "Warning", "TemplateMissing", err.Error())
		return multigresv1alpha1.GlobalTopoServerRef{}, err
	}

	address := ""
	if spec.Etcd != nil {
		address = managedGlobalTopoAddress(cluster)
	} else if spec.External != nil && len(spec.External.Endpoints) > 0 {
		address = string(spec.External.Endpoints[0])
	}

	rootPath := ""
	implementation := ""
	caSecret := ""
	clientCertSecret := ""

	if spec.External != nil {
		rootPath = spec.External.RootPath
		implementation = spec.External.Implementation
		caSecret = spec.External.CASecret
		clientCertSecret = spec.External.ClientCertSecret
	} else if spec.Etcd != nil {
		rootPath = spec.Etcd.RootPath
		implementation = "etcd"
	}
	if multigresv1alpha1.OperatorIssuesTopoClientCert(cluster) {
		// cert-manager writes ca.crt next to tls.crt and tls.key, so the
		// operator-issued client credential is also the CA bundle.
		secret := multigresv1alpha1.TopoClientCertSecretName(cluster.Name)
		caSecret = secret
		clientCertSecret = secret
	}

	return multigresv1alpha1.GlobalTopoServerRef{
		Address:          address,
		RootPath:         rootPath,
		Implementation:   implementation,
		CASecret:         caSecret,
		ClientCertSecret: clientCertSecret,
	}, nil
}

// reconcileMultiadminWeb reconciles the MultiadminWeb Deployment and Service.
func (r *MultigresClusterReconciler) reconcileMultiadminWeb(
	ctx context.Context,
	cluster *multigresv1alpha1.MultigresCluster,
	res *resolver.Resolver,
) error {
	spec, err := res.ResolveMultiadminWeb(ctx, cluster)
	if err != nil {
		r.Recorder.Event(cluster, "Warning", "TemplateMissing", err.Error())
		return fmt.Errorf("failed to resolve multiadmin-web: %w", err)
	}

	// 1. Reconcile Deployment
	desiredDeploy, err := buildMultiadminWebDeployment(cluster, spec, r.Scheme)
	if err != nil {
		return fmt.Errorf("failed to build multiadmin-web deployment: %w", err)
	}

	desiredDeploy.SetGroupVersionKind(appsv1.SchemeGroupVersion.WithKind("Deployment"))
	changed, err := ownership.Apply(ctx, r.Client, desiredDeploy)
	if err != nil {
		return fmt.Errorf("failed to apply multiadmin-web deployment: %w", err)
	}

	if changed {
		r.Recorder.Eventf(
			cluster,
			"Normal",
			"Applied",
			"Applied MultiadminWeb Deployment %s",
			desiredDeploy.Name,
		)
	}

	// 2. Reconcile Service
	desiredSvc, err := buildMultiadminWebService(cluster, cluster.Spec.ExternalAdminWeb, r.Scheme)
	if err != nil {
		return fmt.Errorf("failed to build multiadmin-web service: %w", err)
	}

	desiredSvc.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Service"))
	if err := r.Patch(
		ctx,
		desiredSvc,
		client.Apply,
		client.ForceOwnership,
		client.FieldOwner(ownership.ManagerChildWriter),
	); err != nil {
		return fmt.Errorf("failed to apply multiadmin-web service: %w", err)
	}

	// 3. Reconcile global multigateway Service
	desiredGwSvc, err := buildMultigatewayGlobalService(
		cluster,
		cluster.Spec.ExternalGateway,
		r.Scheme,
	)
	if err != nil {
		return fmt.Errorf("failed to build global multigateway service: %w", err)
	}

	desiredGwSvc.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Service"))
	if err := r.Patch(
		ctx,
		desiredGwSvc,
		client.Apply,
		client.ForceOwnership,
		client.FieldOwner(ownership.ManagerChildWriter),
	); err != nil {
		return fmt.Errorf("failed to apply global multigateway service: %w", err)
	}

	// Lite has no replica listener. Admission permits Lite only at creation.
	if cluster.Spec.Mode == multigresv1alpha1.ModeLite {
		return nil
	}

	// 4. Reconcile global replica-read multigateway Service
	desiredReplicaGwSvc, err := buildMultigatewayGlobalReplicaService(cluster, r.Scheme)
	if err != nil {
		return fmt.Errorf("failed to build global replica multigateway service: %w", err)
	}

	desiredReplicaGwSvc.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Service"))
	if err := r.Patch(
		ctx,
		desiredReplicaGwSvc,
		client.Apply,
		client.ForceOwnership,
		client.FieldOwner(ownership.ManagerChildWriter),
	); err != nil {
		return fmt.Errorf("failed to apply global replica multigateway service: %w", err)
	}

	return nil
}
