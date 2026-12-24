package toposerver

import (
	"context"
	"fmt"
	"net"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/features"
	"github.com/multigres/multigres-operator/pkg/monitoring"
	"github.com/multigres/multigres-operator/pkg/ownership"
	"github.com/multigres/multigres-operator/pkg/topology"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
	pvcutil "github.com/multigres/multigres-operator/pkg/util/pvc"
	"github.com/multigres/multigres-operator/pkg/util/status"
)

const (
	// statusRecheckDelay is the interval for periodic re-reconciliation when the
	// TopoServer is not Healthy. This allows detection of pod-level issues like
	// CrashLoopBackOff that don't trigger StatefulSet watch events.
	statusRecheckDelay = 30 * time.Second
	// authActivatedRequeue is how soon the pass that reopens the client listener
	// follows activation, which leaves every tenant locked out until then.
	authActivatedRequeue = time.Second
)

// TopoServerReconciler reconciles a TopoServer object.
type TopoServerReconciler struct {
	client.Client
	APIReader client.Reader
	Scheme    *runtime.Scheme
	Recorder  record.EventRecorder
	// Gate pauses objects labelled multigres.com/reconcile=disabled, see
	// docs/development/reconcile-gating.md. The zero value is safe.
	Gate features.Gate
	// OperatorNamespace is where the operator runs. The etcd administrator
	// credential is issued there, once per topology issuer.
	OperatorNamespace string
	// TrustDomain is the SPIFFE trust domain of the URI SAN on the
	// administrator certificate. Empty means certs.DefaultTrustDomain.
	TrustDomain string
	// DialContext dials etcd member addresses. Nil (clientv3's default) outside
	// laptop mode.
	DialContext func(ctx context.Context, network, addr string) (net.Conn, error)
	// MaintenanceClientFactory, when set, replaces the real per-member etcd
	// clients; the test suite injects a simulator here. Nil in production.
	MaintenanceClientFactory func(context.Context, *multigresv1alpha1.TopoServer) (EtcdMaintenanceClient, error)

	synced ownership.SyncedEvents
	// authVerified lets a pass over unchanged identities skip their etcd reads.
	// SetupWithManager creates it. Nil verifies every identity on every pass.
	authVerified *authVerifyCache
	// endpointWarnings keeps the unrecognized endpoint event from repeating.
	endpointWarnings endpointWarnings
}

// Reconcile manages the etcd StatefulSet, headless service, and client service for a TopoServer.
func (r *TopoServerReconciler) Reconcile(
	ctx context.Context,
	req ctrl.Request,
) (result ctrl.Result, err error) {
	start := time.Now()
	ctx, span := monitoring.StartReconcileSpan(
		ctx,
		"TopoServer.Reconcile",
		req.Name,
		req.Namespace,
		"TopoServer",
	)
	defer span.End()
	defer func() { monitoring.RecordReconcileError(err, "toposerver", req.Name, req.Namespace) }()
	ctx = monitoring.EnrichLoggerWithTrace(ctx)

	logger := log.FromContext(ctx)
	logger.V(1).Info("reconcile started")

	// Fetch the TopoServer instance
	toposerver := &multigresv1alpha1.TopoServer{}
	if err := r.Get(ctx, req.NamespacedName, toposerver); err != nil {
		if errors.IsNotFound(err) {
			logger.Info("TopoServer resource not found, ignoring")
			r.synced.Forget(req.NamespacedName)
			r.authVerified.evict(req.NamespacedName)
			r.endpointWarnings.forget(req.NamespacedName)
			return ctrl.Result{}, nil
		}
		monitoring.RecordSpanError(span, err)
		logger.Error(err, "Failed to get TopoServer")
		return ctrl.Result{}, err
	}
	r.synced.Observe(toposerver, toposerver.Status.ObservedGeneration)

	// Backstop for the event filter: a RequeueAfter scheduled before the label
	// went on still reaches here.
	if gated, err := r.Gate.Gated(ctx, r.Client, toposerver); gated || err != nil {
		return ctrl.Result{}, err
	}

	if !toposerver.DeletionTimestamp.IsZero() {
		logger.Info("TopoServer is being deleted, skipping reconciliation")
		return ctrl.Result{}, nil
	}

	// Restore Services and the serving Certificate before checking maintenance health.
	// Reconcile headless Service
	{
		ctx, childSpan := monitoring.StartChildSpan(ctx, "TopoServer.ReconcileHeadlessService")
		if err := r.reconcileHeadlessService(ctx, toposerver); err != nil {
			monitoring.RecordSpanError(childSpan, err)
			childSpan.End()
			logger.Error(err, "Failed to reconcile headless Service")
			r.Recorder.Eventf(
				toposerver,
				"Warning",
				"FailedApply",
				"Failed to reconcile headless Service: %v",
				err,
			)
			return ctrl.Result{}, err
		}
		childSpan.End()
	}

	// Reconcile client Service
	{
		ctx, childSpan := monitoring.StartChildSpan(ctx, "TopoServer.ReconcileClientService")
		if err := r.reconcileClientService(ctx, toposerver); err != nil {
			monitoring.RecordSpanError(childSpan, err)
			childSpan.End()
			logger.Error(err, "Failed to reconcile client Service")
			r.Recorder.Eventf(
				toposerver,
				"Warning",
				"FailedApply",
				"Failed to reconcile client Service: %v",
				err,
			)
			return ctrl.Result{}, err
		}
		childSpan.End()
	}

	// Reconcile serving Certificate
	{
		ctx, childSpan := monitoring.StartChildSpan(ctx, "TopoServer.ReconcileCertificate")
		if err := r.reconcileCertificate(ctx, toposerver); err != nil {
			monitoring.RecordSpanError(childSpan, err)
			childSpan.End()
			logger.Error(err, "Failed to reconcile serving Certificate")
			r.Recorder.Eventf(
				toposerver,
				"Warning",
				"FailedApply",
				"Failed to reconcile serving Certificate: %v",
				err,
			)
			return ctrl.Result{}, err
		}
		childSpan.End()
	}

	// An interrupted defrag may still be running on the server. Recover its
	// reservation before allowing a pod rollout to take another member down.
	if waiting, err := r.resumeMaintenance(ctx, toposerver); err != nil || waiting {
		return ctrl.Result{RequeueAfter: statusRecheckDelay}, err
	}

	// Validate StorageClass dependency before StatefulSet apply
	if err := r.validateEtcdStorageClassDependency(ctx, toposerver); err != nil {
		if isStorageClassDependencyError(err) {
			logger.Info("StorageClass dependency is not ready; requeueing",
				"after", storageClassDependencyRequeue)
			return ctrl.Result{RequeueAfter: storageClassDependencyRequeue}, nil
		}
		monitoring.RecordSpanError(span, err)
		logger.Error(err, "Failed to validate etcd StorageClass")
		return ctrl.Result{}, err
	}

	listener, err := r.planAuthListener(ctx, toposerver)
	if err != nil {
		monitoring.RecordSpanError(span, err)
		logger.Error(err, "Failed to plan the etcd client listener")
		return ctrl.Result{}, err
	}

	r.warnUnrecognizedTopologyClients(ctx, toposerver)

	// Reconcile StatefulSet
	{
		ctx, childSpan := monitoring.StartChildSpan(ctx, "TopoServer.ReconcileStatefulSet")
		if err := r.reconcileStatefulSet(ctx, toposerver, listener.mode); err != nil {
			monitoring.RecordSpanError(childSpan, err)
			childSpan.End()
			logger.Error(err, "Failed to reconcile StatefulSet")
			r.Recorder.Eventf(
				toposerver,
				"Warning",
				"FailedApply",
				"Failed to reconcile StatefulSet: %v",
				err,
			)
			return ctrl.Result{}, err
		}
		childSpan.End()
	}

	authWasEnabled := toposerver.Status.AuthEnabled
	authReady, authErr := r.reconcileTopologyAuth(ctx, toposerver, listener)

	// Reconcile PodDisruptionBudget
	{
		ctx, childSpan := monitoring.StartChildSpan(ctx, "TopoServer.ReconcilePodDisruptionBudget")
		if err := r.reconcilePodDisruptionBudget(ctx, toposerver); err != nil {
			monitoring.RecordSpanError(childSpan, err)
			childSpan.End()
			logger.Error(err, "Failed to reconcile PodDisruptionBudget")
			r.Recorder.Eventf(
				toposerver,
				"Warning",
				"FailedApply",
				"Failed to reconcile PodDisruptionBudget: %v",
				err,
			)
			return ctrl.Result{}, err
		}
		childSpan.End()
	}

	// Update status
	{
		_, childSpan := monitoring.StartChildSpan(ctx, "TopoServer.UpdateStatus")
		if err := r.updateStatus(ctx, toposerver); err != nil {
			monitoring.RecordSpanError(childSpan, err)
			childSpan.End()
			logger.Error(err, "Failed to update status")
			r.Recorder.Eventf(
				toposerver,
				"Warning",
				"StatusError",
				"Failed to update status: %v",
				err,
			)
			return ctrl.Result{}, err
		}
		childSpan.End()
	}

	logger.V(1).Info("reconcile complete", "duration", time.Since(start).String())
	// Maintenance runs before the authorization result is returned, so a grant
	// that keeps failing cannot hold back defragmentation of a healthy server.
	healthy := toposerver.Status.Phase == multigresv1alpha1.PhaseHealthy
	defragmenting := false
	if healthy && maintenanceEnabled(toposerver) {
		if err := r.reconcileMaintenance(ctx, toposerver); err != nil {
			logger.Error(err, "Etcd maintenance deferred")
			r.Recorder.Eventf(toposerver, "Warning", "EtcdMaintenanceFailed", "%v", err)
		}
		state := toposerver.Status.EtcdMaintenance
		defragmenting = state != nil && state.InProgress
	}
	if !authWasEnabled && toposerver.Status.AuthEnabled {
		if authErr != nil {
			logger.Error(authErr, "Topology authorization is on with problems")
		}
		return ctrl.Result{RequeueAfter: authActivatedRequeue}, nil
	}
	if authErr != nil {
		return ctrl.Result{}, authErr
	}
	if !authReady || authWasEnabled != toposerver.Status.AuthEnabled {
		return ctrl.Result{RequeueAfter: statusRecheckDelay}, nil
	}
	// A TopoServer has converged once it is Healthy and its grants are in place.
	if healthy && r.synced.Completed(toposerver) {
		r.Recorder.Event(toposerver, "Normal", "Synced", "Successfully reconciled TopoServer")
	}
	if !healthy || defragmenting {
		return ctrl.Result{RequeueAfter: statusRecheckDelay}, nil
	}
	// Cell and cluster events drive grant changes. The hourly resync is the
	// safety net for an event the watches missed.
	if topology.AuthManaged(toposerver) || maintenanceEnabled(toposerver) {
		return ctrl.Result{RequeueAfter: maintenanceInterval}, nil
	}
	return ctrl.Result{}, nil
}

// reconcilePodDisruptionBudget creates or updates the disruption budget for TopoServer.
func (r *TopoServerReconciler) reconcilePodDisruptionBudget(
	ctx context.Context,
	toposerver *multigresv1alpha1.TopoServer,
) error {
	desired, err := BuildPodDisruptionBudget(toposerver, r.Scheme)
	if err != nil {
		return fmt.Errorf("failed to build PodDisruptionBudget: %w", err)
	}

	desired.SetGroupVersionKind(policyv1.SchemeGroupVersion.WithKind("PodDisruptionBudget"))
	if err := ownership.ApplyRecorded(
		ctx, r.Client, r.Recorder, toposerver, desired); err != nil {
		return fmt.Errorf("failed to apply PodDisruptionBudget: %w", err)
	}

	return nil
}

// reconcileStatefulSet creates or updates the StatefulSet for TopoServer.
func (r *TopoServerReconciler) reconcileStatefulSet(
	ctx context.Context,
	toposerver *multigresv1alpha1.TopoServer,
	listener ClientListener,
) error {
	desired, err := BuildStatefulSet(toposerver, r.Scheme, listener)
	if err != nil {
		return fmt.Errorf("failed to build StatefulSet: %w", err)
	}

	// Server Side Apply
	desired.SetGroupVersionKind(appsv1.SchemeGroupVersion.WithKind("StatefulSet"))
	changed, err := ownership.Apply(ctx, r.Client, desired)
	if err != nil {
		return fmt.Errorf("failed to apply StatefulSet: %w", err)
	}

	// StatefulSet volumeClaimTemplates are immutable. Write the allocation on
	// the actual etcd claims so this also covers existing StatefulSets.
	if prefix := toposerver.Annotations[multigresv1alpha1.AnnotationDefaultBackupKeyPrefix]; prefix != "" {
		var claims corev1.PersistentVolumeClaimList
		if err := r.List(
			ctx,
			&claims,
			client.InNamespace(toposerver.Namespace),
			client.MatchingLabels(desired.Spec.Selector.MatchLabels),
		); err != nil {
			return fmt.Errorf("listing topology PVCs: %w", err)
		}
		for i := range claims.Items {
			claim := &claims.Items[i]
			first, ordinal, ok := pvcutil.Ordinal(claim.Name)
			if !ok || first != DataVolumeName+"-"+desired.Name+"-0" ||
				ordinal >= int(*desired.Spec.Replicas) ||
				!claim.DeletionTimestamp.IsZero() {
				continue
			}
			if err := pvcutil.RecordBackupPrefix(ctx, r.Client, claim, prefix); err != nil {
				return err
			}
		}
	}

	if changed {
		r.Recorder.Eventf(
			toposerver,
			"Normal",
			"Applied",
			"Applied %s %s",
			desired.GroupVersionKind().Kind,
			desired.Name,
		)
	}

	return nil
}

// reconcileHeadlessService creates or updates the headless Service for TopoServer.
func (r *TopoServerReconciler) reconcileHeadlessService(
	ctx context.Context,
	toposerver *multigresv1alpha1.TopoServer,
) error {
	desired, err := BuildHeadlessService(toposerver, r.Scheme)
	if err != nil {
		return fmt.Errorf("failed to build headless Service: %w", err)
	}

	// Server Side Apply
	desired.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Service"))
	if err := ownership.ApplyRecorded(
		ctx, r.Client, r.Recorder, toposerver, desired); err != nil {
		return fmt.Errorf("failed to apply headless Service: %w", err)
	}

	return nil
}

// reconcileClientService creates or updates the client Service for TopoServer.
func (r *TopoServerReconciler) reconcileClientService(
	ctx context.Context,
	toposerver *multigresv1alpha1.TopoServer,
) error {
	desired, err := BuildClientService(toposerver, r.Scheme)
	if err != nil {
		return fmt.Errorf("failed to build client Service: %w", err)
	}

	// Server Side Apply
	desired.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Service"))
	if err := ownership.ApplyRecorded(
		ctx, r.Client, r.Recorder, toposerver, desired); err != nil {
		return fmt.Errorf("failed to apply client Service: %w", err)
	}

	return nil
}

// updateStatus updates the TopoServer status based on observed state.
func (r *TopoServerReconciler) updateStatus(
	ctx context.Context,
	toposerver *multigresv1alpha1.TopoServer,
) error {
	oldPhase := toposerver.Status.Phase
	// Get the StatefulSet to check status
	sts := &appsv1.StatefulSet{}
	err := r.Get(ctx, client.ObjectKey{Namespace: toposerver.Namespace, Name: toposerver.Name}, sts)
	if err != nil {
		if errors.IsNotFound(err) {
			// StatefulSet not created yet
			return nil
		}
		return fmt.Errorf("failed to get StatefulSet for status: %w", err)
	}

	// Set service names
	toposerver.Status.ClientService = toposerver.Name
	toposerver.Status.PeerService = toposerver.Name + "-headless"

	// Update conditions
	r.setConditions(toposerver, sts)

	monitoring.SetTopoServerReplicas(
		toposerver.Name,
		toposerver.Namespace,
		sts.Status.Replicas,
		sts.Status.ReadyReplicas,
	)

	// List pods for crash-loop detection
	clusterName := toposerver.Labels[metadata.LabelMultigresCluster]
	tsLabels := metadata.BuildStandardLabels(clusterName, ComponentName)
	tsLabels = metadata.MergeLabels(tsLabels, toposerver.GetObjectMeta().GetLabels())
	podList := &corev1.PodList{}
	if err := r.List(ctx, podList,
		client.InNamespace(toposerver.Namespace),
		client.MatchingLabels(metadata.GetSelectorLabels(tsLabels)),
	); err != nil {
		return fmt.Errorf("failed to list toposerver pods for status: %w", err)
	}

	// Update Phase
	var totalReplicas int32
	if sts.Spec.Replicas != nil {
		totalReplicas = *sts.Spec.Replicas
	}
	result := status.ComputeWorkloadPhase(status.WorkloadPhaseInput{
		Ready:              sts.Status.ReadyReplicas,
		Total:              totalReplicas,
		GenerationCurrent:  sts.Generation,
		GenerationObserved: sts.Status.ObservedGeneration,
		Pods:               podList.Items,
		ComponentName:      "StatefulSet",
	})
	toposerver.Status.Phase = result.Phase
	toposerver.Status.Message = result.Message
	if topology.AuthManaged(toposerver) && !toposerver.Status.AuthEnabled {
		toposerver.Status.Phase = multigresv1alpha1.PhaseProgressing
		toposerver.Status.Message = "Waiting for topology authorization"
		meta.SetStatusCondition(&toposerver.Status.Conditions, metav1.Condition{
			Type: "Ready", Status: metav1.ConditionFalse, Reason: "AuthorizationPending",
			Message: toposerver.Status.Message, ObservedGeneration: toposerver.Generation,
		})
	}

	toposerver.Status.ObservedGeneration = toposerver.Generation

	// 1. Construct the Patch Object
	var patchConditions []metav1.Condition
	for _, conditionType := range []string{"Ready", "AuthorizationReady"} {
		if condition := meta.FindStatusCondition(
			toposerver.Status.Conditions,
			conditionType,
		); condition != nil {
			patchConditions = append(patchConditions, *condition)
		}
	}

	patchObj := &multigresv1alpha1.TopoServer{
		TypeMeta: metav1.TypeMeta{
			APIVersion: multigresv1alpha1.GroupVersion.String(),
			Kind:       "TopoServer",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      toposerver.Name,
			Namespace: toposerver.Namespace,
		},
		Status: multigresv1alpha1.TopoServerStatus{
			Phase:              toposerver.Status.Phase,
			Message:            toposerver.Status.Message,
			ObservedGeneration: toposerver.Status.ObservedGeneration,
			ClientService:      toposerver.Status.ClientService,
			PeerService:        toposerver.Status.PeerService,
			Conditions:         patchConditions,
		},
	}

	// 2. Apply the Patch
	if oldPhase != toposerver.Status.Phase {
		r.Recorder.Eventf(
			toposerver,
			"Normal",
			"PhaseChange",
			"Transitioned from '%s' to '%s'",
			oldPhase,
			toposerver.Status.Phase,
		)
	}

	// Note: We rely on Server-Side Apply (SSA) to handle idempotency.
	// If the status hasn't changed, the API server will treat this Patch as a no-op,
	// so we don't need a manual DeepEqual check here.
	if err := ownership.ApplyStatus(
		ctx,
		r.Client,
		patchObj,
		ownership.ManagerTopoServer,
	); err != nil {
		return fmt.Errorf("failed to patch status: %w", err)
	}
	return nil
}

// setConditions creates status conditions based on observed state.
func (r *TopoServerReconciler) setConditions(
	toposerver *multigresv1alpha1.TopoServer,
	sts *appsv1.StatefulSet,
) {
	// Ready condition
	readyCondition := metav1.Condition{
		Type:               "Ready",
		ObservedGeneration: toposerver.Generation,
		Status:             metav1.ConditionFalse,
		Reason:             "NotAllReplicasReady",
		Message: fmt.Sprintf(
			"%d/%d replicas ready",
			sts.Status.ReadyReplicas,
			*sts.Spec.Replicas,
		),
	}

	if sts.Status.ObservedGeneration == sts.Generation &&
		sts.Status.ReadyReplicas == *sts.Spec.Replicas &&
		*sts.Spec.Replicas > 0 {
		readyCondition.Status = metav1.ConditionTrue
		readyCondition.Reason = "AllReplicasReady"
		readyCondition.Message = fmt.Sprintf("All %d replicas are ready", sts.Status.ReadyReplicas)
	} else if sts.Status.ObservedGeneration != sts.Generation {
		readyCondition.Message = "StatefulSet update in progress"
	}

	meta.SetStatusCondition(&toposerver.Status.Conditions, readyCondition)
}

// SetupWithManager sets up the controller with the Manager.
func (r *TopoServerReconciler) SetupWithManager(
	mgr ctrl.Manager,
	opts ...controller.Options,
) error {
	return r.SetupWithManagerReconciler(mgr, r, opts...)
}

// SetupWithManagerReconciler wires this controller's watch configuration to an
// arbitrary reconcile.Reconciler instead of the receiver. A method-bound
// reconciler cannot be substituted from outside its package, and rebuilding the
// builder below in a test would duplicate its watch configuration and let that
// copy drift from production. Production always goes through SetupWithManager,
// which passes the receiver here unchanged; nothing outside a test harness
// should call this directly.
//
// Substitution swaps the reconcile boundary and nothing else. The receiver
// stays live on the enqueue path, since map functions and predicates are bound
// to it when the builder runs and use its client. So the receiver has to be
// fully constructed, and it should be the same object the supplied reconciler
// ultimately delegates to, or the two will disagree about any state kept on
// it.
func (r *TopoServerReconciler) SetupWithManagerReconciler(
	mgr ctrl.Manager,
	reconciler reconcile.Reconciler,
	opts ...controller.Options,
) error {
	r.Client = ownership.SkipNoopApplies(r.Client)
	if r.authVerified == nil {
		r.authVerified = &authVerifyCache{}
	}
	if err := mgr.GetFieldIndexer().IndexField(
		context.Background(),
		&multigresv1alpha1.Cell{},
		topologyServerCellIndex,
		cellTopologyServerKeys,
	); err != nil {
		return fmt.Errorf("indexing Cells by topology server: %w", err)
	}
	if err := mgr.GetFieldIndexer().IndexField(
		context.Background(),
		&multigresv1alpha1.MultigresCluster{},
		clusterTopologyServerIndex,
		clusterTopologyServerKeys,
	); err != nil {
		return fmt.Errorf("indexing MultigresClusters by topology server: %w", err)
	}
	if r.APIReader == nil {
		r.APIReader = mgr.GetAPIReader()
	}
	controllerOpts := controller.Options{
		MaxConcurrentReconciles: 20,
	}
	if len(opts) > 0 {
		controllerOpts = opts[0]
	}

	b := ctrl.NewControllerManagedBy(mgr).
		For(&multigresv1alpha1.TopoServer{}, builder.WithPredicates(
			predicate.Or(
				predicate.GenerationChangedPredicate{},
				features.LabelsChanged(),
				status.PhaseClearedPredicate(
					func(o *multigresv1alpha1.TopoServer) multigresv1alpha1.Phase {
						return o.Status.Phase
					},
				),
			),
		)).
		Owns(&appsv1.StatefulSet{}).
		Owns(&corev1.Service{}).
		Owns(&policyv1.PodDisruptionBudget{}).
		// Grants follow the Cells that reference a server, and nothing else
		// wakes it when a cluster starts or stops pointing at it.
		Watches(&multigresv1alpha1.Cell{},
			handler.EnqueueRequestsFromMapFunc(r.authManagedTopoServersForCell),
			builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		// A deleted cluster can leave no Cell event behind, and the Cell
		// deletions it does cause may arrive while the cluster is still cached.
		// Adding a project reference changes no Cell generation, yet it is what
		// turns a refused cluster into a granted one.
		Watches(&multigresv1alpha1.MultigresCluster{},
			handler.EnqueueRequestsFromMapFunc(r.authManagedTopoServersForCluster),
			builder.WithPredicates(predicate.Funcs{
				CreateFunc: func(event.CreateEvent) bool { return false },
				UpdateFunc: func(e event.UpdateEvent) bool {
					return e.ObjectOld.GetAnnotations()[metadata.AnnotationProjectRef] !=
						e.ObjectNew.GetAnnotations()[metadata.AnnotationProjectRef]
				},
				GenericFunc: func(event.GenericEvent) bool { return false },
			}))

	return r.Gate.Wire(b, mgr, func() client.ObjectList {
		return &multigresv1alpha1.TopoServerList{}
	}).
		WithOptions(controllerOpts).
		Complete(reconciler)
}
