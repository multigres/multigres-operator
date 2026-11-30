package tablegroup

import (
	"context"
	"errors"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/cluster-handler/handshake"
	"github.com/multigres/multigres-operator/pkg/features"
	"github.com/multigres/multigres-operator/pkg/monitoring"
	"github.com/multigres/multigres-operator/pkg/ownership"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
	"github.com/multigres/multigres-operator/pkg/util/status"
)

// TableGroupReconciler reconciles a TableGroup object.
type TableGroupReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder

	// APIReader is an uncached client that reads directly from the API
	// server. handlePendingDeletion uses it so the child Shard list it drains
	// against cannot lag the informer cache. SetupWithManagerReconciler
	// defaults it to mgr.GetAPIReader() when nil, so only a hand-built
	// reconciler that never calls that method (unit tests, mainly) relies on
	// the Client fallback below.
	APIReader client.Reader

	// Gate pauses objects labelled multigres.com/reconcile=disabled, see
	// docs/development/reconcile-gating.md. The zero value is safe.
	Gate features.Gate

	synced ownership.SyncedEvents
}

// Reconcile reads the state of the TableGroup and ensures its child Shards are in the desired state.
//
// +kubebuilder:rbac:groups=multigres.com,resources=tablegroups,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=multigres.com,resources=tablegroups/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=multigres.com,resources=tablegroups/finalizers,verbs=update
// +kubebuilder:rbac:groups=multigres.com,resources=shards,verbs=get;list;watch;create;update;patch;delete
func (r *TableGroupReconciler) Reconcile(
	ctx context.Context,
	req ctrl.Request,
) (result ctrl.Result, err error) {
	start := time.Now()
	ctx, span := monitoring.StartReconcileSpan(
		ctx,
		"TableGroup.Reconcile",
		req.Name,
		req.Namespace,
		"TableGroup",
	)
	defer span.End()
	defer func() { monitoring.RecordReconcileError(err, "tablegroup", req.Name, req.Namespace) }()
	ctx = monitoring.EnrichLoggerWithTrace(ctx)

	l := log.FromContext(ctx)
	l.V(1).Info("reconcile started")

	rc := &reconcileContext{
		r:     r,
		req:   req,
		start: start,
	}

	// The order preserves the controller lifecycle: fetch the parent, stop early if
	// reconcile gating applies, handle parent deletion before normal work, read the
	// child snapshot once, apply the desired children, retire orphans through their
	// drain handshake, then publish parent status from the observed child state.
	rawSteps := []step{
		stepFetchTableGroup,
		stepGuardReconcile,
		stepHandlePendingDeletion,
		stepShortCircuitDeletion,
		stepListChildShards,
		observeDeletionWaitsOnError(stepApplyDesiredShards),
		observeDeletionWaitsOnError(stepReconcileUndesired),
		stepComputeStatus,
		stepPatchStatus,
		stepRequeueIfPending,
	}

	recordSpanErr := func(err error) { monitoring.RecordSpanError(span, err) }
	steps := make([]step, len(rawSteps))
	for i, s := range rawSteps {
		steps[i] = withStepErrorHandling(recordSpanErr, s)
	}

	return r.runSteps(ctx, rc, steps)
}

// withStepErrorHandling records a failing step's error on the span and, for a
// stepError with a non-empty reason, logs it and emits the event once the parent
// object has been fetched. Normal events are emitted inline by the steps.
func withStepErrorHandling(recordSpanErr func(error), s step) step {
	return func(ctx context.Context, rc *reconcileContext) (stepResult, error) {
		res, err := s(ctx, rc)
		if err != nil {
			recordSpanErr(err)

			var se *stepError
			if errors.As(err, &se) && se.reason != "" {
				log.FromContext(ctx).Error(se.err, se.msg)
				if rc.tg != nil {
					rc.r.Recorder.Eventf(rc.tg, se.eventType, se.reason, "%s", se.msg)
				}
			}
		}
		return res, err
	}
}

// pendingDeletionReader returns the uncached reader handlePendingDeletion
// lists children through. Once PendingDeletion is set, stepApplyDesiredShards
// never runs again for this TableGroup (stepHandlePendingDeletion
// short-circuits every later reconcile before reaching it), and nothing else
// creates a child Shard while the parent is still alive, so an authoritative
// list is exact: N children on the server means exactly N to drain,
// including zero. Controller-runtime's workqueue never runs two reconciles
// of the same key at once, so any apply from an earlier pass has already
// returned by the time this pass's List runs: it either reached the server,
// in which case the authoritative list sees it, or it didn't, in which case
// there is nothing to see. The cached client cannot make that promise, since
// a child created moments ago may not have reached the informer cache yet,
// and a list of zero from a lagging cache is indistinguishable from a list
// of zero because nothing was ever created.
func (r *TableGroupReconciler) pendingDeletionReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

// handlePendingDeletion propagates PendingDeletion to all child Shards and sets
// ReadyForDeletion on this TableGroup once every child reports ready. It
// applies status every pass so DeletionBlocked reaches the server. This
// early-return path lists children itself because the normal child snapshot has
// not been read yet.
func (r *TableGroupReconciler) handlePendingDeletion(
	ctx context.Context,
	tg *multigresv1alpha1.TableGroup,
) (ctrl.Result, error) {
	l := log.FromContext(ctx)

	shards := &multigresv1alpha1.ShardList{}
	if err := r.pendingDeletionReader().List(ctx, shards, childShardSelector(tg)...); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to list shards for pending deletion: %w", err)
	}

	allReady := true
	for i := range shards.Items {
		s := &shards.Items[i]

		if s.DeletionTimestamp != nil {
			allReady = false
			continue
		}

		if s.Annotations[multigresv1alpha1.AnnotationPendingDeletion] == "" {
			if err := r.setShardPendingDeletion(ctx, s); err != nil {
				r.publishDeletionWaitsOnError(ctx, client.ObjectKeyFromObject(tg), shards.Items)
				return ctrl.Result{}, fmt.Errorf(
					"failed to set PendingDeletion on shard '%s': %w", s.Name, err)
			}
			r.Recorder.Eventf(tg, "Normal", "PendingDeletion",
				"Marked Shard %s for graceful deletion (parent pending)", s.Name)
			allReady = false
			continue
		}

		if !meta.IsStatusConditionTrue(
			s.Status.Conditions,
			multigresv1alpha1.ConditionReadyForDeletion,
		) {
			allReady = false
		}
	}

	escalation := handshake.Judge(
		tg, &tg.Status.Conditions, time.Now(), handshake.Shards(shards.Items),
	)
	if allReady {
		meta.SetStatusCondition(&tg.Status.Conditions, metav1.Condition{
			Type:               multigresv1alpha1.ConditionReadyForDeletion,
			Status:             metav1.ConditionTrue,
			Reason:             "AllShardsReady",
			Message:            "All child Shards are ready for deletion",
			ObservedGeneration: tg.Generation,
		})
	}
	if err := r.applyStatus(ctx, tg); err != nil {
		return ctrl.Result{}, fmt.Errorf(
			"failed to apply TableGroup status during pending deletion: %w", err)
	}
	escalation.Announce(r.Recorder)

	if !allReady {
		l.V(1).Info("Waiting for child Shards to be ready for deletion")
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}

	r.Recorder.Eventf(tg, "Normal", "ReadyForDeletion",
		"TableGroup %s marked ready for deletion", tg.Name)
	return ctrl.Result{}, nil
}

// setShardPendingDeletion stamps the PendingDeletion annotation with an RFC3339
// UTC timestamp. Callers decide when to emit events.
func (r *TableGroupReconciler) setShardPendingDeletion(
	ctx context.Context,
	s *multigresv1alpha1.Shard,
) error {
	updated := s.DeepCopy()
	if updated.Annotations == nil {
		updated.Annotations = make(map[string]string)
	}
	updated.Annotations[multigresv1alpha1.AnnotationPendingDeletion] = metav1.Now().
		UTC().Format(time.RFC3339)
	if err := r.Patch(ctx, updated, client.MergeFrom(s)); err != nil {
		return err
	}
	*s = *updated
	return nil
}

// childShardSelector returns the List options for child Shards belonging to the
// given TableGroup.
func childShardSelector(tg *multigresv1alpha1.TableGroup) []client.ListOption {
	return []client.ListOption{
		client.InNamespace(tg.Namespace),
		client.MatchingLabels{
			"multigres.com/cluster":    tg.Labels["multigres.com/cluster"],
			"multigres.com/database":   string(tg.Spec.DatabaseName),
			"multigres.com/tablegroup": string(tg.Spec.TableGroupName),
		},
	}
}

// SetupWithManager sets up the controller with the Manager.
func (r *TableGroupReconciler) SetupWithManager(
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
func (r *TableGroupReconciler) SetupWithManagerReconciler(
	mgr ctrl.Manager,
	reconciler reconcile.Reconciler,
	opts ...controller.Options,
) error {
	r.Client = ownership.SkipNoopApplies(r.Client)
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
		For(&multigresv1alpha1.TableGroup{},
			builder.WithPredicates(predicate.Or(
				projectRefOrGenerationChangedPredicate(),
				features.LabelsChanged(),
				status.PhaseClearedPredicate(
					func(o *multigresv1alpha1.TableGroup) multigresv1alpha1.Phase {
						return o.Status.Phase
					},
				),
			)),
		).
		Owns(&multigresv1alpha1.Shard{})

	return r.Gate.Wire(b, mgr, func() client.ObjectList {
		return &multigresv1alpha1.TableGroupList{}
	}).
		WithOptions(controllerOpts).
		Complete(reconciler)
}

// projectRefOrGenerationChangedPredicate requeues when desired shard state can
// change due to a spec update, a project-ref annotation update, or the
// PendingDeletion annotation that starts this TableGroup's own drain
// handshake. Without the last of those, MultigresClusterReconciler stamping
// AnnotationPendingDeletion on an orphan TableGroup produces an update event
// this predicate drops, since it changes neither generation nor project-ref,
// and stepHandlePendingDeletion only runs on the next reconcile that some
// unrelated event happens to trigger (e.g. an owned Shard's own status
// update, since Owns() events are not filtered by this predicate at all).
func projectRefOrGenerationChangedPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool {
			return true
		},
		DeleteFunc: func(event.DeleteEvent) bool {
			return true
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			if e.ObjectOld == nil || e.ObjectNew == nil {
				return false
			}

			if e.ObjectOld.GetGeneration() != e.ObjectNew.GetGeneration() {
				return true
			}

			oldAnnotations := e.ObjectOld.GetAnnotations()
			newAnnotations := e.ObjectNew.GetAnnotations()
			if oldAnnotations[metadata.AnnotationProjectRef] !=
				newAnnotations[metadata.AnnotationProjectRef] {
				return true
			}
			return oldAnnotations[multigresv1alpha1.AnnotationPendingDeletion] !=
				newAnnotations[multigresv1alpha1.AnnotationPendingDeletion]
		},
		GenericFunc: func(event.GenericEvent) bool {
			return true
		},
	}
}
