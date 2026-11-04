package shard

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"k8s.io/client-go/util/workqueue"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/features"
)

type desiredSlot struct{ shard, pod string }

type surgePriorities struct {
	namespaces sync.Map
	retries    workqueue.TypedRateLimitingInterface[string]
	wake       chan event.GenericEvent
}

type namespaceSurgeWaits struct {
	mu      sync.Mutex
	owners  map[string]bool
	missing map[string]bool
}

// lock serializes the cache scan and registration with informer wakeups in
// just this namespace. A retired entry cannot be obtained by a stale caller.
func (p *surgePriorities) lock(namespace string, create bool) *namespaceSurgeWaits {
	for {
		value, ok := p.namespaces.Load(namespace)
		if !ok {
			if !create {
				return nil
			}
			value, _ = p.namespaces.LoadOrStore(
				namespace,
				&namespaceSurgeWaits{owners: map[string]bool{}},
			)
		}
		n := value.(*namespaceSurgeWaits)
		n.mu.Lock()
		current, _ := p.namespaces.Load(namespace)
		if current == n {
			return n
		}
		n.mu.Unlock()
	}
}

func (p *surgePriorities) unlock(namespace string, n *namespaceSurgeWaits) {
	if len(n.owners) == 0 {
		p.namespaces.CompareAndDelete(namespace, n)
	}
	n.mu.Unlock()
}

func (p *surgePriorities) forget(owner client.ObjectKey) {
	if n := p.lock(owner.Namespace, false); n != nil {
		delete(n.owners, owner.Name)
		p.unlock(owner.Namespace, n)
	}
}

type surgeSlotWait struct{ missing desiredSlot }

func (e surgeSlotWait) Error() string {
	return fmt.Sprintf(
		"maintenance surge waits for desired pod %s of Shard %s",
		e.missing.pod,
		e.missing.shard,
	)
}

// checkSurgePriority memoizes one cache evaluation per reconciliation, even
// when more than one cell requests a surge. The memo is never reused by a
// later reconciliation.
func (r *ShardReconciler) checkSurgePriority(ctx context.Context, owner *v1alpha1.Shard) error {
	pass, _ := ctx.Value(replacementPassKey{}).(*replacementPass)
	if pass != nil && pass.surgeEvaluated && pass.surgeVerdict != nil {
		return pass.surgeVerdict
	}
	verdict := r.observeSurgePriority(ctx, owner)
	if pass != nil {
		pass.surgeEvaluated, pass.surgeVerdict = true, verdict
	}
	return verdict
}

func (r *ShardReconciler) observeSurgePriority(ctx context.Context, owner *v1alpha1.Shard) error {
	p := &r.surgePriority
	n := p.lock(owner.Namespace, true)
	var released []reconcile.Request
	defer func() { p.unlock(owner.Namespace, n); p.dispatch(ctx, released) }()
	first, missing, err := r.missingDesiredSlots(ctx, owner.Namespace, owner)
	if err != nil {
		return err
	}
	if len(missing) == 0 {
		released = releaseSurgeWaiters(owner.Namespace, n)
		return nil
	}
	n.owners[owner.Name] = true
	n.missing = missing
	return surgeSlotWait{first}
}

func (r *ShardReconciler) missingDesiredSlots(
	ctx context.Context,
	namespace string,
	owner *v1alpha1.Shard,
) (desiredSlot, map[string]bool, error) {
	shards := &v1alpha1.ShardList{}
	pods := &corev1.PodList{}
	inNamespace := client.InNamespace(namespace)
	if err := r.List(ctx, shards, inNamespace); err != nil {
		return desiredSlot{}, nil, err
	}
	if err := r.List(ctx, pods, inNamespace); err != nil {
		return desiredSlot{}, nil, err
	}
	ns := &corev1.Namespace{}
	if err := r.Get(ctx, client.ObjectKey{Name: namespace}, ns); client.IgnoreNotFound(err) != nil {
		return desiredSlot{}, nil, err
	}
	gated := r.Gate.InNamespace(namespace, ns.Labels)
	present := make(map[string]*corev1.Pod, len(pods.Items))
	for i := range pods.Items {
		pod := &pods.Items[i]
		if occupiesDesiredSlot(pod) && !wasPodDeletedThisPass(ctx, pod.Name) {
			present[pod.Name] = pod
		}
	}
	var first desiredSlot
	missing := map[string]bool{}
	check := func(shard *v1alpha1.Shard) {
		if !participatesInSurgePriority(shard) || gated(shard) {
			return
		}
		for pool, spec := range shard.Spec.Pools {
			for _, cell := range spec.Cells {
				for ordinal := range int(poolReplicas(spec)) {
					name := BuildPoolPodName(shard, string(pool), string(cell), ordinal)
					if pod := present[name]; pod != nil && metav1.IsControlledBy(pod, shard) {
						continue
					}
					missing[name] = true
					if first.pod == "" || shard.Name < first.shard ||
						(shard.Name == first.shard && name < first.pod) {
						first = desiredSlot{shard.Name, name}
					}
				}
			}
		}
	}
	if owner != nil {
		check(owner)
	}
	for i := range shards.Items {
		shard := &shards.Items[i]
		if owner == nil || owner.Name != shard.Name {
			check(shard)
		}
	}
	return first, missing, nil
}

func participatesInSurgePriority(shard *v1alpha1.Shard) bool {
	return shard.DeletionTimestamp.IsZero() &&
		shard.Annotations[v1alpha1.AnnotationPendingDeletion] == ""
}

func occupiesDesiredSlot(pod *corev1.Pod) bool {
	return pod.DeletionTimestamp.IsZero() && !podIsTerminal(pod)
}

func (r *ShardReconciler) enqueueSurgesForSlot(
	ctx context.Context,
	obj client.Object,
) []reconcile.Request {
	namespace := obj.GetNamespace()
	var slot string
	if _, pod := obj.(*corev1.Pod); pod {
		slot = obj.GetName()
	}
	requests, err := r.completeSurgeWait(ctx, namespace, slot)
	if err != nil {
		log.FromContext(ctx).
			Error(err, "cannot check namespace surge priority", "namespace", namespace)
		if q := r.surgePriority.retries; q != nil {
			q.Add(namespace)
		}
	}
	return requests
}

func (r *ShardReconciler) completeSurgeWait(
	ctx context.Context,
	namespace, slot string,
) ([]reconcile.Request, error) {
	p := &r.surgePriority
	n := p.lock(namespace, false)
	if n == nil {
		return nil, nil
	}
	defer p.unlock(namespace, n)
	if slot != "" && !n.missing[slot] {
		return nil, nil
	}
	_, missing, err := r.missingDesiredSlots(ctx, namespace, nil)
	if err != nil {
		return nil, err
	}
	n.missing = missing
	if len(missing) > 0 {
		return nil, nil
	}
	return releaseSurgeWaiters(namespace, n), nil
}

func releaseSurgeWaiters(namespace string, n *namespaceSurgeWaits) []reconcile.Request {
	requests := make([]reconcile.Request, 0, len(n.owners))
	for owner := range maps.Keys(n.owners) {
		requests = append(
			requests,
			reconcile.Request{NamespacedName: client.ObjectKey{Namespace: namespace, Name: owner}},
		)
	}
	clear(n.owners)
	return requests
}

func (p *surgePriorities) dispatch(ctx context.Context, requests []reconcile.Request) {
	if p.wake == nil {
		return
	}
	for _, req := range requests {
		select {
		case p.wake <- event.GenericEvent{Object: &v1alpha1.Shard{ObjectMeta: metav1.ObjectMeta{Name: req.Name, Namespace: req.Namespace}}}:
		case <-ctx.Done():
			return
		}
	}
}

// runSurgeRetries uses one deduplicated retry key per namespace. Healthy and
// incomplete scans schedule nothing. Failures retry with bounded backoff.
func (r *ShardReconciler) runSurgeRetries(ctx context.Context) error {
	p := &r.surgePriority
	go func() { <-ctx.Done(); p.retries.ShutDown() }()
	for {
		namespace, stop := p.retries.Get()
		if stop {
			return nil
		}
		requests, err := r.completeSurgeWait(ctx, namespace, "")
		if err != nil {
			p.retries.AddRateLimited(namespace)
		} else {
			p.retries.Forget(namespace)
			p.dispatch(ctx, requests)
		}
		p.retries.Done(namespace)
	}
}

func (p *surgePriorities) initRetry() {
	p.retries = workqueue.NewTypedRateLimitingQueue(
		workqueue.NewTypedItemExponentialFailureRateLimiter[string](time.Second, 30*time.Second),
	)
	p.wake = make(chan event.GenericEvent, 100)
}

// Both sources are raw so they can see changes to disabled metadata even
// when the ordinary reconcile filter suppresses the object's own reconcile.
var surgeDemandChanged = predicate.TypedFuncs[*v1alpha1.Shard]{
	CreateFunc:  func(event.TypedCreateEvent[*v1alpha1.Shard]) bool { return false },
	GenericFunc: func(event.TypedGenericEvent[*v1alpha1.Shard]) bool { return false },
	UpdateFunc: func(e event.TypedUpdateEvent[*v1alpha1.Shard]) bool {
		a, b := e.ObjectOld, e.ObjectNew
		return a.Generation != b.Generation ||
			participatesInSurgePriority(a) != participatesInSurgePriority(b) ||
			a.Labels[features.ReconcileLabel] != b.Labels[features.ReconcileLabel]
	},
}

var desiredSlotAppeared = predicate.TypedFuncs[*corev1.Pod]{
	CreateFunc:  func(e event.TypedCreateEvent[*corev1.Pod]) bool { return occupiesDesiredSlot(e.Object) },
	DeleteFunc:  func(event.TypedDeleteEvent[*corev1.Pod]) bool { return false },
	GenericFunc: func(event.TypedGenericEvent[*corev1.Pod]) bool { return false },
	UpdateFunc: func(e event.TypedUpdateEvent[*corev1.Pod]) bool {
		a, b := e.ObjectOld, e.ObjectNew
		return occupiesDesiredSlot(b) && (!occupiesDesiredSlot(a) ||
			!slices.EqualFunc(a.OwnerReferences, b.OwnerReferences, func(a, b metav1.OwnerReference) bool {
				return a.UID == b.UID && a.Kind == b.Kind && a.Name == b.Name && controllerBit(a) == controllerBit(b)
			}))
	},
}

func controllerBit(
	ref metav1.OwnerReference,
) bool {
	return ref.Controller != nil && *ref.Controller
}

func wasPodDeletedThisPass(ctx context.Context, name string) bool {
	pass, _ := ctx.Value(replacementPassKey{}).(*replacementPass)
	return pass != nil && pass.deletedPods[name]
}
