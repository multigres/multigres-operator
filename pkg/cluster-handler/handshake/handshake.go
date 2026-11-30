// Package handshake is the parent side of the pending-deletion handshake.
//
// Each pass, a parent hands Judge the children it listed. Judge works out
// every outstanding wait from the child objects alone, publishes when each
// wait started, and sets or clears DeletionBlocked on the parent's in-memory
// status. The parent persists its status as it already does, then calls
// Announce. Nothing here stamps or deletes children.
package handshake

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/monitoring"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
)

// EscalationTimeout is how long a stamped child may go without reporting
// ReadyForDeletion before its parent reports DeletionBlocked. It allows time
// for the Shard's pod drains and subsequent pod termination.
const EscalationTimeout = 15 * time.Minute

const reasonChildNotReady = "ChildNotReadyForDeletion"

// maxListed caps how many overdue children the condition message names.
const maxListed = 5

// Children is one kind of child a parent drives through the handshake, as
// listed this pass.
type Children struct {
	kind  monitoring.WaitKind
	waits []wait
}

// wait is one child that is stamped and not ReadyForDeletion=True.
type wait struct {
	cluster string
	name    string
	stamp   string
	since   time.Time // zero when the stamp is not RFC3339: never overdue, not published
}

// Shards builds the Shard waits of a TableGroup.
func Shards(items []multigresv1alpha1.Shard) Children {
	c := Children{kind: monitoring.WaitKindShard}
	for i := range items {
		if w, ok := waitOf(&items[i], items[i].Status.Conditions); ok {
			c.waits = append(c.waits, w)
		}
	}
	return c
}

// Cells builds the Cell waits of a MultigresCluster.
func Cells(items []multigresv1alpha1.Cell) Children {
	c := Children{kind: monitoring.WaitKindCell}
	for i := range items {
		if w, ok := waitOf(&items[i], items[i].Status.Conditions); ok {
			c.waits = append(c.waits, w)
		}
	}
	return c
}

// TableGroups builds the TableGroup waits of a MultigresCluster.
func TableGroups(items []multigresv1alpha1.TableGroup) Children {
	c := Children{kind: monitoring.WaitKindTableGroup}
	for i := range items {
		if w, ok := waitOf(&items[i], items[i].Status.Conditions); ok {
			c.waits = append(c.waits, w)
		}
	}
	return c
}

func waitOf(obj metav1.Object, conditions []metav1.Condition) (wait, bool) {
	stamp := obj.GetAnnotations()[multigresv1alpha1.AnnotationPendingDeletion]
	if stamp == "" || !obj.GetDeletionTimestamp().IsZero() ||
		meta.IsStatusConditionTrue(conditions, multigresv1alpha1.ConditionReadyForDeletion) {
		return wait{}, false
	}
	since, _ := time.Parse(time.RFC3339, stamp)
	return wait{
		cluster: obj.GetLabels()[metadata.LabelMultigresCluster],
		name:    obj.GetName(),
		stamp:   stamp,
		since:   since,
	}, true
}

// Escalation is the result of one Judge call. The parent keeps it until its
// status is persisted. The zero value announces nothing.
type Escalation struct {
	parent  client.Object
	message string
	raised  bool
	cleared bool
}

// Judge works out the parent's outstanding waits at now. It publishes each
// wait's start under (parent, kind), replacing that scope's series. It sets
// DeletionBlocked=True on *conditions when any wait is older than
// EscalationTimeout, and removes the condition when none is.
//
// The message names each overdue child's stamp, never its age, so it stays
// byte-identical across passes and an unchanged status apply stays a no-op.
func Judge(
	parent client.Object,
	conditions *[]metav1.Condition,
	now time.Time,
	children ...Children,
) Escalation {
	type overdue struct {
		kind monitoring.WaitKind
		wait
	}
	var late []overdue
	for _, group := range children {
		published := make([]monitoring.DeletionWait, 0, len(group.waits))
		for _, w := range group.waits {
			published = append(published, monitoring.DeletionWait{
				Cluster: w.cluster,
				Name:    w.name,
				Since:   w.since,
			})
			if !w.since.IsZero() && now.Sub(w.since) > EscalationTimeout {
				late = append(late, overdue{group.kind, w})
			}
		}
		monitoring.ReplaceDeletionWaits(
			parent.GetName(), parent.GetNamespace(), group.kind, published,
		)
	}

	before := meta.IsStatusConditionTrue(*conditions, multigresv1alpha1.ConditionDeletionBlocked)
	if len(late) == 0 {
		meta.RemoveStatusCondition(conditions, multigresv1alpha1.ConditionDeletionBlocked)
		return Escalation{parent: parent, cleared: before}
	}

	slices.SortFunc(late, func(a, b overdue) int {
		return cmp.Or(
			a.since.Compare(b.since),
			cmp.Compare(a.kind, b.kind),
			cmp.Compare(a.name, b.name),
		)
	})
	listed := make([]string, 0, maxListed+1)
	for _, o := range late[:min(len(late), maxListed)] {
		listed = append(listed, fmt.Sprintf("%s %s (marked %s)", o.kind, o.name, o.stamp))
	}
	if extra := len(late) - maxListed; extra > 0 {
		listed = append(listed, fmt.Sprintf("and %d more", extra))
	}
	message := fmt.Sprintf(
		"Not ReadyForDeletion within %s of being marked for deletion: %s",
		EscalationTimeout,
		strings.Join(listed, ", "),
	)
	meta.SetStatusCondition(conditions, metav1.Condition{
		Type:               multigresv1alpha1.ConditionDeletionBlocked,
		Status:             metav1.ConditionTrue,
		Reason:             reasonChildNotReady,
		Message:            message,
		ObservedGeneration: parent.GetGeneration(),
	})
	return Escalation{parent: parent, message: message, raised: !before}
}

// Announce emits a Warning DeletionBlocked event when Judge raised the
// condition, and a Normal DeletionUnblocked event when it cleared it. Call it
// only after the status carrying the condition has been persisted: a failed
// apply leaves the persisted condition unchanged, so the next pass announces
// again, and a successful one never announces twice.
func (e Escalation) Announce(recorder record.EventRecorder) {
	switch {
	case e.raised:
		recorder.Event(e.parent, "Warning", multigresv1alpha1.ConditionDeletionBlocked, e.message)
	case e.cleared:
		recorder.Event(
			e.parent,
			"Normal",
			"DeletionUnblocked",
			"No child marked for deletion is overdue any longer",
		)
	}
}
