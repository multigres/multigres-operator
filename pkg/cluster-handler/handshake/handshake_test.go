package handshake

import (
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/data-handler/drain"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
)

var now = time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

func stamp(age time.Duration) string { return now.Add(-age).Format(time.RFC3339) }

func shard(name, stamp string, ready bool) multigresv1alpha1.Shard {
	s := multigresv1alpha1.Shard{ObjectMeta: metav1.ObjectMeta{
		Name:        name,
		Namespace:   "ns",
		Labels:      map[string]string{metadata.LabelMultigresCluster: "c"},
		Annotations: map[string]string{},
	}}
	if stamp != "" {
		s.Annotations[multigresv1alpha1.AnnotationPendingDeletion] = stamp
	}
	if ready {
		s.Status.Conditions = []metav1.Condition{{
			Type:   multigresv1alpha1.ConditionReadyForDeletion,
			Status: metav1.ConditionTrue,
		}}
	}
	return s
}

func cell(name, stamp string) multigresv1alpha1.Cell {
	return multigresv1alpha1.Cell{ObjectMeta: metav1.ObjectMeta{
		Name:        name,
		Namespace:   "ns",
		Labels:      map[string]string{metadata.LabelMultigresCluster: "c"},
		Annotations: map[string]string{multigresv1alpha1.AnnotationPendingDeletion: stamp},
	}}
}

func parent(name string) *multigresv1alpha1.TableGroup {
	return &multigresv1alpha1.TableGroup{ObjectMeta: metav1.ObjectMeta{
		Name: name, Namespace: "ns", Generation: 3,
	}}
}

// series returns the deletion-wait series parent publishes, as kind/name → start.
func series(t *testing.T, parent string) map[string]float64 {
	t.Helper()
	families, err := ctrlmetrics.Registry.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	out := map[string]float64{}
	for _, f := range families {
		if f.GetName() != "multigres_operator_deletion_wait_start_timestamp_seconds" {
			continue
		}
		for _, m := range f.GetMetric() {
			l := map[string]string{}
			for _, p := range m.GetLabel() {
				l[p.GetName()] = p.GetValue()
			}
			if l["parent"] == parent {
				out[l["kind"]+"/"+l["name"]] = m.GetGauge().GetValue()
			}
		}
	}
	return out
}

func events(r *record.FakeRecorder) []string {
	var out []string
	for {
		select {
		case e := <-r.Events:
			out = append(out, e)
		default:
			return out
		}
	}
}

func blocked(conditions []metav1.Condition) *metav1.Condition {
	return meta.FindStatusCondition(conditions, multigresv1alpha1.ConditionDeletionBlocked)
}

func TestEscalationTimeoutOutlastsPodDrains(t *testing.T) {
	if EscalationTimeout < 2*(drain.DrainTimeout+time.Minute) {
		t.Fatalf(
			"EscalationTimeout %s must be at least twice a pod drain plus its terminating grace (%s); revisit it",
			EscalationTimeout,
			2*(drain.DrainTimeout+time.Minute),
		)
	}
}

func TestJudgeNoChildren(t *testing.T) {
	tg := parent("tg-none")
	conditions := []metav1.Condition{{
		Type: multigresv1alpha1.ConditionDeletionBlocked, Status: metav1.ConditionTrue,
		Reason: reasonChildNotReady,
	}}
	recorder := record.NewFakeRecorder(10)

	Judge(tg, &conditions, now, Shards(nil)).Announce(recorder)

	if blocked(conditions) != nil {
		t.Fatal("DeletionBlocked kept with no children")
	}
	if got := series(t, tg.Name); len(got) != 0 {
		t.Fatalf("series = %v, want none", got)
	}
	if got := events(
		recorder,
	); len(got) != 1 ||
		!strings.HasPrefix(got[0], "Normal DeletionUnblocked ") {
		t.Fatalf("events = %q, want one Normal DeletionUnblocked", got)
	}
}

func TestJudgeRecentWaitPublishesWithoutBlocking(t *testing.T) {
	tg := parent("tg-recent")
	var conditions []metav1.Condition
	recorder := record.NewFakeRecorder(10)

	Judge(tg, &conditions, now, Shards([]multigresv1alpha1.Shard{
		shard("s1", stamp(time.Minute), false),
	})).Announce(recorder)

	if blocked(conditions) != nil {
		t.Fatal("DeletionBlocked set for a one-minute wait")
	}
	want := map[string]float64{"Shard/s1": float64(now.Add(-time.Minute).Unix())}
	if got := series(t, tg.Name); !maps.Equal(got, want) {
		t.Fatalf("series = %v, want %v", got, want)
	}
	if got := events(recorder); len(got) != 0 {
		t.Fatalf("events = %q, want none", got)
	}
}

func TestJudgeOverdueWaitBlocksAndAnnouncesOnce(t *testing.T) {
	tg := parent("tg-overdue")
	var conditions []metav1.Condition
	recorder := record.NewFakeRecorder(10)
	shards := Shards([]multigresv1alpha1.Shard{shard("s1", stamp(20*time.Minute), false)})

	Judge(tg, &conditions, now, shards).Announce(recorder)

	c := blocked(conditions)
	if c == nil || c.Status != metav1.ConditionTrue || c.Reason != reasonChildNotReady ||
		c.ObservedGeneration != 3 {
		t.Fatalf("DeletionBlocked = %+v, want True/%s at generation 3", c, reasonChildNotReady)
	}
	if !strings.Contains(c.Message, "Shard s1 (marked "+stamp(20*time.Minute)+")") {
		t.Fatalf("message %q does not name the shard and its stamp", c.Message)
	}
	got := events(recorder)
	if len(got) != 1 || got[0] != "Warning DeletionBlocked "+c.Message {
		t.Fatalf("events = %q, want one Warning DeletionBlocked with the message", got)
	}

	message := c.Message
	Judge(tg, &conditions, now.Add(time.Minute), shards).Announce(recorder)
	if got := events(recorder); len(got) != 0 {
		t.Fatalf("second pass events = %q, want none", got)
	}
	if blocked(conditions).Message != message {
		t.Fatalf("message changed across passes: %q → %q", message, blocked(conditions).Message)
	}
}

func TestJudgeWaitEnds(t *testing.T) {
	overdue := stamp(20 * time.Minute)
	terminating := shard("s1", overdue, false)
	deletion := metav1.NewTime(now.Add(-EscalationTimeout - time.Minute))
	terminating.DeletionTimestamp = &deletion
	for name, s := range map[string][]multigresv1alpha1.Shard{
		"ready":       {shard("s1", overdue, true)},
		"gone":        nil,
		"unstamped":   {shard("s1", "", false)},
		"terminating": {terminating},
	} {
		t.Run(name, func(t *testing.T) {
			tg := parent("tg-ends-" + name)
			var conditions []metav1.Condition
			Judge(tg, &conditions, now,
				Shards([]multigresv1alpha1.Shard{shard("s1", overdue, false)}))
			recorder := record.NewFakeRecorder(10)

			Judge(tg, &conditions, now, Shards(s)).Announce(recorder)

			if blocked(conditions) != nil {
				t.Fatal("DeletionBlocked kept after the wait ended")
			}
			if got := series(t, tg.Name); len(got) != 0 {
				t.Fatalf("series = %v, want none", got)
			}
			if got := events(
				recorder,
			); len(got) != 1 ||
				!strings.HasPrefix(got[0], "Normal DeletionUnblocked ") {
				t.Fatalf("events = %q, want one Normal DeletionUnblocked", got)
			}
		})
	}
}

func TestJudgeUnreadableStampNeverEscalates(t *testing.T) {
	tg := parent("tg-unreadable")
	var conditions []metav1.Condition
	recorder := record.NewFakeRecorder(10)

	Judge(tg, &conditions, now, Shards([]multigresv1alpha1.Shard{
		shard("s1", "true", false),
	})).Announce(recorder)

	if blocked(conditions) != nil {
		t.Fatal("DeletionBlocked set for an unreadable stamp")
	}
	if got := series(t, tg.Name); len(got) != 0 {
		t.Fatalf("series = %v, want none for an unreadable stamp", got)
	}
	if got := events(recorder); len(got) != 0 {
		t.Fatalf("events = %q, want none", got)
	}
}

func TestJudgeMessageOrdersAndCaps(t *testing.T) {
	tg := parent("tg-many")
	var shards []multigresv1alpha1.Shard
	for i := range 7 {
		shards = append(
			shards,
			shard(fmt.Sprintf("s%d", i), stamp(time.Duration(20+i)*time.Minute), false),
		)
	}
	var conditions []metav1.Condition

	Judge(tg, &conditions, now, Shards(shards))

	message := blocked(conditions).Message
	if !strings.HasSuffix(message, "Shard s2 (marked "+stamp(22*time.Minute)+"), and 2 more") {
		t.Fatalf("message %q does not end with the fifth oldest and the overflow count", message)
	}
	if strings.Index(message, "Shard s6 ") > strings.Index(message, "Shard s5 ") {
		t.Fatalf("message %q is not oldest first", message)
	}
	if strings.Contains(message, "Shard s1 ") {
		t.Fatalf("message %q lists more than %d children", message, maxListed)
	}
}

func TestJudgeKindsAndParentsKeepTheirOwnSeries(t *testing.T) {
	var a, b []metav1.Condition
	cluster := parent("c-two-kinds")
	other := parent("c-other")

	Judge(cluster, &a, now,
		Cells([]multigresv1alpha1.Cell{cell("zone-b", stamp(20*time.Minute))}),
		TableGroups([]multigresv1alpha1.TableGroup{{ObjectMeta: metav1.ObjectMeta{
			Name:      "db-tg",
			Namespace: "ns",
			Annotations: map[string]string{
				multigresv1alpha1.AnnotationPendingDeletion: stamp(time.Minute),
			},
		}}}),
	)
	Judge(other, &b, now, Cells([]multigresv1alpha1.Cell{cell("zone-c", stamp(time.Minute))}))

	if got := series(t, cluster.Name); len(got) != 2 {
		t.Fatalf("cluster series = %v, want a Cell and a TableGroup", got)
	}
	if got := series(t, other.Name); len(got) != 1 {
		t.Fatalf("other series = %v, want its own Cell", got)
	}
	if !strings.Contains(blocked(a).Message, "Cell zone-b") || blocked(b) != nil {
		t.Fatalf("conditions = %v / %v, want only the first parent blocked", a, b)
	}

	Judge(cluster, &a, now, Cells(nil),
		TableGroups([]multigresv1alpha1.TableGroup{{ObjectMeta: metav1.ObjectMeta{
			Name:      "db-tg",
			Namespace: "ns",
			Annotations: map[string]string{
				multigresv1alpha1.AnnotationPendingDeletion: stamp(time.Minute),
			},
		}}}),
	)
	if got := series(t, cluster.Name); len(got) != 1 || got["TableGroup/db-tg"] == 0 {
		t.Fatalf("cluster series = %v, want only the TableGroup after the Cell wait ended", got)
	}
	if got := series(t, other.Name); len(got) != 1 {
		t.Fatalf("other series = %v, want it untouched", got)
	}
}

func TestZeroEscalationAnnouncesNothing(t *testing.T) {
	recorder := record.NewFakeRecorder(1)
	Escalation{}.Announce(recorder)
	if got := events(recorder); len(got) != 0 {
		t.Fatalf("events = %q, want none", got)
	}
}
