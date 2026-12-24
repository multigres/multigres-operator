package multigrescluster

import (
	"context"
	"reflect"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/data-handler/multiadmin"
	"k8s.io/apimachinery/pkg/api/meta"
)

func desiredForeign(id int64) func(string) ([]multiadmin.TableGroup, error) {
	return func(string) ([]multiadmin.TableGroup, error) {
		return []multiadmin.TableGroup{
			{
				ID: id, Name: "legacy", Shards: []string{"0-inf"}, State: multiadmin.StateCreating,
				Foreign: true,
			},
			{
				ID: id + 1, Name: "commerce", Shards: []string{"0-80", "80-inf"},
				State: multiadmin.StateCreating,
			},
		}, nil
	}
}

func (f *dynamicFixture) dynamicCondition() *metav1.Condition {
	return meta.FindStatusCondition(
		f.cluster.Status.Conditions,
		multigresv1alpha1.ConditionDynamicTableGroups,
	)
}

func TestDynamicTableGroups_ForeignGetsOnePoolerShard(t *testing.T) {
	f := newDynamicFixture(t, true, desiredForeign(9))
	f.reconcile()

	def := f.tableGroup("default")
	got := f.tableGroup("legacy")
	if got == nil {
		t.Fatalf("legacy not provisioned: %+v", f.dynamicCondition())
	}
	if !multigresv1alpha1.IsForeignTableGroup(got) ||
		got.Annotations[multigresv1alpha1.AnnotationTableGroupID] != "9" {
		t.Errorf("annotations = %v, want foreign and id 9", got.Annotations)
	}
	if len(got.Spec.Shards) != 1 || got.Spec.Shards[0].Name != "0-inf" {
		t.Fatalf("shards = %+v, want only 0-inf", got.Spec.Shards)
	}
	s := got.Spec.Shards[0]
	if len(s.Pools) != 1 {
		t.Fatalf("pools = %+v, want one", s.Pools)
	}
	wantPool, wantCell := firstPoolAndCell(def.Spec.Shards[0].Pools)
	if wantCell == "" {
		t.Fatal("the default tablegroup's pools list no cell")
	}
	p, ok := s.Pools[wantPool]
	if !ok || len(p.Cells) != 1 || p.Cells[0] != wantCell {
		t.Errorf("pools = %+v, want only %s in %s", s.Pools, wantPool, wantCell)
	}
	if p.ReplicasPerCell != nil || p.Storage.Size != "" {
		t.Errorf("pool = %+v: a foreign pooler has one pod and no storage", p)
	}
	if s.Backup != nil || s.PostgresConfig != nil || s.InitdbArgs != "" {
		t.Errorf("a foreign shard carries PostgreSQL settings: %+v", s)
	}

	// The managed entry beside it is untouched.
	f.assertShapedLikeDefault(f.tableGroup("commerce"))
	if c := f.dynamicCondition(); c == nil || c.Status != metav1.ConditionTrue {
		t.Errorf("condition = %+v, want True", c)
	}
}

func TestDynamicTableGroups_ForeignNeedsExactlyTheOneShard(t *testing.T) {
	for name, want := range map[string]multiadmin.TableGroup{
		"a sharded tablegroup": {
			ID: 9, Name: "legacy", Shards: []string{"0-80", "80-inf"}, State: multiadmin.StateCreating,
			Foreign: true,
		},
		"one shard that is not 0-inf": {
			ID: 9, Name: "legacy", Shards: []string{"0-80"}, State: multiadmin.StateCreating,
			Foreign: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newDynamicFixture(t, true, func(string) ([]multiadmin.TableGroup, error) {
				return []multiadmin.TableGroup{want}, nil
			})
			f.reconcile()

			if f.tableGroup("legacy") != nil {
				t.Error("the tablegroup was provisioned")
			}
			if c := f.dynamicCondition(); c == nil || c.Status != metav1.ConditionFalse {
				t.Errorf("condition = %+v, want False", c)
			}
		})
	}
}

func TestFirstPoolAndCell(t *testing.T) {
	pools := map[multigresv1alpha1.PoolName]multigresv1alpha1.PoolSpec{
		"b":     {Cells: []multigresv1alpha1.CellName{"z9", "z1"}},
		"a":     {Cells: []multigresv1alpha1.CellName{"z5", "z2"}},
		"empty": {},
	}
	// The first pool by name, and the first cell in the order it lists them.
	if pool, cell := firstPoolAndCell(pools); pool != "a" || cell != "z5" {
		t.Errorf("got %s/%s, want a/z5", pool, cell)
	}
	delete(pools, "a")
	if pool, cell := firstPoolAndCell(pools); pool != "b" || cell != "z9" {
		t.Errorf("got %s/%s, want b/z9", pool, cell)
	}
	delete(pools, "b")
	if pool, cell := firstPoolAndCell(pools); pool != "" || cell != "" {
		t.Errorf("got %s/%s from pools with no cell", pool, cell)
	}
}

// A foreign tablegroup's pooler stays where it was first placed, even when the
// default tablegroup's pools change.
func TestDynamicTableGroups_ForeignKeepsItsPlacement(t *testing.T) {
	f := newDynamicFixture(t, true, desiredForeign(9))
	f.reconcile()
	first := f.tableGroup("legacy")
	if first == nil {
		t.Fatal("legacy not provisioned")
	}
	pool, cell := pinnedPoolAndCell(first)
	if cell == "" {
		t.Fatal("legacy has no pinned cell")
	}

	tmpl := dynamicTemplate{shard: *f.tableGroup("default").Spec.Shards[0].DeepCopy()}
	for name, p := range tmpl.shard.Pools {
		p.Cells = append([]multigresv1alpha1.CellName{"aaa-new-first"}, p.Cells...)
		tmpl.shard.Pools[name] = p
	}
	want := multiadmin.TableGroup{
		ID: 9, Name: "legacy", Shards: []string{"0-inf"},
		Foreign: true,
	}
	place, problem := resolveForeignPlacement(tmpl, first, want)
	if problem != "" || place.cell != cell || place.pool != pool {
		t.Fatalf("placement = %+v (%q), want to stay in %s/%s", place, problem, pool, cell)
	}
	// A new tablegroup would take the new first cell.
	place, _ = resolveForeignPlacement(tmpl, nil, want)
	if place.cell != "aaa-new-first" {
		t.Errorf("new placement = %s, want aaa-new-first", place.cell)
	}
}

func TestResolveForeignPlacement_ManagedAndNoCell(t *testing.T) {
	if place, problem := resolveForeignPlacement(dynamicTemplate{}, nil,
		multiadmin.TableGroup{ID: 1, Name: "commerce"}); place != nil || problem != "" {
		t.Errorf("managed entry got %+v %q", place, problem)
	}
	if place, problem := resolveForeignPlacement(
		dynamicTemplate{},
		nil,
		multiadmin.TableGroup{
			ID:      1,
			Name:    "legacy",
			Shards:  []string{"0-inf"},
			Foreign: true,
		},
	); place != nil || problem == "" {
		t.Errorf("foreign entry with no cell got %+v %q, want a problem", place, problem)
	}
}

// setCatalog makes the catalog list entries from now on.
func (f *dynamicFixture) setCatalog(entries ...multiadmin.TableGroup) {
	f.r.ListDesiredTableGroups = func(context.Context, *multigresv1alpha1.MultigresCluster, string) ([]multiadmin.TableGroup, error) {
		return entries, nil
	}
}

// mismatchWarnings counts the DynamicTableGroupsFailed events recorded since
// the last call.
func (f *dynamicFixture) mismatchWarnings() int {
	n := 0
	for _, e := range drain(f.r.Recorder.(*record.FakeRecorder)) {
		if strings.HasPrefix(e, "Warning DynamicTableGroupsFailed") {
			n++
		}
	}
	return n
}

var (
	legacyManaged = multiadmin.TableGroup{
		ID: 9, Name: "legacy", Shards: []string{"0-inf"}, State: multiadmin.StateActive,
	}
	legacyForeign = multiadmin.TableGroup{
		ID: 9, Name: "legacy", Shards: []string{"0-inf"}, State: multiadmin.StateActive,
		Foreign: true,
	}
	commerceManaged = multiadmin.TableGroup{
		ID: 10, Name: "commerce", Shards: []string{"0-80", "80-inf"}, State: multiadmin.StateActive,
	}
	ordersManaged = multiadmin.TableGroup{
		ID: 11, Name: "orders", Shards: []string{"0-inf"}, State: multiadmin.StateCreating,
	}
)

// A foreign tablegroup that an operator without foreign tablegroups gave its
// own PostgreSQL (before an upgrade, or after a rollback) is reported and kept
// as it is: converting it would delete its PostgreSQL.
func TestDynamicTableGroups_ManagedTableGroupTheCatalogCallsForeign(t *testing.T) {
	f := newDynamicFixture(t, true, nil)
	f.setCatalog(legacyManaged, commerceManaged)
	f.reconcile()
	before := f.tableGroup("legacy")
	if before == nil || multigresv1alpha1.IsForeignTableGroup(before) {
		t.Fatalf("legacy not provisioned as managed: %+v", before)
	}
	f.mismatchWarnings()

	// The catalog now says what the earlier operator could not read.
	f.setCatalog(legacyForeign, commerceManaged, ordersManaged)
	for pass := range 2 {
		f.reconcile()
		got := f.tableGroup("legacy")
		if got == nil || pendingDeletion(got) || !isDynamic(got) ||
			multigresv1alpha1.IsForeignTableGroup(got) ||
			multigresv1alpha1.TableGroupIDOf(got) != 9 ||
			!reflect.DeepEqual(got.Spec, before.Spec) {
			t.Fatalf("pass %d: legacy was changed: %+v", pass, got)
		}
		c := f.dynamicCondition()
		if c == nil || c.Status != metav1.ConditionFalse || c.Reason != "ProvisioningFailed" ||
			!strings.Contains(
				c.Message,
				"postgres/legacy (id 9): the catalog lists it as foreign",
			) {
			t.Fatalf("pass %d: condition = %+v, want the mismatch reported", pass, c)
		}
		if strings.Count(c.Message, "lists it as foreign") != 1 {
			t.Errorf("pass %d: condition reports more than legacy: %q", pass, c.Message)
		}
	}
	if got := f.mismatchWarnings(); got != 1 {
		t.Errorf("%d Warning events over two passes with the same mismatch, want 1", got)
	}

	// The rest of the database keeps syncing.
	f.assertShapedLikeDefault(f.tableGroup("commerce"))
	f.assertShapedLikeDefault(f.tableGroup("orders"))

	// Dropping the tablegroup removes it like any other, and the mismatch
	// is no longer reported.
	dropping := legacyForeign
	dropping.State = multiadmin.StateDropping
	f.setCatalog(dropping, commerceManaged, ordersManaged)
	f.reconcile()
	if got := f.tableGroup("legacy"); got != nil && !pendingDeletion(got) {
		t.Fatalf("legacy not removed once dropped: %+v", got)
	}
	if c := f.dynamicCondition(); c == nil || strings.Contains(c.Message, "lists it as foreign") {
		t.Errorf("condition = %+v, want the mismatch gone", c)
	}
}

// A foreign TableGroup the catalog lists without a connection (a multiadmin
// that predates foreign tablegroups) is reported and stays foreign; the
// report clears once the catalog lists the connection again.
func TestDynamicTableGroups_ForeignTableGroupTheCatalogCallsManaged(t *testing.T) {
	f := newDynamicFixture(t, true, nil)
	f.setCatalog(legacyForeign, commerceManaged)
	f.reconcile()
	before := f.tableGroup("legacy")
	if before == nil || !multigresv1alpha1.IsForeignTableGroup(before) {
		t.Fatalf("legacy not provisioned as foreign: %+v", before)
	}

	f.setCatalog(legacyManaged, commerceManaged, ordersManaged)
	f.reconcile()
	got := f.tableGroup("legacy")
	if got == nil || pendingDeletion(got) || !multigresv1alpha1.IsForeignTableGroup(got) ||
		!reflect.DeepEqual(got.Spec, before.Spec) {
		t.Fatalf("legacy was changed: %+v", got)
	}
	c := f.dynamicCondition()
	if c == nil || c.Status != metav1.ConditionFalse ||
		!strings.Contains(c.Message, "postgres/legacy (id 9): it was provisioned as foreign") {
		t.Fatalf("condition = %+v, want the mismatch reported", c)
	}
	f.assertShapedLikeDefault(f.tableGroup("orders"))

	f.setCatalog(legacyForeign, commerceManaged, ordersManaged)
	f.reconcile()
	if c := f.dynamicCondition(); c == nil || c.Status != metav1.ConditionTrue {
		t.Errorf("condition = %+v, want True once the catalog lists the connection", c)
	}
}
