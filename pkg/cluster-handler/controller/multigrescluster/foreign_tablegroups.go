package multigrescluster

import (
	"fmt"
	"slices"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/data-handler/multiadmin"
)

// Foreign tablegroups. A foreign tablegroup, served by an external PostgreSQL
// (the catalog lists its connection), is provisioned as one Shard, 0-inf, with
// one pool of one pod in one cell: the Shard controller runs a pooler there and
// nothing else. The TableGroup is otherwise shaped like any dynamic one, from
// the database's default tablegroup.

// foreignMismatch returns why a provisioned TableGroup does not match how the
// catalog says its tablegroup is served, or "" when it matches. The catalog
// fixes whether a tablegroup is foreign when the tablegroup is created, so a
// mismatch comes from what read the catalog: an operator that did not know
// foreign tablegroups provisioned a foreign one with its own PostgreSQL (one
// from before this release, or a rollback to one), or a multiadmin that
// predates foreign tablegroups lists no connections. The mismatch is only
// reported. Converting a managed TableGroup would delete its PostgreSQL, and a
// foreign one stays as it is.
func foreignMismatch(current *multigresv1alpha1.TableGroup, want multiadmin.TableGroup) string {
	switch foreign := multigresv1alpha1.IsForeignTableGroup(current); {
	case want.Foreign && !foreign:
		return "the catalog lists it as foreign, but it was provisioned with its own " +
			"PostgreSQL, so its poolers do not serve the external database; " +
			"the operator does not convert it"
	case !want.Foreign && foreign:
		return "it was provisioned as foreign, but the catalog lists no connection for it; " +
			"it is kept as foreign. A multiadmin that predates foreign tablegroups lists " +
			"no connections, and new foreign tablegroups would then be provisioned with " +
			"their own PostgreSQL"
	}
	return ""
}

// foreignPlacement says where the one pooler of a foreign tablegroup runs.
type foreignPlacement struct {
	pool multigresv1alpha1.PoolName
	cell multigresv1alpha1.CellName
}

// validateForeignLayout checks that a foreign tablegroup has the one shard of an
// unsharded tablegroup. The catalog enforces it; this keeps a bad entry from
// being provisioned.
func validateForeignLayout(tg multiadmin.TableGroup) string {
	if !tg.Foreign {
		return ""
	}
	if len(tg.Shards) != 1 || tg.Shards[0] != multigresv1alpha1.ForeignShardName {
		return fmt.Sprintf(
			"is a foreign tablegroup, so it must have exactly one shard, %s",
			multigresv1alpha1.ForeignShardName,
		)
	}
	return ""
}

// resolveForeignPlacement returns the placement of want, nil for a managed
// tablegroup, or why a foreign one cannot be provisioned. current is the
// TableGroup already provisioned for it, if any.
//
// The pooler runs in the first cell of the default tablegroup's shard: the
// first entry of the cells list of its first pool, taking the pools in name
// order since they are a map, and skipping a pool with no cells. That is the
// spec's own order, or the sorted order the resolver gives a list it filled in
// from the cluster's cells. A pool takes its resources, affinity and tolerations
// from that same pool.
//
// Once a TableGroup exists it keeps its own placement: a pool's cells are
// append-only, so the API server would refuse a different cell on every apply,
// and the pooler must never be in two places at once.
func resolveForeignPlacement(
	tmpl dynamicTemplate,
	current *multigresv1alpha1.TableGroup,
	want multiadmin.TableGroup,
) (*foreignPlacement, string) {
	if !want.Foreign {
		return nil, ""
	}
	place := &foreignPlacement{}
	if current != nil {
		place.pool, place.cell = pinnedPoolAndCell(current)
	}
	if place.cell == "" {
		place.pool, place.cell = firstPoolAndCell(tmpl.shard.Pools)
	}
	if place.cell == "" {
		return nil, "no cell to run the pooler in: the default tablegroup's pools list none"
	}
	return place, ""
}

// pinnedPoolAndCell returns the pool and cell of the one pooler of an existing
// foreign TableGroup, or empty values when it does not have exactly one.
func pinnedPoolAndCell(
	tg *multigresv1alpha1.TableGroup,
) (multigresv1alpha1.PoolName, multigresv1alpha1.CellName) {
	if len(tg.Spec.Shards) != 1 || len(tg.Spec.Shards[0].Pools) != 1 {
		return "", ""
	}
	return firstPoolAndCell(tg.Spec.Shards[0].Pools)
}

// firstPoolAndCell returns the first pool by name that lists a cell, and the
// first cell it lists.
func firstPoolAndCell(
	pools map[multigresv1alpha1.PoolName]multigresv1alpha1.PoolSpec,
) (multigresv1alpha1.PoolName, multigresv1alpha1.CellName) {
	names := make([]multigresv1alpha1.PoolName, 0, len(pools))
	for name := range pools {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		if cells := pools[name].Cells; len(cells) > 0 {
			return name, cells[0]
		}
	}
	return "", ""
}

// buildForeignShard turns a copy of the default tablegroup's shard into the
// shard of a foreign tablegroup: one pool of one pod, in one cell. What only
// matters to a PostgreSQL the operator runs is dropped, so nothing in the spec
// suggests a volume, a backup or an orchestrator: the Shard controller starts
// the pooler alone.
func buildForeignShard(s *multigresv1alpha1.ShardResolvedSpec, place *foreignPlacement) {
	pool := s.Pools[place.pool]
	s.Pools = map[multigresv1alpha1.PoolName]multigresv1alpha1.PoolSpec{
		place.pool: {
			Type:        pool.Type,
			Cells:       []multigresv1alpha1.CellName{place.cell},
			Multipooler: pool.Multipooler,
			Affinity:    pool.Affinity,
			Tolerations: pool.Tolerations,
		},
	}
	s.Backup = nil
	s.InitdbArgs = ""
	s.PostgresConfig = nil
	s.PostgresConfigRef = nil
	s.PVCDeletionPolicy = nil
}
