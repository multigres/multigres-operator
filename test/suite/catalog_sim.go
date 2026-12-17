package suite

import (
	"context"
	"slices"
	"sync"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/data-handler/multiadmin"
)

// catalogSim stands in for the sharding catalog that multiadmin's
// ListDesiredTableGroups reads: per cluster and database, the tablegroups
// CREATE TABLEGROUP and DROP TABLEGROUP would leave in it. A database no test
// has written to lists nothing, as a fresh catalog does.
//
// It holds no state machine of its own. A test moves an entry through the
// states Multigres would (create, drop, the drop completing) and the operator
// reads the result, through the poller and through its reconcile alike.
type catalogSim struct {
	mu     sync.Mutex
	nextID int64
	lists  map[catalogKey][]multiadmin.TableGroup
}

type catalogKey struct {
	namespace, cluster, database string
}

func newCatalogSim() *catalogSim {
	return &catalogSim{nextID: 1, lists: map[catalogKey][]multiadmin.TableGroup{}}
}

// list is the operator's ListDesiredTableGroups.
func (s *catalogSim) list(
	_ context.Context,
	cluster *multigresv1alpha1.MultigresCluster,
	database string,
) ([]multiadmin.TableGroup, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := slices.Clone(s.lists[catalogKey{cluster.Namespace, cluster.Name, database}])
	for i := range out {
		out[i].Shards = slices.Clone(out[i].Shards)
	}
	return out, nil
}

// create adds a tablegroup under a new catalog id, as CREATE TABLEGROUP does,
// and returns the id.
func (s *catalogSim) create(k catalogKey, name string, shards ...string) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := s.nextID
	s.nextID++
	s.lists[k] = append(s.lists[k], multiadmin.TableGroup{
		ID:     id,
		Name:   name,
		Shards: shards,
		State:  multiadmin.StateActive,
	})
	return id
}

// drop marks every entry of name that is not already dropping as dropping, as
// DROP TABLEGROUP does.
func (s *catalogSim) drop(k catalogKey, name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.lists[k] {
		if e := &s.lists[k][i]; e.Name == name {
			e.State = multiadmin.StateDropping
		}
	}
}

// droppingIDs returns the catalog ids of name's dropping entries.
func (s *catalogSim) droppingIDs(k catalogKey, name string) []int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var ids []int64
	for _, e := range s.lists[k] {
		if e.Name == name && e.State == multiadmin.StateDropping {
			ids = append(ids, e.ID)
		}
	}
	return ids
}

// forget removes the dropping entries of name, as the catalog does once the
// drop completes: after the operator released its provision claim.
func (s *catalogSim) forget(k catalogKey, name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lists[k] = slices.DeleteFunc(s.lists[k], func(e multiadmin.TableGroup) bool {
		return e.Name == name && e.State == multiadmin.StateDropping
	})
}
