package suite

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
)

// removableTG is the catalog tablegroup these scenarios drop and create again.
// "default" stays throughout, since a database needs its default TableGroup,
// and it is the only TableGroup the spec can declare.
const removableTG = "second"

// tableGroupConfig is one TableGroup entry of the fixture's single database.
func tableGroupConfig(name string) TableGroupConfig {
	return TableGroupConfig{
		Name:   multigresv1alpha1.TableGroupName(name),
		Shards: []ShardConfig{{Name: "0-inf"}},
	}
}

// newDynamicTableGroupCluster creates a cluster opted into dynamic
// tablegroups whose one database declares only the default TableGroup, the
// only one the spec can declare, and whose catalog lists each of extra with
// one shard. It waits for the cluster to be Healthy, for each of extra to be
// serving, and for the namespace to settle, so what a test does next is a
// catalog change on an idle cluster rather than a race with its creation.
//
// Spec.Databases is written in full because MinimalCluster leaves it empty and
// lets multigrescluster default it in memory (the suite runs no admission
// webhook to persist that default), so there is no stored entry to append to.
func (c *C) newDynamicTableGroupCluster(name string, extra ...string) *MultigresCluster {
	c.Helper()
	optIn := map[string]string{multigresv1alpha1.AnnotationDynamicTableGroups: "true"}
	cluster := c.newAnnotatedCluster(name, optIn, func(spec *MultigresClusterSpec) {
		def := tableGroupConfig("default")
		def.Default = true
		spec.Databases = []DatabaseConfig{
			{Name: "postgres", Default: true, TableGroups: []TableGroupConfig{def}},
		}
	})
	for _, n := range extra {
		c.catalogCreate(cluster, n)
	}
	c.WaitForClusterHealthy(cluster)
	for _, n := range extra {
		c.waitForTableGroupServing(cluster, n, 60*time.Second)
	}
	c.RequireQuiescent(10*time.Second, 90*time.Second)
	return cluster
}

// catalogKeyOf is the catalog of the fixture's one database.
func catalogKeyOf(cluster *MultigresCluster) catalogKey {
	return catalogKey{namespace: cluster.Namespace, cluster: cluster.Name, database: "postgres"}
}

// catalogCreate creates tablegroup name with one shard, 0-inf, as CREATE
// TABLEGROUP does, and returns its new catalog id.
func (c *C) catalogCreate(cluster *MultigresCluster, name string) int64 {
	return catalog.create(catalogKeyOf(cluster), name, "0-inf")
}

// catalogDrop marks tablegroup name dropping, as DROP TABLEGROUP does.
func (c *C) catalogDrop(cluster *MultigresCluster, name string) {
	catalog.drop(catalogKeyOf(cluster), name)
}

// catalogCompleteDrop completes the drop of tablegroup name as Multigres
// does: once the operator has released its provision claim on every dropping
// id of name, which it does once nothing of that incarnation is left, the
// catalog stops listing them. Taking an entry out any sooner would leave its
// claim behind, since the operator never treats absence as a drop.
func (c *C) catalogCompleteDrop(cluster *MultigresCluster, name string) {
	c.Helper()
	k := catalogKeyOf(cluster)
	ids := catalog.droppingIDs(k, name)
	c.NotEmpty(ids, "tablegroup %s has no dropping entry", name)
	def, err := c.oneShard(cluster, "default")
	c.NoError(err, "find the default Shard for its topology")
	store, err := topo.ForShard(def)
	c.NoError(err, "open the cluster's topology")
	defer func() { _ = store.Close() }()
	c.Eventually(60*time.Second, "provision claims of "+name+" to be released", func() error {
		claims, err := store.ListTableGroupProvisionClaims(c.Context(), k.database)
		if err != nil {
			return err
		}
		for _, cl := range claims {
			if slices.Contains(ids, cl.GetTablegroupId()) {
				return fmt.Errorf("claim on tablegroup id %d still held", cl.GetTablegroupId())
			}
		}
		return nil
	})
	catalog.forget(k, name)
}

// TestTwoTableGroupsBothReachQuiescence pins poolerSim electing one primary
// per shard (test/suite/fakes.go). Two TableGroups in one cluster share a
// namespace and a topology, so electing per topology alone registers one
// PRIMARY across both; the other TableGroup's Shard finds no primary in
// podRoles, requeues every 10s forever, and the namespace never settles.
// newDynamicTableGroupCluster requires quiescence, so it fails on that loop.
func TestTwoTableGroupsBothReachQuiescence(t *testing.T) {
	c := newCase(t)
	cluster := c.newDynamicTableGroupCluster("two-tablegroups", removableTG)

	updated := &MultigresCluster{}
	c.NoError(c.Get(client.ObjectKeyFromObject(cluster), updated), "get cluster")
	c.True(updated.Status.Phase == multigresv1alpha1.PhaseHealthy,
		"cluster should still be Healthy after quiescence, got phase %q", updated.Status.Phase)
}
