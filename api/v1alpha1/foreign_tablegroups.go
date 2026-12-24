package v1alpha1

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

// A foreign tablegroup is a dynamic tablegroup served by an external
// PostgreSQL (CREATE FOREIGN TABLEGROUP ... CONNECTION). It is provisioned
// like any dynamic tablegroup, except that its one Shard runs a single pooler
// pod in front of that database and nothing else: no PostgreSQL, volumes,
// backups or orchestrator.
const (
	// AnnotationForeignTableGroup is set to "true" on the TableGroup and Shard
	// of a foreign tablegroup. The operator needs only to know that the
	// tablegroup is foreign: the pooler reads its connection from the catalog
	// by the tablegroup's catalog id.
	AnnotationForeignTableGroup = "multigres.com/foreign-tablegroup"

	// ForeignShardName is the name of the only shard of a foreign tablegroup, which
	// the sharding catalog enforces: the external database is not split.
	ForeignShardName = "0-inf"
)

// IsForeignTableGroup reports whether a dynamic TableGroup or Shard belongs to
// a foreign tablegroup.
func IsForeignTableGroup(obj metav1.Object) bool {
	return obj.GetAnnotations()[AnnotationForeignTableGroup] == "true"
}
