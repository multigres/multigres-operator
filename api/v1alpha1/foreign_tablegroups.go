package v1alpha1

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

// A foreign tablegroup is a dynamic tablegroup served by an external
// PostgreSQL (CREATE FOREIGN TABLEGROUP ... CONNECTION). It is provisioned
// like any dynamic tablegroup, except that its one Shard runs a single pooler
// pod in front of that database and nothing else: no PostgreSQL, volumes,
// backups or orchestrator.
const (
	// AnnotationBackingConnection is set on the TableGroup and Shard of a foreign
	// tablegroup and holds the name of the tablegroup's connection in the sharding
	// catalog.
	AnnotationBackingConnection = "multigres.com/backing-connection"

	// ForeignShardName is the name of the only shard of a foreign tablegroup, which
	// the sharding catalog enforces: the external database is not split.
	ForeignShardName = "0-inf"
)

// BackingConnectionOf returns the connection a dynamic TableGroup or Shard of a
// foreign tablegroup is served by, or "" for a managed one.
func BackingConnectionOf(obj metav1.Object) string {
	return obj.GetAnnotations()[AnnotationBackingConnection]
}
