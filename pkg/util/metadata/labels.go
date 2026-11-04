package metadata

import (
	"maps"

	"k8s.io/apimachinery/pkg/types"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
)

// Standard Kubernetes label keys following kubernetes.io conventions.
//
// See: https://kubernetes.io/docs/concepts/overview/working-with-objects/common-labels/
const (
	// LabelAppName is the standard label key for the application name.
	LabelAppName = "app.kubernetes.io/name"

	// LabelAppInstance is the standard label key for the unique instance name.
	LabelAppInstance = "app.kubernetes.io/instance"

	// LabelAppVersion is the standard label key for the application version.
	LabelAppVersion = "app.kubernetes.io/version"

	// LabelAppComponent is the standard label key for the component within the
	// application.
	LabelAppComponent = "app.kubernetes.io/component"

	// LabelAppPartOf is the standard label key for the name of a higher level
	// application this one is part of.
	LabelAppPartOf = "app.kubernetes.io/part-of"

	// LabelAppManagedBy is the standard label key for the tool managing the
	// resource.
	LabelAppManagedBy = "app.kubernetes.io/managed-by"
)

const (
	// AppNameMultigres is the fixed application name for all Multigres resources.
	AppNameMultigres = "multigres"

	// ManagedByMultigres identifies the operator managing these resources.
	ManagedByMultigres = "multigres-operator"
)

const (
	// ComponentMultiadmin identifies the multiadmin component.
	ComponentMultiadmin = "multiadmin"

	// ComponentMultiadminWeb identifies the multiadmin-web component.
	ComponentMultiadminWeb = "multiadmin-web"

	// ComponentMultigateway identifies the multigateway component.
	ComponentMultigateway = "multigateway"

	// ComponentGlobalTopo identifies the global-topo component.
	ComponentGlobalTopo = "global-topo"

	// ComponentTopoServer identifies the toposerver component.
	ComponentTopoServer = "toposerver"

	// ComponentCell identifies the cell component.
	ComponentCell = "cell"

	// ComponentShard identifies the shard component.
	ComponentShard = "shard"

	// ComponentTableGroup identifies the table group component.
	ComponentTableGroup = "tablegroup"
)

const (
	// LabelMultigresCell identifies which cell a resource belongs to.
	LabelMultigresCell = "multigres.com/cell"

	// LabelMultigresCluster identifies which cluster a resource belongs to.
	LabelMultigresCluster = "multigres.com/cluster"

	// LabelMultigresShard identifies which shard a resource belongs to.
	LabelMultigresShard = "multigres.com/shard"

	// LabelMultigresDatabase identifies which database a resource belongs to.
	LabelMultigresDatabase = "multigres.com/database"

	// LabelMultigresTableGroup identifies which table group a resource belongs to.
	LabelMultigresTableGroup = "multigres.com/tablegroup"

	// LabelMultigresPool identifies which pool a resource belongs to.
	LabelMultigresPool = "multigres.com/pool"

	// LabelMultigresGatewayRole marks a pod that serves a cell's gateway
	// without being a multigateway pod. The cell's gateway Service selects on
	// it in Lite mode.
	LabelMultigresGatewayRole = "multigres.com/gateway-role"

	// GatewayRoleLite is the LabelMultigresGatewayRole value on a Lite pod.
	GatewayRoleLite = "lite"

	// LabelMultigresZoneID identifies which zone ID a resource belongs to.
	LabelMultigresZoneID = "multigres.com/zone-id"

	// NodeLabelZoneID is the AWS node label key for the availability zone ID.
	// Zone IDs (e.g. use1-az1) are consistent across accounts, unlike zone names.
	NodeLabelZoneID = "topology.k8s.aws/zone-id"

	// LabelMultigresRegion identifies which region a resource belongs to.
	LabelMultigresRegion = "multigres.com/region"

	// DefaultCellName is the default cell name when none is specified.
	DefaultCellName = "multigres-global-topo"

	// AnnotationSpecHash stores the hash of operator-managed pod spec fields.
	AnnotationSpecHash = "multigres.com/spec-hash"

	// AnnotationPostgresConfigHash stores the SHA-256 hash of the effective
	// postgresql.conf settings that require a PostgreSQL restart to apply
	// (postmaster/internal context). Changes to this subset produce a different
	// hash, which changes the spec-hash and triggers a rolling update (pod
	// recreation). Reload-safe settings are tracked separately in
	// AnnotationPostgresReloadHash and deliberately excluded here.
	AnnotationPostgresConfigHash = "multigres.com/postgres-config-hash"

	// AnnotationPostgresReloadHash stores the SHA-256 hash of the effective
	// postgresql.conf settings a reload (SIGHUP) applies in place (every context
	// other than postmaster/internal). It is stamped on pods but, unlike
	// AnnotationPostgresConfigHash, is NOT folded into the spec-hash: a change
	// confined to reload-safe settings leaves the spec-hash untouched and is
	// applied by reloading the running server rather than recreating the pod.
	//
	// It is stamped on each pod to record the reload-hash that pod is confirmed
	// current on (updated after the multipooler ReloadConfig RPC verifies the
	// running server carries the change).
	AnnotationPostgresReloadHash = "multigres.com/postgres-reload-hash"

	// AnnotationAppliedImages is the operator-written durable record of the
	// default image set the operator has committed to resolving for the
	// cluster (JSON-encoded ComponentImages); children converge to it. It
	// backs the lazy update strategy: status can be lost on backup/restore
	// or kubectl replace, and losing the applied record must not roll the
	// cluster onto new defaults. Annotations survive where status does not.
	AnnotationAppliedImages = "multigres.com/applied-images"

	// AnnotationDrainState is used to coordinate graceful scale down between
	// the resource-handler (Kubernetes) and data-handler (etcd).
	AnnotationDrainState = "drain.multigres.com/state"

	// DrainStateRequested indicates the resource-handler wants this pod removed.
	DrainStateRequested = "requested"
	// DrainStateDraining indicates the data-handler is removing the pod from synchronous standby.
	DrainStateDraining = "draining"
	// DrainStateAcknowledged indicates the data-handler verified removal from synchronous standby.
	DrainStateAcknowledged = "acknowledged"
	// DrainStateReadyForDeletion indicates the data-handler unregistered the pod from etcd.
	DrainStateReadyForDeletion = "ready-for-deletion"

	// AnnotationDrainReason records why a drain was requested when the pod's
	// own state does not show it. A drain requested for a pod that is within
	// its replica count and on the desired spec is otherwise cancelled as no
	// longer wanted.
	AnnotationDrainReason = "drain.multigres.com/reason"
	// drainReasonFilesystemResize prefixes the reason of a drain that
	// restarts a pod so its data PVC's filesystem can grow.
	drainReasonFilesystemResize = "filesystem-resize"

	// AnnotationDrainRequestedAt stores the RFC3339 timestamp of when the drain
	// was first requested. Used to detect failover timeouts.
	AnnotationDrainRequestedAt = "drain.multigres.com/requested-at"

	// AnnotationRetryCreates, set or changed on a pod of a shard, makes the
	// operator send at once the creates of that shard that a ResourceQuota
	// turned down, instead of when their waits end. Any non-empty value; a
	// timestamp is the usual one.
	AnnotationRetryCreates = "multigres.com/retry-creates"

	// AnnotationMaintenanceRequested asks the operator to provision enough
	// same-cell capacity for this pod to be voluntarily evicted. Maintenance
	// automation must wait for AnnotationMaintenanceReady before calling the
	// Eviction API.
	AnnotationMaintenanceRequested = "maintenance.multigres.com/requested"

	// AnnotationMaintenanceReady confirms that another data-ready pooler exists
	// in the pod's cell. The operator owns this annotation.
	AnnotationMaintenanceReady = "maintenance.multigres.com/ready"

	// AnnotationMaintenanceSurge marks a temporary pooler created to preserve
	// cross-cell durability during a rollout or explicit maintenance request.
	AnnotationMaintenanceSurge = "maintenance.multigres.com/surge"

	// LabelOrphan marks a resource as orphaned (no longer referenced by an owner)
	// and eligible for garbage collection. Value is the UTC timestamp when the
	// resource became orphaned, formatted as OrphanTimestampFormat.
	LabelOrphan = "multigres.com/orphan-since"

	// OrphanTimestampFormat is the layout used for LabelOrphan values (RFC 3339).
	OrphanTimestampFormat = "2006-01-02T15-04-05Z"
)

const (
	// LabelMultigresCellTemplate identifies which cell template was used for
	// the given resource. This is needed for the operator to efficiently find
	// all the relevant resources using the CellTemplate.
	LabelMultigresCellTemplate = "multigres.com/cell-template"

	// LabelMultigresShardTemplate identifies which shard template was used for
	// the given resource. This is needed for the operator to efficiently find
	// all the relevant resources using the ShardTemplate.
	LabelMultigresShardTemplate = "multigres.com/shard-template"
)

const (
	// LabelUsesCoreTemplate is set to "true" on clusters that reference any CoreTemplate.
	LabelUsesCoreTemplate = "multigres.com/uses-core-template"

	// LabelUsesCellTemplate is set to "true" on clusters that reference any CellTemplate.
	LabelUsesCellTemplate = "multigres.com/uses-cell-template"

	// LabelUsesShardTemplate is set to "true" on clusters that reference any ShardTemplate.
	LabelUsesShardTemplate = "multigres.com/uses-shard-template"
)

// BuildStandardLabels returns a map of standard kubernetes labels.
// clusterName should be the name of the MultigresCluster CR (used for instance label).
// component is the name of the component (e.g. multigateway, multiorch, pool).
func BuildStandardLabels(clusterName, component string) map[string]string {
	return map[string]string{
		LabelAppName:      AppNameMultigres,
		LabelAppInstance:  clusterName,
		LabelAppComponent: component,
		LabelAppPartOf:    AppNameMultigres,
		LabelAppManagedBy: ManagedByMultigres,
	}
}

// AddCellLabel adds the cell label to the provided labels map.
func AddCellLabel(labels map[string]string, cellName multigresv1alpha1.CellName) map[string]string {
	labels[LabelMultigresCell] = string(cellName)
	return labels
}

// AddClusterLabel adds the cluster label to the provided labels map.
func AddClusterLabel(labels map[string]string, clusterName string) map[string]string {
	labels[LabelMultigresCluster] = clusterName
	return labels
}

// AddShardLabel adds the shard label to the provided labels map.
func AddShardLabel(
	labels map[string]string,
	shardName multigresv1alpha1.ShardName,
) map[string]string {
	labels[LabelMultigresShard] = string(shardName)
	return labels
}

// AddDatabaseLabel adds the database label to the provided labels map.
func AddDatabaseLabel(
	labels map[string]string,
	databaseName multigresv1alpha1.DatabaseName,
) map[string]string {
	labels[LabelMultigresDatabase] = string(databaseName)
	return labels
}

// AddTableGroupLabel adds the table group label to the provided labels map.
func AddTableGroupLabel(
	labels map[string]string,
	tableGroupName multigresv1alpha1.TableGroupName,
) map[string]string {
	labels[LabelMultigresTableGroup] = string(tableGroupName)
	return labels
}

// AddPoolLabel adds the pool label to the provided labels map.
func AddPoolLabel(
	labels map[string]string,
	poolName multigresv1alpha1.PoolName,
) map[string]string {
	labels[LabelMultigresPool] = string(poolName)
	return labels
}

// AddZoneIDLabel adds the zone ID label to the provided labels map.
func AddZoneIDLabel(
	labels map[string]string,
	zoneID multigresv1alpha1.ZoneID,
) map[string]string {
	labels[LabelMultigresZoneID] = string(zoneID)
	return labels
}

// AddRegionLabel adds the region label to the provided labels map.
func AddRegionLabel(
	labels map[string]string,
	regionName multigresv1alpha1.Region,
) map[string]string {
	labels[LabelMultigresRegion] = string(regionName)
	return labels
}

// selectorLabelsAllowList contains the keys that are allowed in label selectors.
// These must be stable identity labels, not mutable metadata.
var selectorLabelsAllowList = map[string]bool{
	LabelAppComponent:        true,
	LabelAppInstance:         true,
	LabelMultigresCluster:    true,
	LabelMultigresDatabase:   true,
	LabelMultigresTableGroup: true,
	LabelMultigresShard:      true,
	LabelMultigresPool:       true,
	LabelMultigresCell:       true,
}

// GetSelectorLabels filters the provided labels map to return only those keys
// allowed in resource selectors (Identity Labels).
//
// This separates stable identity labels from mutable metadata labels like
// versions or location tags, ensuring that changes to mutable metadata do not
// trigger unnecessary recreation of immutable resources (like StatefulSets).
func GetSelectorLabels(labels map[string]string) map[string]string {
	selectorLabels := make(map[string]string)
	for k, v := range labels {
		if selectorLabelsAllowList[k] {
			selectorLabels[k] = v
		}
	}
	return selectorLabels
}

// MergeLabels merges custom labels with standard labels.
//
// Note that standard labels take precedence over custom labels to prevent users
// from overriding critical operator-managed labels.
func MergeLabels(standardLabels, customLabels map[string]string) map[string]string {
	merged := make(map[string]string)

	// Copy custom labels first (if provided)
	maps.Copy(merged, customLabels)

	// Copy standard labels (overwriting any duplicates from custom)
	maps.Copy(merged, standardLabels)

	return merged
}

// FilesystemResizeDrainReason is the AnnotationDrainReason value of a drain
// that restarts the pod with the given UID so its data PVC's filesystem can
// grow. The UID is part of the value so that the reason holds for that pod
// only, not for a pod that inherited or was given the annotation.
func FilesystemResizeDrainReason(pod types.UID) string {
	return drainReasonFilesystemResize + "/" + string(pod)
}
