package topo

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/log"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/topology"
)

// RegisterDatabaseFromSpec registers a database in the topology using
// the cluster spec. It collects cells from all pools across all shards
// in the database's table groups.
func RegisterDatabaseFromSpec(
	ctx context.Context,
	store topoclient.Store,
	recorder record.EventRecorder,
	owner runtime.Object,
	dbConfig multigresv1alpha1.DatabaseConfig,
	allCellNames []string,
	backup *multigresv1alpha1.BackupConfig,
	clusterDurabilityPolicy string,
) error {
	logger := log.FromContext(ctx)
	dbName := string(dbConfig.Name)

	durabilityPolicy := string(dbConfig.DurabilityPolicy)
	if durabilityPolicy == "" {
		durabilityPolicy = clusterDurabilityPolicy
	}

	bootstrapDurabilityPolicy, err := buildDurabilityPolicy(durabilityPolicy)
	if err != nil {
		return fmt.Errorf("building durability policy for database %s: %w", dbName, err)
	}

	dbMetadata := &clustermetadatapb.Database{
		Name:                      dbName,
		Cells:                     allCellNames,
		BootstrapDurabilityPolicy: bootstrapDurabilityPolicy,
	}

	requireInitialRepoEncryption := backup != nil && backup.Encryption != nil

	if backup != nil && backup.Type == multigresv1alpha1.BackupTypeS3 && backup.S3 != nil {
		var caFile string
		skipTLSVerify := backup.S3.VerifyTLS != nil && !*backup.S3.VerifyTLS
		if backup.S3.CA != nil {
			if skipTLSVerify {
				return fmt.Errorf(
					"invalid backup location for database %s: s3 ca and verifyTLS: false are mutually exclusive",
					dbName,
				)
			}
			caFile = multigresv1alpha1.S3CAFilePath
		}
		prefix := backup.S3.KeyPrefix
		if prefix == "/" {
			prefix = "" // pgBackRest adds the leading slash to the repository path.
		}
		dbMetadata.BackupLocation = &clustermetadatapb.BackupLocation{
			Location: &clustermetadatapb.BackupLocation_S3{
				S3: &clustermetadatapb.S3Backup{
					Bucket:            backup.S3.Bucket,
					Region:            backup.S3.Region,
					Endpoint:          backup.S3.Endpoint,
					KeyPrefix:         prefix,
					UseEnvCredentials: backup.S3.UseEnvCredentials,
					CaFile:            caFile,
					SkipTlsVerify:     skipTLSVerify,
				},
			},
			RequireInitialRepoEncryption: requireInitialRepoEncryption,
		}
	} else {
		path := multigresv1alpha1.DefaultFilesystemBackupPath
		if backup != nil && backup.Type == multigresv1alpha1.BackupTypeFilesystem &&
			backup.Filesystem != nil && backup.Filesystem.Path != "" {
			path = backup.Filesystem.Path
		}
		dbMetadata.BackupLocation = &clustermetadatapb.BackupLocation{
			Location: &clustermetadatapb.BackupLocation_Filesystem{
				Filesystem: &clustermetadatapb.FilesystemBackup{
					Path: path,
				},
			},
			RequireInitialRepoEncryption: requireInitialRepoEncryption,
		}
	}

	if err := store.CreateDatabase(ctx, dbName, dbMetadata); err != nil {
		var topoErr topoclient.TopoError
		if isNodeExists(err, &topoErr) {
			if err := store.UpdateDatabaseFields(
				ctx,
				dbName,
				func(existing *clustermetadatapb.Database) error {
					return updateDatabaseMetadata(existing, dbMetadata)
				},
			); err != nil {
				return fmt.Errorf("updating existing database %s in topology: %w", dbName, err)
			}
			logger.V(1).Info("Reconciled database in topology", "database", dbName)
			return nil
		}
		return fmt.Errorf("failed to create database in topology: %w", err)
	}

	logger.Info("Database metadata stored in topology", "database", dbName)
	recorder.Eventf(
		owner,
		"Normal",
		"TopoRegistered",
		"Registered database '%s' in topology",
		dbName,
	)
	return nil
}

// buildDurabilityPolicy constructs a fully populated DurabilityPolicy proto from
// a policy name. Upstream multigres' consensus code routes on QuorumType, so
// leaving it at the proto3 zero value (QUORUM_TYPE_UNKNOWN) would cause
// "unsupported quorum type" failures in multiorch's analyzers. Falls back to
// "AT_LEAST_2" when name is empty.
func buildDurabilityPolicy(name string) (*clustermetadatapb.DurabilityPolicy, error) {
	if name == "" {
		name = "AT_LEAST_2"
	}
	policy := &clustermetadatapb.DurabilityPolicy{PolicyName: name}
	switch name {
	case "AT_LEAST_2":
		policy.QuorumType = clustermetadatapb.QuorumType_QUORUM_TYPE_AT_LEAST_N
		policy.RequiredCount = 2
	case "MULTI_CELL_AT_LEAST_2":
		policy.QuorumType = clustermetadatapb.QuorumType_QUORUM_TYPE_MULTI_CELL_AT_LEAST_N
		policy.RequiredCount = 2
	default:
		return nil, fmt.Errorf(
			"unsupported durability policy %q (supported: AT_LEAST_2, MULTI_CELL_AT_LEAST_2)",
			name,
		)
	}
	return policy, nil
}

// RegisterCellFromSpec registers a cell in the global topology using the
// cluster spec. The cell record points clients at the cell-local topology
// server when one is configured, and falls back to the global topology for
// existing clusters without local topology.
func RegisterCellFromSpec(
	ctx context.Context,
	store topoclient.Store,
	recorder record.EventRecorder,
	owner *multigresv1alpha1.MultigresCluster,
	cellConfig multigresv1alpha1.CellConfig,
	localTopo *multigresv1alpha1.LocalTopoServerSpec,
	topoRef multigresv1alpha1.GlobalTopoServerRef,
	managedTopoAddress ...string,
) error {
	logger := log.FromContext(ctx)
	cellName := string(cellConfig.Name)

	managedAddress := ""
	if len(managedTopoAddress) > 0 {
		managedAddress = managedTopoAddress[0]
	}

	roots, err := topology.ForCluster(owner)
	if err != nil {
		return fmt.Errorf("deriving topology roots for cell %q: %w", cellName, err)
	}
	cellRoot, err := roots.Cell(cellName)
	if err != nil {
		return fmt.Errorf("deriving topology root for cell %q: %w", cellName, err)
	}

	cellMetadata := cellMetadataFromTopoRefs(
		cellName,
		localTopo,
		topoRef,
		managedAddress,
		cellRoot,
	)
	cellMetadata.Metadata = cellConfig.Metadata

	created, err := createOrUpdateCell(ctx, store, cellName, cellMetadata)
	if err != nil {
		return err
	}

	if !created {
		logger.V(1).Info("Reconciled cell in topology", "cellName", cellName)
		return nil
	}

	logger.Info("Cell metadata stored in topology", "cellName", cellName)
	recorder.Eventf(
		owner,
		"Normal",
		"TopoRegistered",
		"Registered cell '%s' in topology",
		cellName,
	)
	return nil
}

// PruneDatabases removes stale database entries from the topology that
// are not present in the cluster spec.
func PruneDatabases(
	ctx context.Context,
	store topoclient.Store,
	recorder record.EventRecorder,
	owner runtime.Object,
	specDBNames []string,
) error {
	logger := log.FromContext(ctx)

	existingDBs, err := store.GetDatabaseNames(ctx)
	if err != nil {
		return fmt.Errorf("listing databases from topology: %w", err)
	}

	for _, dbName := range existingDBs {
		if slices.Contains(specDBNames, dbName) {
			continue
		}

		if err := store.DeleteDatabase(ctx, dbName, false); err != nil {
			var topoErr topoclient.TopoError
			if isNoNode(err, &topoErr) {
				continue
			}
			recorder.Eventf(
				owner,
				"Warning",
				"TopoCleanupFailed",
				"Failed to prune database '%s' from topology: %v",
				dbName, err,
			)
			return fmt.Errorf("pruning database %s from topology: %w", dbName, err)
		}
		logger.Info("Pruned stale database from topology", "database", dbName)
		recorder.Eventf(
			owner,
			"Normal",
			"TopoCleanup",
			"Pruned stale database '%s' from topology",
			dbName,
		)
	}
	return nil
}

// PruneCells removes stale cell entries from the topology that
// are not present in the cluster spec.
func PruneCells(
	ctx context.Context,
	store topoclient.Store,
	recorder record.EventRecorder,
	owner runtime.Object,
	specCellNames []string,
) error {
	logger := log.FromContext(ctx)

	existingCells, err := store.GetCellNames(ctx)
	if err != nil {
		return fmt.Errorf("listing cells from topology: %w", err)
	}

	for _, cellName := range existingCells {
		if slices.Contains(specCellNames, cellName) {
			continue
		}

		if err := store.DeleteCell(ctx, cellName, false); err != nil {
			var topoErr topoclient.TopoError
			if isNoNode(err, &topoErr) {
				continue
			}
			recorder.Eventf(
				owner,
				"Warning",
				"TopoCleanupFailed",
				"Failed to prune cell '%s' from topology: %v",
				cellName, err,
			)
			return fmt.Errorf("pruning cell %s from topology: %w", cellName, err)
		}
		logger.Info("Pruned stale cell from topology", "cell", cellName)
		recorder.Eventf(
			owner,
			"Normal",
			"TopoCleanup",
			"Pruned stale cell '%s' from topology",
			cellName,
		)
	}
	return nil
}

// isNodeExists checks if a topo error indicates the node already exists.
func isNodeExists(err error, topoErr *topoclient.TopoError) bool {
	if errors.As(err, topoErr) && topoErr.Code == topoclient.NodeExists {
		return true
	}
	return false
}

// isNoNode checks if a topo error indicates the node does not exist.
func isNoNode(err error, topoErr *topoclient.TopoError) bool {
	if errors.As(err, topoErr) && topoErr.Code == topoclient.NoNode {
		return true
	}
	return false
}
