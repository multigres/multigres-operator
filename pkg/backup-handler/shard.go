package backuphandler

import (
	"context"
	"fmt"

	"sigs.k8s.io/controller-runtime/pkg/client"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
)

// ShardLabels are the labels that identify a backup's cluster and shard. The
// per-shard queue lists MultigresBackups by them.
func ShardLabels(cluster, database, tableGroup, shard string) map[string]string {
	return map[string]string{
		metadata.LabelMultigresCluster:    cluster,
		metadata.LabelMultigresDatabase:   database,
		metadata.LabelMultigresTableGroup: tableGroup,
		metadata.LabelMultigresShard:      shard,
	}
}

// BackupShardLabels returns ShardLabels for a MultigresBackup's spec.
func BackupShardLabels(b *multigresv1alpha1.MultigresBackup) map[string]string {
	return ShardLabels(b.Spec.ClusterRef.Name, string(b.Spec.Database),
		string(b.Spec.TableGroup), string(b.Spec.Shard))
}

// ListShardBackups lists every MultigresBackup for one shard. It matches on
// spec rather than labels: a manual backup is only labeled on its first
// reconcile, and must still hold its place in the queue before that.
func ListShardBackups(
	ctx context.Context,
	c client.Reader,
	namespace, cluster, database, tableGroup, shard string,
) ([]multigresv1alpha1.MultigresBackup, error) {
	list := &multigresv1alpha1.MultigresBackupList{}
	if err := c.List(ctx, list, client.InNamespace(namespace)); err != nil {
		return nil, fmt.Errorf("listing MultigresBackups: %w", err)
	}
	var out []multigresv1alpha1.MultigresBackup
	for _, b := range list.Items {
		if b.Spec.ClusterRef.Name == cluster && string(b.Spec.Database) == database &&
			string(b.Spec.TableGroup) == tableGroup && string(b.Spec.Shard) == shard {
			out = append(out, b)
		}
	}
	return out, nil
}

// QueuedBefore reports whether a is ahead of b in the per-shard
// first-come-first-served queue: created earlier, ties broken by name.
func QueuedBefore(a, b *multigresv1alpha1.MultigresBackup) bool {
	at, bt := a.CreationTimestamp.Time, b.CreationTimestamp.Time
	if !at.Equal(bt) {
		return at.Before(bt)
	}
	return a.Name < b.Name
}
