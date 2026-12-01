# Backup & Restore

The operator integrates **pgBackRest** to handle automated backups, WAL archiving, and point-in-time recovery (PITR). Backup configuration is fully declarative and propagates from the Cluster level down to individual Shards. These features are part of the operator's [Level III (Full Lifecycle)](operator-capability-levels.md#level-3-full-lifecycle) capabilities.

## Architecture

Every Shard in the cluster has its own independent backup repository.
- **Replica-Based Backups:** To avoid impacting the primary's performance, backups in distributed clusters are performed by a **replica**. The operator's MultiAdmin component selects a healthy replica (typically in the primary zone/cell) to execute the backup.
- **Lite clusters:** The static leader takes its own backups. Both modes need independent repositories for independent clusters; distributed backup leases only coordinate poolers within their own topology.
- **Universal Availability:** While only one replica performs the backup, **all replicas** (current and future) need access to the backup repository to:
  1.  Bootstrap new replicas (via `pgbackrest restore`).
  2.  Perform Point-in-Time Recovery (PITR).
  3.  Catch up if they fall too far behind (WAL replay).

## Upgrading to the native sidecar

Deploy this operator release with its paired Multigres runtime and PostgreSQL images. With `imageUpdatePolicy.strategy: lazy` or pinned pre-sidecar images, the retained runtime image lacks `pgbackrestd` and the replacement pod cannot start. Acknowledge the paired image revision or update your pins as part of the same rollout. An independent rollback run found that rolling back only the operator can leave a pod using the release-N operator’s arguments with this release’s `pgctld`, which exits on the removed `--pgbackrest-port` flag until the pod is replaced and recovers on its own (20 to 30 seconds), so roll back the operator and its paired images together.

## Supported Storage Backends

### 1. S3 (Recommended for Production)

S3 (or any S3-compatible object storage) is the **only supported method for multi-cell / multi-zone clusters**.
- **Why:** All replicas across all failure domains (zones/regions) can access the same S3 bucket.
- **Behavior:** Each database pod’s pgBackRest sidecar uses the configured bucket and path.

**S3 Credential Options** (mutually exclusive):

| Option | Field | Description |
|--------|-------|-------------|
| **IRSA** (recommended for EKS) | `serviceAccountName` | User creates a ServiceAccount annotated with `eks.amazonaws.com/role-arn`. The EKS webhook injects web-identity credentials into the sidecar. The sidecar does not fall back to the node role. |
| **Static credentials** | `credentialsSecret` | The operator projects `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and optional `AWS_SESSION_TOKEN` into the sidecar as files. |
| **Automatic** | Neither selector | The sidecar uses web identity when both `AWS_WEB_IDENTITY_TOKEN_FILE` and `AWS_ROLE_ARN` are set in its environment. Otherwise it uses pgBackRest `auto` mode for EC2 instance profile credentials from IMDS. |

```yaml
spec:
  backup:
    type: s3
    s3:
      bucket: my-database-backups
      region: us-east-1
      endpoint: https://s3.us-east-1.amazonaws.com  # Optional, for S3-compatible stores (MinIO, etc.)
      keyPrefix: prod/cluster-1

      # Option 1: IRSA (recommended for EKS)
      # User creates the SA externally with eks.amazonaws.com/role-arn annotation
      serviceAccountName: "multigres-backup"

      # Option 2: Static credentials from a Secret
      # (mutually exclusive with serviceAccountName)
      # credentialsSecret: "my-aws-secret"

      # Option 3: EC2 instance metadata (default, no fields needed)
```

#### S3 TLS

Omit `endpoint` for the AWS default, or use a bare `host[:port]` (TLS) or `https://host[:port]` for an S3-compatible service. For a private CA, set `s3.ca.secret` or `s3.ca.configMap` with its `name` and optional `key` (default `ca.crt`). The sidecar uses the configured file and refuses repository operations if it is missing; a missing CA alone does not block the pod’s startup probe. `s3.verifyTLS: false` explicitly disables certificate verification and cannot be combined with `s3.ca`.

#### Repository isolation

New clusters in both Lite and distributed mode receive an S3 `keyPrefix` of `clusters/<cluster UID>` when a prefix is omitted, empty, or contains multiple slashes and nothing else. Set `keyPrefix: "/"` explicitly to restore a legacy backup from the bucket root, including when the original cluster and its PVCs are gone. With the generated prefix, the default table group and shard use `/clusters/<cluster UID>/multigres` within the bucket. Kubernetes assigns a different UID to each cluster object, including a cluster recreated with the same name, so independently created clusters do not share the default repository.

The cluster controller records the allocation in the `multigres.com/default-backup-key-prefix` annotation and writes missing prefixes into the configured backup blocks in the same API update that first adds its cleanup finalizer. This happens before creating child resources or writing topology and also works with the webhook disabled. The annotation is operator-managed; omit it when creating a cluster. Admission prevents changing or removing it after initialization. It keeps the same default available on restarts and when S3 settings or shards are added later. With admission enabled, defaulted fields are also materialized on subsequent updates; without admission, the controller applies that saved default when resolving the configuration.

Backup settings inherit from cluster to database, table group, and shard. Explicit prefixes, including inherited ones, are preserved exactly. If you supply prefixes yourself, use distinct values for independent clusters sharing a bucket; the operator does not check S3 for uniqueness. Filesystem backups are unchanged.

**Existing clusters keep their repository paths.** A cluster that already has the operator's cleanup finalizer is not assigned a default, even if its prefix is empty. Before adding the finalizer, the controller checks for prior cluster status, TableGroups and reusable storage. It considers the names and replica ordinals of the PostgreSQL and managed etcd claims in the resolved configuration. A terminating claim, a claim owned by another MultigresCluster UID, or an unrelated claim with the same cluster label does not select a repository.

**Recreating a cluster with retained storage.** The operator records the generated cluster default on PostgreSQL and managed etcd PVCs. A replacement recovers that default from the claims it will mount. Reapply the original backup settings, including any explicit prefixes, bucket and endpoint. Conflicting recorded allocations stop initialization. The cluster’s `BackupPrefixInitializationFailed` event identifies the affected claims. If reusable claims predate the allocation record and the S3 configuration omits its prefix, supply the original `keyPrefix`. Use `/` only when the original repository was at the bucket root. Existing unprefixed clusters sharing a bucket remain exposed to collisions and require a planned repository migration.

Without a prefix, the repository path depends only on the database layout: `/multigres` for the default table group and shard, or a path under `/tablegroups` for another shard. Two independent clusters using the same bucket, endpoint, and layout can therefore share a repository. A fresh pooler may restore the other cluster's backup and then archive WAL into the same stanza; if no complete backup exists, stanza creation can fail instead.

**Do not change a running cluster's repository path without a migration.** The pooler creates the stanza during bootstrap. Changing `keyPrefix` while retaining PostgreSQL data can leave the new location without a stanza, breaking backups and WAL archiving. Explicit backup-location edits remain possible; automatic defaulting does not migrate existing backups.

### 2. Filesystem

The `filesystem` backend uses one PVC per shard. The pgBackRest sidecar in each database pod mounts the PVC root at `/backups`. `filesystem.path` selects the repository base path: for example, `/backups/lite` uses the `lite` directory on the PVC. No backup PVC is mounted in S3 mode.

> [!WARNING]
> The PVC must support `ReadWriteMany` (RWX) when a shard has poolers in more than one cell or more than one replica. If you do not have shared RWX storage available to every cell, use S3.

RWO block storage such as EBS is suitable only when one pod mounts the repository. It cannot be shared safely across nodes.

```yaml
spec:
  backup:
    type: filesystem
    filesystem:
      path: /backups
      storage:
        size: 10Gi
        class: "nfs-client" # Must support RWX for multi-pod shards
```

## Database pod sidecar

Both Lite and distributed pods run pgBackRest as a native sidecar, before PostgreSQL. The startup probe checks only the sidecar’s control Unix socket. The pooler requests backup and restore over that socket; PostgreSQL’s WAL commands use a separate Unix socket. TCP port 8432 is for inter-pod pgBackRest TLS, not for the sidecar API.

## pgBackRest TLS Certificates

pgBackRest uses TLS for secure inter-node communication between replicas in a shard. The operator supports two modes for certificate provisioning:

### Auto-Generated Certificates (Default)

When no `pgbackrestTLS` configuration is specified, the operator automatically generates and rotates a CA and server certificate per Shard using the built-in `pkg/cert` module. No user action is required.

### User-Provided Certificates (cert-manager)

To use certificates from [cert-manager](https://cert-manager.io/) or any external PKI, provide the Secret name in the backup configuration:

```yaml
spec:
  backup:
    type: filesystem
    filesystem:
      path: /backups
      storage:
        size: 10Gi
    pgbackrestTLS:
      secretName: my-pgbackrest-certs  # Must contain ca.crt, tls.crt, tls.key
```

The referenced Secret must contain three keys: `ca.crt`, `tls.crt`, and `tls.key`. This is directly compatible with cert-manager's default Certificate output:

```yaml
apiVersion: cert-manager.io/v1
kind: Certificate
metadata:
  name: pgbackrest-tls
spec:
  secretName: my-pgbackrest-certs
  commonName: pgbackrest
  usages: [server auth, client auth]
  issuerRef:
    name: my-issuer
    kind: Issuer
```

> [!NOTE]
> The operator internally renames `tls.crt` → `pgbackrest.crt` and `tls.key` → `pgbackrest.key` via projected volumes to match upstream pgBackRest expectations. Users do not need to perform any manual key renaming.
