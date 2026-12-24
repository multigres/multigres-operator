# Muligres Operator Samples

This directory contains various sample configurations to help you understand how to deploy and configure the Multigres Operator.

| File | Description |
| :--- | :--- |
| `postgres-password-secret.yaml` | Example Secret referenced by the cluster samples for the Postgres superuser password. |
| `postgres-init-secrets.yaml` | Optional Secret referenced by `spec.postgresInitSecretsRef` carrying day-0 role passwords and per-database settings applied by pgctld during initdb. |
| `minimal.yaml` | The simplest possible cluster. Relies entirely on system defaults. |
| `templated-cluster.yaml` | Demonstrates how to use reusable `Templates` for configuration. |
| `overrides.yaml` | Advanced usage showing how to patch/override specific fields on top of templates. |
| `templates/` | A directory containing recommended `CoreTemplate`, `CellTemplate`, and `ShardTemplate` specs as individual files. |
| `default-templates/` | A directory containing individual default files (`cell.yaml`, `core.yaml`, `shard.yaml`). |
| `external-etcd.yaml` | Demonstrates connecting to an existing external Etcd cluster instead of deploying one. |
| `postgres-proxy.yaml` | Configures PostgreSQL TLS offload for a trusted PROXY v2 peer. See [PostgreSQL proxy connections](../../docs/external-gateway.md#postgresql-proxy-connections). |
| `no-templates.yaml` | A verbose example where all configuration is defined inline (no templates used). |
| `topology.yaml` | Multi-cell deployment with region/zone topology, cell-specific overrides, and topology-aware scheduling. |

Before applying any cluster sample, create the Postgres superuser password Secret:
`kubectl apply -f config/samples/postgres-password-secret.yaml`

---

## 1. Minimal Cluster (`minimal.yaml`)
This sample demonstrates the **Operator Hardcoded Defaults**. You only need to define the physical topology (Cells). The operator fills in the rest.

**Input:**
```yaml
apiVersion: multigres.com/v1alpha1
kind: MultigresCluster
metadata:
  name: minimal-cluster
spec:
  postgresPasswordSecretRef:
    name: multigres-admin-password
    key: password
  # Optional day-0 settings for fresh data directories.
  # See postgres-init-secrets.yaml and docs/postgresql-initialization.md.
  # postgresInitSecretsRef:
  #   name: multigres-init-secrets
  #   key: init-secrets.json
  cells:
    - name: "zone-a"
      zoneId: "use1-az1"
```

**What happens:**
The operator's Webhook and Controller inject standard defaults for all missing components:
1.  **GlobalTopoServer**: Created with 3 replicas (etcd).
2.  **MultiAdmin**: Created with 1 replica.
3.  **Database**: A `postgres` database is created.
4.  **TableGroup**: A `default` tablegroup is created.
5.  **Shard**: A default shard `0-inf` is created.
6.  **Pools**: A default read-write pool is created in `zone-a`.

---

## 2. Templated Cluster (`templated-cluster.yaml`)
This sample demonstrates the **Template System**. Instead of defining specs inline, you point to reusable templates.

**Prerequisite:** Apply the templates first: `kubectl apply -f config/samples/templates/`

**Input:**
```yaml
spec:
  templateDefaults:
    coreTemplate: "standard-core"    # Defines GlobalTopoServer & MultiAdmin
    cellTemplate: "standard-cell"    # Defines MultiGateway & LocalTopoServer
    shardTemplate: "standard-shard"  # Defines MultiOrch & Pools
  cells:
    - name: "az1"
      zoneId: "use1-az1" # Inherits 'standard-cell' config
    - name: "az2"
      zoneId: "use1-az2" # Inherits 'standard-cell' config
```

**What happens:**
Every cell and shard created by this cluster will inherit the configuration defined in the referenced templates. This allows you to manage configuration centrally.

---

## 3. Advanced Overrides (`overrides.yaml`)
This sample shows the interactions between **Templates** and **Overrides**. You can use a template as a base and then patch specific fields for a particular Cell or Shard.

**Input Snippet:**
```yaml
spec:
  cells:
    - name: "zone-a"
      overrides:
        multigateway:
           replicas: 3 # <--- Overrides the template's default (e.g. 2)
```

**Resulting Child Resource (Cell):**
The operator creates a `Cell` resource where the specific field is updated, but other fields (like resources, affinities) are kept from the template.

```yaml
apiVersion: multigres.com/v1alpha1
kind: Cell
metadata:
  name: overrides-cluster-zone-a
spec:
  multigateway:
    replicas: 3      # <--- The override is applied
    resources: ...   # <--- Preserved from standard-cell template
```

**Shard Overrides:**
You can also override specific pools within a shard.

```yaml
shards:
  - name: "0"
    overrides:
      pools:
        "main-app":
           storage:
             size: "200Gi" # Override storage for this specific pool
```

---

## 4. Overlay & Defaults Hierarchy

The operator resolves configuration using a 4-level precedence chain:

1.  **Inline Spec / Overrides**: Highest priority. Defined directly on the component.
2.  **Cluster Template Defaults**: Defined in `spec.templateDefaults`.
3.  **Namespace Defaults**: A template named `default` in the same namespace.
4.  **System Defaults**: Hardcoded values (fallback).

This allows you to set "sane defaults" at the Namespace level (Level 3), override them for a specific Cluster (Level 2), and tweak them for a specific Cell/Shard (Level 1).

---

## 5. Pool Replica Requirements

Pools default to `replicasPerCell: 1`, except a pool that spans a single cell defaults to `replicasPerCell: 2` so it meets the default `AT_LEAST_2` durability policy (which needs 2 total poolers) and can elect a primary. `MULTI_CELL_AT_LEAST_2` requires poolers in 2 cells. For high availability, use at least 3 total poolers so the policy remains achievable while one pooler is unavailable.

---

## 6. Gateway Failover Buffering

Multigateway can buffer client requests during planned failovers instead of surfacing errors. The operator enables this by default (`--buffer-enabled=true`); tune or disable it per cell via the `buffer` block next to the other gateway fields (see `no-templates.yaml`):

```yaml
cells:
  - name: "z1"
    spec:
      multigateway:
        replicas: 2
        buffer:
          enabled: true              # operator default; set false to opt out
          window: 20s                # per-request cap (binary default 10s)
          maxFailoverDuration: 20s   # session cap, must be >= window (binary default 20s)
          # minTimeBetweenFailovers: 1m
          # size: 1000
          # drainConcurrency: 1
```

Fields left out emit no flag, so the multigateway binary's own defaults apply. Sizing guidance: gateways typically perceive a planned failover for ~8-9s (consensus plus topology propagation) with a longer tail, so the binary's 10s default window can still fail a request or two per failover; 20s masked all planned failovers in our testing.

---

## 7. Gateway Cluster Views

Multigateway can serve two read-only views, `multigres.multigateways` and `multigres.multipoolers`, that let any client inspect cluster topology with plain SQL. They are off by default and the flag is passed to the gateway only when enabled, so clusters that do not opt in keep their current args; opt in per cell via the `clusterViews` block next to `buffer` (see `no-templates.yaml`):

```yaml
cells:
  - name: "z1"
    spec:
      multigateway:
        clusterViews:
          enabled: true              # operator default is false
```

The views are visible to PUBLIC and must be schema-qualified (`select * from multigres.multigateways;`). With the flag off, those names pass through to PostgreSQL unchanged and fail with "relation does not exist". Enabling requires a gateway image with multigres commit `25080e2d` or later; older binaries reject the flag at startup.

In Lite mode, the same setting on the sole cell configures Minigres, including values inherited from a CellTemplate. Changing it replaces the Lite pod and retains its data PVC. The multipooler image must contain a Minigres binary that supports cluster views.

---

## 8. Dynamic Tablegroups

`CREATE TABLEGROUP`, run through a gateway, records intent in Multigres's sharding catalog; the operator provisions the tablegroup's shards to match. It is off unless the cluster opts in with an annotation (no CRD change is involved):

```yaml
metadata:
  annotations:
    multigres.com/dynamic-tablegroups: "true"
```

With it, every 10 seconds the operator reads each database's desired tablegroups from multiadmin (`GET /api/v1/databases/{db}/tablegroups`) and reconciles the cluster only when the catalog lists something its TableGroups do not yet show; a converged cluster is not touched. For each tablegroup listed as creating or active it first writes a provision claim for the catalog id in the global topology (`databases/{db}/TableGroupClaims/{id}`), reads the list again, and only if the tablegroup is still creating or active creates a TableGroup labelled `multigres.com/dynamic-tablegroup` and annotated `multigres.com/tablegroup-id`, shaped from the database's default tablegroup: every shard copies the default shard's resolved spec (cells, pools, storage, backup), and poolers get `--tablegroup-id`. The waiting `CREATE TABLEGROUP` returns once every shard has a serving primary. A failed read provisions nothing new and removes nothing. Names the spec also declares are left to the spec and reported in the `DynamicTableGroupConflict` condition; `DynamicTableGroups` reports what is provisioned.

```sql
SET statement_timeout = 0;  -- the gateway default (30s) is shorter than provisioning
CREATE TABLEGROUP commerce SHARDS ('0-80', '80-inf');
```

`DROP TABLEGROUP` moves the tablegroup to dropping in the catalog (as does a creation that fails or is cancelled). For a tablegroup listed as dropping, the operator drains and deletes its TableGroup and Shards through the same path as a tablegroup removed from the spec; each Shard's deletion, once its pods are gone, deletes from topology the pooler records carrying the catalog id. Once no TableGroup or Shard carries the id, the operator releases its claim, and the catalog then completes the drop, deletes each shard's initialization claim and frees the name. Such a Shard waits for its pods to be gone from Kubernetes for as long as that takes: unlike other Shard deletions it does not give up on a pod stuck Terminating after 60 seconds, because the drop would then complete with a pooler possibly still running. The Shard reports a `StuckTerminating` event and the drop stays pending until the pod is gone, for example force-deleted once its node is known to be down. PVCs, filesystem backup volumes included, follow their deletion policy; backups in object storage are left in place.

```sql
DROP TABLEGROUP commerce;
```

Otherwise the operator never removes a provisioned dynamic tablegroup while its database is in the spec, including one the catalog no longer lists, and never applies a spec-declared tablegroup over one (the `DynamicTableGroupConflict` condition reports the name whether or not the catalog is being read). Removing the database from the spec drains and deletes its dynamic tablegroups along with its declared ones. At most 20 dynamic tablegroups are provisioned per database, the same limit as `spec.databases[].tableGroups`; entries past it, in catalog id order, are reported in the condition and not provisioned. Volumes of a dynamic tablegroup's shards carry the catalog id in their names, so a tablegroup recreated under a dropped one's name never binds the earlier volumes. TableGroups and Shards cannot be deleted by hand (the admission webhook rejects it); drop the tablegroup instead. Deleting the cluster, or removing the database from the spec, while a tablegroup is provisioned leaves its claim in the topology; with an external topology, the operator releases it whenever a catalog lists that id as dropping. With `spec.networkPolicy.enabled`, list the operator's namespace in `allowedIngressNamespaces`: the operator reads multiadmin directly, and the policy admits only the cluster's namespace and the listed ones. Removing the annotation stops reading the catalog, so drops issued while it is off stay pending, and leaves provisioned tablegroups in place; they keep following cluster-level configuration (images, credentials, TLS, backup, topology) like spec-declared tablegroups. Lite clusters ignore the annotation. Images must include the multigres tablegroup operations (pooler `--tablegroup-id`).

The opt-in also runs the cluster's gateways with `--enable-tablegroup-ddl=true`, so `CREATE TABLEGROUP` and `DROP TABLEGROUP` execute instead of being rejected as not supported. The flag is emitted only for opted-in clusters; others keep their current gateway args. Adding or removing the annotation changes the gateway args and so rolls the gateways. The gateway image must include multigres commit `dda2860b` or later (the default image does), or the gateway rejects the flag at startup.

Rolling the operator back to a release without dynamic tablegroups is destructive for an opted-in cluster: the older build computes the wanted TableGroups from the spec alone and drains and deletes every dynamic one, with its Shards and PVCs per their deletion policy, while the catalog still lists them. Re-upgrading provisions them again from empty. Remove the annotation and let the catalog be emptied before rolling back.

### Foreign tablegroups (served by an external PostgreSQL)

`CREATE FOREIGN TABLEGROUP name CONNECTION conn` creates a foreign tablegroup: its one shard, `0-inf`, is served by the external PostgreSQL a connection in the catalog names, instead of by PostgreSQL the operator runs. The catalog lists the connection as the tablegroup's `connection`, and the operator provisions one TableGroup with that one Shard, both annotated `multigres.com/foreign-tablegroup: "true"`. The operator only needs to know that the tablegroup is foreign; it never uses the connection itself. That Shard runs a single multipooler pod and nothing else: no PostgreSQL or pgctld, volumes, backups, exporter or orchestrator. The pooler is started with the tablegroup's catalog id (`--tablegroup-id`) and asks the database's default primary for the connection, over TLS when the cluster's poolers serve TLS; it does not serve HTTP until the default primary answers, so the pod's startup probe allows it ten minutes. The connection must name the cluster's database (the Shard's `databaseName`): the pooler refuses to start otherwise, and the pod crash-loops and the Shard reports `Degraded`. A Shard that has the annotation but no catalog id gets no pod, and reports `Degraded` with the reason. Once running, the pooler serves the external database only while it is reachable, writable and the right database; otherwise it reports itself `DISABLED` and stays the shard's primary. The pod's readiness and liveness do not depend on the external database, so an outage there neither restarts the pod nor starts another.

The pooler runs in the first cell of the default tablegroup's shard: the first entry in the `cells` list of its first pool (pools taken in name order), and stays there for the life of the tablegroup. It gets no connection pool flags, as a managed pooler does not: it sizes its pool from the external server's `max_connections` less the reserved connections when it opens; if the database cannot be queried then, it uses its default of 100 and logs a warning. The operator runs one pooler per foreign tablegroup, never two at once: a change to the pod replaces it, and the replacement is created only once the old pod is gone, so a rollout is a short outage rather than an overlap. It does not know where a connection points, so two foreign tablegroups whose connections name the same database get a pooler each, and each pooler sizes its pool from that server's `max_connections`: together they can exceed it.

A TableGroup keeps the kind it was provisioned as. An operator built from main before foreign tablegroups, such as an earlier `current` pre-release, provisions a tablegroup created with `CREATE FOREIGN TABLEGROUP` with its own PostgreSQL. After a rollback to such a build, it applies a foreign TableGroup again in that shape. No versioned release is affected, because none provisions dynamic tablegroups. Such a TableGroup stays managed after upgrading, and its poolers do not serve the external database. A pooler with no topology record learns from the catalog that the tablegroup is foreign and refuses the flags of the PostgreSQL the operator runs, so the pod crash-loops. The operator does not convert the TableGroup, because that would delete its PostgreSQL. It sets the `DynamicTableGroups` condition to `False` with a message that names the tablegroup, and keeps syncing the others. A foreign TableGroup the catalog lists without a connection is reported the same way. It means the multiadmin predates foreign tablegroups, and that multiadmin would also list a new foreign tablegroup as managed, so it would be provisioned with its own PostgreSQL.

---

## 9. Scenarios & Gotchas

### Scenario A: Namespace Defaults (The "Happy Path")

If you create your **Default Templates** *before* deploying a minimal cluster, the cluster will automatically pick them up.

1.  **Create Secret**: `kubectl apply -f config/samples/postgres-password-secret.yaml`
2.  **Create Templates**: `kubectl apply -f config/samples/default-templates`
3.  **Create Cluster**: `kubectl apply -f config/samples/minimal.yaml`

**Result**:
The Operator validates the cluster. It sees you have no inline spec, but it finds the templates named `default` in the namespace. It links them automatically.

```yaml
spec:
  templateDefaults:
    cellTemplate: default
    coreTemplate: default
    shardTemplate: default
```

The cluster is now "bound" to your templates. If you update the `default` CoreTemplate, the cluster will roll out the changes (unless you have specific inline overrides).

### Scenario B: The "Persistence" Gotcha (Cluster First)

If you create a **Minimal Cluster** *before* the templates exist, the operator is forced to inject **Operator Defaults** directly into the inline `spec`. This creates a permanent divergence.

1.  **Create Secret**: `kubectl apply -f config/samples/postgres-password-secret.yaml`
2.  **Create Cluster**: `kubectl apply -f config/samples/minimal.yaml`
    *   *Result*: The webhook sees no templates. It injects operator defaults (e.g., GlobalTopoServer replicas: 3) directly into `spec.globalTopoServer`.
3.  **Create Templates**: `kubectl apply -f config/samples/default-templates`
    *   (Assume these templates define replicas: 5)
4.  **Re-Apply Cluster**: `kubectl apply -f config/samples/minimal.yaml`

**Result**:
The webhook detects the new templates and updates `spec.templateDefaults` to point to them. **HOWEVER**, the cluster **does not** switch to 5 replicas.

**Why?**
The **Inline Spec** (Level 1) always takes precedence.
*   In Step 1, we saved `replicas: 3` into the cluster's manifest.
*   In Step 3, we linked the template (`replicas: 5`), but the `replicas: 3` is still present in the inline spec.
*   Therefore, `replicas: 3` wins.

**Fix**:
To "re-bind" the cluster to the template, you must manually clear the inline fields that you want to inherit.
