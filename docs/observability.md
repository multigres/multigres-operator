# Observability

The operator ships with built-in support for **metrics**, **alerting**, **distributed tracing**, and **structured logging**. These features constitute the operator's [Level IV (Deep Insights)](operator-capability-levels.md#level-4-deep-insights) capabilities.

## Metrics

Metrics are served via the standard controller-runtime Prometheus endpoint on `:8443` over HTTPS by default (with authentication and authorization via `--metrics-secure`). To expose an insecure HTTP endpoint for local development, set `--metrics-bind-address=:8080 --metrics-secure=false`.

The operator exposes two classes of metrics:

**Framework Metrics** (provided automatically by controller-runtime):
- `controller_runtime_reconcile_total` — total reconcile count per controller
- `controller_runtime_reconcile_errors_total` — reconcile error rate
- `controller_runtime_reconcile_time_seconds` — reconcile latency histogram
- `workqueue_depth` — work queue backlog

**Operator-Specific Metrics**:

| Metric | Type | Labels | Description |
|:---|:---|:---|:---|
| `multigres_operator_cluster_info` | Gauge | `name`, `namespace`, `phase`, `initialized`, `mode` | Cluster phase tracking (always 1); `mode` is `lite` or `distributed` |
| `multigres_operator_cluster_cells_total` | Gauge | `cluster`, `namespace` | Cell count |
| `multigres_operator_cluster_shards_total` | Gauge | `cluster`, `namespace` | Shard count |
| `multigres_operator_cell_gateway_replicas` | Gauge | `cell`, `namespace`, `state` | Gateway ready/desired replicas |
| `multigres_operator_shard_pool_replicas` | Gauge | `cluster`, `shard`, `pool`, `cell`, `namespace`, `state` | Pool ready/desired replicas |
| `multigres_operator_pool_pods_drifted` | Gauge | `cluster`, `shard`, `pool`, `cell`, `namespace` | Pods with spec-hash mismatch requiring rolling update |
| `multigres_operator_pool_pods_stuck` | Gauge | `cluster`, `shard`, `pool`, `cell`, `namespace` | Pool pods not Ready while a Ready, schedulable node matches their node selector and required node affinity (0 while the zone is down). Keeps its last value if nodes cannot be listed; removed while the shard is deleting or draining |
| `multigres_operator_toposerver_replicas` | Gauge | `name`, `namespace`, `state` | TopoServer ready/desired replicas |
| `multigres_operator_webhook_request_total` | Counter | `operation`, `resource`, `result` | Webhook admission request count |
| `multigres_operator_webhook_request_duration_seconds` | Histogram | `operation`, `resource` | Webhook latency |
| `multigres_operator_last_backup_age_seconds` | Gauge | `cluster`, `shard`, `namespace` | Age of most recent completed backup (seconds) |
| `multigres_operator_drain_operations_total` | Counter | `cluster`, `shard`, `result` | Total graceful pod drain operations |
| `multigres_operator_rolling_update_in_progress` | Gauge | `cluster`, `shard`, `pool`, `cell`, `namespace` | Whether a rolling update is in progress for a pool |
| `multigres_operator_deletion_wait_start_timestamp_seconds` | Gauge | `cluster`, `namespace`, `parent`, `kind`, `name` | Unix start time of a pending child retirement or an active pool-pod drain. The series is removed when the wait ends |

### Stuck graceful deletions

The `MultigresCluster` reports pending deletion waits for its Cells and TableGroups. The TableGroup reports them for its Shards. Each wait starts when the child is marked `PendingDeletion` and ends when it reports `ReadyForDeletion`, the mark is cleared, or Kubernetes deletion begins. After 15 minutes, the parent sets `DeletionBlocked=True` and emits a Warning event. The condition clears when no child remains overdue.

The same gauge tracks in-flight pool-pod drains with a known start time, including during topology outages. To get wait age in seconds for a project, filter by its namespace:

```promql
sort_desc(time() - multigres_operator_deletion_wait_start_timestamp_seconds{namespace="<project-namespace>"})
```

When the drain state machine successfully forces a Pod to `ready-for-deletion` after a five-minute timeout, the operator records a Warning `DrainTimeout` event on the Shard and increments `multigres_operator_drain_operations_total{result="timeout"}` once. The Pod becomes eligible for cleanup.

## Alerts

Pre-configured PrometheusRule alerts are provided in `config/monitoring/prometheus-rules.yaml`. Apply them to a Prometheus Operator installation:

```bash
kubectl apply -f config/monitoring/prometheus-rules.yaml
```

| Alert | Severity | Fires When |
|:---|:---:|:---|
| [`MultigresClusterReconcileErrors`](monitoring/runbooks/MultigresClusterReconcileErrors.md) | warning | Sustained non-zero reconcile error rate (5m) |
| [`MultigresClusterDegraded`](monitoring/runbooks/MultigresClusterDegraded.md) | warning | Cluster phase ≠ "Healthy" for >10m |
| [`MultigresCellGatewayUnavailable`](monitoring/runbooks/MultigresCellGatewayUnavailable.md) | critical | Zero ready gateway replicas in a cell (5m) |
| [`MultigresShardPoolDegraded`](monitoring/runbooks/MultigresShardPoolDegraded.md) | warning | Ready < desired replicas for >10m |
| [`MultigresWebhookErrors`](monitoring/runbooks/MultigresWebhookErrors.md) | warning | Webhook returning errors (5m) |
| [`MultigresReconcileSlow`](monitoring/runbooks/MultigresReconcileSlow.md) | warning | p99 reconcile latency >30s (5m) |
| [`MultigresControllerSaturated`](monitoring/runbooks/MultigresControllerSaturated.md) | warning | Work queue depth >50 for >10m |
| [`MultigresBackupStale`](monitoring/runbooks/MultigresBackupStale.md) | warning | Most recent backup older than 24 hours (30m) |
| [`MultigresRollingUpdateStuck`](monitoring/runbooks/MultigresRollingUpdateStuck.md) | warning | Rolling update in progress for >30m |
| [`MultigresPoolPodsStuck`](monitoring/runbooks/MultigresPoolPodsStuck.md) | warning | Pool pods not Ready for >15m although their zone has Ready nodes that could run them |
| [`MultigresDrainTimeout`](monitoring/runbooks/MultigresDrainTimeout.md) | warning | A pod drain timed out in the last 15m, including the first one |
| [`MultigresDrainStuck`](monitoring/runbooks/MultigresDrainStuck.md) | warning | A pool-pod drain has been in flight for >15m |
| [`MultigresDeletionBlocked`](monitoring/runbooks/MultigresDeletionBlocked.md) | warning | A Cell, TableGroup, or Shard has been pending deletion for >15m |

Each alert links to a dedicated runbook with investigation steps, PromQL queries, and remediation actions.

## Grafana Dashboards

Four Grafana dashboards are included in `config/monitoring/`:

- **Operator Dashboard** (`grafana-dashboard-operator.json`) — reconcile rates, error rates, latencies, queue depth, and webhook performance.
- **Cluster Dashboard** (`grafana-dashboard-cluster.json`) — per-cluster topology (cells, shards), replica health, and phase tracking.
- **Data Plane Dashboard** (`grafana-dashboard-data-plane.json`) — SQL query rate and latency measured by the gateway for multigateway and Lite (Minigres), gateway HTTP and gRPC traffic, multipooler gRPC and connection pools, multiorch recovery, and topology locks. Lite runs queries in-process, so the gRPC transport panels cover distributed clusters only.
- **TopoServers Dashboard** (`grafana-dashboard-toposervers.json`) — member health and etcd metrics for global and local TopoServers. Select a TopoServer to inspect its members. Series legends include the namespace.

Import via the Grafana dashboards ConfigMap (generated by `config/monitoring/kustomization.yaml`):
```bash
kubectl apply -k config/monitoring/
```

The TopoServers dashboard uses the member metrics scraped by the `multigres/etcd-topo` job. The local observability overlay configures this scrape for managed etcd pods across namespaces. For a separate Prometheus installation, use the PodMonitor in `config/deploy-observability/prometheus.yaml` as a reference. Scrape the named `metrics` port (`2381`) over HTTP at `/metrics`, keeping the `namespace`, `pod`, and `toposerver` labels. For external etcd, configure scraping of its members with the same job and labels.

## Local Development

For local development, the observability overlay in `config/deploy-observability/` deploys the OTel Collector, Prometheus (via the Prometheus Operator), Tempo, and Grafana as separate pods. Both dashboards and datasources are pre-provisioned.

```bash
make kind-deploy-observability
make kind-portforward
```

This deploys the operator with tracing enabled and opens port-forwards to:

| Service | URL |
| :--- | :--- |
| Grafana | [http://localhost:3000](http://localhost:3000) |
| Prometheus | [http://localhost:9090](http://localhost:9090) |
| Tempo | [http://localhost:3200](http://localhost:3200) |

**Metrics collection:** The operator and data-plane components use different metric collection models:

| Component | Metric Model | How it works |
| :--- | :--- | :--- |
| **Operator** | **Pull** (Prometheus scrape) | Prometheus scrapes the operator's `/metrics` endpoint via controller-runtime's built-in Prometheus integration |
| **Data plane runtimes** (`multigateway`, `multiorch`, `multipooler`, `pgctld`) | **Push** (OTLP) | Multigres binaries push metrics via OpenTelemetry to the configured OTLP endpoint |
| **Postgres engine metrics** (`postgres_exporter` sidecar on shard pool pods) | **Pull** (Prometheus scrape) | Prometheus scrapes the `metrics` port on shard-pool headless Services via ServiceMonitor |
| **TopoServer etcd members** | **Pull** (Prometheus scrape) | Prometheus scrapes the `metrics` port on each managed etcd pod via PodMonitor |

Data-plane pods inherit OTel settings from `spec.observability` or, when a
field is empty, from the operator's own `OTEL_*` environment. For metrics, set
`metricsExporter: otlp` and either the generic `otlpEndpoint` or the
metrics-specific `otlpMetricsEndpoint`.

```yaml
observability:
  otlpMetricsEndpoint: "http://vmagent.monitoring.svc:4318/v1/metrics"
  otlpProtocol: "http/protobuf"
  metricsExporter: "otlp"
  metricExportInterval: "30000"
  metricsTemporality: "cumulative"
  histogramAggregation: "base2_exponential_bucket_histogram"
```

The operator also injects `OTEL_RESOURCE_ATTRIBUTES` into Multigres runtime
containers so exported metrics carry `multigres.project`, `multigres.cluster`,
and `multigres.component`. The project value comes from the
`multigres.com/project-ref` annotation and falls back to the cluster name.
These attributes are merged with any existing `OTEL_RESOURCE_ATTRIBUTES`
configured on the operator.

## Distributed Tracing

The operator supports **OpenTelemetry distributed tracing** via OTLP. Tracing is **disabled by default** and incurs zero overhead when off.

**Enabling tracing:** Set a single environment variable on the operator Deployment:

```yaml
env:
  - name: OTEL_EXPORTER_OTLP_ENDPOINT
    value: "http://otel-collector.monitoring.svc:4318"  # OTel Collector or Tempo
```

The endpoint must speak **OTLP** (HTTP or gRPC) — this can be an OpenTelemetry Collector, Grafana Tempo, Jaeger, or any compatible backend.

**What gets traced:**
- Every controller reconciliation (MultigresCluster, Cell, Shard, TableGroup, TopoServer)
- Sub-operations within a reconcile (ReconcileCells, UpdateStatus, PopulateDefaults, etc.)
- Webhook admission handling (defaulting and validation)
- Webhook-to-reconcile trace propagation: the defaulter webhook injects a trace context into cluster annotations so the first reconciliation appears as a child span of the webhook trace

**Additional OTel configuration:** The operator respects all standard [OTel environment variables](https://opentelemetry.io/docs/specs/otel/configuration/sdk-environment-variables/) including `OTEL_TRACES_SAMPLER`, `OTEL_EXPORTER_OTLP_INSECURE`, and `OTEL_SERVICE_NAME`.

**Custom sampler configuration:** When `spec.observability.samplingConfigRef` references a ConfigMap, the operator propagates `OTEL_TRACES_SAMPLER_CONFIG` to all data-plane containers (pool pods, multigateway, multiadmin, multiorch) and mounts the ConfigMap as a volume. This is required when using custom samplers like `multigres_custom` that read configuration from a file. Without `samplingConfigRef`, the sampler defaults to the standard OTel environment variable behavior.

## Structured Logging

The operator uses structured JSON logging (`zap` via controller-runtime). When tracing is enabled, every log line within a traced operation automatically includes `trace_id` and `span_id` fields, enabling **log-trace correlation** — click a log line in Grafana Loki to jump directly to the associated trace.

### Runtime Log Shipping References

The operator does not deploy a log collector for you, but it now provides the
metadata needed for backend-agnostic runtime log shipping. Reference examples:

- [Vector DaemonSet Example](observability/vector-daemonset.yaml)
- [Log Collector RBAC Example](observability/log-collector-rbac.yaml)
- [Runtime Log Schema](observability/log-schema.md)

**Log level configuration:** The operator accepts standard controller-runtime zap flags on its command line:

| Flag | Default | Description |
| :--- | :--- | :--- |
| `--zap-devel` | `true` | Development mode preset (see table below) |
| `--zap-log-level` | depends on mode | Log verbosity: `debug`, `info`, `error`, or an integer (0=debug, 1=info, 2=error) |
| `--zap-encoder` | depends on mode | Log format: `console` or `json` |
| `--zap-stacktrace-level` | depends on mode | Minimum level that triggers stacktraces |

`--zap-devel` is a **mode** that sets multiple defaults at once. `--zap-log-level` overrides the mode's default level when specified explicitly:

| Setting | `--zap-devel=true` (default) | `--zap-devel=false` (production) |
| :--- | :--- | :--- |
| Default log level | `debug` | `info` |
| Encoder | `console` (human-readable) | `json` |
| Stacktraces from | `warn` | `error` |

To change the log level in a deployed operator, add `args` to the manager container:

```yaml
spec:
  template:
    spec:
      containers:
        - name: manager
          args:
            - --zap-devel=false       # Production mode (JSON, info level default)
            - --zap-log-level=info    # Explicit level (overrides mode default)
```

> [!NOTE]
> The default build ships with `Development: true`, which sets the default level to `debug` and uses the human-readable console encoder. For production deployments, set `--zap-devel=false` to switch to JSON encoding and `info`-level logging.

For a hands-on tutorial of the full observability stack, see the [Observability Demo](../demo/observability/demo.md).
