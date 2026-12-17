# Integrate Hybrid Admission Control for Cluster Validation and Defaulting

**State:** Draft
**Tags:** [validation, mutation, webhook, cel, security, data-handler]


## Summary

This proposal outlines a hybrid, four-tiered admission control strategy for the Multigres operator. It combines:

1. **Basic CRD Schema** (OpenAPI v3)
2. **CRD-Embedded CEL** (`XValidation`)
3. **`ValidatingAdmissionPolicy` (CEL)** resources
4. A **Validating and Mutating Webhook Server**

This layered approach uses the most efficient tool for each task, from basic field validation to complex, stateful checks and mutation, while solving the "invisible defaults" problem.

---

## Motivation

### Motivation 1: The "Invisible Defaults" Problem

A review of classic operators like `vitess-operator` highlights a major user-facing weakness: applying complex defaults *in-memory* during reconciliation.

* **The "Classic" Problem:** The `vitess-operator` avoids webhooks entirely. It uses simple OpenAPI v3 CRD defaults (Level 1) for static values but applies all complex, dynamic defaults (like images and resource requests) via Go code *after* fetching the object (Level 2).
* **The User-Facing Confusion:** Because these Level 2 defaults are not persisted back to `etcd`, a user running `kubectl get` on a CR sees a spec that does **not** match the functional state the operator is enforcing.

**Our Approach: Visible Defaults with Invisible Fallback**
While relying *solely* on invisible defaults is unacceptable for the production user experience, the operator must not strictly depend on the webhook for basic functionality. In development scenarios (e.g., local testing) or failure modes where the webhook is disabled, the operator must still function.

Therefore, we will implement a **Shared Resolver Pattern**:
1.  **Primary Path (Webhook):** The Mutating Webhook uses the resolver to calculate and persist defaults to `etcd`. This solves the "Invisible Defaults" problem for users.
2.  **Fallback Path (Reconciler):** The Controller uses the *exact same* resolver logic to apply defaults in-memory. This ensures the system functions correctly even if the webhook is bypassed, albeit with "invisible" defaults in that specific scenario.

### Motivation 2: The Need for Powerful, Multi-Layered Validation

Our API design (Design 6) requires validation logic that is too complex for a single tool.

* **Simple Cross-Field Logic:** We need to enforce rules like mutual exclusion (e.g., "you can't set both `etcd` and `templateRef` on `GlobalTopoServer`"). This is best handled *inside* the CRD.
* **Context-Aware Logic:** We need to enforce the **Read-Only Child Resource** pattern. Users must be prevented from manually editing `Cell`, `TableGroup`, `Shard`, or `TopoServer` resources, as these are owned by the `MultigresCluster`. This requires checking `request.userInfo` (Level 3).
* **Stateful Logic:** We need to enforce rules that query *other objects*. This includes protecting a `CoreTemplate`, `CellTemplate`, or `ShardTemplate` from deletion if a `MultigresCluster` is using it, or checking if these templates exist on `MultigresCluster` creation. This logic can *only* be performed by a webhook.

---

## Goals

* **Implement a Shared `resolver` Package:** Create a centralized logic package that implements the **4-Level Override Chain**. This package must be usable by:
    * **The Webhook:** To persist defaults to `etcd` (Primary User Experience).
    * **The Controller:** To apply defaults in-memory if the webhook is disabled (Dev/Test/Fallback).
* Implement a **mutating webhook** that utilizes the `resolver` to strictly enforce visible defaults for `GlobalTopoServer`, `MultiAdmin`, `Cells`, and `Shards` in the `MultigresCluster` spec.
* Implement a **stateful validating webhook** for rules that require cluster-awareness (querying other objects), such as:
    * Preventing the deletion of a `CoreTemplate`, `CellTemplate`, or `ShardTemplate` that is in use by any `MultigresCluster`.
    * Validating that referenced templates exist upon `MultigresCluster` creation or update.
* Utilize **CRD-Embedded CEL (`XValidation`)** for all advanced *stateless, object-only* validation (e.g., mutual exclusion, name length limits).
* Utilize **`ValidatingAdmissionPolicy` (CEL)** for *stateless, context-aware* validation that needs access to `request.userInfo` (specifically to enforce read-only child resources).
* **Backward Compatibility Strategy (K8s < 1.30):** Implement critical "Level 3" validation logic (like Read-Only Child Resources) inside the **validating webhook** as a fallback. This allows the operator to support older Kubernetes versions while paving the way for `ValidatingAdmissionPolicy` as the future standard.
* Provide clear, actionable error messages at admission time.
* Support multiple certificate management strategies (cert-manager and self-contained).

---

## Non-Goals

* Using the webhook server for *any* validation that can be handled by CRD-Embedded CEL or a `ValidatingAdmissionPolicy`. The webhook is the most expensive layer and must be reserved for logic that truly requires it.
* **Creating Child Resources:** The webhook resolves configuration (defaults) but does *not* create the child `Cell` or `Shard` CRs. That remains the responsibility of the Reconciler.

---

## Proposal: A Hybrid 4-Tier Admission Control Strategy

We will implement a four-tiered admission control system, where each request passes through these gates in order.

### Level 1: CRD OpenAPI Schema (Stateless, Basic)

This is the baseline, built into all our CRDs. It is the fastest check, enforced by the API server before any other logic.

* **Use Case:** Enforcing data types (string, int, object), `required` fields, and simple constraints.
* **Implementation:** `kubebuilder` validation markers (e.g., `// +kubebuilder:validation:Minimum=1`, `// +kubebuilder:validation:MaxLength=63`, `// +kubebuilder:validation:Enum=zone;region`).

### Level 2: CRD-Embedded CEL (Stateless, Advanced)

This logic is embedded directly into the CRD's OpenAPI v3.1 schema and is enforced by the API server. It can perform any validation that *only* requires access to the `object` (the new object state, as `self`).

* **Use Case:** Complex cross-field validation, mutual exclusion, and business logic.
* **Implementation:** `// +kubebuilder:validation:XValidation` markers in the Go type definitions.
* **Real Examples (Updated for Design 6):**
* **Mutual Exclusion (`GlobalTopoServer`):** Ensure a user provides only one configuration source.
`rule="!((has(self.etcd) && has(self.external)) || (has(self.etcd) && has(self.templateRef)) || (has(self.external) && has(self.templateRef)))", message="You can specify only one of: etcd, external, or templateRef."`
* **Conditional Requirement (`MultigresCluster`):** Ensure `overrides` can only be set if `templateRef` (or specific component template field) is also set.
* **Business Logic (`MultigresCluster`):** Ensure name lengths allow for generated child names.
`rule="size(self.metadata.name) + size(self.spec.databases[].name) < 50", message="Combined length of Cluster and Database names must be less than 50 characters."`
* **Required Sub-Field (`ShardTemplate`):** Ensure pools include storage requests.
`rule="!has(self.pools) || self.pools.all(k, p, has(p.storage))", message="All pools must define storage configuration."`
* **v1alpha1 Constraints (`MultigresCluster`):** Enforce temporary system limits.
`rule="self.all(db, db.name == 'postgres' && db.default == true)", message="in v1alpha1, only the single system database named 'postgres' is supported"`
* **Mandatory Default (`TableGroup`):** Ensure routing validity.
`rule="self.filter(x, has(x.default) && x.default).size() == 1", message="every database must have exactly one tablegroup marked as default"`
* **Default TableGroup Only (`TableGroup`):** Only the default tablegroup can be declared in the spec. Other tablegroups come from the sharding catalog (`CREATE TABLEGROUP` on a cluster annotated `multigres.com/dynamic-tablegroups: "true"`), since the gateway routes every statement to the default tablegroup and tables can only be placed in catalog tablegroups. An existing cluster that declares another tablegroup is kept by CRD validation ratcheting only while that list is unchanged.
`rule="self.all(tg, tg.name == 'default')", message="only the default tablegroup can be declared in spec; create other tablegroups with CREATE TABLEGROUP on a cluster with the multigres.com/dynamic-tablegroups annotation"`
* **External Gateway Annotation Guard (`ExternalGatewayConfig`):** Reject annotations that use the `multigres.com/` prefix.
`rule="!has(self.annotations) || self.annotations.all(k, !k.startsWith('multigres.com/'))", message="annotations must not use multigres.com/ prefix (reserved for operator)"`
* **External Admin Web Annotation Guard (`ExternalAdminWebConfig`):** Same rule as the gateway — reject annotations that use the `multigres.com/` prefix.
`rule="!has(self.annotations) || self.annotations.all(k, !k.startsWith('multigres.com/'))", message="annotations must not use multigres.com/ prefix (reserved for operator)"`
* **IPAddress Type Validation:** The `IPAddress` type validates IPv4/IPv6 addresses via kubebuilder pattern markers (Level 1). The resolver (Level 4) performs additional semantic validation when `externalGateway.enabled` or `externalAdminWeb.enabled` is true: it warns if no `externalIPs` are specified.
* **InitdbArgs:** The `InitdbArgs` type is validated at Level 1 via `MaxLength=512`. It has no CRD default — when unset, the `POSTGRES_INITDB_ARGS` env var is simply omitted from the pgctld container. The field participates in the standard shard override chain (inline > template > cluster-default > namespace-default).



### Level 3: `ValidatingAdmissionPolicy` (CEL) (Stateless, Context-Aware)

This uses separate, cluster-level resources to apply validation. These policies are also executed by the API server but can access additional request context that CRD-Embedded CEL (Level 2) cannot.

* **Use Case 1: Accessing `request.userInfo`:** **Enforcing Read-Only Child Resources.**
The `MultigresCluster` is the single source of truth. The child resources (`Cell`, `TableGroup`, `Shard`, `TopoServer`) reflect realized state and should not be edited by users.
* **Use Case 2: Accessing `oldObject`:** Enforcing safe updates, like preventing storage shrinking.
* **Implementation:** `ValidatingAdmissionPolicy` and `ValidatingAdmissionPolicyBinding` manifests shipped with the operator.

**Version Compatibility & Fallback Strategy**
Since `ValidatingAdmissionPolicy` is only stable (GA) in **Kubernetes v1.30+**, we cannot rely on it exclusively if we wish to support older clusters (e.g., v1.28, v1.29).

* **Strategy:** We will implement the "Read-Only Child" checks **redundantly** in the Validating Webhook (Level 4).
* **Logic:** The Webhook checks will mirror the CEL policy logic.
* **Outcome:** On K8s v1.30+, the API server rejects the request cheaply (Level 3). On older versions, the Webhook catches it (Level 4). This ensures safety across all versions.

### Level 4: Webhook Server (Stateful & Mutating)

This is the final and most powerful layer: an HTTP server run by our operator. It is the only layer that can **mutate objects** and **query other objects** during admission.

* **Use Case 1: Mutation (The 4-Level Override Chain).**
* **Goal:** Solve the "invisible defaults" problem and resolve the complex override logic defined in Design (6).
* **Logic:** On `MultigresCluster` `CREATE` or `UPDATE`, the webhook will apply defaults:
1. **System Catalog Injection:** If `spec.databases` is empty, inject the mandatory `postgres` database. If any database lacks a `tableGroups` list, inject the `default` tablegroup.
2. **Static Defaults:** Materialize `TopologyPruning` (enabled), `PVCDeletionPolicy` (Delete/Delete), `Backup` (filesystem /backups), and `DurabilityPolicy` ("AT_LEAST_2") if not set.
3. **Override Chain:** Apply defaults for `GlobalTopoServer`, `MultiAdmin`, `Cells`, and `Shards` following this priority:
    * **Inline Spec:** Use if present.
    * **Explicit Template:** If `templateRef` (or `cellTemplate`/`shardTemplate`) is set, load that template.
3. **Cluster Default:** If `spec.templateDefaults.core/cell/shardTemplate` is set, load that template.
4. **Namespace Default:** Look for a template named "default" in the namespace.
5. **Operator Default:** Apply hardcoded values.




* **Use Case 2: Stateful Validation (Referential Integrity).**
* **Goal:** Enforce rules that require querying the API server.
* **Logic:**
1. On `CoreTemplate`/`CellTemplate`/`ShardTemplate` `DELETE`: **`List`** all `MultigresCluster`s. If any cluster references this template, **reject** the deletion.
2. On `MultigresCluster` `CREATE` or `UPDATE`: **`Get`** every referenced `CoreTemplate`, `CellTemplate`, and `ShardTemplate` to ensure they exist.





---

## Design Details

### 1. Admission Control Layer Manifests

We will ship manifests for Layers 3 and 4. Layers 1 and 2 are built into the CRD itself (generated from the `+kubebuilder` comments in the Go types).

#### `ValidatingAdmissionPolicy` Manifests (Layer 3)

**Example 1: Read-Only Child Resources (Uses `request.userInfo`)**

```yaml
apiVersion: admission.k8s.io/v1
kind: ValidatingAdmissionPolicy
metadata:
  name: "multigres-readonly-child-resources"
spec:
  failurePolicy: Fail
  matchConstraints:
    resourceRules:
    - apiGroups:   ["multigres.com"]
      apiVersions: ["v1alpha1"]
      operations:  ["CREATE", "UPDATE", "DELETE"]
      resources:   ["cells", "tablegroups", "shards", "toposervers"]
  validations:
    - expression: "request.userInfo.username == 'system:serviceaccount:multigres-system:multigres-operator'"
      message: "This resource is managed by the Multigres operator and cannot be modified manually. Edit the MultigresCluster CR instead"

```

**Example 2: Safe Updates on Parent Resource (Uses `oldObject.status`)**

```yaml
apiVersion: admission.k8s.io/v1
kind: ValidatingAdmissionPolicy
metadata:
  name: "multigres-cluster-safe-updates"
spec:
  failurePolicy: Fail
  matchConstraints:
    resourceRules:
    - apiGroups:   ["multigres.com"]
      apiVersions: ["v1alpha1"]
      operations:  ["UPDATE"]
      resources:   ["multigresclusters"]
  validations:
    # Example: Prevent Storage Shrinking
    - expression: "!has(object.spec.globalTopoServer.etcd) || object.spec.globalTopoServer.etcd.storage.size >= oldObject.spec.globalTopoServer.etcd.storage.size"
      message: "storage size cannot be decreased."

```

#### 1.1. Manual Creation of `ValidatingAdmissionPolicy` Manifests

It is critical to understand that **`ValidatingAdmissionPolicy` (Layer 3) manifests cannot be generated from Go code comments.**

* **Kubebuilder markers** (e.g., `+kubebuilder:validation:XValidation`) *only* generate **CRD-Embedded CEL (Level 2)**. They are part of the API's contract.
* **`ValidatingAdmissionPolicy`** resources are designed to be separate, cluster-level policies. They are decoupled from the operator's code and can be managed by cluster administrators.

Therefore, the "usual process" for including these policies is manual:

1. **Hand-write YAML:** The policies (like the examples above) are written as static YAML files.
2. **Store in `/config`:** These YAMLs will be stored in a new directory, e.g., `config/policies/`.
3. **Bundle with Kustomize:** We will "tag on" these manifests by editing the `config/default/kustomization.yaml` to include this new directory.

```yaml
# config/default/kustomization.yaml
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
resources:
  - ../crd
  - ../rbac
  - ../webhook
  - ../policies  # <-- This new line bundles the hand-written policy manifests
  - manager.yaml

```

This process treats our default policies as configuration we ship, not as code we generate.

#### Webhook Configuration Manifests (Layer 4)

These *are* generated from the `+kubebuilder:webhook` comments in our Go code. The `${CA_BUNDLE}` placeholder would be populated by the certificate management strategy (e.g., cert-manager or the in-process generator).

**Mutating Webhook (For Defaulting)**

This configuration intercepts `CREATE` and `UPDATE` events for `multigresclusters` to apply the **4-Level Override Chain**.

```yaml
apiVersion: admissionregistration.k8s.io/v1
kind: MutatingWebhookConfiguration
metadata:
  name: multigres-mutating-webhook
webhooks:
  - name: mmultigrescluster.kb.io
    rules:
      - apiGroups: ["multigres.com"]
        apiVersions: ["v1alpha1"]
        operations: ["CREATE", "UPDATE"]
        resources: ["multigresclusters"]
    clientConfig:
      service:
        name: multigres-operator-webhook
        namespace: multigres-system
        path: /mutate-multigres-com-v1alpha1-multigrescluster
      caBundle: ${CA_BUNDLE}
    admissionReviewVersions: ["v1"]
    sideEffects: None
    timeoutSeconds: 10
    failurePolicy: Fail

```

**Validating Webhook (For Stateful Checks)**

This configuration intercepts events for `MultigresCluster` (existence check) and all template types (in-use check).

```yaml
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingWebhookConfiguration
metadata:
  name: multigres-validating-webhook
webhooks:
  # Validate Cluster Config (Template Existence)
  - name: vmultigrescluster.kb.io
    rules:
      - apiGroups: ["multigres.com"]
        apiVersions: ["v1alpha1"]
        operations: ["CREATE", "UPDATE"]
        resources: ["multigresclusters"]
    clientConfig:
      service:
        name: multigres-operator-webhook
        namespace: multigres-system
        path: /validate-multigres-com-v1alpha1-multigrescluster
      caBundle: ${CA_BUNDLE}
    admissionReviewVersions: ["v1"]
    sideEffects: None
    timeoutSeconds: 10
    failurePolicy: Fail

  # Protect CoreTemplates
  - name: vcoretemplate.kb.io
    rules:
      - apiGroups: ["multigres.com"]
        apiVersions: ["v1alpha1"]
        operations: ["DELETE"]
        resources: ["coretemplates"]
    clientConfig:
      service:
        name: multigres-operator-webhook
        namespace: multigres-system
        path: /validate-multigres-com-v1alpha1-coretemplate
      caBundle: ${CA_BUNDLE}
    admissionReviewVersions: ["v1"]
    sideEffects: None
    timeoutSeconds: 10
    failurePolicy: Fail

  # Protect CellTemplates
  - name: vcelltemplate.kb.io
    rules:
      - apiGroups: ["multigres.com"]
        apiVersions: ["v1alpha1"]
        operations: ["DELETE"]
        resources: ["celltemplates"]
    clientConfig:
      service:
        name: multigres-operator-webhook
        namespace: multigres-system
        path: /validate-multigres-com-v1alpha1-celltemplate
      caBundle: ${CA_BUNDLE}
    admissionReviewVersions: ["v1"]
    sideEffects: None
    timeoutSeconds: 10
    failurePolicy: Fail

  # Protect ShardTemplates
  - name: vshardtemplate.kb.io
    rules:
      - apiGroups: ["multigres.com"]
        apiVersions: ["v1alpha1"]
        operations: ["DELETE"]
        resources: ["shardtemplates"]
    clientConfig:
      service:
        name: multigres-operator-webhook
        namespace: multigres-system
        path: /validate-multigres-com-v1alpha1-shardtemplate
      caBundle: ${CA_BUNDLE}
    admissionReviewVersions: ["v1"]
    sideEffects: None
    timeoutSeconds: 10
    failurePolicy: Fail

```

### 2. Implementation Components

Located in `pkg/webhook/handlers/`:

```go
// +kubebuilder:webhook:path=/mutate-multigres-com-v1alpha1-multigrescluster,mutating=true,failurePolicy=fail,sideEffects=None,groups=multigres.com,resources=multigresclusters,verbs=create;update,versions=v1alpha1,name=mmultigrescluster.kb.io,admissionReviewVersions=v1
// +kubebuilder:webhook:path=/validate-multigres-com-v1alpha1-multigrescluster,mutating=false,failurePolicy=fail,sideEffects=None,groups=multigres.com,resources=multigresclusters,verbs=create;update,versions=v1alpha1,name=vmultigrescluster.kb.io,admissionReviewVersions=v1
// +kubebuilder:webhook:path=/validate-multigres-com-v1alpha1-coretemplate,mutating=false,failurePolicy=fail,sideEffects=None,groups=multigres.com,resources=coretemplates,verbs=delete,versions=v1alpha1,name=vcoretemplate.kb.io,admissionReviewVersions=v1
// +kubebuilder:webhook:path=/validate-multigres-com-v1alpha1-celltemplate,mutating=false,failurePolicy=fail,sideEffects=None,groups=multigres.com,resources=celltemplates,verbs=delete,versions=v1alpha1,name=vcelltemplate.kb.io,admissionReviewVersions=v1
// +kubebuilder:webhook:path=/validate-multigres-com-v1alpha1-shardtemplate,mutating=false,failurePolicy=fail,sideEffects=None,groups=multigres.com,resources=shardtemplates,verbs=delete,versions=v1alpha1,name=vshardtemplate.kb.io,admissionReviewVersions=v1

// AdmissionHandler implements admission.Handler
type AdmissionHandler struct {
    Client client.Client
    // decoder, etc.
}

// Implement the admission.Handler interface
func (h *AdmissionHandler) Handle(ctx context.Context, req admission.Request) admission.Response

// Logic for Mutating MultigresCluster (Override Chain)
func (h *AdmissionHandler) mutateMultigresCluster(ctx context.Context, cluster *v1alpha1.MultigresCluster) admission.Response {
    // 1. Resolve GlobalTopoServer & MultiAdmin (Inline -> TemplateRef -> ClusterDefault -> NSDefault -> OpDefault)
    // 2. Iterate Cells -> Resolve (Inline -> CellTemplate -> ClusterDefault -> NSDefault -> OpDefault)
    // 3. Iterate Databases -> TableGroups -> Shards -> Resolve (Inline -> ShardTemplate -> ClusterDefault -> NSDefault -> OpDefault)
    // 4. Return Patched Object
}

// Logic for Validating MultigresCluster (Template Existence)
func (h *AdmissionHandler) validateMultigresCluster(ctx context.Context, req admission.Request) admission.Response {
     // 1. Identify all referenced templates in spec.templateDefaults and specific component refs.
     // 2. Perform Client.Get() for each.
     // 3. If any missing, return Denied.
}

// Logic for Validating Template Deletion (In-Use Check)
func (h *AdmissionHandler) validateCoreTemplateDelete(ctx context.Context, req admission.Request) admission.Response {
    // 1. Client.List() all MultigresClusters.
    // 2. Iterate and check if cluster.spec references req.Name.
    // 3. If found, return Denied.
}
// (Repeat logic for CellTemplate and ShardTemplate)

```

The `main.go` will be modified to register the webhook server with the `controller-runtime` manager.

### 3. Certificate Management

Since we **must** run a webhook server (Layer 4), we must manage TLS certificates. We will support three strategies.

#### Strategy A: cert-manager (Recommended for Production)

* **Pros:** Automatic certificate generation, renewal, and CA bundle injection. Industry standard.
* **Cons:** Adds a runtime dependency on `cert-manager`.
* **Implementation:** Ship `Certificate` and `Issuer` manifests in `config/webhook/cert-manager`.

#### Strategy B: Init Container (Recommended for Simplicity)

* **Pros:** No external dependencies; self-contained installation.
* **Cons:** Certificates are typically long-lived and require a manual rotation process (e.g., re-running a Job).
* **Implementation:** Use a `batch/v1.Job` with an image like `kube-webhook-certgen` to create the secret, and a patching job to inject the `caBundle`.

#### Strategy C: In-Process Operator Generation (Self-Bootstrapping)

* **Pros:** **Zero dependencies.** The operator is fully self-contained and manages its own certificate lifecycle, including rotation. Solves startup race conditions.
* **Cons:** **High implementation complexity.** The operator must contain all the logic for crypto generation, `Secret` management, and `ValidatingWebhookConfiguration` patching. It also requires **higher RBAC permissions**.
* **Implementation:** The operator's `main.go` would include logic on startup to manage the certificate lifecycle.

#### Recommendation

**Strategy A (cert-manager)** is the recommended approach for production environments.

**Strategy C (In-Process)** is a strong runner-up and superior to Strategy B. We should support **both A and C** to allow users to choose between a "zero-dependency" installation (C) and an "industry-standard" installation (A).

---

## Test Plan

### Unit Tests

* Test all pure validation functions in `validation.go` in isolation.
* **Override Chain Logic:** Feed the mutator partial configs (e.g., only `templateDefaults` set) and verify the output spec contains the fully populated values from mock templates.

### Integration Tests (envtest)

* **Mutation (Layer 4):**
    1.  **Scenario A (Smart Defaulting):** Create a `MultigresCluster` with only `cells` defined (leave `spec.databases` empty).
        * `Get` the cluster and assert that the `postgres` database, `default` tablegroup, and shard `0` were automatically injected by the webhook.
    2.  **Scenario B (Template Resolution):** Create a `ShardTemplate` named "default". Create a `MultigresCluster` explicitly defining the structure `databases` -> `postgres` -> `tablegroups` -> `default` -> `shards: [{name: "0"}]` (with no other shard details).
        * `Get` the cluster and assert that shard `0` is fully populated with values (resources, sidecars) from the "default" template.


* **Stateful Validation (Layer 4):**
1. Create a `CellTemplate` named "production-cell".
2. Create a `MultigresCluster` referencing "production-cell".
3. Attempt to `DELETE` the "production-cell" template.
4. Assert that the deletion is **rejected**.
5. Attempt to `CREATE` a `MultigresCluster` that references a non-existent `CoreTemplate`.
6. Assert that the creation is **rejected**.


* **CRD-Embedded CEL (Level 2):**
1. Attempt to `CREATE` a `GlobalTopoServer` with *both* `etcd` and `templateRef` defined.
2. Assert that the request is **rejected** by the CRD's schema.
3. Attempt to `CREATE` a `MultigresCluster` with a database named "my-db" (not "postgres").
4. Assert that the request is **rejected** (v1alpha1 constraint).
5. Attempt to `CREATE` a `MultigresCluster` with a `postgres` database containing a tablegroup list, but *none* of them are marked `default: true`.
6. Assert that the request is **rejected** (Mandatory Default TableGroup).


* **`ValidatingAdmissionPolicy` (Layer 3):**
1. Start `envtest` with the `ValidatingAdmissionPolicy` CRD installed.
2. As a non-operator user, attempt to `CREATE` or `UPDATE` a `Cell` CR.
3. Assert that the request is **rejected** by the read-only CEL policy.
4. Create a `MultigresCluster` and then attempt an unsafe `UPDATE` (e.g., shrinking storage).
5. Assert that the update is **rejected**.



---

## Drawbacks

1. **Webhook Complexity**: We accept the complexity of running a webhook server (certificates, networking) because our stateful validation requirements (template protection) and complex defaulting (override chain) make it unavoidable.
2. **Duplicate Logic (Temporary):** To mitigate the version lock-in of `ValidatingAdmissionPolicy` (which requires K8s v1.30+), we must duplicate the "Read-Only Child" validation logic inside the Webhook. This adds a maintenance burden to keep the Go code and CEL policy in sync until we drop support for older K8s versions.
3. **Performance Impact**: Every `MultigresCluster` create/update now takes a small network hop to the webhook server. The "In-Use" check (Listing all clusters) scales linearly with the number of clusters, but template deletion is a rare event, making this acceptable.
---

## Alternatives Considered

### Alternative 1: No Webhooks (Vitess-Style)

* **Approach:** Use only Layers 1, 2, 3 and in-memory Go-based defaulting.
* **Pros:** Operational simplicity, no certificate management.
* **Cons:**
* Cannot perform stateful validation (a hard requirement for us).
* Suffers from "invisible defaults," which is a poor user experience.


* **Decision:** **Rejected.** Fails to meet core design goals.

### Alternative 2: Webhook-Only

* **Approach:** Use the webhook server for *all* validation (Layers 2, 3, and 4) and mutation.
* **Pros:** Single implementation pattern; works on older Kubernetes versions.
* **Cons:** Less efficient. Puts unnecessary load on the webhook server for simple checks (like name length or `request.userInfo`) that CEL can handle in-process.
* **Decision:** **Rejected.** The hybrid approach is more modern and efficient.

### Alternative 3: Use a Policy Engine (e.g., Kyverno) for all Validation

* **Approach:** Do not ship *any* validating webhooks or `ValidatingAdmissionPolicy` resources. Instead, ship the operator with a library of Kyverno/OPA policies that users must install and manage themselves.
* **Pros:**
* Reduces the operator's footprint; no need to manage webhook HA or certificates.
* Appeals to users who *already* have a policy engine.


* **Cons:**
* **Fails to solve Mutation:** Policy engines cannot handle the complex Go-logic required for the **4-Level Override Chain** (conditional merging of deeply nested structs).
* **Fails to solve Stateful Validation:** A generic policy engine cannot easily perform the custom logic of "list all `MultigresCluster`s to see if this `CellTemplate` is in use."
* **Poor User Experience:** "Batteries not included" approach.


* **Decision:** **Rejected.** This approach fails to meet our core goals for mutation and stateful validation.

### Alternative 4: Use In-Process `MutatingAdmissionPolicy` (CEL)

* **Approach:** Instead of a mutating webhook server (Layer 4), use the in-process, CEL-based `MutatingAdmissionPolicy` for all defaulting.
* **Pros:** Performance (runs in-process) and Simplicity (no webhook server).
* **Cons:**
* **Wrong Tool for the Job:** CEL is an expression language. It is not powerful enough to handle the complex, conditional logic our operator's **4-Level Override Chain** requires (e.g., looking up a template by name from the API server and merging it).
* **Feature Immaturity:** The `MutatingAdmissionPolicy` feature is still in its early stages.


* **Decision:** **Rejected.** It fails to meet our primary motivation.

---

## Appendix: Vitess Defaulting Analysis

This is for information, showing Vitess defaults.

### Dynamic Defaults (The "Invisible" Go Defaults)

These defaults are applied **in-memory** by the operator *after* it reads the CR from `etcd`. They couldn't be static for three primary reasons:

1. **Dynamic Value:** The default value is set at compile time (like the operator's version).
2. **Conditional Block Logic:** The defaults are only applied if a user provides an empty block (e.g., `vtadmin: {}`).
3. **Conditional Field Logic:** One default depends on the value of another field.

| Defaulted Field(s) | Default Value | Why It Couldn't Be Static |
| --- | --- | --- |
| `spec.images.*` (all images) | The `DefaultImages` struct | **(1) Dynamic Value.** Image tags are set at compile time. |
| `spec.globalLockserver.etcd` | An empty `&EtcdLockserverTemplate{}` object. | **(3) Conditional Field Logic.** Only applied if `spec.globalLockserver.external` is `nil`. |
| `spec.vitessDashboard.replicas` | `defaultVtctldReplicas` (a Go constant). | **(2) Conditional Block Logic.** Only defaulted if the user provides `spec.vitessDashboard: {}`. |
| `spec.vitessDashboard.resources` | `requests` (CPU/mem) and `limits` (mem). | **(2) Conditional Block Logic.** Same reason. |
| `spec.vtadmin.replicas` | `defaultVtadminReplicas` (a Go constant). | **(2) Conditional Block Logic.** Skipped if `spec.vtadmin` is `nil`. |
| `spec.vtadmin.webResources` | `requests` (CPU/mem) and `limits` (mem). | **(2) Conditional Block Logic.** Same reason. |
| `spec.vtadmin.apiResources` | `requests` (CPU/mem) and `limits` (mem). | **(2) Conditional Block Logic.** Same reason. |
| `spec.vtadmin.fetchCredentials` | `defaultVtadminFetchCredentials` (a Go constant). | **(2) Conditional Block Logic.** Same reason. |
| `spec.keyspaces[].turndownPolicy` | `VitessKeyspaceTurndownPolicyRequireIdle`. | **Maintainability.** Kept in Go to have all default logic in one place. |
| `spec.backup.engine` | `defaultBackupEngine` (a Go constant). | **Maintainability.** Same reason. |
| `spec.topologyReconciliation` | The *entire object* is initialized. | **(2) Conditional Block Logic.** Populates a struct if the user provides `nil`. |
| `spec.updateStrategy.type` | `ExternalVitessClusterUpdateStrategyType`. | **(3) Conditional Field Logic.** Part of a larger conditional block. |
| `spec.gatewayService` / `spec.tabletService` | An empty `&ServiceOverrides{}` object. | **Code Stability.** Nil-guards to prevent reconciler crashes. |

### Static Defaults (The OpenAPI v3 CRD Defaults)

These are the simple, "Level 1" defaults that *are* visible with `kubectl get` because they are defined in the CRD file. This list is tiny, proving the method was insufficient for their main needs.

| Defaulted Field | Default Value |
| --- | --- |
| `spec.backup.schedules.items.concurrencyPolicy` | `"Forbid"` |
| `spec.backup.schedules.items.jobTimeoutMinute` | `10` |
| `spec.keyspaces.partitionings.equal.hexWidth` | `0` |
| `spec.keyspaces.partitionings.*.shardTemplate.tabletPools.name` | `""` (empty string) |
