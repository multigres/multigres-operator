# Topology certificate authentication and authorization

Topology TLS authenticates a connection with a certificate. Managed etcd
authorization also maps the certificate's common name (CN) to an etcd user and
checks that user's role against each requested key range. The two are separate
controls. `topoTLS.enabled` alone requires a trusted client certificate but does
not restrict that client to its cluster's keys.

[Shared topology roots](shared-topology.md) describes the logical roots. This
document covers the cluster certificate and the opt-in authorization
controller. The code is in
[`auth.go`](../../pkg/resource-handler/controller/toposerver/auth.go),
[`auth_grants.go`](../../pkg/resource-handler/controller/toposerver/auth_grants.go),
[`certificate.go`](../../pkg/cluster-handler/controller/multigrescluster/certificate.go),
and [`topo_client_tls_helpers.go`](../../api/v1alpha1/topo_client_tls_helpers.go).

## Trust boundary and issuer policy

**Restrict issuance before using this as a tenant security boundary.** etcd
trusts any certificate signed by the client CA and uses its CN as the etcd
username. Cluster CNs are topology roots, not secrets. Anyone who can
get a certificate signed with another cluster's CN can act as that cluster, and
a certificate with CN `multigres-operator` gets the etcd `root` role.

The operator does not restrict who can request a certificate. The installation
must make sure that only the operator can get topology identities, including
`multigres-operator`.

Put the restriction on `Certificate` objects. The operator requests every
topology certificate through a `Certificate`. For such a request, cert-manager
creates the `CertificateRequest` itself, so the requester recorded on it is
cert-manager's service account, not whoever wrote the `Certificate`. A
CertificateRequest approver therefore cannot tell the operator's `Certificate`
from one a tenant wrote. Use both of these.

- **Certificate writes.** Allow only the operator's service account to create,
  update, or patch a `Certificate` whose `issuerRef` names the topology issuer.
  Use Kubernetes RBAC that gives tenants no write access to `Certificate`
  objects, or a ValidatingAdmissionPolicy that matches on `spec.issuerRef` and
  the request's user. With a `ClusterIssuer`, a `Certificate` in any namespace
  can name the issuer, so the rule has to cover every namespace.
- **Direct CertificateRequests.** Allow no one but cert-manager to create a
  `CertificateRequest` for the topology issuer. A request created directly
  skips the rule on `Certificate` objects.

A CertificateRequest approver, such as approver-policy, is a second layer and
not a replacement. It can select on the issuer and the namespace of a request.
Use it to allow `CN=multigres-operator` and the DNS SAN
`multigres-operator.topology-bootstrap.invalid` only from the operator's
namespace, and to allow each project namespace only its own CN and SPIFFE URI.
Three things decide whether such a policy works.

- **Turn off cert-manager's default approver for the topology issuer.** By
  default cert-manager approves every request that names one of its own issuers,
  so a policy has no effect. The Helm value `disableAutoApproval: true` turns the
  default approver off for every issuer. Requests for the other issuers then need
  approval too. To keep automatic approval for them, leave the approver on and
  list only their signer names in `approveSignerNames`, for example
  `clusterissuers.cert-manager.io/other-ca`. An empty list approves everything.
- **Allow the whole subject.** The operator sets `spec.literalSubject`, which
  carries `C`, `ST`, `L`, and `O` besides the CN. The values are in
  `LiteralSubjectTemplate` in [`certs.go`](../../pkg/util/certs/certs.go). A
  policy that allows only the CN denies every operator certificate.
- **Reserve the names that carry more than one cluster's access.** Never allow
  these to a tenant:
  - `CN=root` and `CN=multigres-operator`. Both etcd users have the `root` role.
  - The CN of a TopoServer's serving certificate, which is
    `<toposerver>.<namespace>.svc.cluster.local`, shortened with a hash when it
    is over 64 bytes. The peer listener accepts that CN, and a peer connection is
    not subject to etcd's key permissions.
  - The DNS SAN `multigres-operator.topology-bootstrap.invalid` and any wildcard
    that matches it.

Restrict access to the CA key and to issued private keys. Kubernetes RBAC is
part of the same boundary. The controller trusts ownership, labels, project-ref annotations, templates, and
topology references to decide which cluster owns which roots.

With topology TLS enabled, managed etcd sets `ETCD_CLIENT_CERT_AUTH=true` and
`ETCD_PEER_CLIENT_CERT_AUTH=true`, using the serving Secret's CA bundle for
both listeners. A server with managed authorization restricts peer connections
to its serving certificate's CN. Once etcd auth is enabled, a client certificate CN must also
name an authorized etcd user. The controller creates passwordless users
(`NoPassword=true`) because clients authenticate through mTLS.

## Enabling managed authorization

Authorization is requested on the owning `MultigresCluster`. The cluster
controller resolves the inline value with any `CoreTemplate` default and
copies the result to the managed `TopoServer` child:

```yaml
spec:
  topoTLS:
    enabled: true
    issuerName: topology-ca
  globalTopoServer:
    etcd: {}
    auth:
      enabled: true
```

`CoreTemplate.spec.globalTopoServer.auth` can supply the default. An inline
`MultigresCluster.spec.globalTopoServer.auth` value takes precedence. The
managed `TopoServer` child is controller-owned and is not an operator-facing
configuration surface. The final TopoServer must have managed etcd and TLS
enabled. Admission rejects inline authorization on a plaintext cluster.
Admission cannot see a value that comes from a `CoreTemplate`, so the cluster
controller checks the resolved value before it applies the child. A resolved
request without `spec.topoTLS` sets `TopologyReady=False` on the
`MultigresCluster` with reason `TopologyAuthRequiresTLS`, and no TopoServer is
created. Authorization cannot be requested for an inline external topology server,
because that server's authorization policy is not managed by this operator.
When `auth` is present, its `enabled` field is required.

### Standalone shared servers

A TopoServer that no `MultigresCluster` owns takes the setting on its own spec:

```yaml
apiVersion: multigres.com/v1alpha1
kind: TopoServer
metadata:
  name: topo
  namespace: infra
spec:
  etcd: {}
  tls:
    enabled: true
    issuerName: topology-ca
  auth:
    enabled: true
```

1. Meet the conditions in [Activation](#activation) for every cluster that uses
   the server.
2. Set `spec.auth.enabled: true` on the TopoServer. The operator's admission
   webhook rejects changes to a `TopoServer` from anyone but the operator's own
   service account, so make the change as that account, for example with
   `kubectl --as=system:serviceaccount:<operator-namespace>:<service-account>`.
3. Wait for `AuthorizationReady=True`, then for the second StatefulSet rollout.

The setting cannot be turned off again. See [Rollback](#rollback).

### Project reference requirement

Every cluster that uses an auth-managed server must carry a non-empty
`multigres.com/project-ref` annotation. The rule applies to a server the
cluster owns and to a shared or standalone server the cluster references.

The reason is how roots are built. A project-ref root is
`/multigres/<ref>`, and the ref is escaped into one path segment, so two such
roots never nest. A fallback root is `/multigres/<namespace>/<name>`. It can
land inside another cluster's prefix, for example the cluster `global` in
namespace `acme` and project `acme`. Requiring a ref wherever auth is managed
removes the overlap by construction. Clusters that share one ref share one
identity. The rule itself does not move any etcd path. Adding a project ref to a
cluster whose root was derived does move its root, and the old keys stay behind
as described below.

A server without managed authorization is not affected. Single-tenant servers
and clusters without auth keep fallback roots as before.

The rule is enforced in two places.

- The cluster controller fails the topology step. For an owned server, a
  resolved `globalTopoServer.auth` that is enabled, possibly through a
  `CoreTemplate`, on a cluster with no ref sets `TopologyReady=False` with
  reason `TopologyAuthRequiresProjectRef`. The message says to set the
  annotation. No TopoServer is created. For a cluster that points at a server
  by endpoint, the controller reads the TopoServer the endpoint names with one
  cached Get. It checks the global external endpoints and each Cell's external
  local endpoints. When that server is auth-managed, the cluster gets the same
  condition and reason. A cluster that already has Cells keeps reconciling while
  authorization is only requested on that server, and is rejected once it has
  started. It has started when auth is on, or when the server's status records a
  prepared etcd cluster ID or any identity. A server the controller cannot read
  is skipped, and the TopoServer controller still refuses the grant.
- The TopoServer controller refuses the grant. This check covers every
  referencing cluster, however it reaches the server. The rest of this section
  describes it.

A cluster that lacks both topology TLS and a ref is reported with
`TopologyAuthRequiresTLS` first.

The cluster controller also checks topology roots. Once authorization has
started on a server, a cluster whose root on that server is outside its
certificate identity gets `TopologyReady=False` with reason
`TopoCertificateFailed`. Clusters on other servers are checked only when their
own root had to be shortened, as before.

The TopoServer controller grants no access to a cluster without a ref.
Project-ref roots and fallback roots share one key space. A cluster named
`global` in namespace `acme`, without a project reference, keeps its records
under `/multigres/acme/global/`, which is inside project `acme`'s global grant.
It also refuses a cluster with a ref whose root is outside `/multigres/<ref>`.
A referencing cluster counts when
it owns the server, names it in `spec.globalTopoServer` or a Cell's local
topology server, or has a Cell that does.

While the etcd listener is still open to tenants, a refused cluster stops
activation. The controller writes nothing to etcd, records no identity, and
leaves auth off, so every tenant keeps its access. It sets
`AuthorizationReady=False` with reason `ProjectRefRequired`, or
`ClusterConfigInvalid` when a refused cluster has a ref and a root outside its
prefix. The message names each refused cluster and why, up to three of them with
a count of the rest.

Once the listener is restricted, a refused cluster no longer stops activation,
because waiting would keep every tenant locked out. The controller activates auth
for the other clusters and keeps reporting the refused one. The refused cluster
has no access until it is fixed. If its identity already has an etcd user and
role, both are deleted, because anyone could have changed them while auth was
off. If another cluster shares the identity, the identity is created again with
only the ranges that the other cluster needs.

After activation, a refused cluster gets no new grant and the other identities
keep reconciling. The `AuthorizationReady` message names the cluster, the
condition is `False` with reason `ProjectRefRequired` (or `ClusterConfigInvalid`
for a root outside the prefix), and the reconcile
returns an error so it retries. A refused cluster is never added to
`status.authIdentities` or `status.authIdentityClusters`. A cluster that was granted and is refused later, for example because it
lost its annotation, keeps its access. Its identity, etcd user, role, and
status record stay as they are. They are neither extended nor revoked until the
cluster is accepted again or deleted. Deleting the cluster removes them after
the usual confirmation read. Clusters that share the identity get no grant
changes in that time either. When the message
shows another problem as well, such as `IdentitiesFailed`, the refusal is
appended to it on its own line and the reason stays the other problem's.

Once the listener is restricted or auth is on, a referencing cluster whose own
configuration cannot be authorized is refused the same way. Examples are custom topology client
credentials, a missing CoreTemplate or CellTemplate, and a project reference
that cannot form a root. A referencing Cell with no owner and no cluster label is
reported and skipped too. After activation the cluster's existing access is
kept, and the other clusters keep reconciling. The condition reason is `ClusterConfigInvalid`, and the
message names the cluster and the cause. A root outside the project prefix gets
this reason too. The reason is `ProjectRefRequired` only when every refused
cluster lacks a ref.
A failed API read is not a refusal. It fails the pass with `ReconcileFailed`,
which retries. While the listener is still open, all of these fail the pass with
`ReconcileFailed`, as [Activation](#activation) describes.

Adding the annotation to a refused cluster lifts the refusal. It does not
finish the change for a cluster that already has data. The TopoServer controller watches the project-ref annotation on every
MultigresCluster, resolves the servers the cluster names, and reconciles the
auth-managed ones. The next pass grants the cluster its new root, or activates
auth if the cluster was the only blocker. Changing the annotation on a cluster
that already has one changes its root. That is a separate concern from this
requirement, and the old root's identity is pruned once no cluster needs it.

Adding a project ref to a cluster whose root was derived, rather than set
explicitly, moves the root to `/multigres/<ref>`. The cluster's existing keys
stay under the old fallback root, `/multigres/<namespace>/<name>`. The operator
does not move or delete them. Those stale keys remain in etcd until someone
cleans them up or migrates them, and the cluster does not see them under its new
root. Clean up or migrate the old keys by hand before adding the ref. Admission
saves a derived root in the spec of a cluster created without templates. That
root stays where it is when the ref is added, so an auth-managed server refuses
the cluster until its root is moved under `/multigres/<ref>`.

### Activation

For an existing TLS-enabled cluster, first upgrade the operator. Then establish
the issuer policy. That is the restriction on `Certificate` writes for the
topology issuer, and any approver-policy rule that allows
the administrator CN and bootstrap DNS SAN from the operator's namespace.
Verify that the operator-issued cluster certificate is Ready and mounted by
every topology client. All topology clients
must already use the cluster credential before auth is requested. Existing
plaintext clusters cannot enable topology TLS in place because `spec.topoTLS`
is immutable. They need a separate migration to a TLS-enabled topology server.

Check how each cluster addresses the server. The controller finds a cluster
through the server's Service names. A cluster that uses an IP address, an alias
Service, or another DNS domain gets no grant and loses access when auth turns on.
Before activation the controller records an `UnrecognizedTopologyEndpoint`
warning event on the TopoServer. It names the clusters that use an
operator-issued certificate from the same issuer and an endpoint that names no
known TopoServer. The operator cannot tell whether such an endpoint reaches this
server, so the event does not stop activation. Read the events before you enable
auth, and change those endpoints to the server's Service name:

```sh
kubectl -n infra get events --field-selector reason=UnrecognizedTopologyEndpoint
```

The events appear only after auth is requested. On a server where nothing else
blocks activation, that leaves no time to act on them, so check the endpoints of
every cluster by hand first.

Check any explicit etcd image in the cluster or template before enabling auth.
The default is etcd `3.6.17`. Managed authorization requires stable etcd
`3.5.33` or later in the 3.5 series, `3.6.14` or later in the 3.6 series, or
`3.7.1` or later in the 3.7 series. For subsequent overrides, use a patched
image pinned by digest. The controller checks the version reported by each running
member before it restricts the listener of a serving server, and again before
enabling authorization.

During a maintenance window, set `spec.globalTopoServer.auth.enabled: true` on
the `MultigresCluster` and watch the TopoServer's `AuthorizationReady`
condition. The controller creates the shared administrator Certificate in the
operator's namespace.

On a server that already has etcd pods, the controller then checks that
activation can proceed before it touches the listener. The serving and
administrator Secrets must be complete, every referencing cluster's grant must
resolve with no refusal, every member must run a supported etcd version, and etcd
must hold no user that the operator does not know. A known user is `root`,
`multigres-operator`, or an identity that is desired or recorded in
`status.authIdentities`. The message names the unknown users. Delete them by hand
if nothing needs them.
Until all four hold, the pods are not rolled and tenants keep their access.
`AuthorizationReady` is `False` with the reason for the block:
`PendingCredentials`, `ProjectRefRequired`, `ClusterConfigInvalid`,
`UnsupportedEtcdVersion`, or `ReconcileFailed`. A new server with no pods yet
has no tenants to interrupt, so it starts restricted without this check.

When the check passes, the controller rolls every etcd pod to a listener that
accepts only the administrator certificate's bootstrap DNS SAN. The same rollout
restricts peer connections to the serving certificate's CN. This closes
existing watches and interrupts tenant access. Once the rollout has started,
the listener stays restricted until activation completes, even if a
prerequisite breaks in the meantime. Reverting it would restart every member
again without restoring access sooner. `BootstrapPending` is reported only
from this point, and its message also names any refused cluster. The controller waits for the completed rollout before
changing etcd auth. After activation
is recorded in Kubernetes status, the controller reconciles again after one
second, and a second rollout restores the normal client listener. `AuthorizationReady=True` reports reconciled grants. Wait
for the StatefulSet rollout to finish before checking workload access.

The controller resolves every grant before it changes etcd. That covers all
referencing clusters, their existing Cells, and Cells their specs have yet to
create. Whenever etcd reports that authorization is disabled, activation reads
Cells and MultigresClusters directly from the API server and resolves their
templates. A cluster that reaches the
server only through a CellTemplate, or names an owned server inline, counts
before it has a Cell. A Cell that names no template
resolves through the cluster's `templateDefaults.cellTemplate`, as it does when
the cluster controller creates it. While the listener is open, one unresolvable
Cell, one referencing cluster with custom credentials, or one refused cluster
fails the whole pass. Once it is restricted, those are refused and the rest
activate, as [Project reference requirement](#project-reference-requirement)
describes. A template read that fails always fails the pass, even for a cluster
that may not reference the server, because the template could add a reference. A Cell
whose cluster is deleted, or was replaced by a new cluster of the same name,
grants nothing and does not fail the pass. The
controller records the tracked and desired identities in `status.authIdentities`.
It refuses unexpected etcd users and recreates known users without passwords
while the listener is restricted. Right before it deletes them, it reads the
auth status again and stops without deleting anything if auth is enabled, so
an operator instance acting on a stale read cannot remove live users. It records the prepared etcd cluster ID in
`status.authBootstrapClusterID` before calling `AuthEnable`, so a retry can
confirm activation even if the final status write fails. A server with auth
already enabled and no recorded activation keeps the listener it has. An open
listener stays open and a restricted one stays restricted, and the pass fails
with `ReconcileFailed` either way. First
activation of a server owned by a cluster or Cell also fails if no cluster
identities resolve, for example because its only cluster is refused.

If etcd reports authorization disabled after a restore or manual change, the
controller clears `status.authEnabled` and reapplies the restricted listener.
A server with recorded identities is restricted at once, without the check
that precedes a first activation, because an open listener with authorization
off would give every certificate the whole key space.
Because the listener is already restricted, a refused cluster does not block
reactivation. The other clusters get their access back. The refused cluster loses
the access it had, because the controller deletes its etcd user and role, and
gets it back when it is fixed. `AuthorizationReady` names it. An unknown etcd user
in the restored data does block reactivation until it is deleted.

A standalone server has no owner and is built to be shared. With no tenants it
still activates. The controller creates `root`, `multigres-operator`, and the
`root` role, enables auth, and reports `Reconciled`. A cluster that references
the server later is granted access when its first Cell appears.

Each identity's etcd calls run under their own 10 second deadline. A slow
identity cannot use up the time of those after it. Before activation, the
status read, the user list and each user reset get their own deadline too.
Before activation, the first identity whose etcd calls fail fails the whole pass and auth stays off. After activation, the
controller keeps going past a failing identity. It lists up to three failures
in the `AuthorizationReady` message with reason `IdentitiesFailed` and retries
them on the next pass. A failed identity stays in `status.authIdentities`, and a
failed removal keeps the stale identity tracked. Auth calls go through one
client over every etcd member, so a single unreachable member does not fail the
pass.

CRD transition rules reject changing
`MultigresCluster.spec.globalTopoServer.auth.enabled` or the managed
`TopoServer.spec.auth.enabled` from true to false or removing it. The parent
may remove its authorization request only while switching to an inline
external topology server. The old managed TopoServer keeps authorization on
until the retirement workflow removes it. A `CoreTemplate` default is reusable
and is not transition-validated. It must likewise remain enabled after any
child has requested authorization. If the resolved value stops being enabled,
through the template or an inline override of it, the cluster controller
leaves the child unchanged and sets `TopologyReady=False` with reason
`TopologyAuthCannotBeDisabled` until the value is enabled again. The
controller never calls `AuthDisable`,
and etcd persists auth in its data.
Turning auth off requires etcd administration outside this controller.

`status.authEnabled` becomes true after successful activation and stays true
through later errors unless etcd reports that authorization is disabled. The
TopoServer is not `Ready` until the first activation
succeeds. After that, a credential, discovery, or grant failure does not change
`Ready`, which follows the etcd workload. Nor does it hold back etcd
maintenance: on a `Healthy` server the controller runs maintenance first and
then returns the authorization error. The `AuthorizationReady` condition
reports the current pass
with reason `Reconciled`, `PendingCredentials`, `BootstrapPending`,
`UnsupportedEtcdVersion`, `ReconcileFailed`,
`IdentitiesFailed`, `ProjectRefRequired`, `ClusterConfigInvalid`, or
`ManagementDisabled`.

### Rollback

The API does not let you turn authorization off, and the operator turns it back
on when it finds it off. If tenants must get access back before the cause is
fixed, stop the operator first:

1. Label the TopoServer's namespace. The operator then leaves every object in
   that namespace alone, as [Reconcile gating](reconcile-gating.md) describes.

   ```sh
   kubectl label namespace infra multigres.com/reconcile=disabled
   ```

2. Turn auth off with the administrator certificate from the
   `multigres-operator-topo-admin-<hash>` Secret in the operator's namespace:

   ```sh
   etcdctl --endpoints=https://topo.infra.svc:2379 --cacert=admin/ca.crt \
     --cert=admin/tls.crt --key=admin/tls.key auth disable
   ```

Do not swap the steps. Without the label, the next pass sees auth off, restricts
the listener again, and re-enables auth, which locks tenants out during the
rollout. From step 2 on, every certificate from the topology CA can read and
write every key on the server.

The label pauses everything else the operator does in that namespace too.
Removing it turns authorization back on, so fix the cause first.

If the listener is still restricted, turning auth off does not open it. With the
namespace labeled, also remove `ETCD_CLIENT_CERT_ALLOWED_HOSTNAME` from the etcd
container of the server's StatefulSet, which rolls the pods.
