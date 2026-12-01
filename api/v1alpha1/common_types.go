/*
Copyright 2025.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1alpha1

import (
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

// ============================================================================
// Shared Configuration Structs
// ============================================================================
//
// These structs are used across multiple resources (Cluster, Templates, Children)
// to ensure consistency in configuration shapes.

// StatelessSpec defines the desired state for a scalable, stateless component
// like Multiadmin, Multiorch, or Multigateway.
type StatelessSpec struct {
	// Replicas is the desired number of pods.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=128
	// +optional
	Replicas *int32 `json:"replicas,omitempty"`

	// Resources defines the compute resource requirements.
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty,omitzero"`

	// Affinity defines the pod's scheduling constraints.
	// +optional
	Affinity *corev1.Affinity `json:"affinity,omitempty"`

	// PodAnnotations are annotations to add to the pods.
	// +optional
	// +kubebuilder:validation:MaxProperties=20
	// +kubebuilder:validation:XValidation:rule="self.all(k, size(k) < 64 && size(self[k]) < 256)",message="annotation keys must be <64 chars and values <256 chars"
	PodAnnotations map[string]string `json:"podAnnotations,omitempty"`

	// PodLabels are additional labels to add to the pods.
	// +optional
	// +kubebuilder:validation:MaxProperties=20
	// +kubebuilder:validation:XValidation:rule="self.all(k, size(k) < 64 && size(self[k]) < 64)",message="label keys and values must be <64 chars"
	PodLabels map[string]string `json:"podLabels,omitempty"`
}

// PodPlacementSpec contains pod scheduling knobs that are intentionally exposed
// only for components that need them today. It is separate from StatelessSpec
// so unrelated stateless components do not automatically inherit these fields.
type PodPlacementSpec struct {
	// Tolerations defines the pod tolerations for scheduling onto tainted nodes.
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`
}

// TopoServerPlacementSpec defines scheduling constraints for topology-server pods.
type TopoServerPlacementSpec struct {
	// NodeSelector constrains pods to nodes with the specified labels.
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`

	// Affinity defines pod affinity and anti-affinity constraints.
	// +optional
	Affinity *corev1.Affinity `json:"affinity,omitempty"`

	// Tolerations defines the pod tolerations for scheduling onto tainted nodes.
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`

	// TopologySpreadConstraints controls how pods are spread across topology domains.
	// +optional
	TopologySpreadConstraints []corev1.TopologySpreadConstraint `json:"topologySpreadConstraints,omitempty"`
}

// StorageSpec defines the storage configuration.
type StorageSpec struct {
	// Size of the persistent volume.
	// +kubebuilder:validation:Pattern="^([0-9]+)(.+)$"
	// +kubebuilder:validation:MaxLength=63
	// +optional
	Size string `json:"size,omitempty"`

	// Class is the StorageClass name.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Class string `json:"class,omitempty"`

	// AccessModes contains the desired access modes the volume should have.
	// More info: https://kubernetes.io/docs/concepts/storage/persistent-volumes#access-modes
	// +optional
	AccessModes []corev1.PersistentVolumeAccessMode `json:"accessModes,omitempty"`
}

// PVCRetentionPolicyType defines when to delete PVCs.
// +kubebuilder:validation:Enum=Retain;Delete
type PVCRetentionPolicyType string

const (
	// RetainPVCRetentionPolicy keeps PVCs when resources are deleted or scaled down.
	RetainPVCRetentionPolicy PVCRetentionPolicyType = "Retain"
	// DeletePVCRetentionPolicy automatically deletes PVCs when resources are deleted or scaled down.
	DeletePVCRetentionPolicy PVCRetentionPolicyType = "Delete"
)

// PVCDeletionPolicy controls PVC lifecycle management for stateful components.
type PVCDeletionPolicy struct {
	// WhenDeleted controls PVC deletion when the MultigresCluster is deleted.
	// - Retain (default): PVCs are kept for manual review and recovery
	// - Delete: PVCs are automatically deleted with the cluster
	// +optional
	// +kubebuilder:default=Retain
	WhenDeleted PVCRetentionPolicyType `json:"whenDeleted,omitempty"`

	// WhenScaled controls PVC deletion when replicas are scaled down.
	// - Delete (default): PVCs are automatically deleted when pods are removed
	// - Retain: PVCs from scaled-down pods are kept for manual recovery
	// +optional
	// +kubebuilder:default=Delete
	WhenScaled PVCRetentionPolicyType `json:"whenScaled,omitempty"`
}

// TopologyPruningConfig controls whether the operator reconciles stale topology entries.
type TopologyPruningConfig struct {
	// Enabled controls whether the operator marks dead poolers (topology
	// entries with no backing pod) as LIFECYCLE_SHUTDOWN so the orchestrator
	// clears them from the cohort. When false, the operator still registers
	// entries but never removes them.
	// Default: true (nil or empty means enabled).
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
}

// InternalTLSConfig controls mutual TLS for communication between internal
// Multigres components.
type InternalTLSConfig struct {
	// Enabled controls whether internal component mTLS is enabled.
	// Default: false (nil or empty means disabled).
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
}

// IsEnabled reports whether internal component mTLS is enabled. It is safe to
// call on a nil receiver.
func (c *InternalTLSConfig) IsEnabled() bool {
	return c != nil && c.Enabled != nil && *c.Enabled
}

// TopoTLSConfig controls the TLS credentials the operator issues for the
// topology server and for the clients that connect to it.
//
// An enabled configuration has to name its issuer. Every certificate the
// issuer signs is a candidate topology client, so the CA that backs topology
// access is a deliberate choice and not one worth inheriting by default.
//
// The emptiness check is size based because gofmt rewrites a doubled
// apostrophe in a doc comment into a typographic quote, which CEL rejects.
// +kubebuilder:validation:XValidation:rule="!has(self.enabled) || !self.enabled || (has(self.issuerName) && size(self.issuerName) > 0)",message="issuerName is required when topology TLS is enabled"
type TopoTLSConfig struct {
	// Enabled controls whether the operator issues topology TLS certificates.
	// Default: false (nil or empty means disabled).
	// +optional
	Enabled *bool `json:"enabled,omitempty"`

	// IssuerName is the cert-manager ClusterIssuer that signs both the
	// topology server's certificate and each cluster's topology client
	// credential. The two have to chain to the same CA for the server to
	// accept the client. One topology server can back several Multigres
	// clusters, so this issuer is infrastructure-level and separate from the
	// issuer a single cluster uses for its own certificates. Required when
	// Enabled is true.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	IssuerName string `json:"issuerName,omitempty"`
}

// IsEnabled reports whether topology TLS certificate issuance is enabled. It
// is safe to call on a nil receiver.
func (c *TopoTLSConfig) IsEnabled() bool {
	return c != nil && c.Enabled != nil && *c.Enabled
}

// PostgresProxyConfig configures how multigateway's PostgreSQL listeners treat
// connections that arrive through a proxy sending PROXY protocol v2 headers.
// The fields set which peers may send such a header and what a trusted header
// permits.
type PostgresProxyConfig struct {
	// TLSOffload lets multigateway accept a TLS handshake without the
	// "postgresql" ALPN protocol after a PROXY v2 header that supplies a
	// client address (--pg-tls-offload). A proxy that answers the client's
	// SSLRequest itself and forwards the TLS bytes needs it for clients that
	// send no ALPN. Multigateway still terminates TLS and authenticates the
	// client. Requires certCommonName and trusted CIDRs, from trustedCIDRs or
	// the operator's --default-postgres-proxy-trusted-cidrs; the cluster does
	// not reconcile without them. Default: false.
	// +optional
	TLSOffload *bool `json:"tlsOffload,omitempty"`

	// TrustedCIDRs lists the TCP peers that may send a PROXY v2 header
	// (--pg-trusted-proxy-cidrs), in CIDR notation. When empty, the
	// operator's --default-postgres-proxy-trusted-cidrs applies. With neither
	// set, no flag is passed and the gateway's own default decides.
	// Write IPv4 octets and prefix lengths without leading zeros.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:Format=cidr
	// +kubebuilder:validation:items:Pattern=`^([0-9A-Fa-f:]+|([0-9A-Fa-f:]*:)?(0|[1-9][0-9]{0,2})([.](0|[1-9][0-9]{0,2})){3})/(0|[1-9][0-9]{0,2})$`
	TrustedCIDRs []string `json:"trustedCIDRs,omitempty"`
}

// MaxTrustedCIDRs is the most entries PostgresProxyConfig.TrustedCIDRs may hold.
// It must match the MaxItems marker on that field.
const MaxTrustedCIDRs = 32

// TLSOffloadEnabled reports whether TLS offload is enabled. It is safe to call
// on a nil receiver.
func (c *PostgresProxyConfig) TLSOffloadEnabled() bool {
	return c != nil && c.TLSOffload != nil && *c.TLSOffload
}

// WithDefaultTrustedCIDRs returns the config to apply when the operator's
// default trusted CIDRs are defaults: c itself when it lists its own CIDRs or
// defaults is empty, otherwise a copy of c with TrustedCIDRs set to defaults.
// c is never modified, so callers may pass a spec they do not own.
func (c *PostgresProxyConfig) WithDefaultTrustedCIDRs(defaults []string) *PostgresProxyConfig {
	if len(defaults) == 0 || (c != nil && len(c.TrustedCIDRs) > 0) {
		return c
	}
	out := &PostgresProxyConfig{}
	if c != nil {
		out = c.DeepCopy()
	}
	out.TrustedCIDRs = slices.Clone(defaults)
	return out
}

// Args returns the multigateway flags for c, or nil when c sets nothing. Each
// flag is emitted only when set: gateway images older than multigres 3a88c5e6
// reject both flags at startup, so emitting an explicit default would
// crash-loop every cluster pinned to such an image. TrustedCIDRs is a set, so
// the CIDRs are sorted: reordering the list must not roll the gateway or
// replace the Lite pod.
func (c *PostgresProxyConfig) Args() []string {
	if c == nil {
		return nil
	}
	var args []string
	if c.TLSOffloadEnabled() {
		args = append(args, "--pg-tls-offload")
	}
	if len(c.TrustedCIDRs) > 0 {
		cidrs := slices.Sorted(slices.Values(c.TrustedCIDRs))
		args = append(args, "--pg-trusted-proxy-cidrs="+strings.Join(cidrs, ","))
	}
	return args
}

// ContainerConfig defines generic container configuration.
type ContainerConfig struct {
	// Resources defines the compute resource requirements.
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty,omitzero"`

	// RunAsUser sets the UID for the container process. For Postgres and
	// Multipooler, leaving this unset does not fall back to the image's own
	// user: the operator applies its own default numeric UID (shared between
	// the two so both can reach PGDATA), because pgctld declares USER
	// postgres by name and Kubernetes cannot enforce RunAsNonRoot without a
	// numeric UID. A custom image that runs as a different user must set
	// this explicitly - including when reusing a PersistentVolume whose data
	// is already owned by another UID, since a mismatch there fails the pod
	// at startup rather than at scheduling.
	// +optional
	// +kubebuilder:validation:Minimum=1
	RunAsUser *int64 `json:"runAsUser,omitempty"`

	// RunAsGroup sets the primary GID for the container process. Same
	// operator-supplied default and same caveats as RunAsUser.
	// +optional
	// +kubebuilder:validation:Minimum=0
	RunAsGroup *int64 `json:"runAsGroup,omitempty"`
}

// ============================================================================
// Backup Configuration Types
// ============================================================================

// BackupType defines the backup storage backend.
// +kubebuilder:validation:Enum=filesystem;s3
type BackupType string

const (
	// BackupTypeFilesystem uses a local PVC for pgBackRest backup storage.
	BackupTypeFilesystem BackupType = "filesystem"
	// BackupTypeS3 uses S3-compatible object storage for pgBackRest backup storage.
	BackupTypeS3 BackupType = "s3"
)

// BackupConfig defines the pgBackRest backup configuration.
// +kubebuilder:validation:XValidation:rule="self.type != 's3' || has(self.s3)",message="s3 config is required when type is 's3'"
// +kubebuilder:validation:XValidation:rule="self.type != 'filesystem' || has(self.filesystem)",message="filesystem config is required when type is 'filesystem'"
// +kubebuilder:validation:XValidation:rule="has(self.encryption) == has(oldSelf.encryption) && (!has(self.encryption) || self.encryption == oldSelf.encryption)",message="encryption is immutable and cannot be added, removed, or changed after creation"
type BackupConfig struct {
	// Type is the backup storage backend (filesystem or s3).
	Type BackupType `json:"type"`

	// Filesystem defines configuration for local/PVC-based backups.
	// Required when type is "filesystem".
	// +optional
	Filesystem *FilesystemBackupConfig `json:"filesystem,omitempty"`

	// S3 defines the S3-compatible storage configuration.
	// Required when type is "s3".
	// +optional
	S3 *S3BackupConfig `json:"s3,omitempty"`

	// PgBackRestTLS configures TLS certificates for pgBackRest inter-node communication.
	// Required for multi-replica shards where standbys connect to the primary's
	// pgBackRest server. When SecretName is set, the operator mounts that Secret directly.
	// When SecretName is empty, the operator auto-generates and rotates certificates.
	// +optional
	PgBackRestTLS *PgBackRestTLSConfig `json:"pgbackrestTLS,omitempty"`

	// Encryption enables client-side pgBackRest backup encryption.
	// +optional
	Encryption *BackupEncryptionConfig `json:"encryption,omitempty"`
}

// BackupEncryptionConfig defines client-side pgBackRest backup encryption settings.
type BackupEncryptionConfig struct {
	// SecretName references an existing Secret containing the cipher key
	// file under key "keys.json": a JSON document mapping backup
	// repository generation to passphrase, e.g. {"1": "<passphrase>"}.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	SecretName string `json:"secretName"`
}

// FilesystemBackupConfig defines settings for filesystem-based backups.
type FilesystemBackupConfig struct {
	// Path is the filesystem directory for backups.
	// Defaults to "/backups".
	// +optional
	Path string `json:"path,omitempty"`

	// Storage defines the PVC configuration for the backup volume.
	// This volume is shared by all pools in the shard.
	// +optional
	Storage StorageSpec `json:"storage,omitempty,omitzero"`
}

// S3BackupConfig defines S3-compatible backup storage settings.
// +kubebuilder:validation:XValidation:rule="!(has(self.serviceAccountName) && size(self.serviceAccountName) > 0 && has(self.credentialsSecret) && size(self.credentialsSecret) > 0)",message="serviceAccountName and credentialsSecret are mutually exclusive"
// +kubebuilder:validation:XValidation:rule="!(has(self.serviceAccountName) && size(self.serviceAccountName) > 0 && has(self.useEnvCredentials) && self.useEnvCredentials)",message="serviceAccountName and useEnvCredentials are mutually exclusive; IRSA credentials are handled automatically"
// +kubebuilder:validation:XValidation:rule="!(has(self.ca) && has(self.verifyTLS) && !self.verifyTLS)",message="ca and verifyTLS: false are mutually exclusive: a CA has no effect when the certificate is not verified"
type S3BackupConfig struct {
	// +kubebuilder:validation:MinLength=1
	Bucket string `json:"bucket"`
	// +kubebuilder:validation:MinLength=1
	Region string `json:"region"`
	// Endpoint is an S3-compatible service address: a bare host[:port] (uses TLS)
	// or https://host[:port] with an optional trailing slash. Omit for the AWS
	// default. Credentials, non-root paths, queries and fragments are not supported.
	// +optional
	Endpoint string `json:"endpoint,omitempty"`

	// KeyPrefix is the path below the bucket that holds the pgBackRest repositories.
	// Set "/" to restore from the legacy bucket root. New clusters default an empty
	// prefix or multiple slashes to clusters/<cluster UID>. Other explicit prefixes are
	// preserved. Clusters already reconciled by an older operator keep their paths,
	// including an empty prefix. Do not change a running cluster's repository path
	// without migrating its backups and stanza. Independent clusters sharing a
	// bucket must use distinct prefixes.
	// +optional
	KeyPrefix string `json:"keyPrefix,omitempty"`

	UseEnvCredentials bool `json:"useEnvCredentials,omitempty"`

	// CredentialsSecret is the name of the Secret containing AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY.
	// +optional
	CredentialsSecret string `json:"credentialsSecret,omitempty"`

	// ServiceAccountName is the name of the ServiceAccount to use for IRSA-based S3 authentication.
	// The ServiceAccount must exist in the same namespace and be annotated with
	// eks.amazonaws.com/role-arn pointing to an IAM role with S3 permissions.
	// The operator does NOT create this ServiceAccount; the user must create it externally.
	// +optional
	ServiceAccountName string `json:"serviceAccountName,omitempty"`

	// CA references a PEM trust bundle for an S3-compatible endpoint.
	// The pgBackRest sidecar mounts the bundle at /etc/pgbackrest/s3-ca/ca.crt
	// (S3CAFilePath). The effective database backup location records this
	// path as ca_file in topology.
	// A CA cannot be combined with verifyTLS: false. At a lower level it
	// replaces a CA or a verifyTLS: false set above.
	// +optional
	CA *S3CAReference `json:"ca,omitempty"`

	// VerifyTLS is the S3 certificate verification policy used by the
	// pgBackRest sidecar. An explicit false sets skip_tls_verify in the
	// effective database backup location in topology. At a lower level,
	// false replaces a CA set above, and true replaces a false set above
	// and keeps a CA.
	// +optional
	VerifyTLS *bool `json:"verifyTLS,omitempty"`
}

// S3CAReference names the key of a Secret or of a ConfigMap, in the cluster's
// namespace, that holds a PEM bundle of certificate authorities.
// +kubebuilder:validation:XValidation:rule="has(self.secret) != has(self.configMap)",message="exactly one of secret and configMap must be set"
type S3CAReference struct {
	// Secret references a key of a Secret.
	// +optional
	Secret *S3CAKeyReference `json:"secret,omitempty"`

	// ConfigMap references a key of a ConfigMap.
	// +optional
	ConfigMap *S3CAKeyReference `json:"configMap,omitempty"`
}

// S3CAKeyReference is one key of a Secret or ConfigMap.
type S3CAKeyReference struct {
	// Name is the name of the Secret or ConfigMap.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	Name string `json:"name"`

	// Key is the key that holds the PEM bundle. It defaults to ca.crt.
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[-._a-zA-Z0-9]+$`
	// +kubebuilder:validation:XValidation:rule="self != '.' && !self.startsWith('..')",message="must be a key a Secret or ConfigMap can have: not '.', and not starting with '..'"
	// +optional
	Key string `json:"key,omitempty"`
}

// PgBackRestTLSConfig configures TLS for pgBackRest inter-node communication.
type PgBackRestTLSConfig struct {
	// SecretName is the name of an existing Secret containing pgBackRest TLS certificates.
	// The Secret must contain three keys: ca.crt, tls.crt, tls.key.
	// This is directly compatible with cert-manager Certificate resources.
	// When empty, the operator generates and rotates certificates automatically.
	// +optional
	SecretName string `json:"secretName,omitempty"`
}

// PostgresPasswordSecretRef references a same-namespace Secret containing the
// final Postgres superuser password. The operator reads this Secret for
// password-file mounts but does not own, mutate, or delete it.
type PostgresPasswordSecretRef struct {
	// Name is the name of the Secret.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	Name string `json:"name"`

	// Key is the Secret data key containing the password.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[-._a-zA-Z0-9]+$`
	Key string `json:"key"`
}

// PostgresInitSecretsRef identifies a same-namespace Secret that pgctld applies after initdb. The operator does not own or delete it.
type PostgresInitSecretsRef struct {
	// Name is the Secret name.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	Name string `json:"name"`

	// Key is the JSON data key. Defaults to "init-secrets.json".
	// +optional
	// +kubebuilder:default="init-secrets.json"
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[-._a-zA-Z0-9]+$`
	Key string `json:"key,omitempty"`
}

// PostgresSecretMount mounts a same-namespace Secret into the postgres
// container. The operator does not create, validate, own, or delete the Secret.
// It must exist when the pod starts, or the kubelet cannot start the pod.
//
// The mount is read-only. Kubernetes never refreshes a subPath (Key) mount, and
// a process may read the files only at start. To change the content, point Name
// at a new Secret. The pod spec changes, so the operator replaces the pods.
// A change to the data of the referenced Secret does not restart pods. The
// kubelet does refresh a directory mount (no Key), but the process must re-read
// the files itself.
//
// MountPath must not match a path that the operator already mounts.
type PostgresSecretMount struct {
	// Name is the Secret name.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	Name string `json:"name"`

	// MountPath is the absolute path in the postgres container. It must not
	// end with a slash.
	// +kubebuilder:validation:MinLength=2
	// +kubebuilder:validation:MaxLength=4096
	// +kubebuilder:validation:Pattern=`^/([^/]+/)*[^/]+$`
	MountPath string `json:"mountPath"`

	// Key is a Secret data key. When set, the operator mounts only this key as
	// a single file at MountPath (with subPath), and the other files in the
	// parent directory stay visible. When not set, the operator mounts the whole
	// Secret as a directory at MountPath.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[-._a-zA-Z0-9]+$`
	Key string `json:"key,omitempty"`
}

const (
	// CertSecretName is the Secret name used by cert-manager for the
	// multigateway TLS certificate, matching the non-HA project convention.
	// Referenced by both the Certificate spec and the Deployment volume.
	CertSecretName = "generated-certs"

	// Component certificate names used for internal gRPC TLS/mTLS.
	ComponentMultiAdminTLS   = "multiadmin"
	ComponentMultiGatewayTLS = "multigateway"
	ComponentMultiOrchTLS    = "multiorch"
	ComponentMultiPoolerTLS  = "multipooler"
	// ComponentOperatorTLS identifies the per-cluster client credential used by
	// the operator when it calls that cluster's multipoolers.
	ComponentOperatorTLS = "multigres-operator"

	// InternalTLSIdentityDomain is the logical DNS suffix used for internal
	// component identities. These names are verified through an explicit gRPC
	// server-name override and are not expected to resolve through cluster DNS.
	InternalTLSIdentityDomain = "multigres.internal"
)

// ComponentCertSecretName returns the cert-manager Secret name for an internal
// component certificate. By convention this is the same value as the CN/SAN
// returned by ComponentCertCommonName.
func ComponentCertSecretName(component, clusterName, namespace string) string {
	return ComponentCertCommonName(component, clusterName, namespace)
}

// ComponentCertCommonName returns the logical DNS identity used as CN/SAN for
// an internal component certificate. It is intentionally independent of the
// end user facing CertCommonName and the workload's k8s routing name.
func ComponentCertCommonName(component, clusterName, namespace string) string {
	if component == "" || clusterName == "" || namespace == "" {
		return ""
	}
	return component + "." + clusterName + "." + namespace + "." + InternalTLSIdentityDomain
}

// TopoServerCertName returns the cert-manager Certificate name for a topology
// server's own serving certificate.
func TopoServerCertName(toposerverName string) string {
	if toposerverName == "" {
		return ""
	}
	return toposerverName + "-topo-server-tls"
}

// TopoServerCertSecretName returns the Secret name cert-manager writes the
// topology server's serving certificate into. By convention it matches the
// Certificate name.
func TopoServerCertSecretName(toposerverName string) string {
	return TopoServerCertName(toposerverName)
}

// TopoClientCertName returns the cert-manager Certificate name for the client
// credential a Multigres cluster presents to its topology server.
func TopoClientCertName(clusterName string) string {
	if clusterName == "" {
		return ""
	}
	return clusterName + "-topo-client-tls"
}

// TopoClientCertSecretName returns the Secret name cert-manager writes the
// topology client credential into. cert-manager stores ca.crt alongside
// tls.crt and tls.key, so this one Secret is both the client keypair and the
// CA bundle that verifies the topology server.
func TopoClientCertSecretName(clusterName string) string {
	return TopoClientCertName(clusterName)
}

// ============================================================================
// Domain Specific Types (Strong Typing)
// ============================================================================

// DatabaseName is a validated name for a logical database within a MultigresCluster.
// +kubebuilder:validation:MinLength=1
// +kubebuilder:validation:MaxLength=30
// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
type DatabaseName string

// TableGroupName is a validated name for a table group within a database.
// +kubebuilder:validation:MinLength=1
// +kubebuilder:validation:MaxLength=25
// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
type TableGroupName string

// ShardName is a validated name for a shard within a table group.
// +kubebuilder:validation:MinLength=1
// +kubebuilder:validation:MaxLength=25
// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
type ShardName string

// PoolName is a validated name for a connection pool within a shard.
// +kubebuilder:validation:MinLength=1
// +kubebuilder:validation:MaxLength=25
// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
type PoolName string

// CellName is a validated name for a cell (availability zone unit) within a cluster.
// +kubebuilder:validation:MinLength=1
// +kubebuilder:validation:MaxLength=30
// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
// +kubebuilder:validation:XValidation:rule="self != 'global'",message="cell name 'global' is reserved for the global topology"
type CellName string

// InitdbArgs carries extra arguments to initdb during PostgreSQL data directory
// initialization.
// Its --wal-segsize also sets the pgBackRest sidecar WAL segment size on every
// reconcile and must not change after initialization.
// +kubebuilder:validation:MaxLength=512
type InitdbArgs string

// PostgresConfigRef references a ConfigMap whose postgresql.conf lines are
// merged into the operator-rendered config. The referenced ConfigMap must exist
// in the same namespace as the MultigresCluster. This type is deprecated in
// favor of the inline spec.postgresConfig map; it remains supported for backward
// compatibility and will be removed in a future version.
type PostgresConfigRef struct {
	// Name is the name of the ConfigMap.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`

	// Key is the key within the ConfigMap's data that contains the postgresql.conf content.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Key string `json:"key"`
}

// IPAddress is a validated IPv4 or IPv6 address string.
// +kubebuilder:validation:MinLength=3
// +kubebuilder:validation:MaxLength=45
// +kubebuilder:validation:Pattern=`^(([0-9]{1,3}\.){3}[0-9]{1,3})$|^(([0-9a-fA-F]{0,4}:){2,7}[0-9a-fA-F]{0,4})$`
type IPAddress string

// ZoneID is the cloud provider availability zone ID (e.g. use1-az1).
// Unlike zone names, zone IDs are consistent across AWS accounts.
// +kubebuilder:validation:MinLength=1
// +kubebuilder:validation:MaxLength=63
type ZoneID string

// Region is the cloud provider region identifier.
// +kubebuilder:validation:MinLength=1
// +kubebuilder:validation:MaxLength=63
type Region string

// TemplateRef is a reference to a named template resource (CoreTemplate, CellTemplate, or ShardTemplate).
// +kubebuilder:validation:MinLength=1
// +kubebuilder:validation:MaxLength=63
type TemplateRef string

// ImageRef is a container image reference.
// +kubebuilder:validation:MinLength=1
// +kubebuilder:validation:MaxLength=512
type ImageRef string

// LogLevel is a validated log level string for multigres components.
// +kubebuilder:validation:Enum=debug;info;warn;error
type LogLevel string

// ComponentLogLevels configures the --log-level flag for each multigres data-plane component.
// All fields are optional; unset fields default to "info" via the admission webhook.
type ComponentLogLevels struct {
	// +optional
	Pgctld LogLevel `json:"pgctld,omitempty"`
	// +optional
	Multipooler LogLevel `json:"multipooler,omitempty"`
	// +optional
	Multiorch LogLevel `json:"multiorch,omitempty"`
	// +optional
	Multiadmin LogLevel `json:"multiadmin,omitempty"`
	// +optional
	Multigateway LogLevel `json:"multigateway,omitempty"`
}

// PoolType constrains the allowed pool access patterns.
// +kubebuilder:validation:Enum=readWrite
type PoolType string

// Phase represents the lifecycle state of a Multigres resource.
// +kubebuilder:validation:Enum=Initializing;Progressing;Healthy;Degraded;Unknown
type Phase string

const (
	PhaseInitializing Phase = "Initializing" // Resource is being created
	PhaseProgressing  Phase = "Progressing"  // Desired state not yet achieved (rolling update)
	PhaseHealthy      Phase = "Healthy"      // Desired state reached
	PhaseDegraded     Phase = "Degraded"     // Resource is failing / crashing
	PhaseUnknown      Phase = "Unknown"
)

const (
	// AnnotationPendingDeletion is set by the TableGroup controller on a Shard
	// that should be gracefully drained before deletion. The shard controller
	// drains all pods and sets ConditionReadyForDeletion when complete.
	AnnotationPendingDeletion = "multigres.com/pending-deletion"

	// FinalizerClusterCleanup is the finalizer added to MultigresCluster
	// resources to ensure the controller can coordinate graceful child
	// teardown (PendingDeletion → ReadyForDeletion → Delete) before the
	// parent is removed from the API server.
	FinalizerClusterCleanup = "multigres.com/cluster-cleanup"

	// ConditionReadyForDeletion is set to True on a Shard once all pods have
	// been drained. The TableGroup controller waits for this condition before
	// calling Delete on the Shard CR.
	ConditionReadyForDeletion = "ReadyForDeletion"

	// ConditionDeletionBlocked is set on a parent resource when a child with
	// PendingDeletion has not set ReadyForDeletion within the escalation
	// timeout. The parent emits a Warning event but does not force-delete;
	// operator intervention is required.
	ConditionDeletionBlocked = "DeletionBlocked"

	// ConditionTerminalError is set when a controller encounters a permanent
	// configuration error. A backup-location error does not gate reconciliation.
	ConditionTerminalError = "TerminalError"
)

// MergePVCDeletionPolicy merges child and parent policies with child taking precedence.
// If child is nil, returns parent. If both nil, returns nil (caller uses default Retain).
func MergePVCDeletionPolicy(child, parent *PVCDeletionPolicy) *PVCDeletionPolicy {
	if child == nil {
		return parent
	}

	// Child exists, create merged policy
	merged := &PVCDeletionPolicy{}

	// Merge WhenDeleted
	if child.WhenDeleted != "" {
		merged.WhenDeleted = child.WhenDeleted
	} else if parent != nil {
		merged.WhenDeleted = parent.WhenDeleted
	}

	// Merge WhenScaled
	if child.WhenScaled != "" {
		merged.WhenScaled = child.WhenScaled
	} else if parent != nil {
		merged.WhenScaled = parent.WhenScaled
	}

	// If merged is empty, return nil (let caller use defaults)
	if merged.WhenDeleted == "" && merged.WhenScaled == "" {
		return nil
	}

	return merged
}

// MergeDurabilityPolicy returns the child durability policy when set, otherwise parent.
func MergeDurabilityPolicy(child, parent string) string {
	if child != "" {
		return child
	}
	return parent
}

// MergeBackupConfig merges child and parent backup config with child taking precedence.
// Implements deep merge logic where appropriate.
func MergeBackupConfig(child, parent *BackupConfig) *BackupConfig {
	if child == nil && parent == nil {
		return nil
	}
	if child == nil {
		return parent.DeepCopy()
	}
	if parent == nil {
		return child.DeepCopy()
	}

	// Start with parent config as base
	merged := parent.DeepCopy()

	// If child changes the type, it fully replaces the parent config
	if child.Type != "" && child.Type != parent.Type {
		return child.DeepCopy()
	}

	// If types match (or child adopts parent type), merge details
	if child.Type != "" {
		merged.Type = child.Type
	}

	switch merged.Type {
	case BackupTypeFilesystem:
		if merged.Filesystem == nil {
			merged.Filesystem = &FilesystemBackupConfig{}
		}
		if child.Filesystem != nil {
			if child.Filesystem.Path != "" {
				merged.Filesystem.Path = child.Filesystem.Path
			}
			// Storage spec replacement
			if child.Filesystem.Storage.Size != "" {
				merged.Filesystem.Storage.Size = child.Filesystem.Storage.Size
			}
			if child.Filesystem.Storage.Class != "" {
				merged.Filesystem.Storage.Class = child.Filesystem.Storage.Class
			}
			if len(child.Filesystem.Storage.AccessModes) > 0 {
				merged.Filesystem.Storage.AccessModes = child.Filesystem.Storage.AccessModes
			}
		}
	case BackupTypeS3:
		if merged.S3 == nil {
			merged.S3 = &S3BackupConfig{}
		}
		if child.S3 != nil {
			if child.S3.Bucket != "" {
				merged.S3.Bucket = child.S3.Bucket
			}
			if child.S3.Region != "" {
				merged.S3.Region = child.S3.Region
			}
			if child.S3.Endpoint != "" {
				merged.S3.Endpoint = child.S3.Endpoint
			}
			if child.S3.KeyPrefix != "" {
				merged.S3.KeyPrefix = child.S3.KeyPrefix
			}
			// Bool fields are tricky in merge (is false explicitly set or default?)
			// For simplicity in v1alpha1, we assume if struct is present, we take the value
			merged.S3.UseEnvCredentials = child.S3.UseEnvCredentials
			if child.S3.CredentialsSecret != "" {
				merged.S3.CredentialsSecret = child.S3.CredentialsSecret
			}
			if child.S3.ServiceAccountName != "" {
				merged.S3.ServiceAccountName = child.S3.ServiceAccountName
			}
			merged.S3.inheritTLSTrust(child.S3)
		}
	}

	if child.PgBackRestTLS != nil {
		merged.PgBackRestTLS = child.PgBackRestTLS.DeepCopy()
	}

	if child.Encryption != nil {
		merged.Encryption = child.Encryption.DeepCopy()
	}

	return merged
}

// NormalizeResources replaces a resources block whose requests, limits and
// claims are all empty with the zero value. Such a block asks for nothing, but
// a non-nil empty map makes it non-zero, so omitzero would not leave it out of
// a server-side apply. It is for the apply boundary only; see ForApply.
func NormalizeResources(r *corev1.ResourceRequirements) {
	if len(r.Requests) == 0 && len(r.Limits) == 0 && len(r.Claims) == 0 {
		*r = corev1.ResourceRequirements{}
	}
}
