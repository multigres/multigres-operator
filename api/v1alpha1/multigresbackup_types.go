/*
Copyright 2026.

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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ============================================================================
// RBAC Markers
// ============================================================================
//
// +kubebuilder:rbac:groups=multigres.com,resources=multigresbackups,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=multigres.com,resources=multigresbackups/status,verbs=get;update;patch

// ============================================================================
// Shared types
// ============================================================================

// BackupKind is the pgBackRest backup type (full, differential or incremental). Not to be confused with BackupType, the storage backend.
// +kubebuilder:validation:Enum=full;differential;incremental
type BackupKind string

const (
	BackupKindFull         BackupKind = "full"
	BackupKindDifferential BackupKind = "differential"
	BackupKindIncremental  BackupKind = "incremental"
)

// Strength orders backup types: a backup of a stronger type makes a
// concurrent request for a weaker one redundant (full > differential >
// incremental). Unknown types are the weakest.
func (t BackupKind) Strength() int {
	switch t {
	case BackupKindFull:
		return 3
	case BackupKindDifferential:
		return 2
	case BackupKindIncremental:
		return 1
	default:
		return 0
	}
}

// BackupClusterReference names the MultigresCluster a backup belongs to. The
// cluster must live in the same namespace.
type BackupClusterReference struct {
	// Name of the MultigresCluster.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Name string `json:"name"`
}

// DefaultBackupTimeoutSeconds is how long an attempt may stay Running when
// timeoutSeconds is unset, matching the CRD default.
const DefaultBackupTimeoutSeconds int64 = 14400

// Labels shared by MultigresBackup objects. Cluster, database, tablegroup and
// shard reuse the existing multigres.com/* label keys.
const (
	// LabelBackupSchedule names the MultigresBackupSchedule that created an
	// attempt. Absent on manual backups.
	LabelBackupSchedule = "multigres.com/backup-schedule"
	// LabelBackupTrigger is "scheduled" or "manual".
	LabelBackupTrigger = "multigres.com/trigger"

	BackupTriggerScheduled = "scheduled"
	BackupTriggerManual    = "manual"
)

// ============================================================================
// MultigresBackup
// ============================================================================

// MultigresBackupSpec describes one backup attempt. It is immutable.
// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="spec is immutable"
type MultigresBackupSpec struct {
	// ClusterRef is the MultigresCluster that owns the shard.
	ClusterRef BackupClusterReference `json:"clusterRef"`

	// Database is the name of the database to back up.
	Database DatabaseName `json:"database"`
	// TableGroup is the table group that holds the shard.
	TableGroup TableGroupName `json:"tableGroup"`
	// Shard is the shard to back up, for example "0-inf".
	Shard ShardName `json:"shard"`

	// Type of backup.
	Type BackupKind `json:"type"`

	// ForcePrimary forces the backup to run on the primary instead of a replica.
	// +optional
	ForcePrimary bool `json:"forcePrimary,omitempty"`

	// TimeoutSeconds bounds how long the attempt may stay Running.
	// +kubebuilder:default=14400
	// +kubebuilder:validation:Minimum=600
	// +optional
	TimeoutSeconds int64 `json:"timeoutSeconds,omitempty"`

	// ScheduledTime is the scheduled run this attempt belongs to. Unset for
	// manual backups.
	// +optional
	ScheduledTime *metav1.Time `json:"scheduledTime,omitempty"`

	// Attempt is the attempt number within the scheduled run.
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +optional
	Attempt int32 `json:"attempt,omitempty"`
}

// Timeout returns TimeoutSeconds or its default.
func (s *MultigresBackupSpec) Timeout() int64 {
	if s.TimeoutSeconds <= 0 {
		return DefaultBackupTimeoutSeconds
	}
	return s.TimeoutSeconds
}

// AttemptNumber returns Attempt or 1.
func (s *MultigresBackupSpec) AttemptNumber() int32 {
	if s.Attempt <= 0 {
		return 1
	}
	return s.Attempt
}

// BackupPhase is the lifecycle phase of a MultigresBackup.
// +kubebuilder:validation:Enum=Pending;Triggering;Running;Succeeded;Failed
type BackupPhase string

const (
	BackupPhasePending    BackupPhase = "Pending"
	BackupPhaseTriggering BackupPhase = "Triggering"
	BackupPhaseRunning    BackupPhase = "Running"
	BackupPhaseSucceeded  BackupPhase = "Succeeded"
	BackupPhaseFailed     BackupPhase = "Failed"
)

// Finished reports whether the phase is terminal.
func (p BackupPhase) Finished() bool {
	return p == BackupPhaseSucceeded || p == BackupPhaseFailed
}

// Failure reasons for MultigresBackup.
const (
	BackupReasonClusterNotFound       = "ClusterNotFound"
	BackupReasonTriggerRejected       = "TriggerRejected"
	BackupReasonTriggerOutcomeUnknown = "TriggerOutcomeUnknown"
	BackupReasonBackupFailed          = "BackupFailed"
	BackupReasonLost                  = "Lost"
	BackupReasonTimeout               = "Timeout"

	// BackupConditionComplete is True once the attempt finished, with the
	// phase as reason.
	BackupConditionComplete = "Complete"
)

// BackupArtifact is the metadata of a completed backup, as pgBackRest
// records it. It is what a consumer needs to catalogue the backup without
// querying multiadmin.
type BackupArtifact struct {
	// StartLSN is the WAL position at which the backup started.
	StartLSN string `json:"startLSN"`

	// StopLSN is the WAL position at which the backup stopped.
	StopLSN string `json:"stopLSN"`

	// SizeBytes is the size of the backup.
	SizeBytes int64 `json:"sizeBytes"`

	// PostgresVersion is the Postgres major version that was backed up.
	// +optional
	PostgresVersion string `json:"postgresVersion,omitempty"`

	// StartTime is when pgBackRest started the backup.
	StartTime metav1.Time `json:"startTime"`

	// StopTime is when pgBackRest finished the backup.
	StopTime metav1.Time `json:"stopTime"`
}

// MultigresBackupStatus defines the observed state of one attempt.
type MultigresBackupStatus struct {
	// +optional
	Phase BackupPhase `json:"phase,omitempty"`

	// Reason is set on Failed.
	// +optional
	Reason string `json:"reason,omitempty"`

	// +optional
	Message string `json:"message,omitempty"`

	// JobID is multiadmin's job ID for the backup.
	// +optional
	JobID string `json:"jobID,omitempty"`

	// BackupID is the pgBackRest backup label once the backup completed.
	// +optional
	BackupID string `json:"backupID,omitempty"`

	// Backup describes the backup this attempt produced, as reported by
	// multiadmin's backup listing. Set on Succeeded.
	// +optional
	Backup *BackupArtifact `json:"backup,omitempty"`

	// TriggerTime is when the attempt entered Triggering, saved before the
	// Backup RPC.
	// +optional
	TriggerTime *metav1.Time `json:"triggerTime,omitempty"`

	// StartTime is when multiadmin accepted the backup.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`

	// CompletionTime is when the attempt finished.
	// +optional
	CompletionTime *metav1.Time `json:"completionTime,omitempty"`

	// NotFoundSince is when GetBackupJobStatus first started returning
	// NotFound without a successful status since. Multiadmin's NotFound does
	// not prove the job is gone, so the attempt is only marked Lost after a
	// grace period.
	// +optional
	NotFoundSince *metav1.Time `json:"notFoundSince,omitempty"`

	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=mgb
// +kubebuilder:printcolumn:name="Cluster",type="string",JSONPath=".spec.clusterRef.name"
// +kubebuilder:printcolumn:name="Shard",type="string",JSONPath=".spec.shard"
// +kubebuilder:printcolumn:name="Type",type="string",JSONPath=".spec.type"
// +kubebuilder:printcolumn:name="Phase",type="string",JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Reason",type="string",JSONPath=".status.reason"
// +kubebuilder:printcolumn:name="Backup",type="string",JSONPath=".status.backupID"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// MultigresBackup is one backup attempt of one shard, scheduled or manual.
type MultigresBackup struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   MultigresBackupSpec   `json:"spec"`
	Status MultigresBackupStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// MultigresBackupList contains a list of MultigresBackup.
type MultigresBackupList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []MultigresBackup `json:"items"`
}

func init() {
	SchemeBuilder.Register(&MultigresBackup{}, &MultigresBackupList{})
}
