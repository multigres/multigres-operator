// Package multigresbackup implements the attempt controller: it starts one
// backup through multiadmin per MultigresBackup and follows it to the end.
package multigresbackup

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"

	multiadminpb "github.com/multigres/multigres/go/pb/multiadmin"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/retry"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	backuphandler "github.com/multigres/multigres-operator/pkg/backup-handler"
	"github.com/multigres/multigres-operator/pkg/backup-handler/multiadmin"
	"github.com/multigres/multigres-operator/pkg/features"
)

const (
	// PendingRequeue is how often a queued attempt checks whether it is first
	// in line.
	PendingRequeue = 15 * time.Second
	// RunningRequeue is how often a running attempt polls multiadmin.
	RunningRequeue = 30 * time.Second
	// LostGrace is how long GetBackupJobStatus must keep answering NotFound
	// before the attempt is marked Lost. Multiadmin's NotFound also covers
	// transient pooler-selection and RPC failures, so one NotFound is not
	// proof that the backup is gone.
	LostGrace = 10 * time.Minute
	// rpcTimeout bounds each multiadmin call.
	rpcTimeout = 30 * time.Second
	// maxErrorBackoff caps the backoff for temporary errors.
	maxErrorBackoff = 5 * time.Minute
)

// Reconciler drives MultigresBackup through Pending → Triggering → Running →
// Succeeded/Failed.
type Reconciler struct {
	client.Client
	APIReader  client.Reader
	Scheme     *runtime.Scheme
	Recorder   record.EventRecorder
	Multiadmin multiadmin.Factory
	Gate       features.Gate
	// Now is the clock; nil means time.Now.
	Now func() time.Time

	shards shardLocks
}

func (r *Reconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// Reconcile implements reconcile.Reconciler.
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	l := log.FromContext(ctx)

	backup := &multigresv1alpha1.MultigresBackup{}
	if err := r.Get(ctx, req.NamespacedName, backup); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if gated, err := r.Gate.Gated(ctx, r.Client, backup); gated || err != nil {
		return ctrl.Result{}, err
	}
	if backup.Status.Phase.Finished() || !backup.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	cluster := &multigresv1alpha1.MultigresCluster{}
	err := r.Get(ctx, client.ObjectKey{
		Namespace: backup.Namespace,
		Name:      backup.Spec.ClusterRef.Name,
	}, cluster)
	switch {
	case apierrors.IsNotFound(err):
		cluster = nil
	case err != nil:
		return ctrl.Result{}, err
	case !cluster.DeletionTimestamp.IsZero():
		cluster = nil
	}

	switch backup.Status.Phase {
	case "":
		return r.initialize(ctx, backup, cluster)
	case multigresv1alpha1.BackupPhasePending:
		if cluster == nil {
			return r.fail(ctx, backup, multigresv1alpha1.BackupReasonClusterNotFound,
				fmt.Sprintf("MultigresCluster %q is missing or being deleted",
					backup.Spec.ClusterRef.Name))
		}
		return r.reconcilePending(ctx, backup, cluster)
	case multigresv1alpha1.BackupPhaseTriggering:
		// A previous reconcile saved Triggering and then made, or tried to
		// make, the Backup call without saving its result. Calling Backup again
		// could start a second backup that cancels the first, so the outcome is
		// unknown and the schedule retries with a new object.
		return r.fail(ctx, backup, multigresv1alpha1.BackupReasonTriggerOutcomeUnknown,
			"found in Triggering without a job ID; the Backup call's outcome is unknown")
	case multigresv1alpha1.BackupPhaseRunning:
		if cluster == nil {
			return r.fail(ctx, backup, multigresv1alpha1.BackupReasonClusterNotFound,
				fmt.Sprintf("MultigresCluster %q is missing or being deleted",
					backup.Spec.ClusterRef.Name))
		}
		res, err := r.reconcileRunning(ctx, backup, cluster)
		if backup.Status.Phase.Finished() || backup.Status.StartTime == nil {
			return res, err
		}
		deadline := backup.Status.StartTime.Add(
			time.Duration(backup.Spec.Timeout()) * time.Second,
		)
		if !r.now().After(deadline) {
			return res, err
		}
		return r.fail(ctx, backup, multigresv1alpha1.BackupReasonTimeout,
			fmt.Sprintf("still running after %ds", backup.Spec.Timeout()))
	default:
		l.Info("unknown phase; ignoring", "phase", backup.Status.Phase)
		return ctrl.Result{}, nil
	}
}

// initialize labels the attempt for the per-shard queue, gives a manual
// backup an owner reference to its cluster, and moves it to Pending.
func (r *Reconciler) initialize(
	ctx context.Context,
	backup *multigresv1alpha1.MultigresBackup,
	cluster *multigresv1alpha1.MultigresCluster,
) (ctrl.Result, error) {
	base := backup.DeepCopy()
	changed := false
	if backup.Labels == nil {
		backup.Labels = map[string]string{}
	}
	for k, v := range backuphandler.BackupShardLabels(backup) {
		if backup.Labels[k] != v {
			backup.Labels[k] = v
			changed = true
		}
	}
	if _, ok := backup.Labels[multigresv1alpha1.LabelBackupTrigger]; !ok {
		trigger := multigresv1alpha1.BackupTriggerManual
		if backup.Spec.ScheduledTime != nil {
			trigger = multigresv1alpha1.BackupTriggerScheduled
		}
		backup.Labels[multigresv1alpha1.LabelBackupTrigger] = trigger
		changed = true
	}
	if cluster != nil && metav1.GetControllerOf(backup) == nil {
		// Manual backups are garbage-collected with their cluster.
		if err := controllerutil.SetControllerReference(cluster, backup, r.Scheme); err != nil {
			return ctrl.Result{}, err
		}
		changed = true
	}
	if changed {
		// A merge patch of the metadata only. An Update would send the whole
		// spec back, and omitempty fields the creator set explicitly (such as
		// forcePrimary: false) would read as a spec change and fail the
		// immutability rule, leaving the attempt stuck without a phase.
		if err := r.Patch(ctx, backup, client.MergeFrom(base)); err != nil {
			return ctrl.Result{}, err
		}
	}

	backup.Status.Phase = multigresv1alpha1.BackupPhasePending
	if err := r.Status().Update(ctx, backup); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: time.Millisecond}, nil
}

// reconcilePending enforces the per-shard queue and triggers the backup once
// this attempt is first in line.
func (r *Reconciler) reconcilePending(
	ctx context.Context,
	backup *multigresv1alpha1.MultigresBackup,
	cluster *multigresv1alpha1.MultigresCluster,
) (ctrl.Result, error) {
	// one attempt per shard at a time checks the queue and saves Triggering,
	// so two attempts cannot each find themselves first in line.
	unlock := sync.OnceFunc(r.shards.lock(backup))
	defer unlock()

	blocker, err := r.blockedBy(ctx, r.Client, backup)
	if err == nil && blocker == nil && r.APIReader != nil {
		// first in line according to the cache: confirm against the API
		// server, so an attempt created or triggered moments ago is not missed.
		blocker, err = r.blockedBy(ctx, r.APIReader, backup)
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	if blocker != nil {
		msg := fmt.Sprintf("waiting for %s", blocker.Name)
		if backup.Status.Message != msg {
			backup.Status.Message = msg
			if err := r.Status().Update(ctx, backup); err != nil {
				return ctrl.Result{}, err
			}
		}
		return ctrl.Result{RequeueAfter: PendingRequeue}, nil
	}

	// save Triggering before the RPC. The optimistic-concurrency check on this
	// write also ensures only one reconcile goes on to call Backup.
	now := metav1.NewTime(r.now())
	backup.Status.Phase = multigresv1alpha1.BackupPhaseTriggering
	backup.Status.TriggerTime = &now
	backup.Status.Message = ""
	if err := r.Status().Update(ctx, backup); err != nil {
		return ctrl.Result{}, err
	}
	unlock() // not held during the Backup call
	backuphandler.PendingDuration.Observe(now.Sub(backup.CreationTimestamp.Time).Seconds())

	return r.trigger(ctx, backup, cluster)
}

// shardLocks holds one mutex per shard. The zero value is ready to use.
type shardLocks struct {
	m sync.Map // shard → *sync.Mutex
}

// lock takes the mutex of the attempt's shard and returns its unlock.
func (l *shardLocks) lock(backup *multigresv1alpha1.MultigresBackup) func() {
	key := fmt.Sprintf("%s/%s/%s/%s/%s", backup.Namespace, backup.Spec.ClusterRef.Name,
		backup.Spec.Database, backup.Spec.TableGroup, backup.Spec.Shard)
	mu, _ := l.m.LoadOrStore(key, &sync.Mutex{})
	mu.(*sync.Mutex).Lock()
	return mu.(*sync.Mutex).Unlock
}

// blockedBy returns the attempt this one must wait for: one that is in
// flight on the shard, or one ahead of it in the shard's queue.
func (r *Reconciler) blockedBy(
	ctx context.Context,
	reader client.Reader,
	backup *multigresv1alpha1.MultigresBackup,
) (*multigresv1alpha1.MultigresBackup, error) {
	others, err := backuphandler.ListShardBackups(ctx, reader, backup.Namespace,
		backup.Spec.ClusterRef.Name, string(backup.Spec.Database),
		string(backup.Spec.TableGroup), string(backup.Spec.Shard))
	if err != nil {
		return nil, err
	}
	for i := range others {
		other := &others[i]
		if other.UID == backup.UID || other.Status.Phase.Finished() {
			continue
		}
		inFlight := other.Status.Phase == multigresv1alpha1.BackupPhaseTriggering ||
			other.Status.Phase == multigresv1alpha1.BackupPhaseRunning
		if inFlight || backuphandler.QueuedBefore(other, backup) {
			return other, nil
		}
	}
	return nil, nil
}

// trigger makes the one Backup call for this attempt.
func (r *Reconciler) trigger(
	ctx context.Context,
	backup *multigresv1alpha1.MultigresBackup,
	cluster *multigresv1alpha1.MultigresCluster,
) (ctrl.Result, error) {
	ma, err := r.Multiadmin.ClientFor(ctx, cluster)
	if err != nil {
		// No call was made, so nothing was started.
		return r.fail(ctx, backup, multigresv1alpha1.BackupReasonTriggerRejected,
			fmt.Sprintf("connecting to multiadmin: %v", err))
	}
	rpcCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	resp, err := ma.Backup(rpcCtx, &multiadminpb.BackupRequest{
		Database:     string(backup.Spec.Database),
		TableGroup:   string(backup.Spec.TableGroup),
		Shard:        string(backup.Spec.Shard),
		Type:         string(backup.Spec.Type),
		ForcePrimary: backup.Spec.ForcePrimary,
	})
	if err != nil {
		switch status.Code(err) {
		case codes.FailedPrecondition, codes.InvalidArgument, codes.PermissionDenied,
			codes.Unauthenticated, codes.Unimplemented:
			return r.fail(ctx, backup, multigresv1alpha1.BackupReasonTriggerRejected,
				err.Error())
		default:
			return r.fail(ctx, backup, multigresv1alpha1.BackupReasonTriggerOutcomeUnknown,
				err.Error())
		}
	}
	if resp.GetJobId() == "" {
		return r.fail(ctx, backup, multigresv1alpha1.BackupReasonTriggerOutcomeUnknown,
			"multiadmin accepted the backup but returned no job ID")
	}

	now := metav1.NewTime(r.now())
	err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		backup.Status.Phase = multigresv1alpha1.BackupPhaseRunning
		backup.Status.JobID = resp.GetJobId()
		backup.Status.StartTime = &now
		updateErr := r.Status().Update(ctx, backup)
		if apierrors.IsConflict(updateErr) {
			if getErr := r.refresh(ctx, backup); getErr != nil {
				return getErr
			}
		}
		return updateErr
	})
	if err != nil {
		// The job is running but we could not record it. The next reconcile
		// finds Triggering without a job ID and fails the attempt.
		return ctrl.Result{}, err
	}
	r.Recorder.Eventf(backup, "Normal", "Triggered",
		"Started %s backup of %s/%s/%s (job %s)", backup.Spec.Type,
		backup.Spec.Database, backup.Spec.TableGroup, backup.Spec.Shard, resp.GetJobId())
	return ctrl.Result{RequeueAfter: RunningRequeue}, nil
}

// refresh replaces backup with its current state.
func (r *Reconciler) refresh(
	ctx context.Context,
	backup *multigresv1alpha1.MultigresBackup,
) error {
	reader := client.Reader(r.Client)
	if r.APIReader != nil {
		reader = r.APIReader
	}
	latest := &multigresv1alpha1.MultigresBackup{}
	if err := reader.Get(ctx, client.ObjectKeyFromObject(backup), latest); err != nil {
		return err
	}
	latest.DeepCopyInto(backup)
	return nil
}

// reconcileRunning polls the job until it finishes or is lost.
func (r *Reconciler) reconcileRunning(
	ctx context.Context,
	backup *multigresv1alpha1.MultigresBackup,
	cluster *multigresv1alpha1.MultigresCluster,
) (ctrl.Result, error) {
	now := r.now()

	ma, err := r.Multiadmin.ClientFor(ctx, cluster)
	if err != nil {
		return ctrl.Result{}, err // temporary, retried with backoff.
	}
	rpcCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	// include the shard so multiadmin can ask a pooler after a restart.
	resp, err := ma.GetBackupJobStatus(rpcCtx, &multiadminpb.GetBackupJobStatusRequest{
		JobId:      backup.Status.JobID,
		Database:   string(backup.Spec.Database),
		TableGroup: string(backup.Spec.TableGroup),
		Shard:      string(backup.Spec.Shard),
	})
	if status.Code(err) == codes.NotFound {
		if backup.Status.NotFoundSince == nil {
			t := metav1.NewTime(now)
			backup.Status.NotFoundSince = &t
			if err := r.Status().Update(ctx, backup); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: RunningRequeue}, nil
		}
		if now.Sub(backup.Status.NotFoundSince.Time) >= LostGrace {
			return r.fail(ctx, backup, multigresv1alpha1.BackupReasonLost,
				fmt.Sprintf("multiadmin has not known job %s for %s: %v",
					backup.Status.JobID, LostGrace, err))
		}
		return ctrl.Result{RequeueAfter: RunningRequeue}, nil
	}
	if err != nil {
		// one failed poll must never fail the attempt.
		return ctrl.Result{}, fmt.Errorf("polling backup job %s: %w", backup.Status.JobID, err)
	}

	if backup.Status.NotFoundSince != nil {
		backup.Status.NotFoundSince = nil
		if err := r.Status().Update(ctx, backup); err != nil {
			return ctrl.Result{}, err
		}
	}

	switch resp.GetStatus() {
	case multiadminpb.JobStatus_JOB_STATUS_COMPLETED:
		return r.reconcileCompleted(ctx, backup, ma, resp.GetBackupId())
	case multiadminpb.JobStatus_JOB_STATUS_FAILED:
		msg := resp.GetErrorMessage()
		if msg == "" {
			msg = "multiadmin reported the backup job failed"
		}
		return r.fail(ctx, backup, multigresv1alpha1.BackupReasonBackupFailed, msg)
	default:
		return ctrl.Result{RequeueAfter: RunningRequeue}, nil
	}
}

// reconcileCompleted settles an attempt whose job multiadmin reports
// COMPLETED. The job status is authoritative that the job finished, but the
// backup's metadata, and whether pgBackRest considers the backup itself
// complete, come from multiadmin's backup listing. Until the backup appears
// there with all its metadata, the attempt stays Running and polls again; the
// attempt's timeout bounds the wait.
func (r *Reconciler) reconcileCompleted(
	ctx context.Context,
	backup *multigresv1alpha1.MultigresBackup,
	ma multiadmin.Client,
	backupID string,
) (ctrl.Result, error) {
	if backupID == "" {
		return r.waitRunning(ctx, backup,
			"multiadmin reported the job completed without a backup ID")
	}

	rpcCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	list, err := ma.GetBackups(rpcCtx, &multiadminpb.GetBackupsRequest{
		Database:   string(backup.Spec.Database),
		TableGroup: string(backup.Spec.TableGroup),
		Shard:      string(backup.Spec.Shard),
	})
	if err != nil {
		// temporary, retried with backoff.
		return ctrl.Result{}, fmt.Errorf("listing backups for %s: %w", backupID, err)
	}

	var info *multiadminpb.BackupInfo
	for _, b := range list.GetBackups() {
		if b.GetBackupId() == backupID {
			info = b
			break
		}
	}
	if info == nil {
		return r.waitRunning(ctx, backup,
			fmt.Sprintf("backup %s is not in multiadmin's backup listing yet", backupID))
	}

	switch info.GetStatus() {
	case multiadminpb.BackupStatus_BACKUP_STATUS_COMPLETE:
		artifact, missing := backupArtifact(info)
		if len(missing) > 0 {
			return r.waitRunning(ctx, backup, fmt.Sprintf(
				"backup %s is listed without %v", backupID, missing))
		}
		return r.succeed(ctx, backup, backupID, artifact)
	case multiadminpb.BackupStatus_BACKUP_STATUS_FAILED,
		multiadminpb.BackupStatus_BACKUP_STATUS_INCOMPLETE:
		return r.fail(ctx, backup, multigresv1alpha1.BackupReasonBackupFailed, fmt.Sprintf(
			"job completed but pgBackRest reports backup %s as %s",
			backupID, info.GetStatus()))
	default:
		return r.waitRunning(ctx, backup, fmt.Sprintf(
			"backup %s has status %s in multiadmin's backup listing", backupID, info.GetStatus()))
	}
}

// backupArtifact converts a listed backup into the status metadata, and names
// any required fields multiadmin left empty.
func backupArtifact(
	info *multiadminpb.BackupInfo,
) (*multigresv1alpha1.BackupArtifact, []string) {
	var missing []string
	if info.GetStartLsn() == "" {
		missing = append(missing, "startLSN")
	}
	if info.GetStopLsn() == "" {
		missing = append(missing, "stopLSN")
	}
	if info.GetStartTimestamp() == nil {
		missing = append(missing, "startTime")
	}
	if info.GetStopTimestamp() == nil {
		missing = append(missing, "stopTime")
	}
	if info.GetBackupSizeBytes() > math.MaxInt64 {
		missing = append(missing, "sizeBytes")
	}
	if len(missing) > 0 {
		return nil, missing
	}
	return &multigresv1alpha1.BackupArtifact{
		StartLSN:        info.GetStartLsn(),
		StopLSN:         info.GetStopLsn(),
		SizeBytes:       int64(info.GetBackupSizeBytes()), //nolint:gosec // bounds-checked above
		PostgresVersion: info.GetPgVersion(),
		StartTime:       metav1.NewTime(info.GetStartTimestamp().AsTime()),
		StopTime:        metav1.NewTime(info.GetStopTimestamp().AsTime()),
	}, nil
}

// waitRunning keeps the attempt Running with an explanatory message and polls
// again.
func (r *Reconciler) waitRunning(
	ctx context.Context,
	backup *multigresv1alpha1.MultigresBackup,
	msg string,
) (ctrl.Result, error) {
	if backup.Status.Message != msg {
		backup.Status.Message = msg
		if err := r.Status().Update(ctx, backup); err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{RequeueAfter: RunningRequeue}, nil
}

func (r *Reconciler) succeed(
	ctx context.Context,
	backup *multigresv1alpha1.MultigresBackup,
	backupID string,
	artifact *multigresv1alpha1.BackupArtifact,
) (ctrl.Result, error) {
	now := metav1.NewTime(r.now())
	backup.Status.Phase = multigresv1alpha1.BackupPhaseSucceeded
	backup.Status.Reason = ""
	backup.Status.Message = ""
	backup.Status.BackupID = backupID
	backup.Status.Backup = artifact
	backup.Status.CompletionTime = &now
	meta.SetStatusCondition(&backup.Status.Conditions, metav1.Condition{
		Type:               multigresv1alpha1.BackupConditionComplete,
		Status:             metav1.ConditionTrue,
		Reason:             string(multigresv1alpha1.BackupPhaseSucceeded),
		Message:            fmt.Sprintf("backup %s completed", backupID),
		ObservedGeneration: backup.Generation,
	})
	if err := r.Status().Update(ctx, backup); err != nil {
		return ctrl.Result{}, err
	}
	r.observeFinished(backup)
	r.Recorder.Eventf(backup, "Normal", string(multigresv1alpha1.BackupPhaseSucceeded),
		"Backup %s completed", backupID)
	return ctrl.Result{}, nil
}

func (r *Reconciler) fail(
	ctx context.Context,
	backup *multigresv1alpha1.MultigresBackup,
	reason, message string,
) (ctrl.Result, error) {
	now := metav1.NewTime(r.now())
	backup.Status.Phase = multigresv1alpha1.BackupPhaseFailed
	backup.Status.Reason = reason
	backup.Status.Message = message
	backup.Status.CompletionTime = &now
	meta.SetStatusCondition(&backup.Status.Conditions, metav1.Condition{
		Type:               multigresv1alpha1.BackupConditionComplete,
		Status:             metav1.ConditionTrue,
		Reason:             string(multigresv1alpha1.BackupPhaseFailed),
		Message:            reason + ": " + message,
		ObservedGeneration: backup.Generation,
	})
	if err := r.Status().Update(ctx, backup); err != nil {
		return ctrl.Result{}, err
	}
	r.observeFinished(backup)
	r.Recorder.Event(backup, "Warning", reason, message)
	return ctrl.Result{}, nil
}

func (r *Reconciler) observeFinished(backup *multigresv1alpha1.MultigresBackup) {
	backuphandler.AttemptsTotal.WithLabelValues(
		string(backup.Status.Phase),
		backup.Status.Reason,
		string(backup.Spec.Type),
		backup.Labels[multigresv1alpha1.LabelBackupTrigger],
	).Inc()
	if backup.Status.StartTime != nil && backup.Status.CompletionTime != nil {
		backuphandler.AttemptDuration.Observe(
			backup.Status.CompletionTime.Sub(backup.Status.StartTime.Time).Seconds(),
		)
	}
}

// SetupWithManager registers the controller.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager, opts ...controller.Options) error {
	controllerOpts := controller.Options{
		MaxConcurrentReconciles: 10,
		RateLimiter: workqueue.NewTypedItemExponentialFailureRateLimiter[reconcile.Request](
			time.Second, maxErrorBackoff,
		),
	}
	if len(opts) > 0 {
		controllerOpts = opts[0]
	}
	b := ctrl.NewControllerManagedBy(mgr).
		Named("multigresbackup").
		For(&multigresv1alpha1.MultigresBackup{})
	return r.Gate.Wire(b, mgr, func() client.ObjectList {
		return &multigresv1alpha1.MultigresBackupList{}
	}).
		WithOptions(controllerOpts).
		Complete(r)
}
