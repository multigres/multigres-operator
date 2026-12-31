// Package backuphandler holds what the backup controllers share: metrics,
// labels and the per-shard queue rules.
package backuphandler

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

var (
	// AttemptsTotal counts finished attempts.
	AttemptsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "multigres_backup_attempts_total",
			Help: "Finished MultigresBackup attempts.",
		},
		[]string{"result", "reason", "type", "trigger"},
	)
	// AttemptDuration is the time from Running to finished.
	AttemptDuration = prometheus.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "multigres_backup_attempt_duration_seconds",
			Help:    "Time from multiadmin accepting a backup to the attempt finishing.",
			Buckets: prometheus.ExponentialBuckets(30, 2, 12), // 30s .. ~17h
		},
	)
	// PendingDuration is the time an attempt waited in Pending.
	PendingDuration = prometheus.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "multigres_backup_pending_seconds",
			Help:    "Time a MultigresBackup waited in the per-shard queue before triggering.",
			Buckets: prometheus.ExponentialBuckets(1, 3, 12), // 1s .. ~2d
		},
	)
)

func init() {
	metrics.Registry.MustRegister(
		AttemptsTotal,
		AttemptDuration,
		PendingDuration,
	)
}
