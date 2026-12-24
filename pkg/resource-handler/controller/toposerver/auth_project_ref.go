package toposerver

import (
	"context"
	"errors"
	"slices"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/multigres/multigres-operator/pkg/util/metadata"
)

// clusterRefusal is a referencing cluster that an auth-managed server grants
// nothing, because it has no project reference or a root outside its project
// prefix. A derived root can sit inside another cluster's prefix. Once the
// listener is restricted or auth is active, a cluster whose own topology configuration cannot be authorized is
// refused too. Every refusal but a missing project reference has invalidConfig
// set.
type clusterRefusal struct {
	cluster       client.ObjectKey
	reason        string
	invalidConfig bool
	// strayCell says cluster is the key of a Cell that names no cluster, and
	// not of a cluster that may have the same name.
	strayCell bool
	// partial says an activation granted the roots that resolved.
	partial bool
}

var missingProjectRefReason = "has no " + metadata.AnnotationProjectRef + " annotation"

func newClusterRefusal(key client.ObjectKey, reason string) clusterRefusal {
	return clusterRefusal{
		cluster:       key,
		reason:        reason,
		invalidConfig: reason != missingProjectRefReason,
	}
}

func strayCellRefusal(key client.ObjectKey) clusterRefusal {
	return clusterRefusal{
		cluster:       key,
		reason:        "is a Cell with no owner and no " + metadata.LabelMultigresCluster + " label",
		invalidConfig: true,
		strayCell:     true,
	}
}

type refusedClustersError struct {
	refused []clusterRefusal
	// activating says the refusals came from an activation, which leaves the
	// refused clusters without a user.
	activating bool
}

func (e *refusedClustersError) Error() string {
	var refused, partial []string
	for _, refusal := range e.refused {
		part := refusal.cluster.String() + " " + refusal.reason
		if refusal.partial {
			partial = append(partial, part)
		} else {
			refused = append(refused, part)
		}
	}
	consequence := "keep the topology access they already have, and get no new access,"
	if e.activating {
		consequence = "get no topology access"
	}
	var messages []string
	if len(refused) > 0 {
		messages = append(messages, "refused clusters "+consequence+
			" until they are fixed or deleted: "+cappedList(refused, "; "))
	}
	if len(partial) > 0 {
		messages = append(messages, "clusters with a Cell that does not resolve get access "+
			"only to their other topology roots until they are fixed or deleted: "+
			cappedList(partial, "; "))
	}
	return strings.Join(messages, "; ")
}

func (e *refusedClustersError) invalidConfig() bool {
	return slices.ContainsFunc(e.refused, func(refusal clusterRefusal) bool {
		return refusal.invalidConfig
	})
}

func refusesCluster(refused []clusterRefusal, key client.ObjectKey) bool {
	return slices.ContainsFunc(refused, func(refusal clusterRefusal) bool {
		return !refusal.strayCell && refusal.cluster == key
	})
}

// clusterConfigError is a referencing cluster's own topology configuration that
// cannot be authorized, such as custom client credentials or a missing
// template. It is never a failed API read.
type clusterConfigError struct {
	err error
	// partial says the roots that did resolve were granted.
	partial bool
}

func (e *clusterConfigError) Error() string { return e.err.Error() }

func (e *clusterConfigError) Unwrap() error { return e.err }

// configRefusal refuses the cluster for a clusterConfigError when tolerate is
// set, so one tenant does not stop the others from reconciling. Otherwise, and
// for any other error, it returns err.
func configRefusal(tolerate bool, key client.ObjectKey, err error) (clusterRefusal, error) {
	var config *clusterConfigError
	if !tolerate || !errors.As(err, &config) {
		return clusterRefusal{}, err
	}
	return clusterRefusal{
		cluster:       key,
		reason:        "has a topology configuration that cannot be authorized: " + config.Error(),
		invalidConfig: true,
		partial:       config.partial,
	}, nil
}

// readFailureRecorder records reads that failed for a reason other than
// NotFound. Resolution errors seen after such a read are retried rather than
// treated as configuration, because the read may succeed next time.
type readFailureRecorder struct {
	client.Reader
	// err is the first failed read.
	err error
}

func (r *readFailureRecorder) Get(
	ctx context.Context,
	key client.ObjectKey,
	obj client.Object,
	opts ...client.GetOption,
) error {
	return r.record(r.Reader.Get(ctx, key, obj, opts...))
}

func (r *readFailureRecorder) List(
	ctx context.Context,
	list client.ObjectList,
	opts ...client.ListOption,
) error {
	return r.record(r.Reader.List(ctx, list, opts...))
}

func (r *readFailureRecorder) record(err error) error {
	if err != nil && !apierrors.IsNotFound(err) && r.err == nil {
		r.err = err
	}
	return err
}

func (r *readFailureRecorder) configError(err error) error {
	if r.err != nil {
		return err
	}
	return &clusterConfigError{err: err}
}
