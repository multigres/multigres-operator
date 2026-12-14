package toposerver

import (
	"context"
	"errors"
	"fmt"
	"slices"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/topology"
)

const (
	etcdClientAllowedHostname = "ETCD_CLIENT_CERT_ALLOWED_HOSTNAME"
	etcdPeerAllowedCN         = "ETCD_PEER_CERT_ALLOWED_CN"
)

var errAuthCredentialsPending = errors.New(
	"waiting for topology serving and administrator credentials",
)

// authListener is the client listener decision for one reconcile. blocked is
// why bootstrap cannot start, and is only set while the listener stays open.
type authListener struct {
	mode    ClientListener
	blocked error
}

// The restriction locks every tenant out until activation completes, so it is
// applied to a serving etcd only once nothing known can stall the activation.
func (r *TopoServerReconciler) planAuthListener(
	ctx context.Context, ts *api.TopoServer,
) (authListener, error) {
	if ts.Spec.Etcd == nil || !ts.Spec.TLS.IsEnabled() || !topology.AuthManaged(ts) ||
		ts.Status.AuthEnabled {
		return authListener{}, nil
	}
	restricted := authListener{mode: ClientListenerOperatorOnly}
	// Identities are recorded only behind the restriction. A server that has
	// them and reports authorization off was restored or changed by hand, and
	// an open listener would give every certificate the whole key space.
	if len(ts.Status.AuthIdentities) != 0 {
		return restricted, nil
	}
	sts := &appsv1.StatefulSet{}
	if err := r.maintenanceReader().Get(ctx, client.ObjectKeyFromObject(ts), sts); err != nil {
		if apierrors.IsNotFound(err) {
			return restricted, nil
		}
		return authListener{}, fmt.Errorf("reading topology StatefulSet: %w", err)
	}
	if sts.Status.Replicas == 0 {
		return restricted, nil
	}
	// Reverting a restriction already rolling out would restart members again
	// without restoring tenant access any sooner.
	if metav1.IsControlledBy(sts, ts) &&
		hasBootstrapListener(&sts.Spec.Template.Spec, servingCommonName(ts)) {
		return restricted, nil
	}
	enabled, err := r.authPreflight(ctx, ts)
	if err != nil {
		return authListener{blocked: err}, nil
	}
	if enabled {
		return authListener{}, nil
	}
	return restricted, nil
}

func (r *TopoServerReconciler) authPreflight(
	ctx context.Context, ts *api.TopoServer,
) (enabled bool, err error) {
	if err := r.authCredentialsReady(ctx, ts); err != nil {
		return false, err
	}
	if _, err := r.planTopologyAuth(ctx, ts, false); err != nil {
		return false, err
	}
	ctx, cancel := context.WithTimeout(ctx, authIdentityTimeout)
	defer cancel()
	maintenance, err := r.maintenanceClient(ctx, ts)
	if err != nil {
		return false, err
	}
	defer maintenance.Close()
	auth, ok := maintenance.(etcdAuthClient)
	if !ok {
		return false, fmt.Errorf("etcd client does not support authorization")
	}
	status, err := readEtcdAuthStatus(ctx, auth)
	if err != nil {
		return false, err
	}
	// Authorization that is already on needs no bootstrap fence. The pass
	// decides whether it is the operator's own interrupted activation.
	if status.Enabled {
		return true, nil
	}
	if etcdAuthClusterID(status) == "" {
		return false, fmt.Errorf("etcd auth status returned no cluster ID")
	}
	return false, checkEtcdAuthVersion(ctx, ts, maintenance, status.Header.ClusterId)
}

// Replacing every member closes watches opened before bootstrap.
func (r *TopoServerReconciler) authBootstrapReady(
	ctx context.Context, ts *api.TopoServer,
) (bool, error) {
	if r.APIReader == nil {
		return false, fmt.Errorf("checking authorization rollout requires an uncached API reader")
	}
	sts := &appsv1.StatefulSet{}
	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(ts), sts); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	peerCN := servingCommonName(ts)
	if !metav1.IsControlledBy(sts, ts) || !sts.DeletionTimestamp.IsZero() ||
		sts.Spec.Replicas == nil ||
		!hasBootstrapListener(&sts.Spec.Template.Spec, peerCN) {
		return false, nil
	}
	expected := DefaultReplicas
	if ts.Spec.Etcd != nil && ts.Spec.Etcd.Replicas != nil {
		expected = *ts.Spec.Etcd.Replicas
	}
	if expected < 1 || *sts.Spec.Replicas != expected ||
		sts.Status.ObservedGeneration != sts.Generation || sts.Status.Replicas != expected ||
		sts.Status.ReadyReplicas != expected || sts.Status.UpdatedReplicas != expected ||
		sts.Status.UpdateRevision == "" || sts.Status.CurrentRevision != sts.Status.UpdateRevision {
		return false, nil
	}
	selector, err := metav1.LabelSelectorAsSelector(sts.Spec.Selector)
	if err != nil {
		return false, fmt.Errorf("reading topology StatefulSet selector: %w", err)
	}
	var pods corev1.PodList
	if err := r.APIReader.List(
		ctx,
		&pods,
		client.InNamespace(ts.Namespace),
		client.MatchingLabelsSelector{Selector: selector},
	); err != nil {
		return false, err
	}
	expectedPods := make(map[string]bool, expected)
	for i := range expected {
		expectedPods[fmt.Sprintf("%s-%d", sts.Name, i)] = true
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !metav1.IsControlledBy(pod, sts) {
			continue
		}
		if !expectedPods[pod.Name] || !pod.DeletionTimestamp.IsZero() ||
			pod.Labels[appsv1.StatefulSetRevisionLabel] != sts.Status.UpdateRevision ||
			!hasBootstrapListener(&pod.Spec, peerCN) ||
			!slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
				return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
			}) {
			return false, nil
		}
		delete(expectedPods, pod.Name)
	}
	return len(expectedPods) == 0, nil
}

func hasBootstrapListener(spec *corev1.PodSpec, peerCN string) bool {
	for _, c := range spec.Containers {
		if c.Name != "etcd" {
			continue
		}
		var clientAuth, peerAuth, clientRestricted, peerRestricted bool
		for _, v := range c.Env {
			switch v.Name {
			case "ETCD_CLIENT_CERT_AUTH":
				clientAuth = v.Value == "true"
			case "ETCD_PEER_CLIENT_CERT_AUTH":
				peerAuth = v.Value == "true"
			case etcdClientAllowedHostname:
				if clientRestricted || v.Value != adminBootstrapDNSName {
					return false
				}
				clientRestricted = true
			case etcdPeerAllowedCN:
				if peerRestricted || v.Value != peerCN {
					return false
				}
				peerRestricted = true
			}
		}
		return clientAuth && peerAuth && clientRestricted && peerRestricted
	}
	return false
}
