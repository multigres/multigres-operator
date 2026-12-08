package toposerver

import (
	"context"
	"fmt"
	"slices"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/multigres/multigres-operator/api/v1alpha1"
)

const (
	etcdClientAllowedHostname = "ETCD_CLIENT_CERT_ALLOWED_HOSTNAME"
	etcdPeerAllowedCN         = "ETCD_PEER_CERT_ALLOWED_CN"
)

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
