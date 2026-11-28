package cacheopts

import (
	"context"
	"fmt"
	"maps"
	"slices"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	metaclient "k8s.io/client-go/metadata"
	"k8s.io/client-go/metadata/metadatainformer"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"github.com/multigres/multigres-operator/pkg/util/metadata"
)

// NewUnmanagedPoolPodInformers supplements the main cache with metadata-only
// watches for cluster-labelled pool Pods lacking the operator management
// label. Watch the same namespaces as the manager, and run the informers under
// its shutdown context.
func NewUnmanagedPoolPodInformers(
	mgr manager.Manager, main cache.Options,
) ([]toolscache.SharedIndexInformer, error) {
	client, err := metaclient.NewForConfigAndClient(mgr.GetConfig(), mgr.GetHTTPClient())
	if err != nil {
		return nil, fmt.Errorf("create metadata client for unmanaged pool Pods: %w", err)
	}
	namespaces := slices.Sorted(maps.Keys(main.DefaultNamespaces))
	if len(namespaces) == 0 || slices.Contains(namespaces, cache.AllNamespaces) {
		namespaces = []string{metav1.NamespaceAll}
	}
	selector := unmanagedPoolPodSelector().String()
	informers := make([]toolscache.SharedIndexInformer, 0, len(namespaces))
	for _, namespace := range namespaces {
		// The consumer only uses identity metadata. Let the reflector read
		// the metadata watch directly, without an intermediate GVK fixup
		// that could block forwarding an event during shutdown.
		informer := metadatainformer.NewFilteredMetadataInformer(
			client, corev1.SchemeGroupVersion.WithResource("pods"), namespace, 0,
			toolscache.Indexers{toolscache.NamespaceIndex: toolscache.MetaNamespaceIndexFunc},
			func(opts *metav1.ListOptions) { opts.LabelSelector = selector },
		).Informer()
		if err := informer.SetTransform(cache.TransformStripManagedFields()); err != nil {
			return nil, fmt.Errorf("configure unmanaged pool Pod informer: %w", err)
		}
		if err := mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
			informer.RunWithContext(ctx)
			return nil
		})); err != nil {
			return nil, fmt.Errorf("register unmanaged pool Pod informer: %w", err)
		}
		informers = append(informers, informer)
	}
	return informers, nil
}

func unmanagedPoolPodSelector() labels.Selector {
	cluster, _ := labels.NewRequirement(metadata.LabelMultigresCluster, selection.Exists, nil)
	pool, _ := labels.NewRequirement(
		metadata.LabelAppComponent, selection.Equals, []string{metadata.ComponentShardPool},
	)
	unmanaged, _ := labels.NewRequirement(
		metadata.LabelAppManagedBy, selection.NotEquals, []string{metadata.ManagedByMultigres},
	)
	return labels.NewSelector().Add(*cluster, *pool, *unmanaged)
}
