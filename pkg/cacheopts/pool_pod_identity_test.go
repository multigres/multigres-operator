package cacheopts

import (
	"fmt"
	"runtime"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	clientcache "k8s.io/client-go/tools/cache"

	"github.com/multigres/multigres-operator/pkg/util/metadata"
)

func TestUnmanagedPoolPodSelector(t *testing.T) {
	sel := unmanagedPoolPodSelector()
	for _, tc := range []struct {
		name    string
		labels  labels.Set
		matches bool
	}{
		{"unlabelled", nil, false},
		{"no cluster identity", labels.Set{metadata.LabelAppComponent: metadata.ComponentShardPool}, false},
		{"unmanaged pool", labels.Set{metadata.LabelAppComponent: metadata.ComponentShardPool, metadata.LabelMultigresCluster: "demo"}, true},
		{"already cached", labels.Set{metadata.LabelAppComponent: metadata.ComponentShardPool, metadata.LabelMultigresCluster: "demo", metadata.LabelAppManagedBy: metadata.ManagedByMultigres}, false},
		{"non-pool", labels.Set{metadata.LabelAppComponent: "multiorch", metadata.LabelMultigresCluster: "demo"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := sel.Matches(tc.labels); got != tc.matches {
				t.Fatalf("selector match=%v, want %v", got, tc.matches)
			}
		})
	}
}

// BenchmarkUnmanagedPoolPodCacheFleet measures the retained heap of the
// supplemental metadata informer index at 5,000 clusters, with all three
// pool pods in every cluster missing their management label. It deliberately
// excludes transport buffers, Go process overhead and unrelated informers.
func BenchmarkUnmanagedPoolPodCacheFleet(b *testing.B) {
	const clusters, replicas = 5000, 3
	var retained float64
	for i := 0; i < b.N; i++ {
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		index := clientcache.NewIndexer(clientcache.MetaNamespaceKeyFunc,
			clientcache.Indexers{clientcache.NamespaceIndex: clientcache.MetaNamespaceIndexFunc})
		for c := range clusters {
			cluster := fmt.Sprintf("cluster-%05d", c)
			for r := range replicas {
				name := fmt.Sprintf("%s-postgres-default-pool-zone-a-%d", cluster, r)
				lbl := metadata.BuildStandardLabels(cluster, metadata.ComponentShardPool)
				delete(lbl, metadata.LabelAppManagedBy)
				lbl[metadata.LabelMultigresCluster] = cluster
				lbl[metadata.LabelMultigresDatabase] = "postgres"
				lbl[metadata.LabelMultigresTableGroup] = "default"
				lbl[metadata.LabelMultigresShard] = "0-inf"
				lbl[metadata.LabelMultigresCell] = "zone-a"
				lbl[metadata.LabelMultigresPool] = "default"
				pod := &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{
					Name:            name,
					Namespace:       cluster,
					UID:             types.UID(fmt.Sprintf("%032x", c*replicas+r)),
					Labels:          lbl,
					ResourceVersion: "1000001",
					Annotations:     map[string]string{metadata.AnnotationProjectRef: cluster},
				}}
				if err := index.Add(pod); err != nil {
					b.Fatal(err)
				}
			}
		}
		runtime.GC()
		runtime.ReadMemStats(&after)
		retained += float64(after.HeapAlloc) - float64(before.HeapAlloc)
		runtime.KeepAlive(index)
	}
	b.ReportMetric(clusters*replicas, "cached_pods")
	b.ReportMetric(retained/float64(b.N), "retained_B")
}
