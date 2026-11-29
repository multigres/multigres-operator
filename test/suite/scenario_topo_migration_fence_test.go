package suite

import (
	"fmt"
	"testing"
	"time"

	cm "github.com/multigres/multigres/go/pb/clustermetadata"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/features"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
)

func TestGlobalTopoMove_RollbackInvalidatesPersistedDrain(t *testing.T) {
	t.Run("unstamped", func(t *testing.T) { testTopologyRollback(t, false) })
	t.Run("lost-hold", func(t *testing.T) { testTopologyRollback(t, true) })
}

func testTopologyRollback(t *testing.T, loseHold bool) {
	c := newCase(t)
	cluster := c.MinimalCluster("topo-rollback")
	c.WaitForClusterHealthy(cluster)
	sourceShard := c.firstShard()
	old, next := c.shardTopo(), c.externalTopoFor()
	original, err := c.poolPods()
	c.NoError(err, "snapshot old pool pods")
	entries, err := topo.Store(old).GetMultipoolersByCell(t.Context(), defaultSimCell, nil)
	c.NoError(err, "read source topology")
	var primary string
	for _, entry := range entries {
		if entry.GetRoutingState().GetRole() == cm.RoutingRole_ROUTING_ROLE_PRIMARY {
			primary = entry.GetId().GetName()
		}
	}
	c.True(primary != "", "source topology must report a primary")
	c.updateCluster(cluster, func(got *MultigresCluster) {
		got.Spec.GlobalTopoServer = externalTopoSpec(next)
	})
	c.Eventually(
		30*time.Second,
		"migration on hold",
		func() error { return c.topologyMigrationBlock(next) },
	)

	for i := range original {
		pod := original[i].DeepCopy()
		base := pod.DeepCopy()
		state := metadata.DrainStateRequested
		if pod.Name == primary {
			state = metadata.DrainStateReadyForDeletion
		}
		pod.Annotations[metadata.AnnotationDrainState] = state
		pod.Annotations[metadata.AnnotationDrainRequestedAt] = time.Now().UTC().Format(time.RFC3339)
		if loseHold && pod.Name == primary {
			pod.Annotations[metadata.AnnotationDrainOrigin] = fmt.Sprintf("%s/%d/%s",
				sourceShard.UID, sourceShard.Generation, pod.UID)
		}
		c.NoError(c.Patch(pod, client.MergeFrom(base)), "seed persisted drain on %s", pod.Name)
	}
	if loseHold {
		c.setMigrationShardPaused(sourceShard, true)
		live := c.getShard(sourceShard)
		base := live.DeepCopy()
		if !meta.RemoveStatusCondition(&live.Status.Conditions, "RollingUpdate") {
			c.Fatalf("Shard had no active hold to remove")
		}
		c.NoError(c.Client().Status().Patch(t.Context(), live, client.MergeFromWithOptions(base,
			client.MergeFromWithOptimisticLock{})), "erase only the workflow reporting condition")
	}
	c.updateCluster(cluster, func(got *MultigresCluster) { got.Spec.GlobalTopoServer = nil })
	if loseHold {
		c.Eventually(
			30*time.Second,
			"rollback reaches paused Shard without the hold condition",
			func() error {
				live := c.getShard(sourceShard)
				if c.shardTopo() != old || live.Generation <= sourceShard.Generation ||
					meta.FindStatusCondition(live.Status.Conditions, "RollingUpdate") != nil {
					return fmt.Errorf("rollback has not reached the paused Shard")
				}
				return nil
			},
		)
		c.setMigrationShardPaused(sourceShard, false)
	}
	c.Eventually(
		30*time.Second,
		"rollback clears old drains without replacing the source primary",
		func() error {
			for i := range original {
				oldPod := &original[i]
				var live corev1.Pod
				err := c.Get(client.ObjectKeyFromObject(oldPod), &live)
				if apierrors.IsNotFound(err) ||
					(err == nil && (live.UID != oldPod.UID || !live.DeletionTimestamp.IsZero())) {
					c.Fatalf("rollback disrupted %s (source primary %s): UID %s -> %s; %v",
						oldPod.Name, primary, oldPod.UID, live.UID, err)
				}
				if err != nil {
					return err
				}
				if live.Annotations[metadata.AnnotationDrainState] != "" ||
					live.Annotations[metadata.AnnotationDrainRequestedAt] != "" ||
					live.Annotations[metadata.AnnotationDrainOrigin] != "" {
					return fmt.Errorf(
						"%s still has drain intent %q",
						live.Name,
						live.Annotations[metadata.AnnotationDrainState],
					)
				}
			}
			return nil
		},
	)
	c.WaitForClusterHealthy(cluster)
	c.Eventually(30*time.Second, "rollback clears Shard migration block", func() error {
		condition := meta.FindStatusCondition(c.firstShard().Status.Conditions, "RollingUpdate")
		if condition != nil &&
			condition.Reason == multigresv1alpha1.ReasonTopologyMigrationBlocked {
			return fmt.Errorf("Shard still reports hold: %s", condition.Message)
		}
		return nil
	})
	c.requireOldPoolPodsUndisturbed(original)
}

func TestGlobalTopoMove_LegacyAndOwnerless(t *testing.T) {
	for _, mode := range []string{"legacy", "ownerless", "unmanaged-ownerless"} {
		t.Run(mode, func(t *testing.T) {
			c := newCase(t)
			cluster := c.MinimalCluster("topo-" + mode)
			c.WaitForClusterHealthy(cluster)
			old, next := c.shardTopo(), c.externalTopoFor()
			shard := c.firstShard()
			c.setMigrationShardPaused(shard, true)
			c.updateCluster(cluster, func(got *MultigresCluster) {
				got.Spec.GlobalTopoServer = externalTopoSpec(next)
			})
			c.Eventually(30*time.Second, "desired topology reached paused shard", func() error {
				if c.shardTopo() != next {
					return fmt.Errorf("shard has not received new topology")
				}
				return nil
			})
			pods, err := c.poolPods()
			c.NoError(err, "list source pool pods")
			if len(pods) == 0 {
				c.Fatalf("no source pool pods")
			}
			for i := range pods {
				pod := &pods[i]
				if mode == "legacy" {
					// Pod container lists are immutable. Recreate in the fixture
					// while the Shard is paused, with the legacy native sidecar.
					c.NoError(c.Delete(pod), "remove fixture pod before changing layout")
					c.Eventually(15*time.Second, "original fixture pod gone", func() error {
						err := c.Get(client.ObjectKeyFromObject(pod), &corev1.Pod{})
						if apierrors.IsNotFound(err) {
							return nil
						}
						return fmt.Errorf("pod still present or unreadable: %v", err)
					})
					pod.ObjectMeta = metav1.ObjectMeta{
						Name: pod.Name, Namespace: pod.Namespace, Labels: pod.Labels,
						Annotations: pod.Annotations, OwnerReferences: pod.OwnerReferences,
					}
					for j, container := range pod.Spec.Containers {
						if container.Name == "multipooler" {
							container.RestartPolicy = ptr.To(corev1.ContainerRestartPolicyAlways)
							pod.Spec.InitContainers = append(pod.Spec.InitContainers, container)
							pod.Spec.Containers = append(
								pod.Spec.Containers[:j],
								pod.Spec.Containers[j+1:]...)
							break
						}
					}
					pod.Status = corev1.PodStatus{}
					pod.Annotations[metadata.AnnotationDrainState] = metadata.DrainStateReadyForDeletion
					c.NoError(c.Create(pod), "create legacy fixture pod")
				} else {
					base := pod.DeepCopy()
					pod.OwnerReferences = nil
					if mode == "unmanaged-ownerless" {
						delete(pod.Labels, metadata.LabelAppManagedBy)
					}
					pod.Annotations[metadata.AnnotationDrainState] = metadata.DrainStateReadyForDeletion
					c.NoError(c.Patch(pod, client.MergeFrom(base)), "orphan old fixture pod")
				}
			}
			c.setMigrationShardPaused(shard, false)
			c.Eventually(
				30*time.Second,
				"ambiguous old pods block migration without cleanup",
				func() error {
					for i := range pods {
						pod := &pods[i]
						var live corev1.Pod
						err := c.Get(client.ObjectKeyFromObject(pod), &live)
						if err != nil || live.UID != pod.UID || !live.DeletionTimestamp.IsZero() ||
							live.Annotations[metadata.AnnotationDrainState] != metadata.DrainStateReadyForDeletion {
							c.Fatalf(
								"old %s pod %s changed before supervised retirement: uid %s -> %s; drain %q; %v",
								mode,
								pod.Name,
								pod.UID,
								live.UID,
								live.Annotations[metadata.AnnotationDrainState],
								err,
							)
						}
					}
					return c.topologyMigrationBlock(next)
				},
			)
			if mode == "unmanaged-ownerless" {
				// No queued status wake should mask the final Pod deletion.
				c.RequireQuiescent(2*time.Second, 30*time.Second)
			}
			c.retireOldCohortInFixture(old)
			c.waitForPoolPodsOn(next)
			c.waitForManagedTopoRetired()
		})
	}
}

func (c *C) setMigrationShardPaused(shard *Shard, paused bool) {
	c.Helper()
	live := c.getShard(shard)
	base := live.DeepCopy()
	if paused {
		live.Labels[features.ReconcileLabel] = features.Disabled
	} else {
		delete(live.Labels, features.ReconcileLabel)
	}
	c.NoError(c.Patch(live, client.MergeFrom(base)), "set shard pause %v", paused)
}

func TestGlobalTopoMove_ManualHoldDoesNotPollParent(t *testing.T) {
	c := newCase(t)
	cluster := c.MinimalCluster("topo-event")
	c.WaitForClusterHealthy(cluster)
	old, next := c.shardTopo(), c.externalTopoFor()
	c.updateCluster(cluster, func(got *MultigresCluster) {
		got.Spec.GlobalTopoServer = externalTopoSpec(next)
	})
	c.Eventually(
		30*time.Second,
		"migration on hold",
		func() error { return c.topologyMigrationBlock(next) },
	)

	// Force one real reconcile on the current hold with a watched label
	// event, without changing topology or depending on an earlier timer.
	since := time.Now()
	live := c.getCluster(cluster)
	base := live.DeepCopy()
	if live.Labels == nil {
		live.Labels = map[string]string{}
	}
	live.Labels[features.ReconcileLabel] = "enabled"
	c.NoError(c.Patch(live, client.MergeFrom(base)), "trigger parent while held")
	c.Eventually(30*time.Second, "held parent returns without a timer", func() error {
		for _, rec := range Suite.Reconciles.InNamespace(c.NS) {
			if rec.Controller == "multigrescluster" && rec.Start.After(since) {
				if rec.RequestedAfter != 0 || rec.Err != nil {
					c.Fatalf(
						"parent scheduled work during manual hold: after=%s err=%v",
						rec.RequestedAfter,
						rec.Err,
					)
				}
				return nil
			}
		}
		return fmt.Errorf("parent has not reconciled")
	})
	c.retireOldCohortInFixture(old)
	c.waitForManagedTopoRetired()
}
