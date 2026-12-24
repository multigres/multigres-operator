package toposerver

import (
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/resource-handler/controller/storage"
	"github.com/multigres/multigres-operator/pkg/topology"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
	"github.com/multigres/multigres-operator/pkg/util/pvc"
)

const (
	// ComponentName is the component label value for toposerver resources
	ComponentName = metadata.ComponentTopoServer

	// DefaultReplicas is the default number of etcd replicas
	DefaultReplicas int32 = 3

	// DefaultStorageSize is the default storage size for etcd data
	DefaultStorageSize = "10Gi"

	// DataVolumeName is the name of the data volume
	DataVolumeName = "data"

	// DataMountPath is the mount path for etcd data
	DataMountPath = "/var/lib/etcd"

	// TopoServerTLSVolumeName is the volume holding etcd's serving certificate.
	TopoServerTLSVolumeName = "topo-server-tls"

	// TopoServerTLSMountPath is where the serving certificate is mounted.
	TopoServerTLSMountPath = "/etc/etcd/tls"

	// TopoServerTLSCertFile is etcd's serving certificate.
	TopoServerTLSCertFile = TopoServerTLSMountPath + "/tls.crt"

	// TopoServerTLSKeyFile is the private key for the serving certificate.
	TopoServerTLSKeyFile = TopoServerTLSMountPath + "/tls.key"

	// TopoServerTLSCAFile is the CA bundle etcd verifies client and peer
	// certificates against.
	TopoServerTLSCAFile = TopoServerTLSMountPath + "/ca.crt"
)

// ClientListener says which client certificates the etcd client listener accepts.
type ClientListener int

const (
	// ClientListenerOpen accepts every certificate the topology CA signed.
	ClientListenerOpen ClientListener = iota
	// ClientListenerOperatorOnly accepts only the operator's administrator
	// certificate, which fences tenants out while authorization is bootstrapped.
	ClientListenerOperatorOnly
	// ClientListenerAuthBlocked leaves out every authorization setting. It is
	// for a server that has none yet while activation is blocked, so asking for
	// authorization does not restart its members for nothing.
	ClientListenerAuthBlocked
)

// BuildStatefulSet creates a StatefulSet for the TopoServer cluster.
// Returns a deterministic StatefulSet based on the TopoServer spec.
func BuildStatefulSet(
	toposerver *multigresv1alpha1.TopoServer,
	scheme *runtime.Scheme,
	listener ClientListener,
) (*appsv1.StatefulSet, error) {
	// Topo PVCs are only ever removed via the MultigresCluster deletion
	// finalizer (handleDeletion), never via the StatefulSet's native
	// retention policy, deleting or recreating just this StatefulSet must
	// never drop etcd data. WhenScaled still follows the resolved policy.
	stsRetentionPolicy := &multigresv1alpha1.PVCDeletionPolicy{
		WhenDeleted: multigresv1alpha1.RetainPVCRetentionPolicy,
	}
	if toposerver.Spec.PVCDeletionPolicy != nil {
		stsRetentionPolicy.WhenScaled = toposerver.Spec.PVCDeletionPolicy.WhenScaled
	}
	replicas := DefaultReplicas
	if toposerver.Spec.Etcd != nil && toposerver.Spec.Etcd.Replicas != nil {
		replicas = *toposerver.Spec.Etcd.Replicas
	}

	image := multigresv1alpha1.DefaultEtcdImage
	if toposerver.Spec.Etcd != nil && toposerver.Spec.Etcd.Image != "" {
		image = string(toposerver.Spec.Etcd.Image)
	}

	headlessServiceName := toposerver.Name + "-headless"
	// TODO: Support cell-local TopoServers by adding CellName field to TopoServerSpec
	// For now, TopoServer is always global topology
	clusterName := toposerver.Labels["multigres.com/cluster"]
	labels := metadata.BuildStandardLabels(clusterName, ComponentName)
	labels = metadata.MergeLabels(labels, toposerver.GetObjectMeta().GetLabels())

	resources := corev1.ResourceRequirements{}
	if toposerver.Spec.Etcd != nil {
		resources = toposerver.Spec.Etcd.Resources
	}

	tlsEnabled := toposerver.Spec.TLS.IsEnabled()
	var maintenance *multigresv1alpha1.EtcdMaintenanceConfig
	if toposerver.Spec.Etcd != nil {
		maintenance = toposerver.Spec.Etcd.Maintenance
	}
	maintenanceEnv, err := buildMaintenanceEnv(maintenance)
	if err != nil {
		return nil, err
	}

	env := buildContainerEnv(
		toposerver.Name,
		toposerver.Namespace,
		replicas,
		headlessServiceName,
		tlsEnabled,
	)
	env = append(env, maintenanceEnv...)
	if tlsEnabled && topology.AuthManaged(toposerver) && listener != ClientListenerAuthBlocked {
		env = append(
			env,
			corev1.EnvVar{Name: etcdPeerAllowedCN, Value: servingCommonName(toposerver)},
		)
		if listener == ClientListenerOperatorOnly {
			env = append(env, corev1.EnvVar{
				Name: etcdClientAllowedHostname, Value: adminBootstrapDNSName,
			})
		}
	}

	volumeMounts := []corev1.VolumeMount{
		{
			Name:      DataVolumeName,
			MountPath: DataMountPath,
		},
	}
	if tlsEnabled {
		volumeMounts = append(volumeMounts, corev1.VolumeMount{
			Name:      TopoServerTLSVolumeName,
			MountPath: TopoServerTLSMountPath,
			ReadOnly:  true,
		})
	}

	// Defensive copy so the built StatefulSet does not alias the TopoServer spec.
	var placement *multigresv1alpha1.TopoServerPlacementSpec
	if toposerver.Spec.Placement != nil {
		placement = toposerver.Spec.Placement.DeepCopy()
	} else {
		placement = &multigresv1alpha1.TopoServerPlacementSpec{}
	}

	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      toposerver.Name,
			Namespace: toposerver.Namespace,
			Labels:    labels,
		},
		Spec: appsv1.StatefulSetSpec{
			ServiceName: headlessServiceName,
			Replicas:    &replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: metadata.GetSelectorLabels(labels),
			},
			PodManagementPolicy: appsv1.ParallelPodManagement,
			UpdateStrategy: appsv1.StatefulSetUpdateStrategy{
				Type: appsv1.RollingUpdateStatefulSetStrategyType,
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: labels,
					Annotations: map[string]string{
						metadata.AnnotationProjectRef: metadata.ResolveProjectRef(
							toposerver.Annotations,
							clusterName,
						),
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:         "etcd",
							Image:        image,
							Resources:    resources,
							Env:          env,
							Ports:        buildContainerPorts(toposerver),
							VolumeMounts: volumeMounts,
							StartupProbe: &corev1.Probe{
								ProbeHandler: corev1.ProbeHandler{
									HTTPGet: &corev1.HTTPGetAction{
										Path: "/readyz",
										Port: intstr.FromInt32(MetricsPort),
									},
								},
								PeriodSeconds:    5,
								FailureThreshold: 30,
							},
							LivenessProbe: &corev1.Probe{
								ProbeHandler: corev1.ProbeHandler{
									HTTPGet: &corev1.HTTPGetAction{
										Path: "/livez",
										Port: intstr.FromInt32(MetricsPort),
									},
								},
								PeriodSeconds: 10,
							},
							ReadinessProbe: &corev1.Probe{
								ProbeHandler: corev1.ProbeHandler{
									HTTPGet: &corev1.HTTPGetAction{
										Path: "/readyz",
										Port: intstr.FromInt32(MetricsPort),
									},
								},
								PeriodSeconds: 5,
							},
						},
					},
					NodeSelector:              placement.NodeSelector,
					Affinity:                  placement.Affinity,
					Tolerations:               placement.Tolerations,
					TopologySpreadConstraints: placement.TopologySpreadConstraints,
				},
			},
			VolumeClaimTemplates:                 buildVolumeClaimTemplates(toposerver),
			PersistentVolumeClaimRetentionPolicy: pvc.BuildRetentionPolicy(stsRetentionPolicy),
		},
	}

	if tlsEnabled {
		defaultMode := int32(0o444)
		sts.Spec.Template.Spec.Volumes = append(sts.Spec.Template.Spec.Volumes, corev1.Volume{
			Name: TopoServerTLSVolumeName,
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName:  multigresv1alpha1.TopoServerCertSecretName(toposerver.Name),
					DefaultMode: &defaultMode,
				},
			},
		})
	}

	if err := ctrl.SetControllerReference(toposerver, sts, scheme); err != nil {
		return nil, fmt.Errorf("failed to set controller reference: %w", err)
	}

	return sts, nil
}

// buildVolumeClaimTemplates creates the PVC templates for etcd data storage.
func buildVolumeClaimTemplates(
	toposerver *multigresv1alpha1.TopoServer,
) []corev1.PersistentVolumeClaim {
	var storageClass *string
	storageSize := DefaultStorageSize
	var accessModes []corev1.PersistentVolumeAccessMode

	if toposerver.Spec.Etcd != nil {
		if toposerver.Spec.Etcd.Storage.Class != "" {
			storageClass = &toposerver.Spec.Etcd.Storage.Class
		}
		if toposerver.Spec.Etcd.Storage.Size != "" {
			storageSize = toposerver.Spec.Etcd.Storage.Size
		}
		accessModes = toposerver.Spec.Etcd.Storage.AccessModes
	}

	return []corev1.PersistentVolumeClaim{
		storage.BuildPVCTemplate(DataVolumeName, storageClass, storageSize, accessModes),
	}
}
