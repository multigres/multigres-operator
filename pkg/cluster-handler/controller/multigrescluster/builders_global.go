package multigrescluster

import (
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/util/deployment"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
)

const (
	globalMultigatewayReplicaPort       int32 = 5433
	globalMultigatewayReplicaTargetPort       = "pg-replica"

	multiAdminTLSVolumeName = "tls-certs"
	multiAdminTLSMountPath  = "/etc/multiadmin/tls"
	multiAdminTLSCertFile   = multiAdminTLSMountPath + "/tls.crt"
	multiAdminTLSKeyFile    = multiAdminTLSMountPath + "/tls.key"
	multiAdminTLSCAFile     = multiAdminTLSMountPath + "/ca.crt"
)

// BuildGlobalTopoServer constructs the desired TopoServer for the global topology.
// Note: We do NOT use safe hashing here because GlobalTopo is a singleton resource
// per cluster with a predictable name pattern that is unlikely to exceed length limits.
// It returns nil, nil if the spec does not require an Etcd server (e.g. external).
func BuildGlobalTopoServer(
	cluster *multigresv1alpha1.MultigresCluster,
	spec *multigresv1alpha1.GlobalTopoServerSpec,
	scheme *runtime.Scheme,
) (*multigresv1alpha1.TopoServer, error) {
	if spec == nil {
		return nil, nil
	}

	// Only build TopoServer for etcd-based backends. External topo servers are managed externally.
	if spec.Etcd == nil {
		return nil, nil
	}

	labels := metadata.BuildStandardLabels(cluster.Name, metadata.ComponentGlobalTopo)
	metadata.AddClusterLabel(labels, cluster.Name)

	// Merge hierarchy: Etcd → GlobalTopoServer → MultigresCluster

	// 1. Merge Cluster and GlobalTopo
	mergedGlobal := multigresv1alpha1.MergePVCDeletionPolicy(
		spec.PVCDeletionPolicy,
		cluster.Spec.PVCDeletionPolicy,
	)

	// 2. Merge Etcd and Result 1
	var etcdPolicy *multigresv1alpha1.PVCDeletionPolicy
	if spec.Etcd != nil {
		etcdPolicy = spec.Etcd.PVCDeletionPolicy
	}

	finalPolicy := multigresv1alpha1.MergePVCDeletionPolicy(etcdPolicy, mergedGlobal)

	var annotations map[string]string
	if projectRef := cluster.Annotations[metadata.AnnotationProjectRef]; projectRef != "" {
		annotations = map[string]string{
			metadata.AnnotationProjectRef: projectRef,
		}
	}

	ts := &multigresv1alpha1.TopoServer{
		ObjectMeta: metav1.ObjectMeta{
			Name:        cluster.Name + "-global-topo",
			Namespace:   cluster.Namespace,
			Labels:      labels,
			Annotations: annotations,
		},
		Spec: multigresv1alpha1.TopoServerSpec{
			Auth: spec.Auth,
			Etcd: &multigresv1alpha1.EtcdSpec{
				Image:       spec.Etcd.Image,
				Replicas:    spec.Etcd.Replicas,
				Storage:     spec.Etcd.Storage,
				Resources:   spec.Etcd.Resources,
				RootPath:    spec.Etcd.RootPath,
				Maintenance: spec.Etcd.Maintenance,
			},
			PVCDeletionPolicy: finalPolicy,
			TLS:               cluster.Spec.TopoTLS,
			Placement:         spec.Placement,
		},
	}

	// ForApply copies the spec, so the cluster's own blocks are not shared.
	ts.Spec = ts.Spec.ForApply()
	multigresv1alpha1.CopyDefaultBackupKeyPrefix(cluster, &ts.ObjectMeta)
	if err := controllerutil.SetControllerReference(cluster, ts, scheme); err != nil {
		return nil, err
	}

	return ts, nil
}

// BuildMultiadminDeployment constructs the desired Multiadmin Deployment.
// Note: We do NOT use safe hashing here because Multiadmin is a singleton resource
// per cluster with a predictable name pattern that is unlikely to exceed length limits.
func BuildMultiadminDeployment(
	cluster *multigresv1alpha1.MultigresCluster,
	spec *multigresv1alpha1.StatelessSpec,
	placement *multigresv1alpha1.PodPlacementSpec,
	globalTopo multigresv1alpha1.GlobalTopoServerRef,
	scheme *runtime.Scheme,
) (*appsv1.Deployment, error) {
	standardLabels := metadata.BuildStandardLabels(cluster.Name, metadata.ComponentMultiadmin)
	metadata.AddClusterLabel(standardLabels, cluster.Name)

	// Merge with user provided pod labels, but standard labels take precedence
	podLabels := metadata.MergeLabels(standardLabels, spec.PodLabels)

	podAnnotations := podAnnotationsWithProjectRef(spec.PodAnnotations, cluster)

	// Defensive copy so the built Deployment doesn't alias the resolver's PodPlacementSpec.
	var tolerations []corev1.Toleration
	if placement != nil {
		tolerations = append([]corev1.Toleration(nil), placement.Tolerations...)
	}

	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("%s-multiadmin", cluster.Name),
			Namespace: cluster.Namespace,
			Labels:    standardLabels,
		},
		Spec: appsv1.DeploymentSpec{
			Strategy: deployment.DefaultStrategy(),
			Replicas: spec.Replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: metadata.GetSelectorLabels(standardLabels),
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      podLabels,
					Annotations: podAnnotations,
				},
				Spec: corev1.PodSpec{
					ImagePullSecrets: cluster.Spec.Images.ImagePullSecrets,
					Containers: []corev1.Container{
						{
							Name:            "multiadmin",
							Image:           string(cluster.Spec.Images.Multiadmin),
							ImagePullPolicy: cluster.Spec.Images.ImagePullPolicy,
							Command: []string{
								"/multigres/bin/multiadmin",
							},
							Args: []string{
								"--http-port=18000",
								"--grpc-port=18070",
								"--topo-global-server-addresses=" + globalTopo.Address,
								"--topo-global-root=" + globalTopo.RootPath,
								"--service-map=grpc-multiadmin",
								"--pprof-http=true",
								"--log-level=" + string(cluster.Spec.LogLevels.Multiadmin),
							},
							Ports: []corev1.ContainerPort{
								{
									Name:          "http",
									ContainerPort: 18000,
									Protocol:      corev1.ProtocolTCP,
								},
								{
									Name:          "grpc",
									ContainerPort: 18070,
									Protocol:      corev1.ProtocolTCP,
								},
							},
							Resources: spec.Resources,
							Env: multigresv1alpha1.BuildOTELEnvVars(
								cluster.Spec.Observability,
							),
							StartupProbe: &corev1.Probe{
								ProbeHandler: corev1.ProbeHandler{
									HTTPGet: &corev1.HTTPGetAction{
										Path: "/ready",
										Port: intstr.FromInt(18000),
									},
								},
								PeriodSeconds:    5,
								FailureThreshold: 30,
							},
							LivenessProbe: &corev1.Probe{
								ProbeHandler: corev1.ProbeHandler{
									HTTPGet: &corev1.HTTPGetAction{
										Path: "/live",
										Port: intstr.FromInt(18000),
									},
								},
								PeriodSeconds: 10,
							},
							ReadinessProbe: &corev1.Probe{
								ProbeHandler: corev1.ProbeHandler{
									HTTPGet: &corev1.HTTPGetAction{
										Path: "/ready",
										Port: intstr.FromInt(18000),
									},
								},
								PeriodSeconds: 5,
							},
						},
					},
					Affinity:    spec.Affinity,
					Tolerations: tolerations,
				},
			},
		},
	}

	if otelVol, otelMount := multigresv1alpha1.BuildOTELSamplingVolume(
		cluster.Spec.Observability,
	); otelVol != nil {
		podSpec := &deploy.Spec.Template.Spec
		podSpec.Volumes = append(podSpec.Volumes, *otelVol)
		podSpec.Containers[0].VolumeMounts = append(podSpec.Containers[0].VolumeMounts, *otelMount)
	}

	if cluster.Spec.InternalTLS.IsEnabled() {
		podSpec := &deploy.Spec.Template.Spec
		defaultMode := int32(0o444)
		podSpec.Volumes = append(podSpec.Volumes, corev1.Volume{
			Name: multiAdminTLSVolumeName,
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName: multigresv1alpha1.ComponentCertSecretName(
						multigresv1alpha1.ComponentMultiAdminTLS,
						cluster.Name,
						cluster.Namespace,
					),
					DefaultMode: &defaultMode,
				},
			},
		})
		podSpec.Containers[0].VolumeMounts = append(
			podSpec.Containers[0].VolumeMounts,
			corev1.VolumeMount{
				Name:      multiAdminTLSVolumeName,
				MountPath: multiAdminTLSMountPath,
				ReadOnly:  true,
			},
		)
		podSpec.Containers[0].Args = append(podSpec.Containers[0].Args,
			"--grpc-cert", multiAdminTLSCertFile,
			"--grpc-key", multiAdminTLSKeyFile,
			"--grpc-ca", multiAdminTLSCAFile,
			"--grpc-server-ca", multiAdminTLSCAFile,
			"--multipooler-grpc-cert", multiAdminTLSCertFile,
			"--multipooler-grpc-key", multiAdminTLSKeyFile,
			"--multipooler-grpc-ca", multiAdminTLSCAFile,
			"--multipooler-grpc-server-name",
			multigresv1alpha1.ComponentCertCommonName(
				multigresv1alpha1.ComponentMultiPoolerTLS,
				cluster.Name,
				cluster.Namespace,
			),
			"--multipooler-grpc-require-tls",
		)
	}

	if multigresv1alpha1.TopoClientTLSConfigured(globalTopo) {
		podSpec := &deploy.Spec.Template.Spec
		podSpec.Volumes = append(
			podSpec.Volumes,
			multigresv1alpha1.BuildTopoClientTLSVolume(globalTopo),
		)
		podSpec.Containers[0].VolumeMounts = append(
			podSpec.Containers[0].VolumeMounts,
			multigresv1alpha1.TopoClientTLSVolumeMount(),
		)
		podSpec.Containers[0].Args = append(
			podSpec.Containers[0].Args,
			multigresv1alpha1.TopoClientTLSArgs()...,
		)
	}

	if err := controllerutil.SetControllerReference(cluster, deploy, scheme); err != nil {
		return nil, err
	}

	return deploy, nil
}

// BuildMultiadminService constructs the desired Service for Multiadmin.
func BuildMultiadminService(
	cluster *multigresv1alpha1.MultigresCluster,
	scheme *runtime.Scheme,
) (*corev1.Service, error) {
	standardLabels := metadata.BuildStandardLabels(cluster.Name, metadata.ComponentMultiadmin)
	metadata.AddClusterLabel(standardLabels, cluster.Name)

	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("%s-multiadmin", cluster.Name),
			Namespace: cluster.Namespace,
			Labels:    standardLabels,
		},
		Spec: corev1.ServiceSpec{
			Selector: metadata.GetSelectorLabels(standardLabels),
			Type:     corev1.ServiceTypeClusterIP,
			Ports: []corev1.ServicePort{
				{
					Name:       "http",
					Port:       18000,
					TargetPort: intstr.FromInt(18000),
					Protocol:   corev1.ProtocolTCP,
				},
				{
					Name:       "grpc",
					Port:       18070,
					TargetPort: intstr.FromInt(18070),
					Protocol:   corev1.ProtocolTCP,
				},
			},
		},
	}

	if err := controllerutil.SetControllerReference(cluster, svc, scheme); err != nil {
		return nil, err
	}

	return svc, nil
}

// BuildMultiadminWebDeployment constructs the desired MultiadminWeb Deployment.
func BuildMultiadminWebDeployment(
	cluster *multigresv1alpha1.MultigresCluster,
	spec *multigresv1alpha1.StatelessSpec,
	scheme *runtime.Scheme,
) (*appsv1.Deployment, error) {
	standardLabels := metadata.BuildStandardLabels(cluster.Name, metadata.ComponentMultiadminWeb)
	metadata.AddClusterLabel(standardLabels, cluster.Name)

	// Merge with user provided pod labels, but standard labels take precedence
	podLabels := metadata.MergeLabels(standardLabels, spec.PodLabels)

	podAnnotations := podAnnotationsWithProjectRef(spec.PodAnnotations, cluster)

	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("%s-multiadmin-web", cluster.Name),
			Namespace: cluster.Namespace,
			Labels:    standardLabels,
		},
		Spec: appsv1.DeploymentSpec{
			Strategy: deployment.DefaultStrategy(),
			Replicas: spec.Replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: metadata.GetSelectorLabels(standardLabels),
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      podLabels,
					Annotations: podAnnotations,
				},
				Spec: corev1.PodSpec{
					ImagePullSecrets: cluster.Spec.Images.ImagePullSecrets,
					Containers: []corev1.Container{
						{
							Name:            "multiadmin-web",
							Image:           string(cluster.Spec.Images.MultiadminWeb),
							ImagePullPolicy: cluster.Spec.Images.ImagePullPolicy,
							Env: []corev1.EnvVar{
								{
									Name:  "HOSTNAME",
									Value: "::",
								},
								{
									Name:  "MULTIADMIN_API_URL",
									Value: fmt.Sprintf("http://%s-multiadmin:18000", cluster.Name),
								},
								{
									Name:  "POSTGRES_HOST",
									Value: fmt.Sprintf("%s-multigateway", cluster.Name),
								},
								{
									Name:  "POSTGRES_PORT",
									Value: "5432",
								},
								{
									Name:  "POSTGRES_DATABASE",
									Value: "postgres",
								},
								{
									Name: "POSTGRES_USER",
									Value: postgresSuperuserOrDefault(
										cluster.Spec.PostgresSuperuser,
									),
								},
							},
							Ports: []corev1.ContainerPort{
								{
									Name:          "http",
									ContainerPort: 18100,
									Protocol:      corev1.ProtocolTCP,
								},
							},
							Resources: spec.Resources,
							StartupProbe: &corev1.Probe{
								ProbeHandler: corev1.ProbeHandler{
									HTTPGet: &corev1.HTTPGetAction{
										Path: "/",
										Port: intstr.FromInt(18100),
									},
								},
								PeriodSeconds:    5,
								FailureThreshold: 30,
							},
							LivenessProbe: &corev1.Probe{
								ProbeHandler: corev1.ProbeHandler{
									HTTPGet: &corev1.HTTPGetAction{
										Path: "/",
										Port: intstr.FromInt(18100),
									},
								},
								PeriodSeconds: 10,
							},
							ReadinessProbe: &corev1.Probe{
								ProbeHandler: corev1.ProbeHandler{
									HTTPGet: &corev1.HTTPGetAction{
										Path: "/",
										Port: intstr.FromInt(18100),
									},
								},
								PeriodSeconds: 5,
							},
						},
					},
					Affinity: spec.Affinity,
				},
			},
		},
	}

	if err := controllerutil.SetControllerReference(cluster, deploy, scheme); err != nil {
		return nil, err
	}

	return deploy, nil
}

// BuildMultiadminWebService constructs the desired Service for MultiadminWeb.
func BuildMultiadminWebService(
	cluster *multigresv1alpha1.MultigresCluster,
	extAW *multigresv1alpha1.ExternalAdminWebConfig,
	scheme *runtime.Scheme,
) (*corev1.Service, error) {
	standardLabels := metadata.BuildStandardLabels(cluster.Name, metadata.ComponentMultiadminWeb)
	metadata.AddClusterLabel(standardLabels, cluster.Name)

	var annotations map[string]string
	var externalIPs []string
	if extAW != nil && extAW.Enabled {
		if len(extAW.ExternalIPs) > 0 {
			externalIPs = make([]string, len(extAW.ExternalIPs))
			for i, ip := range extAW.ExternalIPs {
				externalIPs[i] = string(ip)
			}
		}
		if len(extAW.Annotations) > 0 {
			annotations = make(map[string]string, len(extAW.Annotations))
			for k, v := range extAW.Annotations {
				annotations[k] = v
			}
		}
	}

	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:        fmt.Sprintf("%s-multiadmin-web", cluster.Name),
			Namespace:   cluster.Namespace,
			Labels:      standardLabels,
			Annotations: annotations,
		},
		Spec: corev1.ServiceSpec{
			Selector:    metadata.GetSelectorLabels(standardLabels),
			Type:        corev1.ServiceTypeClusterIP,
			ExternalIPs: externalIPs,
			Ports: []corev1.ServicePort{
				{
					Name:       "http",
					Port:       18100,
					TargetPort: intstr.FromInt(18100),
					Protocol:   corev1.ProtocolTCP,
				},
			},
		},
	}

	if err := controllerutil.SetControllerReference(cluster, svc, scheme); err != nil {
		return nil, err
	}

	return svc, nil
}

// BuildMultigatewayGlobalService constructs a cluster-level Service that selects
// all multigateway pods across all cells. This provides a stable DNS name for
// multiadmin-web to connect to PostgreSQL via any available multigateway,
// regardless of which cells exist.
func BuildMultigatewayGlobalService(
	cluster *multigresv1alpha1.MultigresCluster,
	extGw *multigresv1alpha1.ExternalGatewayConfig,
	scheme *runtime.Scheme,
) (*corev1.Service, error) {
	labels := metadata.BuildStandardLabels(cluster.Name, metadata.ComponentMultigateway)
	metadata.AddClusterLabel(labels, cluster.Name)

	// The selector intentionally omits the cell label so it matches
	// multigateway pods from all cells in this cluster.
	selector := map[string]string{
		metadata.LabelAppComponent: metadata.ComponentMultigateway,
		metadata.LabelAppInstance:  cluster.Name,
	}

	if cluster.Spec.Mode == multigresv1alpha1.ModeLite {
		delete(selector, metadata.LabelAppComponent)
		selector[metadata.LabelMultigresGatewayRole] = metadata.GatewayRoleLite
	}

	svcType := corev1.ServiceTypeClusterIP
	var annotations map[string]string
	var externalIPs []string
	if extGw != nil && extGw.Enabled {
		if len(extGw.ExternalIPs) > 0 {
			externalIPs = make([]string, len(extGw.ExternalIPs))
			for i, ip := range extGw.ExternalIPs {
				externalIPs[i] = string(ip)
			}
		}
		if len(extGw.Annotations) > 0 {
			annotations = make(map[string]string, len(extGw.Annotations))
			for k, v := range extGw.Annotations {
				annotations[k] = v
			}
		}
	}

	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:        fmt.Sprintf("%s-multigateway", cluster.Name),
			Namespace:   cluster.Namespace,
			Labels:      labels,
			Annotations: annotations,
		},
		Spec: corev1.ServiceSpec{
			Selector:    selector,
			Type:        svcType,
			ExternalIPs: externalIPs,
			Ports: []corev1.ServicePort{
				{
					Name:       "postgres",
					Port:       5432,
					TargetPort: intstr.FromString("postgres"),
					Protocol:   corev1.ProtocolTCP,
				},
			},
		},
	}

	if err := controllerutil.SetControllerReference(cluster, svc, scheme); err != nil {
		return nil, err
	}

	return svc, nil
}

// BuildMultigatewayGlobalReplicaService constructs a cluster-level Service that
// selects all multigateway pods across all cells and exposes the replica-read endpoint.
func BuildMultigatewayGlobalReplicaService(
	cluster *multigresv1alpha1.MultigresCluster,
	scheme *runtime.Scheme,
) (*corev1.Service, error) {
	labels := metadata.BuildStandardLabels(cluster.Name, metadata.ComponentMultigateway)
	metadata.AddClusterLabel(labels, cluster.Name)

	selector := map[string]string{
		metadata.LabelAppComponent: metadata.ComponentMultigateway,
		metadata.LabelAppInstance:  cluster.Name,
	}

	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("%s-multigateway-replica", cluster.Name),
			Namespace: cluster.Namespace,
			Labels:    labels,
		},
		Spec: corev1.ServiceSpec{
			Selector: selector,
			Type:     corev1.ServiceTypeClusterIP,
			Ports: []corev1.ServicePort{
				{
					Name:       "pg-replica",
					Port:       globalMultigatewayReplicaPort,
					TargetPort: intstr.FromString(globalMultigatewayReplicaTargetPort),
					Protocol:   corev1.ProtocolTCP,
				},
			},
		},
	}

	if err := controllerutil.SetControllerReference(cluster, svc, scheme); err != nil {
		return nil, err
	}

	return svc, nil
}

// postgresSuperuserOrDefault returns the configured superuser name, or the
// upstream default "postgres" when unset.
func postgresSuperuserOrDefault(name string) string {
	if name == "" {
		return "postgres"
	}
	return name
}

var networkPolicyComponents = []string{
	metadata.ComponentMultiadmin,
	metadata.ComponentMultiadminWeb,
}

// AdminNetworkPolicyName returns the policy name for an admin component.
func AdminNetworkPolicyName(clusterName, component string) string {
	return fmt.Sprintf("%s-%s-restrict-ingress", clusterName, component)
}

// BuildAdminNetworkPolicies builds ingress policies for admin components.
// It returns nil when network policies are unset or disabled.
func BuildAdminNetworkPolicies(
	cluster *multigresv1alpha1.MultigresCluster,
	scheme *runtime.Scheme,
) ([]*networkingv1.NetworkPolicy, error) {
	np := cluster.Spec.NetworkPolicy
	if np == nil || !np.Enabled {
		return nil, nil
	}

	peers := []networkingv1.NetworkPolicyPeer{
		// An empty pod selector allows all pods in the policy's namespace.
		{PodSelector: &metav1.LabelSelector{}},
	}
	for _, ns := range np.AllowedIngressNamespaces {
		peers = append(peers, networkingv1.NetworkPolicyPeer{
			NamespaceSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{corev1.LabelMetadataName: ns},
			},
		})
	}

	policies := make([]*networkingv1.NetworkPolicy, 0, len(networkPolicyComponents))
	for _, component := range networkPolicyComponents {
		standardLabels := metadata.BuildStandardLabels(cluster.Name, component)
		metadata.AddClusterLabel(standardLabels, cluster.Name)

		policy := &networkingv1.NetworkPolicy{
			ObjectMeta: metav1.ObjectMeta{
				Name:      AdminNetworkPolicyName(cluster.Name, component),
				Namespace: cluster.Namespace,
				Labels:    standardLabels,
			},
			Spec: networkingv1.NetworkPolicySpec{
				PodSelector: metav1.LabelSelector{
					MatchLabels: metadata.GetSelectorLabels(standardLabels),
				},
				PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
				Ingress: []networkingv1.NetworkPolicyIngressRule{
					{From: peers},
				},
			},
		}

		if err := controllerutil.SetControllerReference(cluster, policy, scheme); err != nil {
			return nil, err
		}
		policies = append(policies, policy)
	}

	return policies, nil
}

func podAnnotationsWithProjectRef(
	userAnnotations map[string]string,
	cluster *multigresv1alpha1.MultigresCluster,
) map[string]string {
	out := make(map[string]string, len(userAnnotations)+1)
	for k, v := range userAnnotations {
		out[k] = v
	}
	out[metadata.AnnotationProjectRef] = metadata.ResolveProjectRef(
		cluster.Annotations,
		cluster.Name,
	)
	return out
}
