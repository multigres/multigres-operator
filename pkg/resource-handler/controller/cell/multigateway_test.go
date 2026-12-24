package cell

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/multigres/multigres-operator/pkg/util/deployment"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/testutil"
	"github.com/multigres/multigres-operator/pkg/util/metadata"
	"github.com/multigres/multigres-operator/pkg/util/name"
)

func TestBuildMultigatewayDeployment(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = multigresv1alpha1.AddToScheme(scheme)

	tests := map[string]struct {
		cell    *multigresv1alpha1.Cell
		scheme  *runtime.Scheme
		want    *appsv1.Deployment
		wantErr bool
	}{
		"minimal spec - all defaults": {
			cell: &multigresv1alpha1.Cell{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-cell",
					Namespace: "default",
					UID:       "test-uid",
					Labels:    map[string]string{"multigres.com/cluster": "test-cluster"},
				},
				Spec: multigresv1alpha1.CellSpec{
					Name: "zone1",
					GlobalTopoServer: multigresv1alpha1.GlobalTopoServerRef{
						Address:        "global-topo:2379",
						RootPath:       "/multigres/global",
						Implementation: "etcd",
					},
					LogLevels: multigresv1alpha1.ComponentLogLevels{
						Pgctld:       "info",
						Multipooler:  "info",
						Multiorch:    "info",
						Multiadmin:   "info",
						Multigateway: "info",
					},
				},
			},
			scheme: scheme,
			want: &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-cell-multigateway",
					Namespace: "default",
					Labels: map[string]string{
						"app.kubernetes.io/name":       "multigres",
						"app.kubernetes.io/instance":   "test-cell-multigateway",
						"app.kubernetes.io/component":  "multigateway",
						"app.kubernetes.io/part-of":    "multigres",
						"app.kubernetes.io/managed-by": "multigres-operator",
					},
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion:         "multigres.com/v1alpha1",
							Kind:               "Cell",
							Name:               "test-cell",
							UID:                "test-uid",
							Controller:         ptr.To(true),
							BlockOwnerDeletion: ptr.To(true),
						},
					},
				},
				Spec: appsv1.DeploymentSpec{
					Strategy: deployment.DefaultStrategy(),
					Replicas: ptr.To(DefaultMultigatewayReplicas),
					Selector: &metav1.LabelSelector{
						MatchLabels: map[string]string{
							"app.kubernetes.io/instance":  "test-cluster",
							"app.kubernetes.io/component": "multigateway",
						},
					},
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Labels: map[string]string{
								"app.kubernetes.io/name":       "multigres",
								"app.kubernetes.io/instance":   "test-cluster",
								"app.kubernetes.io/component":  "multigateway",
								"app.kubernetes.io/part-of":    "multigres",
								"app.kubernetes.io/managed-by": "multigres-operator",
							},
						},
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{
								{
									Name:  "multigateway",
									Image: multigresv1alpha1.DefaultMultigatewayImage,
									Args: []string{
										"multigateway",
										"--http-port", "15100",
										"--grpc-port", "15170",
										"--pg-port", "5432",
										"--pg-replica-port", "5433",
										"--topo-global-server-addresses", "global-topo:2379",
										"--topo-global-root", "/multigres/global",
										"--cell", "zone1",
										"--log-level", "info",
									},
									Resources: corev1.ResourceRequirements{},
									Ports: []corev1.ContainerPort{
										{
											Name:          "http",
											ContainerPort: MultigatewayHTTPPort,
											Protocol:      corev1.ProtocolTCP,
										},
										{
											Name:          "grpc",
											ContainerPort: MultigatewayGRPCPort,
											Protocol:      corev1.ProtocolTCP,
										},
										{
											Name:          "postgres",
											ContainerPort: MultigatewayPostgresPort,
											Protocol:      corev1.ProtocolTCP,
										},
										{
											Name:          "pg-replica",
											ContainerPort: MultigatewayPostgresReplicaPort,
											Protocol:      corev1.ProtocolTCP,
										},
									},
									StartupProbe: &corev1.Probe{
										ProbeHandler: corev1.ProbeHandler{
											HTTPGet: &corev1.HTTPGetAction{
												Path: "/ready",
												Port: intstr.FromInt32(MultigatewayHTTPPort),
											},
										},
										PeriodSeconds:    5,
										FailureThreshold: 30,
									},
									LivenessProbe: &corev1.Probe{
										ProbeHandler: corev1.ProbeHandler{
											HTTPGet: &corev1.HTTPGetAction{
												Path: "/live",
												Port: intstr.FromInt32(MultigatewayHTTPPort),
											},
										},
										PeriodSeconds: 10,
									},
									ReadinessProbe: &corev1.Probe{
										ProbeHandler: corev1.ProbeHandler{
											HTTPGet: &corev1.HTTPGetAction{
												Path: "/ready",
												Port: intstr.FromInt32(MultigatewayHTTPPort),
											},
										},
										PeriodSeconds: 5,
									},
								},
							},
						},
					},
				},
			},
		},
		"custom replicas": {
			cell: &multigresv1alpha1.Cell{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cell-custom-replicas",
					Namespace: "test-ns",
					UID:       "custom-uid",
					Labels:    map[string]string{"multigres.com/cluster": "test-cluster"},
				},
				Spec: multigresv1alpha1.CellSpec{
					Name: "zone2",
					GlobalTopoServer: multigresv1alpha1.GlobalTopoServerRef{
						Address:        "global-topo:2379",
						RootPath:       "/multigres/global",
						Implementation: "etcd",
					},
					LogLevels: multigresv1alpha1.ComponentLogLevels{
						Pgctld:       "info",
						Multipooler:  "info",
						Multiorch:    "info",
						Multiadmin:   "info",
						Multigateway: "info",
					},
					Multigateway: multigresv1alpha1.MultigatewaySpec{
						StatelessSpec: multigresv1alpha1.StatelessSpec{
							Replicas: ptr.To(int32(5)),
						},
					},
				},
			},
			scheme: scheme,
			want: &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cell-custom-replicas-multigateway",
					Namespace: "test-ns",
					Labels: map[string]string{
						"app.kubernetes.io/name":       "multigres",
						"app.kubernetes.io/instance":   "test-cluster",
						"app.kubernetes.io/component":  "multigateway",
						"app.kubernetes.io/part-of":    "multigres",
						"app.kubernetes.io/managed-by": "multigres-operator",
					},
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion:         "multigres.com/v1alpha1",
							Kind:               "Cell",
							Name:               "cell-custom-replicas",
							UID:                "custom-uid",
							Controller:         ptr.To(true),
							BlockOwnerDeletion: ptr.To(true),
						},
					},
				},
				Spec: appsv1.DeploymentSpec{
					Strategy: deployment.DefaultStrategy(),
					Replicas: ptr.To(int32(5)),
					Selector: &metav1.LabelSelector{
						MatchLabels: map[string]string{
							"app.kubernetes.io/instance":  "test-cluster",
							"app.kubernetes.io/component": "multigateway",
						},
					},
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Labels: map[string]string{
								"app.kubernetes.io/name":       "multigres",
								"app.kubernetes.io/instance":   "test-cluster",
								"app.kubernetes.io/component":  "multigateway",
								"app.kubernetes.io/part-of":    "multigres",
								"app.kubernetes.io/managed-by": "multigres-operator",
							},
						},
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{
								{
									Name:  "multigateway",
									Image: multigresv1alpha1.DefaultMultigatewayImage,
									Args: []string{
										"multigateway",
										"--http-port", "15100",
										"--grpc-port", "15170",
										"--pg-port", "5432",
										"--pg-replica-port", "5433",
										"--topo-global-server-addresses", "global-topo:2379",
										"--topo-global-root", "/multigres/global",
										"--cell", "zone2",
										"--log-level", "info",
									},
									Resources: corev1.ResourceRequirements{},
									Ports: []corev1.ContainerPort{
										{
											Name:          "http",
											ContainerPort: MultigatewayHTTPPort,
											Protocol:      corev1.ProtocolTCP,
										},
										{
											Name:          "grpc",
											ContainerPort: MultigatewayGRPCPort,
											Protocol:      corev1.ProtocolTCP,
										},
										{
											Name:          "postgres",
											ContainerPort: MultigatewayPostgresPort,
											Protocol:      corev1.ProtocolTCP,
										},
										{
											Name:          "pg-replica",
											ContainerPort: MultigatewayPostgresReplicaPort,
											Protocol:      corev1.ProtocolTCP,
										},
									},
									StartupProbe: &corev1.Probe{
										ProbeHandler: corev1.ProbeHandler{
											HTTPGet: &corev1.HTTPGetAction{
												Path: "/ready",
												Port: intstr.FromInt32(MultigatewayHTTPPort),
											},
										},
										PeriodSeconds:    5,
										FailureThreshold: 30,
									},
									LivenessProbe: &corev1.Probe{
										ProbeHandler: corev1.ProbeHandler{
											HTTPGet: &corev1.HTTPGetAction{
												Path: "/live",
												Port: intstr.FromInt32(MultigatewayHTTPPort),
											},
										},
										PeriodSeconds: 10,
									},
									ReadinessProbe: &corev1.Probe{
										ProbeHandler: corev1.ProbeHandler{
											HTTPGet: &corev1.HTTPGetAction{
												Path: "/ready",
												Port: intstr.FromInt32(MultigatewayHTTPPort),
											},
										},
										PeriodSeconds: 5,
									},
								},
							},
						},
					},
				},
			},
		},
		"custom image": {
			cell: &multigresv1alpha1.Cell{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cell-custom-image",
					Namespace: "default",
					UID:       "image-uid",
					Labels:    map[string]string{"multigres.com/cluster": "test-cluster"},
				},
				Spec: multigresv1alpha1.CellSpec{
					Name: "zone3",
					Images: multigresv1alpha1.CellImages{
						Multigateway: "custom/multigateway:v1.2.3",
					},
					GlobalTopoServer: multigresv1alpha1.GlobalTopoServerRef{
						Address:        "global-topo:2379",
						RootPath:       "/multigres/global",
						Implementation: "etcd",
					},
					LogLevels: multigresv1alpha1.ComponentLogLevels{
						Pgctld:       "info",
						Multipooler:  "info",
						Multiorch:    "info",
						Multiadmin:   "info",
						Multigateway: "info",
					},
				},
			},
			scheme: scheme,
			want: &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cell-custom-image-multigateway",
					Namespace: "default",
					Labels: map[string]string{
						"app.kubernetes.io/name":       "multigres",
						"app.kubernetes.io/instance":   "test-cluster",
						"app.kubernetes.io/component":  "multigateway",
						"app.kubernetes.io/part-of":    "multigres",
						"app.kubernetes.io/managed-by": "multigres-operator",
					},
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion:         "multigres.com/v1alpha1",
							Kind:               "Cell",
							Name:               "cell-custom-image",
							UID:                "image-uid",
							Controller:         ptr.To(true),
							BlockOwnerDeletion: ptr.To(true),
						},
					},
				},
				Spec: appsv1.DeploymentSpec{
					Strategy: deployment.DefaultStrategy(),
					Replicas: ptr.To(DefaultMultigatewayReplicas),
					Selector: &metav1.LabelSelector{
						MatchLabels: map[string]string{
							"app.kubernetes.io/instance":  "test-cluster",
							"app.kubernetes.io/component": "multigateway",
						},
					},
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Labels: map[string]string{
								"app.kubernetes.io/name":       "multigres",
								"app.kubernetes.io/instance":   "test-cluster",
								"app.kubernetes.io/component":  "multigateway",
								"app.kubernetes.io/part-of":    "multigres",
								"app.kubernetes.io/managed-by": "multigres-operator",
							},
						},
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{
								{
									Name:  "multigateway",
									Image: "custom/multigateway:v1.2.3",
									Args: []string{
										"multigateway",
										"--http-port", "15100",
										"--grpc-port", "15170",
										"--pg-port", "5432",
										"--pg-replica-port", "5433",
										"--topo-global-server-addresses", "global-topo:2379",
										"--topo-global-root", "/multigres/global",
										"--cell", "zone3",
										"--log-level", "info",
									},
									Resources: corev1.ResourceRequirements{},
									Ports: []corev1.ContainerPort{
										{
											Name:          "http",
											ContainerPort: MultigatewayHTTPPort,
											Protocol:      corev1.ProtocolTCP,
										},
										{
											Name:          "grpc",
											ContainerPort: MultigatewayGRPCPort,
											Protocol:      corev1.ProtocolTCP,
										},
										{
											Name:          "postgres",
											ContainerPort: MultigatewayPostgresPort,
											Protocol:      corev1.ProtocolTCP,
										},
										{
											Name:          "pg-replica",
											ContainerPort: MultigatewayPostgresReplicaPort,
											Protocol:      corev1.ProtocolTCP,
										},
									},
									StartupProbe: &corev1.Probe{
										ProbeHandler: corev1.ProbeHandler{
											HTTPGet: &corev1.HTTPGetAction{
												Path: "/ready",
												Port: intstr.FromInt32(MultigatewayHTTPPort),
											},
										},
										PeriodSeconds:    5,
										FailureThreshold: 30,
									},
									LivenessProbe: &corev1.Probe{
										ProbeHandler: corev1.ProbeHandler{
											HTTPGet: &corev1.HTTPGetAction{
												Path: "/live",
												Port: intstr.FromInt32(MultigatewayHTTPPort),
											},
										},
										PeriodSeconds: 10,
									},
									ReadinessProbe: &corev1.Probe{
										ProbeHandler: corev1.ProbeHandler{
											HTTPGet: &corev1.HTTPGetAction{
												Path: "/ready",
												Port: intstr.FromInt32(MultigatewayHTTPPort),
											},
										},
										PeriodSeconds: 5,
									},
								},
							},
						},
					},
				},
			},
		},
		"with affinity": {
			cell: &multigresv1alpha1.Cell{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cell-affinity",
					Namespace: "default",
					UID:       "affinity-uid",
					Labels:    map[string]string{"multigres.com/cluster": "test-cluster"},
				},
				Spec: multigresv1alpha1.CellSpec{
					Name: "zone4",
					GlobalTopoServer: multigresv1alpha1.GlobalTopoServerRef{
						Address:        "global-topo:2379",
						RootPath:       "/multigres/global",
						Implementation: "etcd",
					},
					LogLevels: multigresv1alpha1.ComponentLogLevels{
						Pgctld:       "info",
						Multipooler:  "info",
						Multiorch:    "info",
						Multiadmin:   "info",
						Multigateway: "info",
					},
					Multigateway: multigresv1alpha1.MultigatewaySpec{
						StatelessSpec: multigresv1alpha1.StatelessSpec{
							Affinity: &corev1.Affinity{
								NodeAffinity: &corev1.NodeAffinity{
									RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
										NodeSelectorTerms: []corev1.NodeSelectorTerm{
											{
												MatchExpressions: []corev1.NodeSelectorRequirement{
													{
														Key:      "node-type",
														Operator: corev1.NodeSelectorOpIn,
														Values:   []string{"gateway"},
													},
												},
											},
										},
									},
								},
							},
						},
					},
					MultigatewayPlacement: &multigresv1alpha1.PodPlacementSpec{
						Tolerations: []corev1.Toleration{
							{
								Key:      "workload",
								Operator: corev1.TolerationOpEqual,
								Value:    "customer-pg",
								Effect:   corev1.TaintEffectNoSchedule,
							},
						},
					},
				},
			},
			scheme: scheme,
			want: &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cell-affinity-multigateway",
					Namespace: "default",
					Labels: map[string]string{
						"app.kubernetes.io/name":       "multigres",
						"app.kubernetes.io/instance":   "test-cluster",
						"app.kubernetes.io/component":  "multigateway",
						"app.kubernetes.io/part-of":    "multigres",
						"app.kubernetes.io/managed-by": "multigres-operator",
					},
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion:         "multigres.com/v1alpha1",
							Kind:               "Cell",
							Name:               "cell-affinity",
							UID:                "affinity-uid",
							Controller:         ptr.To(true),
							BlockOwnerDeletion: ptr.To(true),
						},
					},
				},
				Spec: appsv1.DeploymentSpec{
					Strategy: deployment.DefaultStrategy(),
					Replicas: ptr.To(DefaultMultigatewayReplicas),
					Selector: &metav1.LabelSelector{
						MatchLabels: map[string]string{
							"app.kubernetes.io/instance":  "test-cluster",
							"app.kubernetes.io/component": "multigateway",
						},
					},
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Labels: map[string]string{
								"app.kubernetes.io/name":       "multigres",
								"app.kubernetes.io/instance":   "test-cluster",
								"app.kubernetes.io/component":  "multigateway",
								"app.kubernetes.io/part-of":    "multigres",
								"app.kubernetes.io/managed-by": "multigres-operator",
							},
						},
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{
								{
									Name:  "multigateway",
									Image: multigresv1alpha1.DefaultMultigatewayImage,
									Args: []string{
										"multigateway",
										"--http-port", "15100",
										"--grpc-port", "15170",
										"--pg-port", "5432",
										"--pg-replica-port", "5433",
										"--topo-global-server-addresses", "global-topo:2379",
										"--topo-global-root", "/multigres/global",
										"--cell", "zone4",
										"--log-level", "info",
									},
									Resources: corev1.ResourceRequirements{},
									Ports: []corev1.ContainerPort{
										{
											Name:          "http",
											ContainerPort: MultigatewayHTTPPort,
											Protocol:      corev1.ProtocolTCP,
										},
										{
											Name:          "grpc",
											ContainerPort: MultigatewayGRPCPort,
											Protocol:      corev1.ProtocolTCP,
										},
										{
											Name:          "postgres",
											ContainerPort: MultigatewayPostgresPort,
											Protocol:      corev1.ProtocolTCP,
										},
										{
											Name:          "pg-replica",
											ContainerPort: MultigatewayPostgresReplicaPort,
											Protocol:      corev1.ProtocolTCP,
										},
									},
									StartupProbe: &corev1.Probe{
										ProbeHandler: corev1.ProbeHandler{
											HTTPGet: &corev1.HTTPGetAction{
												Path: "/ready",
												Port: intstr.FromInt32(MultigatewayHTTPPort),
											},
										},
										PeriodSeconds:    5,
										FailureThreshold: 30,
									},
									LivenessProbe: &corev1.Probe{
										ProbeHandler: corev1.ProbeHandler{
											HTTPGet: &corev1.HTTPGetAction{
												Path: "/live",
												Port: intstr.FromInt32(MultigatewayHTTPPort),
											},
										},
										PeriodSeconds: 10,
									},
									ReadinessProbe: &corev1.Probe{
										ProbeHandler: corev1.ProbeHandler{
											HTTPGet: &corev1.HTTPGetAction{
												Path: "/ready",
												Port: intstr.FromInt32(MultigatewayHTTPPort),
											},
										},
										PeriodSeconds: 5,
									},
								},
							},
							Affinity: &corev1.Affinity{
								NodeAffinity: &corev1.NodeAffinity{
									RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
										NodeSelectorTerms: []corev1.NodeSelectorTerm{
											{
												MatchExpressions: []corev1.NodeSelectorRequirement{
													{
														Key:      "node-type",
														Operator: corev1.NodeSelectorOpIn,
														Values:   []string{"gateway"},
													},
												},
											},
										},
									},
								},
							},
							Tolerations: []corev1.Toleration{
								{
									Key:      "workload",
									Operator: corev1.TolerationOpEqual,
									Value:    "customer-pg",
									Effect:   corev1.TaintEffectNoSchedule,
								},
							},
						},
					},
				},
			},
		},
		"with resource requirements": {
			cell: &multigresv1alpha1.Cell{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cell-resources",
					Namespace: "default",
					UID:       "resources-uid",
					Labels:    map[string]string{"multigres.com/cluster": "test-cluster"},
				},
				Spec: multigresv1alpha1.CellSpec{
					Name: "zone5",
					GlobalTopoServer: multigresv1alpha1.GlobalTopoServerRef{
						Address:        "global-topo:2379",
						RootPath:       "/multigres/global",
						Implementation: "etcd",
					},
					LogLevels: multigresv1alpha1.ComponentLogLevels{
						Pgctld:       "info",
						Multipooler:  "info",
						Multiorch:    "info",
						Multiadmin:   "info",
						Multigateway: "info",
					},
					Multigateway: multigresv1alpha1.MultigatewaySpec{
						StatelessSpec: multigresv1alpha1.StatelessSpec{
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{
									corev1.ResourceCPU:    resource.MustParse("100m"),
									corev1.ResourceMemory: resource.MustParse("128Mi"),
								},
								Limits: corev1.ResourceList{
									corev1.ResourceCPU:    resource.MustParse("500m"),
									corev1.ResourceMemory: resource.MustParse("512Mi"),
								},
							},
						},
					},
				},
			},
			scheme: scheme,
			want: &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cell-resources-multigateway",
					Namespace: "default",
					Labels: map[string]string{
						"app.kubernetes.io/name":       "multigres",
						"app.kubernetes.io/instance":   "test-cluster",
						"app.kubernetes.io/component":  "multigateway",
						"app.kubernetes.io/part-of":    "multigres",
						"app.kubernetes.io/managed-by": "multigres-operator",
					},
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion:         "multigres.com/v1alpha1",
							Kind:               "Cell",
							Name:               "cell-resources",
							UID:                "resources-uid",
							Controller:         ptr.To(true),
							BlockOwnerDeletion: ptr.To(true),
						},
					},
				},
				Spec: appsv1.DeploymentSpec{
					Strategy: deployment.DefaultStrategy(),
					Replicas: ptr.To(DefaultMultigatewayReplicas),
					Selector: &metav1.LabelSelector{
						MatchLabels: map[string]string{
							"app.kubernetes.io/instance":  "test-cluster",
							"app.kubernetes.io/component": "multigateway",
						},
					},
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Labels: map[string]string{
								"app.kubernetes.io/name":       "multigres",
								"app.kubernetes.io/instance":   "test-cluster",
								"app.kubernetes.io/component":  "multigateway",
								"app.kubernetes.io/part-of":    "multigres",
								"app.kubernetes.io/managed-by": "multigres-operator",
							},
						},
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{
								{
									Name:  "multigateway",
									Image: multigresv1alpha1.DefaultMultigatewayImage,
									Args: []string{
										"multigateway",
										"--http-port", "15100",
										"--grpc-port", "15170",
										"--pg-port", "5432",
										"--pg-replica-port", "5433",
										"--topo-global-server-addresses", "global-topo:2379",
										"--topo-global-root", "/multigres/global",
										"--cell", "zone5",
										"--log-level", "info",
									},
									Resources: corev1.ResourceRequirements{
										Requests: corev1.ResourceList{
											corev1.ResourceCPU:    resource.MustParse("100m"),
											corev1.ResourceMemory: resource.MustParse("128Mi"),
										},
										Limits: corev1.ResourceList{
											corev1.ResourceCPU:    resource.MustParse("500m"),
											corev1.ResourceMemory: resource.MustParse("512Mi"),
										},
									},
									Ports: []corev1.ContainerPort{
										{
											Name:          "http",
											ContainerPort: MultigatewayHTTPPort,
											Protocol:      corev1.ProtocolTCP,
										},
										{
											Name:          "grpc",
											ContainerPort: MultigatewayGRPCPort,
											Protocol:      corev1.ProtocolTCP,
										},
										{
											Name:          "postgres",
											ContainerPort: MultigatewayPostgresPort,
											Protocol:      corev1.ProtocolTCP,
										},
										{
											Name:          "pg-replica",
											ContainerPort: MultigatewayPostgresReplicaPort,
											Protocol:      corev1.ProtocolTCP,
										},
									},
									StartupProbe: &corev1.Probe{
										ProbeHandler: corev1.ProbeHandler{
											HTTPGet: &corev1.HTTPGetAction{
												Path: "/ready",
												Port: intstr.FromInt32(MultigatewayHTTPPort),
											},
										},
										PeriodSeconds:    5,
										FailureThreshold: 30,
									},
									LivenessProbe: &corev1.Probe{
										ProbeHandler: corev1.ProbeHandler{
											HTTPGet: &corev1.HTTPGetAction{
												Path: "/live",
												Port: intstr.FromInt32(MultigatewayHTTPPort),
											},
										},
										PeriodSeconds: 10,
									},
									ReadinessProbe: &corev1.Probe{
										ProbeHandler: corev1.ProbeHandler{
											HTTPGet: &corev1.HTTPGetAction{
												Path: "/ready",
												Port: intstr.FromInt32(MultigatewayHTTPPort),
											},
										},
										PeriodSeconds: 5,
									},
								},
							},
						},
					},
				},
			},
		},
		"with pod labels and annotations": {
			cell: &multigresv1alpha1.Cell{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cell-pod-labels",
					Namespace: "default",
					UID:       "pod-labels-uid",
					Labels:    map[string]string{"multigres.com/cluster": "test-cluster"},
				},
				Spec: multigresv1alpha1.CellSpec{
					Name: "zone-labels",
					GlobalTopoServer: multigresv1alpha1.GlobalTopoServerRef{
						Address:        "global-topo:2379",
						RootPath:       "/multigres/global",
						Implementation: "etcd",
					},
					LogLevels: multigresv1alpha1.ComponentLogLevels{
						Pgctld:       "info",
						Multipooler:  "info",
						Multiorch:    "info",
						Multiadmin:   "info",
						Multigateway: "info",
					},
					Multigateway: multigresv1alpha1.MultigatewaySpec{
						StatelessSpec: multigresv1alpha1.StatelessSpec{
							PodLabels: map[string]string{
								"custom-label":   "custom-value",
								"team":           "platform",
								"sidecar-inject": "true",
							},
							PodAnnotations: map[string]string{
								"custom-annotation": "keep-me",
							},
						},
					},
				},
			},
			scheme: scheme,
			want: &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cell-pod-labels-multigateway",
					Namespace: "default",
					Labels: map[string]string{
						"app.kubernetes.io/name":       "multigres",
						"app.kubernetes.io/instance":   "test-cluster",
						"app.kubernetes.io/component":  "multigateway",
						"app.kubernetes.io/part-of":    "multigres",
						"app.kubernetes.io/managed-by": "multigres-operator",
					},
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion:         "multigres.com/v1alpha1",
							Kind:               "Cell",
							Name:               "cell-pod-labels",
							UID:                "pod-labels-uid",
							Controller:         ptr.To(true),
							BlockOwnerDeletion: ptr.To(true),
						},
					},
				},
				Spec: appsv1.DeploymentSpec{
					Strategy: deployment.DefaultStrategy(),
					Replicas: ptr.To(DefaultMultigatewayReplicas),
					Selector: &metav1.LabelSelector{
						MatchLabels: map[string]string{
							"app.kubernetes.io/instance":  "test-cluster",
							"app.kubernetes.io/component": "multigateway",
						},
					},
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Labels: map[string]string{
								"app.kubernetes.io/name":       "multigres",
								"app.kubernetes.io/instance":   "test-cluster",
								"app.kubernetes.io/component":  "multigateway",
								"app.kubernetes.io/part-of":    "multigres",
								"app.kubernetes.io/managed-by": "multigres-operator",
								"custom-label":                 "custom-value",
								"team":                         "platform",
								"sidecar-inject":               "true",
							},
							Annotations: map[string]string{
								"custom-annotation": "keep-me",
							},
						},
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{
								{
									Name:  "multigateway",
									Image: multigresv1alpha1.DefaultMultigatewayImage,
									Args: []string{
										"multigateway",
										"--http-port", "15100",
										"--grpc-port", "15170",
										"--pg-port", "5432",
										"--pg-replica-port", "5433",
										"--topo-global-server-addresses", "global-topo:2379",
										"--topo-global-root", "/multigres/global",
										"--cell", "zone-labels",
										"--log-level", "info",
									},
									Resources: corev1.ResourceRequirements{},
									Ports: []corev1.ContainerPort{
										{
											Name:          "http",
											ContainerPort: MultigatewayHTTPPort,
											Protocol:      corev1.ProtocolTCP,
										},
										{
											Name:          "grpc",
											ContainerPort: MultigatewayGRPCPort,
											Protocol:      corev1.ProtocolTCP,
										},
										{
											Name:          "postgres",
											ContainerPort: MultigatewayPostgresPort,
											Protocol:      corev1.ProtocolTCP,
										},
										{
											Name:          "pg-replica",
											ContainerPort: MultigatewayPostgresReplicaPort,
											Protocol:      corev1.ProtocolTCP,
										},
									},
									StartupProbe: &corev1.Probe{
										ProbeHandler: corev1.ProbeHandler{
											HTTPGet: &corev1.HTTPGetAction{
												Path: "/ready",
												Port: intstr.FromInt32(MultigatewayHTTPPort),
											},
										},
										PeriodSeconds:    5,
										FailureThreshold: 30,
									},
									LivenessProbe: &corev1.Probe{
										ProbeHandler: corev1.ProbeHandler{
											HTTPGet: &corev1.HTTPGetAction{
												Path: "/live",
												Port: intstr.FromInt32(MultigatewayHTTPPort),
											},
										},
										PeriodSeconds: 10,
									},
									ReadinessProbe: &corev1.Probe{
										ProbeHandler: corev1.ProbeHandler{
											HTTPGet: &corev1.HTTPGetAction{
												Path: "/ready",
												Port: intstr.FromInt32(MultigatewayHTTPPort),
											},
										},
										PeriodSeconds: 5,
									},
								},
							},
						},
					},
				},
			},
		},
		"pod labels cannot overwrite operator selector labels": {
			cell: &multigresv1alpha1.Cell{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cell-override-labels",
					Namespace: "default",
					UID:       "override-uid",
					Labels:    map[string]string{"multigres.com/cluster": "test-cluster"},
				},
				Spec: multigresv1alpha1.CellSpec{
					Name: "zone-override",
					GlobalTopoServer: multigresv1alpha1.GlobalTopoServerRef{
						Address:        "global-topo:2379",
						RootPath:       "/multigres/global",
						Implementation: "etcd",
					},
					LogLevels: multigresv1alpha1.ComponentLogLevels{
						Pgctld:       "info",
						Multipooler:  "info",
						Multiorch:    "info",
						Multiadmin:   "info",
						Multigateway: "info",
					},
					Multigateway: multigresv1alpha1.MultigatewaySpec{
						StatelessSpec: multigresv1alpha1.StatelessSpec{
							PodLabels: map[string]string{
								"app.kubernetes.io/component": "hacked",
								"multigres.com/cell":          "wrong-cell",
								"safe-label":                  "safe-value",
							},
						},
					},
				},
			},
			scheme: scheme,
			want: &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cell-override-labels-multigateway",
					Namespace: "default",
					Labels: map[string]string{
						"app.kubernetes.io/name":       "multigres",
						"app.kubernetes.io/instance":   "test-cluster",
						"app.kubernetes.io/component":  "multigateway",
						"app.kubernetes.io/part-of":    "multigres",
						"app.kubernetes.io/managed-by": "multigres-operator",
					},
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion:         "multigres.com/v1alpha1",
							Kind:               "Cell",
							Name:               "cell-override-labels",
							UID:                "override-uid",
							Controller:         ptr.To(true),
							BlockOwnerDeletion: ptr.To(true),
						},
					},
				},
				Spec: appsv1.DeploymentSpec{
					Strategy: deployment.DefaultStrategy(),
					Replicas: ptr.To(DefaultMultigatewayReplicas),
					Selector: &metav1.LabelSelector{
						MatchLabels: map[string]string{
							"app.kubernetes.io/instance":  "test-cluster",
							"app.kubernetes.io/component": "multigateway",
						},
					},
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Labels: map[string]string{
								"app.kubernetes.io/name":       "multigres",
								"app.kubernetes.io/instance":   "test-cluster",
								"app.kubernetes.io/component":  "multigateway",
								"app.kubernetes.io/part-of":    "multigres",
								"app.kubernetes.io/managed-by": "multigres-operator",
								"safe-label":                   "safe-value",
							},
						},
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{
								{
									Name:  "multigateway",
									Image: multigresv1alpha1.DefaultMultigatewayImage,
									Args: []string{
										"multigateway",
										"--http-port", "15100",
										"--grpc-port", "15170",
										"--pg-port", "5432",
										"--pg-replica-port", "5433",
										"--topo-global-server-addresses", "global-topo:2379",
										"--topo-global-root", "/multigres/global",
										"--cell", "zone-override",
										"--log-level", "info",
									},
									Resources: corev1.ResourceRequirements{},
									Ports: []corev1.ContainerPort{
										{
											Name:          "http",
											ContainerPort: MultigatewayHTTPPort,
											Protocol:      corev1.ProtocolTCP,
										},
										{
											Name:          "grpc",
											ContainerPort: MultigatewayGRPCPort,
											Protocol:      corev1.ProtocolTCP,
										},
										{
											Name:          "postgres",
											ContainerPort: MultigatewayPostgresPort,
											Protocol:      corev1.ProtocolTCP,
										},
										{
											Name:          "pg-replica",
											ContainerPort: MultigatewayPostgresReplicaPort,
											Protocol:      corev1.ProtocolTCP,
										},
									},
									StartupProbe: &corev1.Probe{
										ProbeHandler: corev1.ProbeHandler{
											HTTPGet: &corev1.HTTPGetAction{
												Path: "/ready",
												Port: intstr.FromInt32(MultigatewayHTTPPort),
											},
										},
										PeriodSeconds:    5,
										FailureThreshold: 30,
									},
									LivenessProbe: &corev1.Probe{
										ProbeHandler: corev1.ProbeHandler{
											HTTPGet: &corev1.HTTPGetAction{
												Path: "/live",
												Port: intstr.FromInt32(MultigatewayHTTPPort),
											},
										},
										PeriodSeconds: 10,
									},
									ReadinessProbe: &corev1.Probe{
										ProbeHandler: corev1.ProbeHandler{
											HTTPGet: &corev1.HTTPGetAction{
												Path: "/ready",
												Port: intstr.FromInt32(MultigatewayHTTPPort),
											},
										},
										PeriodSeconds: 5,
									},
								},
							},
						},
					},
				},
			},
		},
		"with topology labels": {
			cell: &multigresv1alpha1.Cell{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cell-topology",
					Namespace: "default",
					UID:       "topo-uid",
					Labels:    map[string]string{"multigres.com/cluster": "test-cluster"},
				},
				Spec: multigresv1alpha1.CellSpec{
					Name:   "zone-topo",
					ZoneID: "use1-az1",
					GlobalTopoServer: multigresv1alpha1.GlobalTopoServerRef{
						Address:        "global-topo:2379",
						RootPath:       "/multigres/global",
						Implementation: "etcd",
					},
					LogLevels: multigresv1alpha1.ComponentLogLevels{
						Pgctld:       "info",
						Multipooler:  "info",
						Multiorch:    "info",
						Multiadmin:   "info",
						Multigateway: "info",
					},
				},
			},
			scheme: scheme,
			want: &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cell-topology-multigateway",
					Namespace: "default",
					Labels: map[string]string{
						"app.kubernetes.io/name":       "multigres",
						"app.kubernetes.io/instance":   "test-cluster",
						"app.kubernetes.io/component":  "multigateway",
						"app.kubernetes.io/part-of":    "multigres",
						"app.kubernetes.io/managed-by": "multigres-operator",
						"multigres.com/zone-id":        "use1-az1",
					},
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion:         "multigres.com/v1alpha1",
							Kind:               "Cell",
							Name:               "cell-topology",
							UID:                "topo-uid",
							Controller:         ptr.To(true),
							BlockOwnerDeletion: ptr.To(true),
						},
					},
				},
				Spec: appsv1.DeploymentSpec{
					Strategy: deployment.DefaultStrategy(),
					Replicas: ptr.To(DefaultMultigatewayReplicas),
					Selector: &metav1.LabelSelector{
						MatchLabels: map[string]string{
							"app.kubernetes.io/instance":  "test-cluster",
							"app.kubernetes.io/component": "multigateway",
						},
					},
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Labels: map[string]string{
								"app.kubernetes.io/name":       "multigres",
								"app.kubernetes.io/instance":   "test-cluster",
								"app.kubernetes.io/component":  "multigateway",
								"app.kubernetes.io/part-of":    "multigres",
								"app.kubernetes.io/managed-by": "multigres-operator",
								"multigres.com/zone-id":        "use1-az1",
							},
						},
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{
								{
									Name:  "multigateway",
									Image: multigresv1alpha1.DefaultMultigatewayImage,
									Args: []string{
										"multigateway",
										"--http-port", "15100",
										"--grpc-port", "15170",
										"--pg-port", "5432",
										"--pg-replica-port", "5433",
										"--topo-global-server-addresses", "global-topo:2379",
										"--topo-global-root", "/multigres/global",
										"--cell", "zone-topo",
										"--log-level", "info",
									},
									Resources: corev1.ResourceRequirements{},
									Ports: []corev1.ContainerPort{
										{
											Name:          "http",
											ContainerPort: MultigatewayHTTPPort,
											Protocol:      corev1.ProtocolTCP,
										},
										{
											Name:          "grpc",
											ContainerPort: MultigatewayGRPCPort,
											Protocol:      corev1.ProtocolTCP,
										},
										{
											Name:          "postgres",
											ContainerPort: MultigatewayPostgresPort,
											Protocol:      corev1.ProtocolTCP,
										},
										{
											Name:          "pg-replica",
											ContainerPort: MultigatewayPostgresReplicaPort,
											Protocol:      corev1.ProtocolTCP,
										},
									},
									StartupProbe: &corev1.Probe{
										ProbeHandler: corev1.ProbeHandler{
											HTTPGet: &corev1.HTTPGetAction{
												Path: "/ready",
												Port: intstr.FromInt32(MultigatewayHTTPPort),
											},
										},
										PeriodSeconds:    5,
										FailureThreshold: 30,
									},
									LivenessProbe: &corev1.Probe{
										ProbeHandler: corev1.ProbeHandler{
											HTTPGet: &corev1.HTTPGetAction{
												Path: "/live",
												Port: intstr.FromInt32(MultigatewayHTTPPort),
											},
										},
										PeriodSeconds: 10,
									},
									ReadinessProbe: &corev1.Probe{
										ProbeHandler: corev1.ProbeHandler{
											HTTPGet: &corev1.HTTPGetAction{
												Path: "/ready",
												Port: intstr.FromInt32(MultigatewayHTTPPort),
											},
										},
										PeriodSeconds: 5,
									},
								},
							},
							NodeSelector: map[string]string{
								"topology.k8s.aws/zone-id": "use1-az1",
							},
						},
					},
				},
			},
		},
		"with region labels": {
			cell: &multigresv1alpha1.Cell{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cell-region",
					Namespace: "default",
					UID:       "region-uid",
					Labels:    map[string]string{"multigres.com/cluster": "test-cluster"},
				},
				Spec: multigresv1alpha1.CellSpec{
					Name:   "region-cell",
					Region: "us-west-2",
					GlobalTopoServer: multigresv1alpha1.GlobalTopoServerRef{
						Address:        "global-topo:2379",
						RootPath:       "/multigres/global",
						Implementation: "etcd",
					},
					LogLevels: multigresv1alpha1.ComponentLogLevels{
						Pgctld:       "info",
						Multipooler:  "info",
						Multiorch:    "info",
						Multiadmin:   "info",
						Multigateway: "info",
					},
				},
			},
			scheme: scheme,
			want: &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cell-region-multigateway",
					Namespace: "default",
					Labels: map[string]string{
						"app.kubernetes.io/name":       "multigres",
						"app.kubernetes.io/instance":   "test-cluster",
						"app.kubernetes.io/component":  "multigateway",
						"app.kubernetes.io/part-of":    "multigres",
						"app.kubernetes.io/managed-by": "multigres-operator",
						"multigres.com/region":         "us-west-2",
					},
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion:         "multigres.com/v1alpha1",
							Kind:               "Cell",
							Name:               "cell-region",
							UID:                "region-uid",
							Controller:         ptr.To(true),
							BlockOwnerDeletion: ptr.To(true),
						},
					},
				},
				Spec: appsv1.DeploymentSpec{
					Strategy: deployment.DefaultStrategy(),
					Replicas: ptr.To(DefaultMultigatewayReplicas),
					Selector: &metav1.LabelSelector{
						MatchLabels: map[string]string{
							"app.kubernetes.io/instance":  "test-cluster",
							"app.kubernetes.io/component": "multigateway",
						},
					},
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Labels: map[string]string{
								"app.kubernetes.io/name":       "multigres",
								"app.kubernetes.io/instance":   "test-cluster",
								"app.kubernetes.io/component":  "multigateway",
								"app.kubernetes.io/part-of":    "multigres",
								"app.kubernetes.io/managed-by": "multigres-operator",
								"multigres.com/region":         "us-west-2",
							},
						},
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{
								{
									Name:  "multigateway",
									Image: multigresv1alpha1.DefaultMultigatewayImage,
									Args: []string{
										"multigateway",
										"--http-port", "15100",
										"--grpc-port", "15170",
										"--pg-port", "5432",
										"--pg-replica-port", "5433",
										"--topo-global-server-addresses", "global-topo:2379",
										"--topo-global-root", "/multigres/global",
										"--cell", "region-cell",
										"--log-level", "info",
									},
									Resources: corev1.ResourceRequirements{},
									Ports: []corev1.ContainerPort{
										{
											Name:          "http",
											ContainerPort: MultigatewayHTTPPort,
											Protocol:      corev1.ProtocolTCP,
										},
										{
											Name:          "grpc",
											ContainerPort: MultigatewayGRPCPort,
											Protocol:      corev1.ProtocolTCP,
										},
										{
											Name:          "postgres",
											ContainerPort: MultigatewayPostgresPort,
											Protocol:      corev1.ProtocolTCP,
										},
										{
											Name:          "pg-replica",
											ContainerPort: MultigatewayPostgresReplicaPort,
											Protocol:      corev1.ProtocolTCP,
										},
									},
									StartupProbe: &corev1.Probe{
										ProbeHandler: corev1.ProbeHandler{
											HTTPGet: &corev1.HTTPGetAction{
												Path: "/ready",
												Port: intstr.FromInt32(MultigatewayHTTPPort),
											},
										},
										PeriodSeconds:    5,
										FailureThreshold: 30,
									},
									LivenessProbe: &corev1.Probe{
										ProbeHandler: corev1.ProbeHandler{
											HTTPGet: &corev1.HTTPGetAction{
												Path: "/live",
												Port: intstr.FromInt32(MultigatewayHTTPPort),
											},
										},
										PeriodSeconds: 10,
									},
									ReadinessProbe: &corev1.Probe{
										ProbeHandler: corev1.ProbeHandler{
											HTTPGet: &corev1.HTTPGetAction{
												Path: "/ready",
												Port: intstr.FromInt32(MultigatewayHTTPPort),
											},
										},
										PeriodSeconds: 5,
									},
								},
							},
							NodeSelector: map[string]string{
								"topology.kubernetes.io/region": "us-west-2",
							},
						},
					},
				},
			},
		},
		"invalid scheme - should error": {
			cell: &multigresv1alpha1.Cell{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-cell",
					Namespace: "default",
				},
				Spec: multigresv1alpha1.CellSpec{
					Name: "zone1",
				},
			},
			scheme:  runtime.NewScheme(), // empty scheme
			wantErr: true,
		},
	}

	// Calculate expected names dynamically to handle hashing
	buildName := func(cell *multigresv1alpha1.Cell) string {
		clusterName := cell.Labels["multigres.com/cluster"]
		// Deployment uses DefaultConstraints
		return name.JoinWithConstraints(
			name.DefaultConstraints,
			clusterName,
			string(cell.Spec.Name),
			"multigateway",
		)
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			// Update expected name in the want object
			if tc.want != nil {
				expectedName := buildName(tc.cell)
				tc.want.Name = expectedName
				if tc.want.Labels != nil {
					tc.want.Labels["app.kubernetes.io/instance"] = tc.cell.Labels["multigres.com/cluster"]
					tc.want.Labels["multigres.com/cell"] = string(tc.cell.Spec.Name)
				}
				if tc.want.Spec.Selector != nil {
					tc.want.Spec.Selector.MatchLabels["app.kubernetes.io/instance"] = tc.cell.Labels["multigres.com/cluster"]
					tc.want.Spec.Selector.MatchLabels["multigres.com/cell"] = string(
						tc.cell.Spec.Name,
					)
				}
				if tc.want.Spec.Template.Labels != nil {
					tc.want.Spec.Template.Labels["app.kubernetes.io/instance"] = tc.cell.Labels["multigres.com/cluster"]
					tc.want.Spec.Template.Labels["multigres.com/cell"] = string(tc.cell.Spec.Name)
				}
				if tc.want.Spec.Template.Annotations == nil {
					tc.want.Spec.Template.Annotations = map[string]string{}
				}
				tc.want.Spec.Template.Annotations[metadata.AnnotationProjectRef] = metadata.ResolveProjectRef(
					tc.cell.Annotations,
					tc.cell.Labels[metadata.LabelMultigresCluster],
				)
			}

			got, err := BuildMultigatewayDeployment(tc.cell, tc.scheme)

			if (err != nil) != tc.wantErr {
				t.Errorf("BuildMultigatewayDeployment() error = %v, wantErr %v", err, tc.wantErr)
				return
			}

			if tc.wantErr {
				return
			}

			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("BuildMultigatewayDeployment() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestBuildCellNodeSelector(t *testing.T) {
	tests := map[string]struct {
		spec multigresv1alpha1.CellSpec
		want map[string]string
	}{
		"zoneId only": {
			spec: multigresv1alpha1.CellSpec{ZoneID: "use1-az1"},
			want: map[string]string{"topology.k8s.aws/zone-id": "use1-az1"},
		},
		"region": {
			spec: multigresv1alpha1.CellSpec{Region: "us-west-2"},
			want: map[string]string{"topology.kubernetes.io/region": "us-west-2"},
		},
		"none": {
			spec: multigresv1alpha1.CellSpec{},
			want: nil,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			cell := &multigresv1alpha1.Cell{Spec: tc.spec}
			if diff := cmp.Diff(tc.want, buildCellNodeSelector(cell)); diff != "" {
				t.Errorf("buildCellNodeSelector() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestBuildMultigatewayDeployment_ProjectRefAnnotation(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = multigresv1alpha1.AddToScheme(scheme)

	tests := map[string]struct {
		annotations map[string]string
		want        string
	}{
		"falls back to cluster name": {
			want: "test-cluster",
		},
		"uses explicit project ref": {
			annotations: map[string]string{
				metadata.AnnotationProjectRef: "proj_123",
			},
			want: "proj_123",
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			cell := &multigresv1alpha1.Cell{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "test-cell",
					Namespace:   "default",
					UID:         "test-uid",
					Labels:      map[string]string{metadata.LabelMultigresCluster: "test-cluster"},
					Annotations: tc.annotations,
				},
				Spec: multigresv1alpha1.CellSpec{
					Name: "zone1",
					GlobalTopoServer: multigresv1alpha1.GlobalTopoServerRef{
						Address:        "global-topo:2379",
						RootPath:       "/multigres/global",
						Implementation: "etcd",
					},
					LogLevels: multigresv1alpha1.ComponentLogLevels{
						Pgctld:       "info",
						Multipooler:  "info",
						Multiorch:    "info",
						Multiadmin:   "info",
						Multigateway: "info",
					},
				},
			}

			deploy, err := BuildMultigatewayDeployment(cell, scheme)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if got := deploy.Spec.Template.Annotations[metadata.AnnotationProjectRef]; got != tc.want {
				t.Fatalf("annotation %q = %q, want %q", metadata.AnnotationProjectRef, got, tc.want)
			}

			assertedLabels := map[string]string{
				metadata.LabelAppInstance:  "test-cluster",
				metadata.LabelAppComponent: MultigatewayComponentName,
				metadata.LabelAppManagedBy: metadata.ManagedByMultigres,
			}
			for key, want := range assertedLabels {
				if got := deploy.Spec.Template.Labels[key]; got != want {
					t.Fatalf("label %q = %q, want %q", key, got, want)
				}
			}
		})
	}
}

func TestBuildMultigatewayDeployment_OmitsPrometheusScrapeAnnotations(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = multigresv1alpha1.AddToScheme(scheme)

	cell := &multigresv1alpha1.Cell{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-cell",
			Namespace: "default",
			UID:       "test-uid",
			Labels:    map[string]string{metadata.LabelMultigresCluster: "test-cluster"},
		},
		Spec: multigresv1alpha1.CellSpec{
			Name: "zone1",
			GlobalTopoServer: multigresv1alpha1.GlobalTopoServerRef{
				Address:        "global-topo:2379",
				RootPath:       "/multigres/global",
				Implementation: "etcd",
			},
			LogLevels: multigresv1alpha1.ComponentLogLevels{
				Pgctld:       "info",
				Multipooler:  "info",
				Multiorch:    "info",
				Multiadmin:   "info",
				Multigateway: "info",
			},
			Multigateway: multigresv1alpha1.MultigatewaySpec{
				StatelessSpec: multigresv1alpha1.StatelessSpec{
					PodAnnotations: map[string]string{
						metadata.AnnotationPrometheusScrape: "true",
						metadata.AnnotationPrometheusPort:   "15100",
						metadata.AnnotationPrometheusPath:   "/metrics",
						"custom-annotation":                 "keep-me",
					},
				},
			},
		},
	}

	deploy, err := BuildMultigatewayDeployment(cell, scheme)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if _, ok := deploy.Spec.Template.Annotations[metadata.AnnotationPrometheusScrape]; ok {
		t.Fatalf("annotation %q should be omitted", metadata.AnnotationPrometheusScrape)
	}
	if _, ok := deploy.Spec.Template.Annotations[metadata.AnnotationPrometheusPort]; ok {
		t.Fatalf("annotation %q should be omitted", metadata.AnnotationPrometheusPort)
	}
	if _, ok := deploy.Spec.Template.Annotations[metadata.AnnotationPrometheusPath]; ok {
		t.Fatalf("annotation %q should be omitted", metadata.AnnotationPrometheusPath)
	}
	if got := deploy.Spec.Template.Annotations["custom-annotation"]; got != "keep-me" {
		t.Fatalf("custom annotation = %q, want %q", got, "keep-me")
	}
}

func TestBuildMultigatewayService(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = multigresv1alpha1.AddToScheme(scheme)

	tests := map[string]struct {
		cell    *multigresv1alpha1.Cell
		scheme  *runtime.Scheme
		want    *corev1.Service
		wantErr bool
	}{
		"minimal spec": {
			cell: &multigresv1alpha1.Cell{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-cell",
					Namespace: "default",
					UID:       "test-uid",
					Labels:    map[string]string{"multigres.com/cluster": "test-cluster"},
				},
				Spec: multigresv1alpha1.CellSpec{
					Name: "zone1",
				},
			},
			scheme: scheme,
			want: &corev1.Service{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-cell-multigateway",
					Namespace: "default",
					Labels: map[string]string{
						"app.kubernetes.io/name":       "multigres",
						"app.kubernetes.io/instance":   "test-cluster",
						"app.kubernetes.io/component":  "multigateway",
						"app.kubernetes.io/part-of":    "multigres",
						"app.kubernetes.io/managed-by": "multigres-operator",
					},
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion:         "multigres.com/v1alpha1",
							Kind:               "Cell",
							Name:               "test-cell",
							UID:                "test-uid",
							Controller:         ptr.To(true),
							BlockOwnerDeletion: ptr.To(true),
						},
					},
				},
				Spec: corev1.ServiceSpec{
					Type: corev1.ServiceTypeClusterIP,
					Selector: map[string]string{
						"app.kubernetes.io/instance":  "test-cluster",
						"app.kubernetes.io/component": "multigateway",
					},
					Ports: []corev1.ServicePort{
						{
							Name:       "http",
							Port:       MultigatewayHTTPPort,
							TargetPort: intstr.FromString("http"),
							Protocol:   corev1.ProtocolTCP,
						},
						{
							Name:       "grpc",
							Port:       MultigatewayGRPCPort,
							TargetPort: intstr.FromString("grpc"),
							Protocol:   corev1.ProtocolTCP,
						},
						{
							Name:       "postgres",
							Port:       MultigatewayPostgresPort,
							TargetPort: intstr.FromString("postgres"),
							Protocol:   corev1.ProtocolTCP,
						},
					},
				},
			},
		},
		"with different cell name": {
			cell: &multigresv1alpha1.Cell{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "production-cell",
					Namespace: "prod-ns",
					UID:       "prod-uid",
					Labels:    map[string]string{"multigres.com/cluster": "prod-cluster"},
				},
				Spec: multigresv1alpha1.CellSpec{
					Name: "us-west",
				},
			},
			scheme: scheme,
			want: &corev1.Service{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "production-cell-multigateway",
					Namespace: "prod-ns",
					Labels: map[string]string{
						"app.kubernetes.io/name":       "multigres",
						"app.kubernetes.io/instance":   "prod-cluster",
						"app.kubernetes.io/component":  "multigateway",
						"app.kubernetes.io/part-of":    "multigres",
						"app.kubernetes.io/managed-by": "multigres-operator",
					},
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion:         "multigres.com/v1alpha1",
							Kind:               "Cell",
							Name:               "production-cell",
							UID:                "prod-uid",
							Controller:         ptr.To(true),
							BlockOwnerDeletion: ptr.To(true),
						},
					},
				},
				Spec: corev1.ServiceSpec{
					Type: corev1.ServiceTypeClusterIP,
					Selector: map[string]string{
						"app.kubernetes.io/instance":  "prod-cluster",
						"app.kubernetes.io/component": "multigateway",
					},
					Ports: []corev1.ServicePort{
						{
							Name:       "http",
							Port:       MultigatewayHTTPPort,
							TargetPort: intstr.FromString("http"),
							Protocol:   corev1.ProtocolTCP,
						},
						{
							Name:       "grpc",
							Port:       MultigatewayGRPCPort,
							TargetPort: intstr.FromString("grpc"),
							Protocol:   corev1.ProtocolTCP,
						},
						{
							Name:       "postgres",
							Port:       MultigatewayPostgresPort,
							TargetPort: intstr.FromString("postgres"),
							Protocol:   corev1.ProtocolTCP,
						},
					},
				},
			},
		},
		"with topology labels": {
			cell: &multigresv1alpha1.Cell{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cell-topology",
					Namespace: "default",
					UID:       "topo-uid",
					Labels:    map[string]string{"multigres.com/cluster": "test-cluster"},
				},
				Spec: multigresv1alpha1.CellSpec{
					Name:   "zone-topo",
					ZoneID: "use1-az1",
				},
			},
			scheme: scheme,
			want: &corev1.Service{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cell-topology-multigateway",
					Namespace: "default",
					Labels: map[string]string{
						"app.kubernetes.io/name":       "multigres",
						"app.kubernetes.io/instance":   "test-cluster",
						"app.kubernetes.io/component":  "multigateway",
						"app.kubernetes.io/part-of":    "multigres",
						"app.kubernetes.io/managed-by": "multigres-operator",
						"multigres.com/zone-id":        "use1-az1",
					},
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion:         "multigres.com/v1alpha1",
							Kind:               "Cell",
							Name:               "cell-topology",
							UID:                "topo-uid",
							Controller:         ptr.To(true),
							BlockOwnerDeletion: ptr.To(true),
						},
					},
				},
				Spec: corev1.ServiceSpec{
					Type: corev1.ServiceTypeClusterIP,
					Selector: map[string]string{
						"app.kubernetes.io/instance":  "test-cluster",
						"app.kubernetes.io/component": "multigateway",
					},
					Ports: []corev1.ServicePort{
						{
							Name:       "http",
							Port:       MultigatewayHTTPPort,
							TargetPort: intstr.FromString("http"),
							Protocol:   corev1.ProtocolTCP,
						},
						{
							Name:       "grpc",
							Port:       MultigatewayGRPCPort,
							TargetPort: intstr.FromString("grpc"),
							Protocol:   corev1.ProtocolTCP,
						},
						{
							Name:       "postgres",
							Port:       MultigatewayPostgresPort,
							TargetPort: intstr.FromString("postgres"),
							Protocol:   corev1.ProtocolTCP,
						},
					},
				},
			},
		},
		"with region labels": {
			cell: &multigresv1alpha1.Cell{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cell-region",
					Namespace: "default",
					UID:       "region-uid",
					Labels:    map[string]string{"multigres.com/cluster": "test-cluster"},
				},
				Spec: multigresv1alpha1.CellSpec{
					Name:   "region-cell",
					Region: "us-west-2",
				},
			},
			scheme: scheme,
			want: &corev1.Service{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cell-region-multigateway",
					Namespace: "default",
					Labels: map[string]string{
						"app.kubernetes.io/name":       "multigres",
						"app.kubernetes.io/instance":   "test-cluster",
						"app.kubernetes.io/component":  "multigateway",
						"app.kubernetes.io/part-of":    "multigres",
						"app.kubernetes.io/managed-by": "multigres-operator",
						"multigres.com/region":         "us-west-2",
					},
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion:         "multigres.com/v1alpha1",
							Kind:               "Cell",
							Name:               "cell-region",
							UID:                "region-uid",
							Controller:         ptr.To(true),
							BlockOwnerDeletion: ptr.To(true),
						},
					},
				},
				Spec: corev1.ServiceSpec{
					Type: corev1.ServiceTypeClusterIP,
					Selector: map[string]string{
						"app.kubernetes.io/instance":  "test-cluster",
						"app.kubernetes.io/component": "multigateway",
					},
					Ports: []corev1.ServicePort{
						{
							Name:       "http",
							Port:       MultigatewayHTTPPort,
							TargetPort: intstr.FromString("http"),
							Protocol:   corev1.ProtocolTCP,
						},
						{
							Name:       "grpc",
							Port:       MultigatewayGRPCPort,
							TargetPort: intstr.FromString("grpc"),
							Protocol:   corev1.ProtocolTCP,
						},
						{
							Name:       "postgres",
							Port:       MultigatewayPostgresPort,
							TargetPort: intstr.FromString("postgres"),
							Protocol:   corev1.ProtocolTCP,
						},
					},
				},
			},
		},
		"invalid scheme - should error": {
			cell: &multigresv1alpha1.Cell{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-cell",
					Namespace: "default",
				},
				Spec: multigresv1alpha1.CellSpec{
					Name: "zone1",
				},
			},
			scheme:  runtime.NewScheme(), // empty scheme
			wantErr: true,
		},
	}

	// Calculate expected names dynamically to handle hashing
	buildName := func(cell *multigresv1alpha1.Cell) string {
		clusterName := cell.Labels["multigres.com/cluster"]
		return name.JoinWithConstraints(
			name.ServiceConstraints,
			clusterName,
			string(cell.Spec.Name),
			"multigateway",
		)
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			// Update expected name in the want object
			if tc.want != nil {
				expectedName := buildName(tc.cell)
				tc.want.Name = expectedName
				if tc.want.Labels != nil {
					tc.want.Labels["app.kubernetes.io/instance"] = tc.cell.Labels["multigres.com/cluster"]
					tc.want.Labels["multigres.com/cell"] = string(tc.cell.Spec.Name)
				}
				if tc.want.Spec.Selector != nil {
					tc.want.Spec.Selector["app.kubernetes.io/instance"] = tc.cell.Labels["multigres.com/cluster"]
					tc.want.Spec.Selector["multigres.com/cell"] = string(tc.cell.Spec.Name)
				}
			}

			got, err := BuildMultigatewayService(tc.cell, tc.scheme)

			if (err != nil) != tc.wantErr {
				t.Errorf("BuildMultigatewayService() error = %v, wantErr %v", err, tc.wantErr)
				return
			}

			if tc.wantErr {
				return
			}

			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("BuildMultigatewayService() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestBuildMultigatewayDeployment_Observability(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = multigresv1alpha1.AddToScheme(scheme)

	cellObj := &multigresv1alpha1.Cell{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-otel",
			Namespace: "default",
			Labels:    map[string]string{"multigres.com/cluster": "test-cluster"},
			Annotations: map[string]string{
				metadata.AnnotationProjectRef: "project-ref-123",
			},
		},
		Spec: multigresv1alpha1.CellSpec{
			Name: "zone-otel",
			Observability: &multigresv1alpha1.ObservabilityConfig{
				OTLPMetricsEndpoint: "http://vmagent:4318/v1/metrics",
				MetricsExporter:     "otlp",
				SamplingConfigRef: &multigresv1alpha1.SamplingConfigRef{
					Name: "otel-sampler-config",
				},
			},
		},
	}
	deploy, err := BuildMultigatewayDeployment(cellObj, scheme)
	if err != nil {
		t.Fatalf("BuildMultigatewayDeployment failed: %v", err)
	}
	if len(deploy.Spec.Template.Spec.Volumes) == 0 {
		t.Errorf("expected volumes to contain otel config")
	}
	env := deploy.Spec.Template.Spec.Containers[0].Env
	assertMultigatewayEnvVar(
		t,
		env,
		"OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
		"http://vmagent:4318/v1/metrics",
	)
	assertMultigatewayEnvVar(t, env, "OTEL_METRICS_EXPORTER", "otlp")
	assertMultigatewayResourceAttribute(t, env, "multigres.project=project-ref-123")
	assertMultigatewayResourceAttribute(t, env, "multigres.cluster=test-cluster")
	assertMultigatewayResourceAttribute(t, env, "multigres.component=multigateway")
}

func assertMultigatewayEnvVar(t *testing.T, envVars []corev1.EnvVar, name, want string) {
	t.Helper()
	for _, envVar := range envVars {
		if envVar.Name == name {
			if envVar.Value != want {
				t.Fatalf("env var %q = %q, want %q", name, envVar.Value, want)
			}
			return
		}
	}
	t.Fatalf("expected env var %q, got none", name)
}

func assertMultigatewayResourceAttribute(t *testing.T, envVars []corev1.EnvVar, want string) {
	t.Helper()
	for _, envVar := range envVars {
		if envVar.Name == "OTEL_RESOURCE_ATTRIBUTES" {
			if !strings.Contains(envVar.Value, want) {
				t.Fatalf("OTEL_RESOURCE_ATTRIBUTES = %q, want it to contain %q", envVar.Value, want)
			}
			return
		}
	}
	t.Fatalf("expected OTEL_RESOURCE_ATTRIBUTES to contain %q, got none", want)
}

func TestBuildMultigatewayDeployment_TLS(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = multigresv1alpha1.AddToScheme(scheme)

	t.Run("internalTLS and certCommonName independently enable both TLS modes", func(t *testing.T) {
		cellObj := &multigresv1alpha1.Cell{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-tls",
				Namespace: "default",
				Labels:    map[string]string{"multigres.com/cluster": "test-cluster"},
			},
			Spec: multigresv1alpha1.CellSpec{
				Name:           "zone-tls",
				CertCommonName: "db.abc123.supabase.red",
				InternalTLS: &multigresv1alpha1.InternalTLSConfig{
					Enabled: ptr.To(true),
				},
				GlobalTopoServer: multigresv1alpha1.GlobalTopoServerRef{
					Address:  "global-topo:2379",
					RootPath: "/multigres/global",
				},
				LogLevels: multigresv1alpha1.ComponentLogLevels{
					Multigateway: "info",
				},
			},
		}
		deploy, err := BuildMultigatewayDeployment(cellObj, scheme)
		if err != nil {
			t.Fatalf("BuildMultigatewayDeployment failed: %v", err)
		}

		// Verify TLS volume exists
		var foundVol bool
		var foundInternalVol bool
		for _, v := range deploy.Spec.Template.Spec.Volumes {
			if v.Name == tlsVolumeName {
				foundVol = true
				if v.Secret == nil {
					t.Error("TLS volume should use a Secret source")
				} else {
					if v.Secret.SecretName != multigresv1alpha1.CertSecretName {
						t.Errorf(
							"TLS volume secretName = %q, want %q",
							v.Secret.SecretName, multigresv1alpha1.CertSecretName,
						)
					}
					if v.Secret.DefaultMode == nil || *v.Secret.DefaultMode != 0o444 {
						t.Errorf(
							"TLS volume defaultMode = %v, want 0444",
							v.Secret.DefaultMode,
						)
					}
				}
			}
			if v.Name == internalTLSVolumeName {
				foundInternalVol = true
				if v.Secret == nil {
					t.Error("internal TLS volume should use a Secret source")
				} else {
					wantSecretName := "multigateway.test-cluster.default.multigres.internal"
					if v.Secret.SecretName != wantSecretName {
						t.Errorf(
							"internal TLS volume secretName = %q, want %q",
							v.Secret.SecretName, wantSecretName,
						)
					}
					if strings.Contains(v.Secret.SecretName, cellObj.Spec.CertCommonName) {
						t.Errorf(
							"internal TLS volume secretName %q must not contain public CertCommonName %q",
							v.Secret.SecretName,
							cellObj.Spec.CertCommonName,
						)
					}
					if v.Secret.DefaultMode == nil || *v.Secret.DefaultMode != 0o444 {
						t.Errorf(
							"internal TLS volume defaultMode = %v, want 0444",
							v.Secret.DefaultMode,
						)
					}
				}
			}
		}
		if !foundVol {
			t.Errorf("expected TLS volume %q in pod spec", tlsVolumeName)
		}
		if !foundInternalVol {
			t.Errorf("expected internal TLS volume %q in pod spec", internalTLSVolumeName)
		}

		// Verify TLS volumeMount exists
		container := deploy.Spec.Template.Spec.Containers[0]
		var foundMount bool
		var foundInternalMount bool
		for _, m := range container.VolumeMounts {
			if m.Name == tlsVolumeName {
				foundMount = true
				if m.MountPath != tlsMountPath {
					t.Errorf("TLS mount path = %q, want %q", m.MountPath, tlsMountPath)
				}
				if !m.ReadOnly {
					t.Error("TLS mount should be readOnly")
				}
			}
			if m.Name == internalTLSVolumeName {
				foundInternalMount = true
				if m.MountPath != internalTLSMountPath {
					t.Errorf(
						"internal TLS mount path = %q, want %q",
						m.MountPath, internalTLSMountPath,
					)
				}
				if !m.ReadOnly {
					t.Error("internal TLS mount should be readOnly")
				}
			}
		}
		if !foundMount {
			t.Errorf("expected TLS volumeMount %q in container", tlsVolumeName)
		}
		if !foundInternalMount {
			t.Errorf("expected internal TLS volumeMount %q in container", internalTLSVolumeName)
		}

		// Verify TLS args are appended
		args := container.Args
		wantArgs := []string{
			"--grpc-cert", internalTLSCertFile,
			"--grpc-key", internalTLSKeyFile,
			"--grpc-ca", internalTLSCAFile,
			"--grpc-server-ca", internalTLSCAFile,
			"--multipooler-grpc-cert", internalTLSCertFile,
			"--multipooler-grpc-key", internalTLSKeyFile,
			"--multipooler-grpc-ca", internalTLSCAFile,
			"--multipooler-grpc-server-name",
			"multipooler.test-cluster.default.multigres.internal",
			"--multipooler-grpc-require-tls",
			"--pg-tls-cert-file", tlsCertFile,
			"--pg-tls-key-file", tlsKeyFile,
		}
		// The TLS args should be appended as a group.
		if len(args) < len(wantArgs) {
			t.Fatalf("expected at least %d args, got %d", len(wantArgs), len(args))
		}
		tailArgs := args[len(args)-len(wantArgs):]
		if diff := cmp.Diff(wantArgs, tailArgs); diff != "" {
			t.Errorf("TLS args mismatch (-want +got):\n%s", diff)
		}
		serverName := tailArgs[len(wantArgs)-6]
		if strings.Contains(serverName, cellObj.Spec.CertCommonName) {
			t.Errorf(
				"multipooler gRPC server name %q must not contain public CertCommonName %q",
				serverName,
				cellObj.Spec.CertCommonName,
			)
		}
	})

	t.Run("internalTLS enables internal TLS without certCommonName", func(t *testing.T) {
		cellObj := &multigresv1alpha1.Cell{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-no-public-tls",
				Namespace: "default",
				Labels:    map[string]string{"multigres.com/cluster": "test-cluster"},
			},
			Spec: multigresv1alpha1.CellSpec{
				Name: "zone-no-public-tls",
				InternalTLS: &multigresv1alpha1.InternalTLSConfig{
					Enabled: ptr.To(true),
				},
				GlobalTopoServer: multigresv1alpha1.GlobalTopoServerRef{
					Address:  "global-topo:2379",
					RootPath: "/multigres/global",
				},
				LogLevels: multigresv1alpha1.ComponentLogLevels{
					Multigateway: "info",
				},
			},
		}
		deploy, err := BuildMultigatewayDeployment(cellObj, scheme)
		if err != nil {
			t.Fatalf("BuildMultigatewayDeployment failed: %v", err)
		}

		var foundInternalVol bool
		for _, v := range deploy.Spec.Template.Spec.Volumes {
			if v.Name == tlsVolumeName ||
				(v.Secret != nil && v.Secret.SecretName == multigresv1alpha1.CertSecretName) {
				t.Errorf(
					"public generated-certs TLS volume %q should not be present when CertCommonName is empty",
					v.Name,
				)
			}
			if v.Name == internalTLSVolumeName {
				foundInternalVol = true
				if v.Secret == nil {
					t.Error("internal TLS volume should use a Secret source")
					continue
				}
				wantSecretName := "multigateway.test-cluster.default.multigres.internal"
				if v.Secret.SecretName != wantSecretName {
					t.Errorf(
						"internal TLS volume secretName = %q, want %q",
						v.Secret.SecretName, wantSecretName,
					)
				}
				if v.Secret.DefaultMode == nil || *v.Secret.DefaultMode != 0o444 {
					t.Errorf(
						"internal TLS volume defaultMode = %v, want 0444",
						v.Secret.DefaultMode,
					)
				}
			}
		}
		if !foundInternalVol {
			t.Errorf("expected internal TLS volume %q in pod spec", internalTLSVolumeName)
		}

		container := deploy.Spec.Template.Spec.Containers[0]
		var foundInternalMount bool
		for _, m := range container.VolumeMounts {
			if m.Name == tlsVolumeName {
				t.Errorf(
					"public TLS volumeMount %q should not be present when CertCommonName is empty",
					tlsVolumeName,
				)
			}
			if m.Name == internalTLSVolumeName {
				foundInternalMount = true
				if m.MountPath != internalTLSMountPath {
					t.Errorf(
						"internal TLS mount path = %q, want %q",
						m.MountPath, internalTLSMountPath,
					)
				}
				if !m.ReadOnly {
					t.Error("internal TLS mount should be readOnly")
				}
			}
		}
		if !foundInternalMount {
			t.Errorf("expected internal TLS volumeMount %q in container", internalTLSVolumeName)
		}

		for _, arg := range container.Args {
			if arg == "--pg-tls-cert-file" || arg == "--pg-tls-key-file" {
				t.Errorf(
					"public PostgreSQL TLS arg %q should not be present when CertCommonName is empty",
					arg,
				)
			}
		}

		wantInternalArgs := []string{
			"--grpc-cert", internalTLSCertFile,
			"--grpc-key", internalTLSKeyFile,
			"--grpc-ca", internalTLSCAFile,
			"--grpc-server-ca", internalTLSCAFile,
			"--multipooler-grpc-cert", internalTLSCertFile,
			"--multipooler-grpc-key", internalTLSKeyFile,
			"--multipooler-grpc-ca", internalTLSCAFile,
			"--multipooler-grpc-server-name",
			"multipooler.test-cluster.default.multigres.internal",
			"--multipooler-grpc-require-tls",
		}
		if len(container.Args) < len(wantInternalArgs) {
			t.Fatalf(
				"expected at least %d args, got %d",
				len(wantInternalArgs),
				len(container.Args),
			)
		}
		tailArgs := container.Args[len(container.Args)-len(wantInternalArgs):]
		if diff := cmp.Diff(wantInternalArgs, tailArgs); diff != "" {
			t.Errorf("internal TLS args mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("certCommonName enables public TLS without internalTLS", func(t *testing.T) {
		cellObj := &multigresv1alpha1.Cell{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-public-tls-only",
				Namespace: "default",
				Labels:    map[string]string{"multigres.com/cluster": "test-cluster"},
			},
			Spec: multigresv1alpha1.CellSpec{
				Name:           "zone-public-tls-only",
				CertCommonName: "db.abc123.supabase.red",
				GlobalTopoServer: multigresv1alpha1.GlobalTopoServerRef{
					Address:  "global-topo:2379",
					RootPath: "/multigres/global",
				},
				LogLevels: multigresv1alpha1.ComponentLogLevels{
					Multigateway: "info",
				},
			},
		}
		deploy, err := BuildMultigatewayDeployment(cellObj, scheme)
		if err != nil {
			t.Fatalf("BuildMultigatewayDeployment failed: %v", err)
		}

		internalSecretName := "multigateway.test-cluster.default.multigres.internal"
		var foundPublicVolume bool
		for _, volume := range deploy.Spec.Template.Spec.Volumes {
			if volume.Name == tlsVolumeName {
				foundPublicVolume = true
				if volume.Secret == nil {
					t.Error("public TLS volume should use a Secret source")
				} else {
					if volume.Secret.SecretName != multigresv1alpha1.CertSecretName {
						t.Errorf(
							"public TLS volume secretName = %q, want %q",
							volume.Secret.SecretName,
							multigresv1alpha1.CertSecretName,
						)
					}
					if volume.Secret.DefaultMode == nil || *volume.Secret.DefaultMode != 0o444 {
						t.Errorf(
							"public TLS volume defaultMode = %v, want 0444",
							volume.Secret.DefaultMode,
						)
					}
				}
			}
			if volume.Name == internalTLSVolumeName ||
				(volume.Secret != nil && volume.Secret.SecretName == internalSecretName) {
				t.Errorf(
					"internal TLS secret volume %q should not be present when InternalTLS is nil",
					volume.Name,
				)
			}
		}
		if !foundPublicVolume {
			t.Errorf("expected public generated-certs TLS volume %q in pod spec", tlsVolumeName)
		}

		container := deploy.Spec.Template.Spec.Containers[0]
		var foundPublicMount bool
		for _, mount := range container.VolumeMounts {
			if mount.Name == tlsVolumeName {
				foundPublicMount = true
				if mount.MountPath != tlsMountPath {
					t.Errorf("public TLS mount path = %q, want %q", mount.MountPath, tlsMountPath)
				}
				if !mount.ReadOnly {
					t.Error("public TLS mount should be readOnly")
				}
			}
			if mount.Name == internalTLSVolumeName {
				t.Errorf(
					"internal TLS volumeMount %q should not be present when InternalTLS is nil",
					internalTLSVolumeName,
				)
			}
		}
		if !foundPublicMount {
			t.Errorf("expected public TLS volumeMount %q in container", tlsVolumeName)
		}

		wantPublicArgs := []string{
			"--pg-tls-cert-file", tlsCertFile,
			"--pg-tls-key-file", tlsKeyFile,
		}
		if len(container.Args) < len(wantPublicArgs) {
			t.Fatalf("expected at least %d args, got %d", len(wantPublicArgs), len(container.Args))
		}
		tailArgs := container.Args[len(container.Args)-len(wantPublicArgs):]
		if diff := cmp.Diff(wantPublicArgs, tailArgs); diff != "" {
			t.Errorf("public PostgreSQL TLS args mismatch (-want +got):\n%s", diff)
		}

		internalTLSArgNames := map[string]struct{}{
			"--grpc-cert":                    {},
			"--grpc-key":                     {},
			"--grpc-ca":                      {},
			"--grpc-server-ca":               {},
			"--multipooler-grpc-cert":        {},
			"--multipooler-grpc-key":         {},
			"--multipooler-grpc-ca":          {},
			"--multipooler-grpc-server-name": {},
			"--multipooler-grpc-require-tls": {},
		}
		for _, arg := range container.Args {
			if _, found := internalTLSArgNames[arg]; found {
				t.Errorf("internal TLS arg %q should not be present when InternalTLS is nil", arg)
			}
		}
	})
}

func TestBuildMultigatewayDeployment_Buffer(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = multigresv1alpha1.AddToScheme(scheme)

	buildCell := func(buffer *multigresv1alpha1.GatewayBufferConfig) *multigresv1alpha1.Cell {
		return &multigresv1alpha1.Cell{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-buffer",
				Namespace: "default",
				Labels:    map[string]string{"multigres.com/cluster": "test-cluster"},
			},
			Spec: multigresv1alpha1.CellSpec{
				Name: "zone-buffer",
				Multigateway: multigresv1alpha1.MultigatewaySpec{
					Buffer: buffer,
				},
			},
		}
	}

	gatewayArgs := func(t *testing.T, cellObj *multigresv1alpha1.Cell) []string {
		t.Helper()
		deploy, err := BuildMultigatewayDeployment(cellObj, scheme)
		if err != nil {
			t.Fatalf("BuildMultigatewayDeployment failed: %v", err)
		}
		return deploy.Spec.Template.Spec.Containers[0].Args
	}

	t.Run("default resolved cell emits --buffer-enabled only", func(t *testing.T) {
		// A Cell resolved from a default MultigresCluster carries
		// buffer.enabled: true and nothing else.
		args := gatewayArgs(t, buildCell(&multigresv1alpha1.GatewayBufferConfig{
			Enabled: ptr.To(true),
		}))
		if !slices.Contains(args, "--buffer-enabled=true") {
			t.Errorf("expected --buffer-enabled=true in args, got %v", args)
		}
		for _, arg := range args {
			if strings.HasPrefix(arg, "--buffer-") && arg != "--buffer-enabled=true" {
				t.Errorf("unexpected buffer flag %q for default config", arg)
			}
		}
	})

	t.Run("explicit values land verbatim", func(t *testing.T) {
		args := gatewayArgs(t, buildCell(&multigresv1alpha1.GatewayBufferConfig{
			Enabled:                 ptr.To(true),
			Window:                  &metav1.Duration{Duration: 20 * time.Second},
			MaxFailoverDuration:     &metav1.Duration{Duration: 30 * time.Second},
			MinTimeBetweenFailovers: &metav1.Duration{Duration: 2 * time.Minute},
			Size:                    ptr.To(int32(500)),
			DrainConcurrency:        ptr.To(int32(4)),
		}))
		want := []string{
			"--buffer-enabled=true",
			"--buffer-window", "20s",
			"--buffer-max-failover-duration", "30s",
			"--buffer-min-time-between-failovers", "2m0s",
			"--buffer-size", "500",
			"--buffer-drain-concurrency", "4",
		}
		idx := slices.Index(args, "--buffer-enabled=true")
		if idx < 0 || len(args) < idx+len(want) {
			t.Fatalf("buffer args missing or truncated, got %v", args)
		}
		if diff := cmp.Diff(want, args[idx:idx+len(want)]); diff != "" {
			t.Errorf("buffer args mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("nil buffer emits no buffer flags", func(t *testing.T) {
		// Legacy Cell CRs written before this field existed.
		for _, arg := range gatewayArgs(t, buildCell(nil)) {
			if strings.HasPrefix(arg, "--buffer-") {
				t.Errorf("unexpected buffer flag %q for nil buffer config", arg)
			}
		}
	})

	t.Run("disabled buffer emits explicit --buffer-enabled=false", func(t *testing.T) {
		args := gatewayArgs(t, buildCell(&multigresv1alpha1.GatewayBufferConfig{
			Enabled: ptr.To(false),
			Window:  &metav1.Duration{Duration: 20 * time.Second},
		}))
		if !slices.Contains(args, "--buffer-enabled=false") {
			t.Errorf("expected --buffer-enabled=false when disabled, got %v", args)
		}
	})
}

func TestBuildMultigatewayDeployment_ClusterViews(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = multigresv1alpha1.AddToScheme(scheme)

	buildCell := func(cv *multigresv1alpha1.GatewayClusterViewsConfig) *multigresv1alpha1.Cell {
		return &multigresv1alpha1.Cell{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-cluster-views",
				Namespace: "default",
				Labels:    map[string]string{"multigres.com/cluster": "test-cluster"},
			},
			Spec: multigresv1alpha1.CellSpec{
				Name: "zone-cluster-views",
				Multigateway: multigresv1alpha1.MultigatewaySpec{
					ClusterViews: cv,
				},
			},
		}
	}

	gatewayArgs := func(t *testing.T, cellObj *multigresv1alpha1.Cell) []string {
		t.Helper()
		deploy, err := BuildMultigatewayDeployment(cellObj, scheme)
		if err != nil {
			t.Fatalf("BuildMultigatewayDeployment failed: %v", err)
		}
		return deploy.Spec.Template.Spec.Containers[0].Args
	}

	tests := map[string]struct {
		cv   *multigresv1alpha1.GatewayClusterViewsConfig
		want []string // --enable-cluster-views args expected, nil for none
	}{
		// A Cell resolved from a default MultigresCluster carries
		// clusterViews.enabled: false. No flag is emitted so gateway images
		// that predate the flag keep starting.
		"default resolved cell emits no flag": {
			cv: &multigresv1alpha1.GatewayClusterViewsConfig{Enabled: ptr.To(false)},
		},
		"enabled emits --enable-cluster-views=true": {
			cv:   &multigresv1alpha1.GatewayClusterViewsConfig{Enabled: ptr.To(true)},
			want: []string{"--enable-cluster-views=true"},
		},
		// Legacy Cell CRs written before this field existed.
		"nil config emits no flag": {cv: nil},
		"empty config emits no flag": {
			cv: &multigresv1alpha1.GatewayClusterViewsConfig{},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var got []string
			for _, arg := range gatewayArgs(t, buildCell(tt.cv)) {
				if strings.HasPrefix(arg, "--enable-cluster-views") {
					got = append(got, arg)
				}
			}
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestBuildMultigatewayDeployment_PostgresProxy(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = multigresv1alpha1.AddToScheme(scheme)

	tests := map[string]struct {
		cfg  *multigresv1alpha1.PostgresProxyConfig
		want []string // proxy args expected, nil for none
	}{
		// Cells written before the field existed, and clusters that set
		// nothing, keep their args so older gateway images keep starting.
		"nil config emits no flag":   {cfg: nil},
		"empty config emits no flag": {cfg: &multigresv1alpha1.PostgresProxyConfig{}},
		"offload off emits no flag": {
			cfg: &multigresv1alpha1.PostgresProxyConfig{TLSOffload: ptr.To(false)},
		},
		"offload on": {
			cfg:  &multigresv1alpha1.PostgresProxyConfig{TLSOffload: ptr.To(true)},
			want: []string{"--pg-tls-offload"},
		},
		"offload and trusted proxies": {
			cfg: &multigresv1alpha1.PostgresProxyConfig{
				TLSOffload:   ptr.To(true),
				TrustedCIDRs: []string{"10.0.0.10/32", "fd00::10/128"},
			},
			want: []string{
				"--pg-tls-offload",
				"--pg-trusted-proxy-cidrs=10.0.0.10/32,fd00::10/128",
			},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			cellObj := &multigresv1alpha1.Cell{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-postgres-proxy",
					Namespace: "default",
					Labels:    map[string]string{"multigres.com/cluster": "test-cluster"},
				},
				Spec: multigresv1alpha1.CellSpec{
					Name:           "zone-postgres-proxy",
					CertCommonName: "db.example.com",
					PostgresProxy:  tt.cfg,
				},
			}
			deploy, err := BuildMultigatewayDeployment(cellObj, scheme)
			if err != nil {
				t.Fatalf("BuildMultigatewayDeployment failed: %v", err)
			}
			args := deploy.Spec.Template.Spec.Containers[0].Args
			var got []string
			for _, arg := range args {
				if arg == "--pg-tls-offload" || strings.HasPrefix(arg, "--pg-trusted-proxy-cidrs") {
					got = append(got, arg)
				}
			}
			assert.Equal(t, tt.want, got)
			assert.Contains(t, args, "--pg-tls-cert-file")
		})
	}
}

func TestBuildMultigatewayDeployment_TopoClientTLS(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = multigresv1alpha1.AddToScheme(scheme)

	baseCell := func() *multigresv1alpha1.Cell {
		return &multigresv1alpha1.Cell{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-cell",
				Namespace: "default",
				UID:       "test-uid",
				Labels:    map[string]string{"multigres.com/cluster": "test-cluster"},
			},
			Spec: multigresv1alpha1.CellSpec{
				Name: "zone1",
				GlobalTopoServer: multigresv1alpha1.GlobalTopoServerRef{
					Address:        "global-topo:2379",
					RootPath:       "/multigres/global",
					Implementation: "etcd",
				},
				LogLevels: multigresv1alpha1.ComponentLogLevels{
					Pgctld: "info", Multipooler: "info", Multiorch: "info",
					Multiadmin: "info", Multigateway: "info",
				},
			},
		}
	}

	t.Run("presents the client certificate when the reference carries it", func(t *testing.T) {
		cell := baseCell()
		secret := multigresv1alpha1.TopoClientCertSecretName("test-cluster")
		cell.Spec.GlobalTopoServer.CASecret = secret
		cell.Spec.GlobalTopoServer.ClientCertSecret = secret

		got, err := BuildMultigatewayDeployment(cell, scheme)
		if err != nil {
			t.Fatalf("BuildMultigatewayDeployment() error = %v", err)
		}
		c := got.Spec.Template.Spec.Containers[0]
		if !slices.Contains(c.Args, "--topo-etcd-tls-cert") {
			t.Errorf("missing topo client TLS flags: %v", c.Args)
		}
		var mounted bool
		for _, m := range c.VolumeMounts {
			if m.Name == multigresv1alpha1.TopoClientTLSVolumeName {
				mounted = true
			}
		}
		if !mounted {
			t.Error("multigateway does not mount the topo client certificate")
		}
		testutil.AssertTopoVolumeSecret(
			t,
			got.Spec.Template.Spec.Volumes,
			"test-cluster-topo-client-tls",
		)
	})

	t.Run("renders unchanged when the reference carries no credential", func(t *testing.T) {
		got, err := BuildMultigatewayDeployment(baseCell(), scheme)
		if err != nil {
			t.Fatalf("BuildMultigatewayDeployment() error = %v", err)
		}
		c := got.Spec.Template.Spec.Containers[0]
		if slices.Contains(c.Args, "--topo-etcd-tls-cert") {
			t.Error("topo TLS flag present with no credential on the reference")
		}
		for _, v := range got.Spec.Template.Spec.Volumes {
			if v.Name == multigresv1alpha1.TopoClientTLSVolumeName {
				t.Error("topo client volume present with no credential on the reference")
			}
		}
	})
}

func TestBuildMultigatewayDeployment_TableGroupDDL(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = multigresv1alpha1.AddToScheme(scheme)

	for name, tt := range map[string]struct {
		annotations map[string]string
		want        []string
	}{
		"opted in emits --enable-tablegroup-ddl=true": {
			annotations: map[string]string{multigresv1alpha1.AnnotationDynamicTableGroups: "true"},
			want:        []string{"--enable-tablegroup-ddl=true"},
		},
		"no annotation emits no flag": {},
		"other value emits no flag": {
			annotations: map[string]string{multigresv1alpha1.AnnotationDynamicTableGroups: "false"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			cellObj := &multigresv1alpha1.Cell{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "test-tablegroup-ddl",
					Namespace:   "default",
					Labels:      map[string]string{"multigres.com/cluster": "test-cluster"},
					Annotations: tt.annotations,
				},
				Spec: multigresv1alpha1.CellSpec{Name: "zone1"},
			}
			deploy, err := BuildMultigatewayDeployment(cellObj, scheme)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, arg := range deploy.Spec.Template.Spec.Containers[0].Args {
				if strings.HasPrefix(arg, "--enable-tablegroup-ddl") {
					got = append(got, arg)
				}
			}
			assert.Equal(t, tt.want, got)
		})
	}
}
