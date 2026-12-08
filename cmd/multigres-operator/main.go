/*
Copyright 2025.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// The multigres-operator command runs the Kubernetes operator for Multigres distributed database clusters.
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"net"
	"os"
	"path/filepath"
	goruntime "runtime"
	"runtime/debug"
	"strconv"

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	// Import topology implementations for multigres
	"github.com/multigres/multigres/go/common/rpcclient"
	_ "github.com/multigres/multigres/go/common/topoclient/etcdtopo"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	ctrlwebhook "sigs.k8s.io/controller-runtime/pkg/webhook"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	backupcontroller "github.com/multigres/multigres-operator/pkg/backup-handler/controller/multigresbackup"
	backupschedulecontroller "github.com/multigres/multigres-operator/pkg/backup-handler/controller/multigresbackupschedule"
	"github.com/multigres/multigres-operator/pkg/backup-handler/multiadmin"
	"github.com/multigres/multigres-operator/pkg/cacheopts"
	multigresclustercontroller "github.com/multigres/multigres-operator/pkg/cluster-handler/controller/multigrescluster"
	tablegroupcontroller "github.com/multigres/multigres-operator/pkg/cluster-handler/controller/tablegroup"
	"github.com/multigres/multigres-operator/pkg/data-handler/poolerclient"
	"github.com/multigres/multigres-operator/pkg/features"
	"github.com/multigres/multigres-operator/pkg/images"
	"github.com/multigres/multigres-operator/pkg/resolver"
	cellcontroller "github.com/multigres/multigres-operator/pkg/resource-handler/controller/cell"
	shardcontroller "github.com/multigres/multigres-operator/pkg/resource-handler/controller/shard"
	toposervercontroller "github.com/multigres/multigres-operator/pkg/resource-handler/controller/toposerver"
	"github.com/multigres/multigres-operator/pkg/util/certs"
	multigreswebhook "github.com/multigres/multigres-operator/pkg/webhook"

	gencert "github.com/multigres/multigres-operator/pkg/cert"

	"github.com/multigres/multigres-operator/pkg/monitoring"
)

var (
	// Version information - set via ldflags at build time
	version   = "dev"
	buildDate = "unknown"
	gitCommit = "unknown"
	scheme    = runtime.NewScheme()
	setupLog  = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(multigresv1alpha1.AddToScheme(scheme))
	utilruntime.Must(admissionregistrationv1.AddToScheme(scheme))
}

func main() {
	var metricsAddr string
	var enableLeaderElection bool
	var probeAddr string
	var pprofAddr string
	var secureMetrics bool
	var enableHTTP2 bool
	var tlsOpts []func(*tls.Config)

	// Webhook Flags
	var webhookPort int
	var webhookEnabled bool
	var webhookCertDir string
	var webhookServiceNamespace string
	var webhookServiceAccount string
	var webhookServiceName string
	var watchNamespace string
	var litePodPriorityClassName string
	var defaultPostgresProxyTrustedCIDRsFlag string
	var webhookNames multigreswebhook.ConfigurationNames

	defaultNS := os.Getenv("POD_NAMESPACE")
	defaultSA := os.Getenv("POD_SERVICE_ACCOUNT")
	defaultedOutOfCluster := (defaultNS == "" || defaultSA == "") && outOfCluster()
	if defaultedOutOfCluster {
		if defaultNS == "" {
			defaultNS = "default"
		}
		if defaultSA == "" {
			defaultSA = "default"
		}
	}
	if defaultNS == "" {
		setupLog.Error(
			errors.New("POD_NAMESPACE environment variable must be set"),
			"invalid configuration",
		)
		os.Exit(1)
	}
	if defaultSA == "" {
		setupLog.Error(
			errors.New("POD_SERVICE_ACCOUNT environment variable must be set"),
			"invalid configuration",
		)
		os.Exit(1)
	}

	flag.StringVar(
		&watchNamespace,
		"watch-namespace",
		os.Getenv("WATCH_NAMESPACE"),
		"Comma-separated workload namespaces to watch; empty watches all namespaces. The operator namespace is always included.",
	)
	flag.StringVar(
		&webhookNames.Mutating,
		"mutating-webhook-configuration-name",
		multigreswebhook.MutatingWebhookName,
		"Mutating webhook configuration whose certificate this operator manages.",
	)
	flag.StringVar(
		&webhookNames.Validating,
		"validating-webhook-configuration-name",
		multigreswebhook.ValidatingWebhookName,
		"Validating webhook configuration whose certificate this operator manages.",
	)

	flag.StringVar(
		&litePodPriorityClassName,
		"lite-pod-priority-class",
		"",
		"PriorityClass for Lite database pods; empty uses the Kubernetes default.",
	)
	flag.StringVar(
		&defaultPostgresProxyTrustedCIDRsFlag,
		"default-postgres-proxy-trusted-cidrs",
		"",
		"Comma-separated CIDRs allowed to send PROXY v2 headers to gateways of clusters "+
			"whose spec.postgresProxy lists none. Gateway images older than multigres "+
			"3a88c5e6 reject the resulting flag and fail to start.",
	)

	// General Flags
	flag.StringVar(
		&metricsAddr,
		"metrics-bind-address",
		":8443",
		"The address the metrics endpoint binds to. Use '0' to disable.",
	)
	flag.StringVar(
		&probeAddr,
		"health-probe-bind-address",
		":8081",
		"The address the probe endpoint binds to.",
	)
	flag.StringVar(
		&pprofAddr,
		"pprof-bind-address",
		"",
		"The address the pprof endpoint binds to. Empty disables it. The endpoint is "+
			"unauthenticated, serves this process's argv, and lets any caller consume CPU "+
			"via /debug/pprof/profile, so bind it to loopback and reach it with "+
			"'kubectl port-forward', e.g. '127.0.0.1:6060'.",
	)
	flag.BoolVar(
		&enableLeaderElection,
		"leader-elect",
		false,
		"Enable leader election for Multigres Operator.",
	)
	flag.BoolVar(
		&secureMetrics,
		"metrics-secure",
		true,
		"If set, the metrics endpoint is served securely via HTTPS.",
	)
	flag.BoolVar(
		&enableHTTP2,
		"enable-http2",
		false,
		"If set, HTTP/2 will be enabled for the metrics and webhook servers",
	)

	var imageUpdateStrategy string
	flag.StringVar(
		&imageUpdateStrategy,
		"image-update-strategy",
		string(images.UpdateImmediate),
		"When clusters adopt a changed default image set: 'immediate' rolls all "+
			"clusters as soon as operator configuration changes; 'lazy' holds each "+
			"cluster on its current set until spec.imageUpdatePolicy."+
			"acknowledgedRevision names the new set's revision.",
	)

	var trustDomain string
	flag.StringVar(
		&trustDomain,
		"trust-domain",
		certs.DefaultTrustDomain,
		"SPIFFE trust domain used in the URI SANs of the topology client and "+
			"administrator certificates (spiffe://<trust-domain>/...). Issuer gates "+
			"match on it. Changing it reissues those certificates.",
	)

	// Webhook Flag Configuration
	flag.IntVar(&webhookPort, "webhook-port", 9443, " The port that the webhook server serves at.")
	flag.BoolVar(&webhookEnabled, "webhook-enable", true, "Enable the admission webhook server")
	flag.StringVar(
		&webhookCertDir,
		"webhook-cert-dir",
		"/var/run/secrets/webhook",
		"Directory to store/read webhook certificates",
	)
	flag.StringVar(
		&webhookServiceNamespace,
		"webhook-service-namespace",
		defaultNS,
		"Namespace where the webhook service resides",
	)
	flag.StringVar(
		&webhookServiceAccount,
		"webhook-service-account",
		defaultSA,
		"Service Account name of the operator",
	)
	flag.StringVar(
		&webhookServiceName,
		"webhook-service-name",
		"multigres-operator-webhook-service",
		"Name of the Kubernetes Service for the webhook",
	)
	opts := zap.Options{Development: true}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	// Laptop-mode hard-error guards. These run before the config is loaded and
	// long before ctrl.NewManager, so a misconfigured run can never reach an API
	// server. They sit after SetLogger so the reason is actually printed rather
	// than dropped by the pre-configuration null logger. In a stock in-cluster
	// deployed run they are a no-op: laptopNamespace() returns "" and
	// outOfCluster() is false.
	laptopNS := laptopNamespace()
	if defaultedOutOfCluster {
		setupLog.Info(
			"running out-of-cluster; defaulting unset POD_NAMESPACE/POD_SERVICE_ACCOUNT",
			"namespace", defaultNS, "serviceAccount", defaultSA,
		)
	}
	if err := certs.ValidateTrustDomain(trustDomain); err != nil {
		setupLog.Error(err, "invalid --trust-domain")
		os.Exit(1)
	}
	if err := laptopModeStartupError(
		laptopNS,
		enableLeaderElection,
		webhookEnabled,
	); err != nil {
		setupLog.Error(err, "invalid configuration")
		os.Exit(1)
	}

	// The Go runtime derives GOMAXPROCS from the cgroup CPU quota on its own
	// (go1.25+), but has no equivalent for memory: golang/go#75164 is still an
	// open proposal, so GOMEMLIMIT defaults to math.MaxInt64 and a reconcile
	// burst OOMKills instead of making the collector work harder. Derive it
	// from the limit the downward API projects in manager.yaml.
	rawMemLimit := os.Getenv("MEMORY_LIMIT_BYTES")
	// Cases in precedence order. An absent MEMORY_LIMIT_BYTES is the ordinary
	// case outside a container and needs no comment, since "resolved runtime
	// limits" below reports the outcome either way.
	switch memLimit, ok := goMemLimitFromEnv(rawMemLimit); {
	case os.Getenv("GOMEMLIMIT") != "":
		// Leave it alone. The runtime has already applied it, and whoever set it
		// chose that headroom on purpose; the manifest supplies
		// MEMORY_LIMIT_BYTES unconditionally, so deriving from it here would
		// silently overwrite their choice. A malformed GOMEMLIMIT never reaches
		// this point: the runtime treats it as fatal before main runs.
	case ok:
		debug.SetMemoryLimit(memLimit)
	case rawMemLimit != "":
		// Someone tried to set a limit and silently did not.
		setupLog.Info(
			"MEMORY_LIMIT_BYTES is not a positive integer; leaving GOMEMLIMIT effectively unlimited",
			"value",
			rawMemLimit,
		)
	}

	// Emit the resolved values rather than the configured ones, so a profile
	// captured later arrives with the runtime limits that produced it.
	setupLog.Info("resolved runtime limits",
		"GOMEMLIMIT", debug.SetMemoryLimit(-1),
		"GOMAXPROCS", goruntime.GOMAXPROCS(0),
		"numCPU", goruntime.NumCPU(),
	)

	if imageUpdateStrategy != string(images.UpdateImmediate) &&
		imageUpdateStrategy != string(images.UpdateLazy) {
		setupLog.Error(
			errors.New("--image-update-strategy must be 'immediate' or 'lazy'"),
			"invalid configuration", "value", imageUpdateStrategy,
		)
		os.Exit(1)
	}

	defaultPostgresProxyTrustedCIDRs, err := parseTrustedCIDRs(defaultPostgresProxyTrustedCIDRsFlag)
	if err != nil {
		setupLog.Error(err, "invalid --default-postgres-proxy-trusted-cidrs")
		os.Exit(1)
	}
	setupLog.Info("resolved default PostgreSQL proxy trusted CIDRs",
		"trustedCIDRs", defaultPostgresProxyTrustedCIDRs)

	defaultImages, imageOverrides := images.DefaultsFromEnv()
	imagesConfig := images.Config{
		Defaults: defaultImages,
		Strategy: images.UpdateStrategy(imageUpdateStrategy),
	}
	setupLog.Info("resolved default component images",
		"revision", images.Revision(defaultImages),
		"updateStrategy", imageUpdateStrategy,
		"postgres", defaultImages.Postgres,
		"multiadmin", defaultImages.Multiadmin,
		"multiadminWeb", defaultImages.MultiadminWeb,
		"multiorch", defaultImages.Multiorch,
		"multipooler", defaultImages.Multipooler,
		"multigateway", defaultImages.Multigateway,
		"envOverrides", imageOverrides,
	)

	// Initialize distributed tracing (noop if OTEL_EXPORTER_OTLP_ENDPOINT is unset).
	shutdownTracing, err := monitoring.InitTracing(
		context.Background(),
		"multigres-operator",
		version,
	)
	if err != nil {
		setupLog.Error(err, "failed to initialise tracing")
		os.Exit(1)
	}
	defer func() {
		if err := shutdownTracing(context.Background()); err != nil {
			setupLog.Error(err, "failed to shut down tracing")
		}
	}()

	disableHTTP2 := func(c *tls.Config) {
		setupLog.Info("disabling http/2")
		c.NextProtos = []string{"http/1.1"}
	}
	if !enableHTTP2 {
		tlsOpts = append(tlsOpts, disableHTTP2)
	}

	metricsServerOptions := metricsserver.Options{
		BindAddress:   metricsAddr,
		SecureServing: secureMetrics,
		TLSOpts:       tlsOpts,
	}

	if secureMetrics {
		metricsServerOptions.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	// 1. Auto-Detect Certificate Strategy
	// If cert files already exist on disk AND the operator didn't previously
	// manage them (no cert-strategy annotation), we assume an external provider
	// (e.g. cert-manager) is managing the certificates.
	useInternalCerts := false
	var tmpClient client.Client
	if webhookEnabled {
		var err error
		tmpClient, err = client.New(ctrl.GetConfigOrDie(), client.Options{Scheme: scheme})
		if err != nil {
			setupLog.Error(err, "failed to create bootstrap client")
			os.Exit(1)
		}

		switch {
		case !certsExist(webhookCertDir):
			setupLog.Info(
				"webhook certificates not found on disk; enabling internal certificate rotation",
			)
			useInternalCerts = true
		case multigreswebhook.HasCertAnnotation(context.Background(), tmpClient, webhookNames):
			setupLog.Info(
				"webhook certificates found on disk with operator cert-strategy annotation; resuming internal certificate rotation",
			)
			useInternalCerts = true
		default:
			setupLog.Info(
				"webhook certificates found on disk; using external certificate management",
			)
		}
	}

	// Adjust the client config to prevent throttling with high concurrency
	config := ctrl.GetConfigOrDie()
	config.QPS = 50
	config.Burst = 100

	// Both checks run before the manager starts a single watch, so a mislabelled
	// namespace or a stray cluster-wide run is a startup failure rather than a
	// fight over the same objects.
	if laptopNS != "" || outOfCluster() {
		bootstrap, err := client.New(config, client.Options{Scheme: scheme})
		if err != nil {
			setupLog.Error(err, "failed to create bootstrap client for the startup checks")
			os.Exit(1)
		}
		if err := preflight(context.Background(), bootstrap, laptopNS, outOfCluster()); err != nil {
			setupLog.Error(err, "refusing to start")
			os.Exit(1)
		}
	}

	// Only laptop mode gets a custom dialer: the deployed operator keeps
	// clientv3's in-cluster DNS dialing, and a stock build never has laptopNS.
	var laptopDial func(ctx context.Context, network, addr string) (net.Conn, error)
	if laptopNS != "" {
		laptopDial, err = laptopDialer(config)
		if err != nil {
			setupLog.Error(err, "failed to construct laptop-mode dialer")
			os.Exit(1)
		}
	}

	mgr, err := ctrl.NewManager(config, ctrl.Options{
		Scheme:                  scheme,
		Metrics:                 metricsServerOptions,
		HealthProbeBindAddress:  probeAddr,
		PprofBindAddress:        pprofAddr,
		LeaderElection:          enableLeaderElection,
		LeaderElectionID:        leaderElectionID,
		LeaderElectionNamespace: defaultNS,
		// RELEASE LEADER ON CANCEL: Enables faster failover during rolling upgrades
		LeaderElectionReleaseOnCancel: true,

		Cache: cacheopts.New(defaultNS, laptopNS, watchNamespace),
		WebhookServer: ctrlwebhook.NewServer(ctrlwebhook.Options{
			Port:    webhookPort,
			CertDir: webhookCertDir,
			TLSOpts: tlsOpts,
		}),
	})
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		os.Exit(1)
	}

	// 2. Setup Internal Certificate Rotation (If enabled)
	if webhookEnabled && useInternalCerts {
		// tmpClient was already created above for the annotation check

		// Resolve owner deployment for cert secret garbage collection
		operatorLabels := map[string]string{
			"app.kubernetes.io/name": "multigres-operator",
		}
		ownerDep, err := multigreswebhook.FindOperatorDeployment(
			context.Background(), tmpClient, webhookServiceNamespace, operatorLabels, "",
		)
		if err != nil {
			setupLog.Error(err, "failed to find operator deployment for owner reference")
			os.Exit(1)
		}

		rotator := gencert.NewManager(
			tmpClient,
			mgr.GetEventRecorderFor("cert-rotator"),
			gencert.Options{
				Namespace:         webhookServiceNamespace,
				CASecretName:      multigreswebhook.CASecretName,
				ServerSecretName:  multigreswebhook.ServerSecretName,
				ServiceName:       webhookServiceName,
				CertDir:           webhookCertDir,
				Owner:             ownerDep,
				WaitForProjection: true,
				ComponentName:     "webhook",
				Labels: map[string]string{
					"app.kubernetes.io/managed-by": "multigres-operator",
				},
				PostReconcileHook: func(ctx context.Context, caBundle []byte) error {
					return multigreswebhook.PatchWebhookCABundle(
						ctx,
						tmpClient,
						caBundle,
						webhookNames,
					)
				},
			},
		)

		// Bootstrap immediately to unblock Webhook Server start
		if err := rotator.Bootstrap(context.Background()); err != nil {
			setupLog.Error(err, "failed to bootstrap certificates")
			os.Exit(1)
		}

		// Register rotator as a background runnable (forever rotation)
		if err := mgr.Add(rotator); err != nil {
			setupLog.Error(err, "unable to add cert rotator to manager")
			os.Exit(1)
		}
	}

	// 3. Initialize Resolver & Controllers
	globalResolver := resolver.NewResolver(
		mgr.GetClient(),
		webhookServiceNamespace,
	)
	// Laptop mode reaches multipooler pods only through the laptop dialer.
	var rpcOpts []rpcclient.Option
	if laptopDial != nil {
		rpcOpts = append(rpcOpts, rpcclient.WithContextDialer(
			func(ctx context.Context, addr string) (net.Conn, error) {
				return laptopDial(ctx, "tcp", addr)
			},
		))
	}
	rpcClient := rpcclient.NewMultipoolerClient(
		100,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		rpcOpts...,
	)
	defer rpcClient.Close()

	poolerClients, err := poolerclient.NewOperatorCertResolver(
		mgr.GetAPIReader(),
		poolerclient.Options{
			Capacity:   100,
			Insecure:   rpcClient,
			RPCOptions: rpcOpts,
		},
	)
	if err != nil {
		setupLog.Error(err, "unable to create multipooler client resolver")
		os.Exit(1)
	}
	defer poolerClients.Close()

	multiadminClients := &multiadmin.GRPCFactory{
		Reader:      mgr.GetAPIReader(),
		DialContext: laptopDial,
	}
	defer multiadminClients.Close()

	gate := features.NewGate(laptopNS)

	if err = (&multigresclustercontroller.MultigresClusterReconciler{
		Client:                           mgr.GetClient(),
		Scheme:                           mgr.GetScheme(),
		Recorder:                         mgr.GetEventRecorderFor("multigrescluster-controller"),
		APIReader:                        mgr.GetAPIReader(),
		Images:                           imagesConfig,
		PoolerClientCache:                poolerClients,
		MultiadminClientCache:            multiadminClients,
		DefaultPostgresProxyTrustedCIDRs: defaultPostgresProxyTrustedCIDRs,
		Gate:                             gate,
		DialContext:                      laptopDial,
		TrustDomain:                      trustDomain,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "MultigresCluster")
		os.Exit(1)
	}

	if err = (&tablegroupcontroller.TableGroupReconciler{
		Client:    mgr.GetClient(),
		Scheme:    mgr.GetScheme(),
		Recorder:  mgr.GetEventRecorderFor("tablegroup-controller"),
		APIReader: mgr.GetAPIReader(),
		Gate:      gate,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "TableGroup")
		os.Exit(1)
	}

	if err = (&cellcontroller.CellReconciler{
		Client:   mgr.GetClient(),
		Scheme:   mgr.GetScheme(),
		Recorder: mgr.GetEventRecorderFor("cell-controller"),
		Gate:     gate,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "Cell")
		os.Exit(1)
	}

	if err = (&toposervercontroller.TopoServerReconciler{
		Client:      mgr.GetClient(),
		Scheme:      mgr.GetScheme(),
		Recorder:    mgr.GetEventRecorderFor("toposerver-controller"),
		Gate:        gate,
		DialContext: laptopDial,

		OperatorNamespace: defaultNS,
		TrustDomain:       trustDomain,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "TopoServer")
		os.Exit(1)
	}

	if err = (&shardcontroller.ShardReconciler{
		Client:                   mgr.GetClient(),
		Scheme:                   mgr.GetScheme(),
		Recorder:                 mgr.GetEventRecorderFor("shard-controller"),
		APIReader:                mgr.GetAPIReader(),
		PoolerClients:            poolerClients,
		LitePodPriorityClassName: litePodPriorityClassName,
		Gate:                     gate,
		DialContext:              laptopDial,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "Shard")
		os.Exit(1)
	}

	if err = (&backupcontroller.Reconciler{
		Client:     mgr.GetClient(),
		APIReader:  mgr.GetAPIReader(),
		Scheme:     mgr.GetScheme(),
		Recorder:   mgr.GetEventRecorderFor("multigresbackup-controller"),
		Multiadmin: multiadminClients,
		Gate:       gate,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "MultigresBackup")
		os.Exit(1)
	}

	if err = (&backupschedulecontroller.Reconciler{
		Client:   mgr.GetClient(),
		Scheme:   mgr.GetScheme(),
		Recorder: mgr.GetEventRecorderFor("multigresbackupschedule-controller"),
		Gate:     gate,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "MultigresBackupSchedule")
		os.Exit(1)
	}

	// 4. Register Webhook Handlers
	if webhookEnabled {
		if err := multigreswebhook.Setup(mgr, globalResolver, multigreswebhook.Options{
			Namespace:                        webhookServiceNamespace,
			ServiceAccountName:               webhookServiceAccount,
			DefaultPostgresProxyTrustedCIDRs: defaultPostgresProxyTrustedCIDRs,
		}); err != nil {
			setupLog.Error(err, "unable to set up webhook")
			os.Exit(1)
		}
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("Starting Multigres Operator",
		"version", version,
		"buildDate", buildDate,
		"gitCommit", gitCommit,
	)
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Problem running Multigres Operator")
		os.Exit(1)
	}
}

// laptopModeStartupError returns the first reason a startup is unsafe, or nil
// when it is safe. It is deliberately pure so the guards can be table-tested
// without a cluster; main converts a non-nil result into os.Exit(1) before the
// manager is constructed.
//
// It guards only the flag combinations of the --namespace laptop mode. Every
// check that depends on the cluster, which namespace the deployed operator
// runs in included, is preflight's, after the config is loaded.
func laptopModeStartupError(
	laptopNS string,
	leaderElection, webhooks bool,
) error {
	if laptopNS == "" {
		return nil
	}
	if leaderElection {
		return errors.New("--namespace cannot be combined with --leader-elect=true: " +
			"it would steal the deployed operator's lease and shut it down")
	}
	if webhooks {
		return errors.New("--namespace requires --webhook-enable=false: the internal " +
			"cert rotator patches the shared MutatingWebhookConfiguration cluster-wide, " +
			"in-cluster or not")
	}
	return nil
}

func certsExist(dir string) bool {
	_, errCrt := os.Stat(filepath.Join(dir, "tls.crt"))
	_, errKey := os.Stat(filepath.Join(dir, "tls.key"))
	return !os.IsNotExist(errCrt) && !os.IsNotExist(errKey)
}

// memLimitRatio is the fraction of the container memory limit handed to the Go
// runtime. The remainder has to cover what GOMEMLIMIT explicitly excludes,
// dominated by the ~58MiB mapping of the binary itself, so a limit low enough
// that 10% of it is smaller than the binary cannot be satisfied at all.
const memLimitRatio = 0.9

// goMemLimitFromEnv converts a container memory limit in bytes, as projected by
// the downward API, into a GOMEMLIMIT value. It reports false when the value is
// absent or unusable; that is the unlimited case, not an error, since the
// operator must still run outside a container and under manifests predating
// this variable. Note that a container with no memory limit gets the node's
// allocatable memory here rather than nothing, which is the intended reading.
func goMemLimitFromEnv(raw string) (int64, bool) {
	limit, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || limit <= 0 {
		return 0, false
	}
	return int64(float64(limit) * memLimitRatio), true
}
