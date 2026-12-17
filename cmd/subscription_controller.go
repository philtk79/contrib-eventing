/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package cmd

import (
	"context"
	"strings"
	"time"

	"github.com/spf13/cobra"

	providersv1alpha1 "github.com/platform-mesh/contrib-eventing/api/providers/v1alpha1"
	"github.com/platform-mesh/contrib-eventing/api/v1alpha1"
	"github.com/platform-mesh/contrib-eventing/internal/allowlist"
	"github.com/platform-mesh/contrib-eventing/internal/config"
	"github.com/platform-mesh/contrib-eventing/internal/controller/subscription"
	"github.com/platform-mesh/contrib-eventing/internal/delivery/knative"
	"github.com/platform-mesh/contrib-eventing/internal/kcpidentity"
	"github.com/platform-mesh/contrib-eventing/internal/kcpsetup"
	pmcontext "go.platform-mesh.io/golang-commons/context"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlruntimeclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	mcmanager "sigs.k8s.io/multicluster-runtime/pkg/manager"

	"github.com/kcp-dev/multicluster-provider/apiexport"
	kcpapisv1alpha1 "github.com/kcp-dev/sdk/apis/apis/v1alpha1"
)

var subscriptionControllerCfg = config.NewSubscriptionControllerConfig()

var subscriptionControllerCmd = &cobra.Command{
	Use:   "subscription-controller",
	Short: "turn Subscriptions in kcp into Knative Brokers and Triggers",
	Run:   runSubscriptionController,
}

func init() {
	subscriptionControllerCfg.AddFlags(subscriptionControllerCmd.Flags())
}

// addIdentities keeps the kcp identities of the ingress, read-only for the
// providers export, and of the delivery guard, read-only for Subscriptions, as
// runnables of the manager, so only the leader writes tokens. See
// internal/kcpidentity.
func addIdentities(mgr mcmanager.Manager, cfg config.SubscriptionControllerConfig, kcpCfg *rest.Config, local ctrlruntimeclient.Client, scheme *runtime.Scheme) { // coverage-ignore
	kcp, err := ctrlruntimeclient.New(kcpCfg, ctrlruntimeclient.Options{Scheme: scheme})
	if err != nil {
		log.Fatal().Err(err).Msg("unable to create kcp client for the identities")
	}
	var ids []*kcpidentity.Identity
	if cfg.IngressKCPSecret != "" {
		ids = append(ids, &kcpidentity.Identity{
			Name: kcpidentity.IngressName, ExtraRules: kcpidentity.IngressClaimRules,
			SecretName: cfg.IngressKCPSecret, Export: kcpsetup.ProvidersExportName, EndpointSlice: cfg.ProvidersEndpointSlice,
		})
	} else {
		log.Warn().Msg("no --ingress-kcp-secret: the ingress needs another kcp kubeconfig to read EventPublishers")
	}
	if cfg.GuardKCPSecret != "" {
		ids = append(ids, &kcpidentity.Identity{
			Name:       kcpidentity.GuardName,
			SecretName: cfg.GuardKCPSecret, Export: kcpsetup.ExportName, EndpointSlice: cfg.APIExportEndpointSlice,
			// The guard reads the slice by name every few seconds.
			GetSliceOnly: true,
		})
	} else {
		log.Warn().Msg("no --guard-kcp-secret: the delivery guard needs another kcp kubeconfig to read Subscriptions")
	}
	for _, id := range ids {
		id.KCP, id.KCPConfig, id.Local = kcp, kcpCfg, local
		id.SecretNamespace, id.Lifetime, id.Log = cfg.BrokerNamespace, cfg.IngressTokenLifetime, log
		if err := mgr.GetLocalManager().Add(manager.RunnableFunc(func(ctx context.Context) error {
			return id.Run(ctx, time.Minute)
		})); err != nil {
			log.Fatal().Err(err).Str("identity", id.Name).Msg("unable to add a kcp identity")
		}
	}
}

func runSubscriptionController(_ *cobra.Command, _ []string) { // coverage-ignore
	ctrl.SetLogger(log.ComponentLogger("controller-runtime").Logr())
	ctx, _, shutdown := pmcontext.StartContext(log, subscriptionControllerCfg, defaultCfg.ShutdownTimeout)
	defer shutdown()

	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(v1alpha1.AddToScheme(scheme))
	utilruntime.Must(providersv1alpha1.AddToScheme(scheme))
	// The apiexport provider reads the APIExportEndpointSlice with this scheme.
	utilruntime.Must(kcpapisv1alpha1.AddToScheme(scheme))

	kcpCfg, err := clientcmd.BuildConfigFromFlags("", subscriptionControllerCfg.KCPKubeconfig)
	if err != nil {
		log.Fatal().Err(err).Msg("unable to load kcp kubeconfig")
	}
	// The kubeconfig from the platform-mesh-operator already points at the
	// provider workspace; make sure the host has no trailing slash.
	kcpCfg.Host = strings.TrimSuffix(kcpCfg.Host, "/")

	provider, err := apiexport.New(kcpCfg, subscriptionControllerCfg.APIExportEndpointSlice, apiexport.Options{Scheme: scheme})
	if err != nil {
		log.Fatal().Err(err).Msg("unable to create apiexport provider")
	}

	// Knative and the leader election lease live on the local cluster, not in kcp.
	localCfg, err := rest.InClusterConfig()
	if err != nil {
		log.Fatal().Err(err).Msg("unable to load in-cluster config")
	}
	mgr, err := mcmanager.New(kcpCfg, provider, ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: defaultCfg.Metrics.BindAddress},
		HealthProbeBindAddress: defaultCfg.HealthProbeBindAddress,
		LeaderElection:         defaultCfg.LeaderElectionEnabled,
		LeaderElectionID:       "subscription-controller.eventing.platform-mesh.io",
		LeaderElectionConfig:   localCfg,
	})
	if err != nil {
		log.Fatal().Err(err).Msg("unable to create manager")
	}
	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		log.Fatal().Err(err).Msg("unable to set up health check")
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		log.Fatal().Err(err).Msg("unable to set up ready check")
	}

	localClient, err := ctrlruntimeclient.New(localCfg, ctrlruntimeclient.Options{Scheme: scheme})
	if err != nil {
		log.Fatal().Err(err).Msg("unable to create client for the local cluster")
	}
	orgSinks, err := allowlist.ParseOrgHosts(subscriptionControllerCfg.OrgSinkHosts)
	if err != nil {
		log.Fatal().Err(err).Msg("invalid --org-sink-hosts")
	}
	sinks := allowlist.List{Platform: subscriptionControllerCfg.AllowedSinkHosts, Orgs: orgSinks}
	r := &subscription.Reconciler{
		Manager:             mgr,
		Delivery:            &knative.Backend{Client: localClient, Namespace: subscriptionControllerCfg.BrokerNamespace, GuardURL: subscriptionControllerCfg.GuardURL},
		Sinks:               sinks,
		AllowPlainHTTPSinks: subscriptionControllerCfg.AllowPlainHTTPSinks,
	}
	if r.Sinks.Empty() {
		log.Warn().Msg("no --allowed-sink-hosts: no Subscription will get events")
	}
	if err := r.SetupWithManager(mgr); err != nil {
		log.Fatal().Err(err).Msg("unable to create controller")
	}

	startPublisher(ctx, subscriptionControllerCfg, kcpCfg, localCfg, scheme)
	addIdentities(mgr, subscriptionControllerCfg, kcpCfg, localClient, scheme)

	log.Info().Msg("starting manager")
	if err := mgr.Start(ctx); err != nil {
		log.Fatal().Err(err).Msg("problem running manager")
	}
}
