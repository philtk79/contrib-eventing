/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package cmd

import (
	"context"
	"strings"
	"time"

	"github.com/platform-mesh/contrib-eventing/internal/claims"
	"github.com/platform-mesh/contrib-eventing/internal/config"
	"github.com/platform-mesh/contrib-eventing/internal/controller/publisher"
	"github.com/platform-mesh/contrib-eventing/internal/coreindex"
	"github.com/platform-mesh/contrib-eventing/internal/declarations"
	"github.com/platform-mesh/contrib-eventing/internal/kcpsetup"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlruntimeclient "sigs.k8s.io/controller-runtime/pkg/client"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	mcmanager "sigs.k8s.io/multicluster-runtime/pkg/manager"

	"github.com/kcp-dev/multicluster-provider/apiexport"
)

// startPublisher runs the publisher controller next to the subscription
// controller, in its own manager: it watches another export, and the
// subscription controller's manager has exactly one provider. It does nothing
// without --core-kubeconfig.
//
// The manager shares the process, so it has no metrics or probes of its own.
// It elects its leader with its own lease.
func startPublisher(ctx context.Context, cfg config.SubscriptionControllerConfig, kcpCfg, localCfg *rest.Config, scheme *runtime.Scheme) { // coverage-ignore
	if cfg.CoreKubeconfig == "" {
		log.Warn().Msg("no --core-kubeconfig: EventPublishers are not handled, providers can't publish")
		return
	}
	coreCfg, err := clientcmd.BuildConfigFromFlags("", cfg.CoreKubeconfig)
	if err != nil {
		log.Fatal().Err(err).Msg("unable to load core kubeconfig")
	}
	coreCfg.Host = strings.TrimSuffix(coreCfg.Host, "/")

	index := &coreindex.Index{Config: coreCfg, EndpointSlice: cfg.CoreEndpointSlice, Log: log}
	if err := index.Start(ctx); err != nil {
		log.Fatal().Err(err).Msg("unable to watch the core export")
	}

	// All declarations, to decide who gets a type nobody has claimed, and to
	// show the conflicts in the claims.
	decls := &declarations.Store{Config: kcpCfg, EndpointSlice: cfg.ProvidersEndpointSlice, Log: log}
	if err := decls.Start(ctx); err != nil {
		log.Fatal().Err(err).Msg("unable to watch EventPublishers")
	}
	// The grants and the claims are in eventing's own workspace, which the
	// kubeconfig points at.
	kcpClient, err := ctrlruntimeclient.New(kcpCfg, ctrlruntimeclient.Options{Scheme: scheme})
	if err != nil {
		log.Fatal().Err(err).Msg("unable to create kcp client")
	}
	keeper := &claims.Keeper{Client: kcpClient, Declarations: decls, Providers: index, Resync: 30 * time.Second, Log: log}

	provider, err := apiexport.New(kcpCfg, cfg.ProvidersEndpointSlice, apiexport.Options{Scheme: scheme})
	if err != nil {
		log.Fatal().Err(err).Msg("unable to create apiexport provider for EventPublishers")
	}
	mgr, err := mcmanager.New(kcpCfg, provider, ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		LeaderElection:         defaultCfg.LeaderElectionEnabled,
		LeaderElectionID:       "publisher-controller.eventing.platform-mesh.io",
		LeaderElectionConfig:   localCfg,
	})
	if err != nil {
		log.Fatal().Err(err).Msg("unable to create manager for EventPublishers")
	}
	r := &publisher.Reconciler{
		Manager: mgr, Index: index, Claims: keeper, IngressURL: cfg.IngressURL,
		DeniedNamespaces: config.DeniedNamespaces(cfg.ProviderDeniedNamespaces),
	}
	if err := r.SetupWithManager(mgr); err != nil {
		log.Fatal().Err(err).Msg("unable to create publisher controller")
	}

	if err := mgr.GetLocalManager().Add(keeper); err != nil {
		log.Fatal().Err(err).Msg("unable to add the claims")
	}
	grants := &publisher.Grants{Client: kcpClient, Export: kcpsetup.ProvidersExportName, Index: index, Resync: time.Minute, Log: log}
	if err := mgr.GetLocalManager().Add(grants); err != nil {
		log.Fatal().Err(err).Msg("unable to add the grants")
	}

	go func() {
		if err := mgr.Start(ctx); err != nil {
			log.Fatal().Err(err).Msg("publisher controller stopped")
		}
	}()
}
