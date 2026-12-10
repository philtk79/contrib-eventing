/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package cmd

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/spf13/cobra"

	"github.com/platform-mesh/contrib-eventing/internal/claims"
	"github.com/platform-mesh/contrib-eventing/internal/config"
	"github.com/platform-mesh/contrib-eventing/internal/coreindex"
	"github.com/platform-mesh/contrib-eventing/internal/declarations"
	"github.com/platform-mesh/contrib-eventing/internal/delivery/knative"
	"github.com/platform-mesh/contrib-eventing/internal/ingress"
	"github.com/platform-mesh/contrib-eventing/internal/publish"
	pmcontext "go.platform-mesh.io/golang-commons/context"

	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	ctrlruntimeclient "sigs.k8s.io/controller-runtime/pkg/client"
)

var ingressCfg = config.NewIngressConfig()

var ingressCmd = &cobra.Command{
	Use:   "ingress",
	Short: "check publishers and hand their events to the brokers",
	Run:   runIngress,
}

func init() {
	ingressCfg.AddFlags(ingressCmd.Flags())
}

func runIngress(_ *cobra.Command, _ []string) { // coverage-ignore
	cfg := ingressCfg
	ctx, _, shutdown := pmcontext.StartContext(log, cfg, defaultCfg.ShutdownTimeout)
	defer shutdown()

	restCfg, err := rest.InClusterConfig()
	if err != nil {
		log.Fatal().Err(err).Msg("unable to load in-cluster config")
	}
	// The client only creates TokenReviews, one per cache miss. The default
	// 5 QPS would cap the ingress at about five cache misses a second.
	restCfg.QPS, restCfg.Burst = 50, 100
	kube, err := ctrlruntimeclient.New(restCfg, ctrlruntimeclient.Options{Scheme: clientgoscheme.Scheme})
	if err != nil {
		log.Fatal().Err(err).Msg("unable to create client")
	}

	jwksClient, err := rest.HTTPClientFor(restCfg)
	if err != nil {
		log.Fatal().Err(err).Msg("unable to create client for the API server's keys")
	}

	pub := &publish.Publisher{Client: &http.Client{Timeout: 10 * time.Second}}
	broker := fmt.Sprintf("%s/%s/%s", cfg.BrokerIngress, cfg.BrokerNamespace, knative.BrokerName)
	h := &ingress.Handler{
		// Publishers reuse their tokens, so most events skip the TokenReview.
		// Tokens that can't be valid are turned away before one, so made-up
		// tokens can't queue up reviews and slow down everyone else.
		Auth: ingress.NewCachingAuthenticator(
			ingress.NewJWTPrecheck(&ingress.TokenReviewer{Kube: kube, Audience: cfg.Audience}, cfg.Audience, ingress.FetchJWKS(jwksClient, restCfg.Host), log),
			time.Minute, 1000),
		Publishers: cfg.Publishers,
		Log:        log,
		Forward: func(ctx context.Context, e cloudevents.Event) error {
			return pub.Publish(ctx, broker, e)
		},
	}
	if cfg.KCPKubeconfig != "" && cfg.CoreKubeconfig != "" {
		h.Providers = startProviders(ctx, cfg)
	} else {
		log.Warn().Msg("no --kcp-kubeconfig and --core-kubeconfig: providers can't publish")
	}
	srv := &http.Server{Addr: cfg.ListenAddress, Handler: h, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		_ = srv.Shutdown(context.Background())
	}()
	log.Info().Str("address", cfg.ListenAddress).Str("broker", broker).Strs("publishers", cfg.Publishers).Msg("listening")
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal().Err(err).Msg("ingress stopped")
	}
}

// startProviders starts the watches that tell the ingress which providers
// declared what and which orgs bound them. Until both have synced the ingress
// answers providers with 503.
func startProviders(ctx context.Context, cfg config.IngressConfig) *ingress.Providers { // coverage-ignore
	kcpCfg, err := clientcmd.BuildConfigFromFlags("", cfg.KCPKubeconfig)
	if err != nil {
		log.Fatal().Err(err).Msg("unable to load kcp kubeconfig")
	}
	// The kubeconfig points at the provider workspace; the host must have no
	// trailing slash.
	kcpCfg.Host = strings.TrimSuffix(kcpCfg.Host, "/")
	coreCfg, err := clientcmd.BuildConfigFromFlags("", cfg.CoreKubeconfig)
	if err != nil {
		log.Fatal().Err(err).Msg("unable to load core kubeconfig")
	}
	coreCfg.Host = strings.TrimSuffix(coreCfg.Host, "/")

	decls := &declarations.Store{Config: kcpCfg, EndpointSlice: cfg.ProvidersEndpointSlice, Log: log}
	if err := decls.Start(ctx); err != nil {
		log.Fatal().Err(err).Msg("unable to watch EventPublishers")
	}
	owners := &claims.Index{}
	if err := owners.Start(ctx, kcpCfg); err != nil {
		log.Fatal().Err(err).Msg("unable to watch EventTypeClaims")
	}
	index := &coreindex.Index{Config: coreCfg, EndpointSlice: cfg.CoreEndpointSlice, Log: log}
	if err := index.Start(ctx); err != nil {
		log.Fatal().Err(err).Msg("unable to watch the core export")
	}
	return &ingress.Providers{Declarations: decls, Claims: owners, Bindings: index, DeniedNamespaces: config.DeniedNamespaces(cfg.ProviderDeniedNamespaces)}
}
