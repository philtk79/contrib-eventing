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
	"os"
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
	"github.com/platform-mesh/contrib-eventing/internal/signing"
	pmcontext "go.platform-mesh.io/golang-commons/context"

	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	ctrl "sigs.k8s.io/controller-runtime"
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
	ctrl.SetLogger(log.ComponentLogger("controller-runtime").Logr())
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
		Limits: &ingress.Limits{
			PerOrg:      ingress.Limit{Rate: cfg.LimitPerOrg, Burst: cfg.LimitPerOrgBurst},
			PerProvider: ingress.Limit{Rate: cfg.LimitPerProvider, Burst: cfg.LimitPerProviderBurst},
		},
		Log: log,
		Forward: func(ctx context.Context, e cloudevents.Event) error {
			return pub.Publish(ctx, broker, e)
		},
	}
	if cfg.SigningKeys != "" {
		keys, problems, err := signing.NewKeyRing(cfg.SigningKeys)
		if err != nil {
			log.Fatal().Err(err).Msg("unable to load the signing keys")
		}
		if problems != nil {
			log.Error().Err(problems).Msg("some signing keys can't be read")
		}
		if h.Signer, err = signing.NewRingSigner(keys, cfg.SigningKeyID); err != nil {
			log.Fatal().Err(err).Msg("unable to sign events")
		}
		// The guard reads the Secret again too, so both follow it. A key
		// must still never change in place: the two pods see the change a
		// minute or so apart, and the guard drops what doesn't verify.
		go keys.Watch(ctx, 15*time.Second,
			func(k signing.Keys) {
				if _, ok := k[cfg.SigningKeyID]; !ok {
					log.Error().Strs("keys", k.IDs()).Msg("the signing key is gone from the Secret: events are refused until signing.keyID names a key in it")
					return
				}
				log.Info().Strs("keys", k.IDs()).Msg("signing keys changed")
			},
			func(err error) { log.Error().Err(err).Msg("some signing keys can't be read") })
	} else {
		log.Warn().Msg("no --signing-keys: events go out unsigned, and the delivery guard drops them")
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

// waitForFile waits until path exists, and reports false if ctx ended first.
// meanwhile says what doesn't work until then.
func waitForFile(ctx context.Context, path, meanwhile string) bool { // coverage-ignore
	for logged := false; ; logged = true {
		if _, err := os.Stat(path); err == nil {
			return true
		}
		if !logged {
			log.Info().Str("file", path).Msg("waiting for the kcp kubeconfig; " + meanwhile)
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(2 * time.Second):
		}
	}
}

// startProviders starts the watches that tell the ingress which providers
// declared what and which orgs bound them. Until both have synced the ingress
// answers providers with 503.
func startProviders(ctx context.Context, cfg config.IngressConfig) *ingress.Providers { // coverage-ignore
	coreCfg, err := clientcmd.BuildConfigFromFlags("", cfg.CoreKubeconfig)
	if err != nil {
		log.Fatal().Err(err).Msg("unable to load core kubeconfig")
	}
	coreCfg.Host = strings.TrimSuffix(coreCfg.Host, "/")

	// The kcp kubeconfig is the ingress' own, read-only for the providers
	// export, which the subscription controller writes. On a new install it
	// may come after the ingress starts; until then providers get 503 and the
	// adapters publish as usual.
	decls := declarations.New()
	decls.EndpointSlice, decls.Log = cfg.ProvidersEndpointSlice, log
	owners := &claims.Index{}
	go func() {
		if !waitForFile(ctx, cfg.KCPKubeconfig, "providers get 503 until it is there") {
			return
		}
		kcpCfg, err := clientcmd.BuildConfigFromFlags("", cfg.KCPKubeconfig)
		if err != nil {
			log.Fatal().Err(err).Msg("unable to load kcp kubeconfig")
		}
		// The kubeconfig points at the provider workspace; the host must have
		// no trailing slash.
		kcpCfg.Host = strings.TrimSuffix(kcpCfg.Host, "/")
		decls.Config = kcpCfg
		if err := decls.Start(ctx); err != nil {
			log.Fatal().Err(err).Msg("unable to watch EventPublishers")
		}
		if err := owners.Start(ctx, kcpCfg); err != nil {
			log.Fatal().Err(err).Msg("unable to watch EventTypeClaims")
		}
	}()
	index := &coreindex.Index{Config: coreCfg, EndpointSlice: cfg.CoreEndpointSlice, Log: log}
	if err := index.Start(ctx); err != nil {
		log.Fatal().Err(err).Msg("unable to watch the core export")
	}
	return &ingress.Providers{Declarations: decls, Claims: owners, Bindings: index, DeniedNamespaces: config.DeniedNamespaces(cfg.ProviderDeniedNamespaces)}
}
