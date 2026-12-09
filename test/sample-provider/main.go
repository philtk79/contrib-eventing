/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

// The sample provider publishes its own events, for the guide and the e2e
// tests. It is a binary and an image of its own, so the eventing image ships
// no test code: its /emit endpoint publishes as the provider to anyone who can
// reach it.
package main

import (
	"context"
	"errors"
	"flag"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	providersv1alpha1 "github.com/platform-mesh/contrib-eventing/api/providers/v1alpha1"
	"github.com/platform-mesh/contrib-eventing/internal/publish"
	"github.com/platform-mesh/contrib-eventing/internal/sampleprovider"
	pmcontext "go.platform-mesh.io/golang-commons/context"
	"go.platform-mesh.io/golang-commons/logger"

	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/clientcmd"
	ctrlruntimeclient "sigs.k8s.io/controller-runtime/pkg/client"
)

func main() {
	kubeconfig := flag.String("kcp-kubeconfig", "", "kubeconfig of the provider's workspace")
	eventingPath := flag.String("eventing-export-path", "root:platform-mesh-system:eventing", "path of eventing's workspace, where the providers export is")
	serviceAccount := flag.String("service-account", os.Getenv("POD_NAMESPACE")+"/sample-provider", "ServiceAccount to declare, as namespace/name")
	tokenFile := flag.String("token-file", "/var/run/secrets/contrib-eventing/token", "projected ServiceAccount token with the ingress audience")
	listenAddress := flag.String("listen-address", ":8080", "address to take emit requests on")
	setupTimeout := flag.Duration("setup-timeout", 5*time.Minute, "how long to try to set up the provider's workspace")
	shutdownTimeout := flag.Duration("shutdown-timeout", 10*time.Second, "how long to wait for requests on shutdown")
	flag.Parse()

	logcfg := logger.DefaultConfig()
	logcfg.Name = "sample-provider"
	log, err := logger.New(logcfg)
	if err != nil {
		panic(err)
	}

	ctx, _, shutdown := pmcontext.StartContext(log, struct{}{}, *shutdownTimeout)
	defer shutdown()

	cfg, err := clientcmd.BuildConfigFromFlags("", *kubeconfig)
	if err != nil {
		log.Fatal().Err(err).Msg("unable to load kubeconfig")
	}
	cfg.Host = strings.TrimSuffix(cfg.Host, "/")
	scheme := clientgoscheme.Scheme
	if err := providersv1alpha1.AddToScheme(scheme); err != nil {
		log.Fatal().Err(err).Msg("unable to add the scheme")
	}
	c, err := ctrlruntimeclient.New(cfg, ctrlruntimeclient.Options{Scheme: scheme})
	if err != nil {
		log.Fatal().Err(err).Msg("unable to create client")
	}

	var ready atomic.Bool
	go func() {
		setupCtx, cancel := context.WithTimeout(ctx, *setupTimeout)
		defer cancel()
		s := &sampleprovider.Setup{Client: c, EventingPath: *eventingPath, ServiceAccount: *serviceAccount, Poll: 2 * time.Second}
		if err := s.Run(setupCtx); err != nil {
			log.Fatal().Err(err).Msg("unable to set up the provider")
		}
		ready.Store(true)
		log.Info().Msg("set up")
	}()

	h := &sampleprovider.Handler{
		URL:       sampleprovider.CachedURL(func(ctx context.Context) (string, error) { return sampleprovider.PublisherURL(ctx, c) }, 10*time.Second),
		Publisher: &publish.Publisher{Client: &http.Client{Timeout: 10 * time.Second}, TokenFile: *tokenFile},
		Ready:     ready.Load,
	}
	srv := &http.Server{Addr: *listenAddress, Handler: h, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		_ = srv.Shutdown(context.Background())
	}()
	log.Info().Str("address", *listenAddress).Msg("listening")
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal().Err(err).Msg("sample provider stopped")
	}
}
