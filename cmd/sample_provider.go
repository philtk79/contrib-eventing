/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package cmd

import (
	"context"
	"errors"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/spf13/cobra"

	providersv1alpha1 "github.com/platform-mesh/contrib-eventing/api/providers/v1alpha1"
	"github.com/platform-mesh/contrib-eventing/internal/publish"
	"github.com/platform-mesh/contrib-eventing/internal/sampleprovider"
	pmcontext "go.platform-mesh.io/golang-commons/context"

	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/clientcmd"
	ctrlruntimeclient "sigs.k8s.io/controller-runtime/pkg/client"
)

var sampleProviderOpts struct {
	kubeconfig, eventingPath, serviceAccount, tokenFile, listenAddress string
	setupTimeout                                                       time.Duration
}

var sampleProviderCmd = &cobra.Command{
	Use:   "sample-provider",
	Short: "a provider that publishes its own events, for the guide and the e2e tests",
	Run:   runSampleProvider,
}

func init() {
	o := &sampleProviderOpts
	fs := sampleProviderCmd.Flags()
	fs.StringVar(&o.kubeconfig, "kcp-kubeconfig", "", "kubeconfig of the provider's workspace")
	fs.StringVar(&o.eventingPath, "eventing-export-path", "root:platform-mesh-system:eventing", "path of eventing's workspace, where the providers export is")
	fs.StringVar(&o.serviceAccount, "service-account", os.Getenv("POD_NAMESPACE")+"/sample-provider", "ServiceAccount to declare, as namespace/name")
	fs.StringVar(&o.tokenFile, "token-file", "/var/run/secrets/contrib-eventing/token", "projected ServiceAccount token with the ingress audience")
	fs.StringVar(&o.listenAddress, "listen-address", ":8080", "address to take emit requests on")
	fs.DurationVar(&o.setupTimeout, "setup-timeout", 5*time.Minute, "how long to try to set up the provider's workspace")
}

func runSampleProvider(_ *cobra.Command, _ []string) { // coverage-ignore
	o := &sampleProviderOpts
	ctx, _, shutdown := pmcontext.StartContext(log, struct{}{}, defaultCfg.ShutdownTimeout)
	defer shutdown()

	cfg, err := clientcmd.BuildConfigFromFlags("", o.kubeconfig)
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
		setupCtx, cancel := context.WithTimeout(ctx, o.setupTimeout)
		defer cancel()
		s := &sampleprovider.Setup{Client: c, EventingPath: o.eventingPath, ServiceAccount: o.serviceAccount, Poll: 2 * time.Second}
		if err := s.Run(setupCtx); err != nil {
			log.Fatal().Err(err).Msg("unable to set up the provider")
		}
		ready.Store(true)
		log.Info().Msg("set up")
	}()

	h := &sampleprovider.Handler{
		URL:       sampleprovider.CachedURL(func(ctx context.Context) (string, error) { return sampleprovider.PublisherURL(ctx, c) }, 10*time.Second),
		Publisher: &publish.Publisher{Client: &http.Client{Timeout: 10 * time.Second}, TokenFile: o.tokenFile},
		Ready:     ready.Load,
	}
	srv := &http.Server{Addr: o.listenAddress, Handler: h, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		_ = srv.Shutdown(context.Background())
	}()
	log.Info().Str("address", o.listenAddress).Msg("listening")
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal().Err(err).Msg("sample provider stopped")
	}
}
