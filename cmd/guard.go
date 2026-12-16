/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package cmd

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/spf13/cobra"

	"github.com/platform-mesh/contrib-eventing/internal/allowlist"
	"github.com/platform-mesh/contrib-eventing/internal/config"
	"github.com/platform-mesh/contrib-eventing/internal/guard"
	"github.com/platform-mesh/contrib-eventing/internal/signing"
	pmcontext "go.platform-mesh.io/golang-commons/context"

	"k8s.io/client-go/tools/clientcmd"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
)

var guardCfg = config.NewGuardConfig()

var guardCmd = &cobra.Command{
	Use:   "guard",
	Short: "check every event again before it goes to a sink",
	Run:   runGuard,
}

func init() {
	guardCfg.AddFlags(guardCmd.Flags())
}

func runGuard(_ *cobra.Command, _ []string) { // coverage-ignore
	ctrl.SetLogger(log.ComponentLogger("controller-runtime").Logr())
	cfg := guardCfg
	ctx, _, shutdown := pmcontext.StartContext(log, cfg, defaultCfg.ShutdownTimeout)
	defer shutdown()

	keys, err := signing.NewKeyRing(cfg.SigningKeys)
	if err != nil {
		log.Fatal().Err(err).Msg("unable to load the signing keys")
	}
	// Nothing restarts the guard when the Secret changes, so it reads the
	// keys again. A key it doesn't have yet gets 503 meanwhile.
	go keys.Watch(ctx, 15*time.Second,
		func(k signing.Keys) { log.Info().Strs("keys", k.IDs()).Msg("signing keys changed") },
		func(err error) {
			log.Error().Err(err).Msg("unable to read the signing keys again, keeping the old ones")
		})
	orgSinks, err := allowlist.ParseOrgHosts(cfg.OrgSinkHosts)
	if err != nil {
		log.Fatal().Err(err).Msg("invalid --org-sink-hosts")
	}
	sinks := allowlist.List{Platform: cfg.AllowedSinkHosts, Orgs: orgSinks}
	if sinks.Empty() {
		log.Warn().Msg("no --allowed-sink-hosts or --org-sink-hosts: no event goes anywhere")
	}

	rules := &guard.Rules{EndpointSlice: cfg.EndpointSlice, Log: log}
	// The controller writes the guard's kubeconfig a moment after the pod
	// starts. Until the rules are loaded, every event gets 503 and Knative
	// tries again.
	go func() {
		if !waitForFile(ctx, cfg.KCPKubeconfig, "events get 503 until it is there") {
			return
		}
		kcpCfg, err := clientcmd.BuildConfigFromFlags("", cfg.KCPKubeconfig)
		if err != nil {
			log.Fatal().Err(err).Msg("unable to load the kcp kubeconfig")
		}
		kcpCfg.Host = strings.TrimSuffix(kcpCfg.Host, "/")
		rules.Config = kcpCfg
		// A guard that watches only some shards would pass for ready.
		if err := rules.Start(ctx); err != nil {
			log.Fatal().Err(err).Msg("Subscription watch stopped")
		}
	}()

	h := &guard.Handler{
		Keys:           keys,
		Rules:          rules,
		Sinks:          sinks,
		AllowPlainHTTP: cfg.AllowPlainHTTPSinks,
		Client:         guard.NewClient(cfg.SinkTimeout),
		Log:            log,
	}
	serve(ctx, defaultCfg.Metrics.BindAddress, promhttp.HandlerFor(ctrlmetrics.Registry, promhttp.HandlerOpts{}))
	probes := http.NewServeMux()
	probes.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	probes.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !rules.HasSynced() {
			http.Error(w, "Subscriptions not loaded yet", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	serve(ctx, defaultCfg.HealthProbeBindAddress, probes)

	srv := &http.Server{Addr: cfg.ListenAddress, Handler: h, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		_ = srv.Shutdown(context.Background())
	}()
	log.Info().Str("address", cfg.ListenAddress).Strs("keys", keys.Keys().IDs()).Msg("listening")
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal().Err(err).Msg("guard stopped")
	}
}

// serve runs h on addr in the background, unless addr is empty or "0".
func serve(ctx context.Context, addr string, h http.Handler) { // coverage-ignore
	if addr == "" || addr == "0" {
		return
	}
	srv := &http.Server{Addr: addr, Handler: h, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		_ = srv.Shutdown(context.Background())
	}()
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error().Err(err).Str("address", addr).Msg("server stopped")
		}
	}()
}
