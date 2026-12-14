/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

// Package cmd has one command per component. They share one binary so there
// is only one image to build and load.
package cmd

import (
	"os"

	"github.com/spf13/cobra"

	pmconfig "go.platform-mesh.io/golang-commons/config"
	"go.platform-mesh.io/golang-commons/logger"
)

var (
	defaultCfg = pmconfig.NewDefaultConfig()
	log        *logger.Logger
)

var rootCmd = &cobra.Command{
	Use:   "eventing",
	Short: "Eventing for Platform Mesh",
}

func init() {
	defaultCfg.AddFlags(rootCmd.PersistentFlags())
	rootCmd.AddCommand(kcpSetupCmd, subscriptionControllerCmd, openFGAAdapterCmd, keycloakAdapterCmd, ingressCmd, guardCmd)
	cobra.OnInitialize(initLog)
}

func initLog() { // coverage-ignore
	logcfg := logger.DefaultConfig()
	logcfg.Name = "contrib-eventing"
	logcfg.Level = defaultCfg.Log.Level
	logcfg.NoJSON = defaultCfg.Log.NoJson

	var err error
	log, err = logger.New(logcfg)
	if err != nil {
		panic(err)
	}
}

func Execute() { // coverage-ignore
	listAndWatchByDefault()
	cobra.CheckErr(rootCmd.Execute())
}

// watchListEnv is client-go's switch for streaming the initial list of a
// watch (WatchListClient, on by default since client-go 1.34).
const watchListEnv = "KUBE_FEATURE_WatchListClient"

// listAndWatchByDefault makes informers list and then watch, unless
// KUBE_FEATURE_WatchListClient is set. With the streaming list, a kcp virtual
// workspace sometimes never sends the bookmark that ends the initial list: the
// informer waits forever, the kcp provider gives up on the workspace after
// 30s and doesn't try again, and its objects are never reconciled. Seen in CI
// for an EventPublisher right after its workspace bound the providers export.
// Must run before client-go reads its feature gates.
func listAndWatchByDefault() {
	if _, set := os.LookupEnv(watchListEnv); !set {
		_ = os.Setenv(watchListEnv, "false")
	}
}
