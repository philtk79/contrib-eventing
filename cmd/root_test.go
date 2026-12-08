/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package cmd

import (
	"os"
	"testing"

	"github.com/stretchr/testify/assert"

	clientfeatures "k8s.io/client-go/features"
)

func TestListAndWatchByDefault(t *testing.T) {
	t.Run("off when unset", func(t *testing.T) {
		t.Setenv(watchListEnv, "")
		assert.NoError(t, os.Unsetenv(watchListEnv))
		listAndWatchByDefault()
		assert.Equal(t, "false", os.Getenv(watchListEnv))
		assert.False(t, clientfeatures.FeatureGates().Enabled(clientfeatures.WatchListClient))
	})
	t.Run("an explicit setting wins", func(t *testing.T) {
		t.Setenv(watchListEnv, "true")
		listAndWatchByDefault()
		assert.Equal(t, "true", os.Getenv(watchListEnv))
	})
}
