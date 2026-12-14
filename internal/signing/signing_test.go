/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package signing

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/platform-mesh/contrib-eventing/internal/contract"
)

var (
	k1 = []byte(strings.Repeat("a", 32))
	k2 = []byte(strings.Repeat("b", 32))
)

func event() *cloudevents.Event {
	e := cloudevents.NewEvent()
	e.SetID("1")
	e.SetType("io.example.ping")
	e.SetSource("/providers/p1")
	e.SetExtension(contract.OrgExtension, "acme")
	return &e
}

func TestSignAndVerify(t *testing.T) {
	keys := Keys{"k1": k1, "k2": k2}
	s, err := NewSigner(keys, "k1")
	require.NoError(t, err)
	e := event()
	e.SetExtension(Extension, "forged.by-the-publisher")
	s.Sign(e)
	sig, _ := e.Extensions()[Extension].(string)
	assert.True(t, strings.HasPrefix(sig, "k1."), "the publisher's value is replaced")
	require.NoError(t, keys.Verify(sig, LabelsOf(e)))

	// A guard that only knows the other key, after a rotation went wrong.
	require.ErrorIs(t, Keys{"k2": k2}.Verify(sig, LabelsOf(e)), ErrUnknownKey)
	require.ErrorIs(t, keys.Verify("", LabelsOf(e)), ErrNoSignature)
	require.ErrorIs(t, keys.Verify("nodot", LabelsOf(e)), ErrBadSignature)

	for name, change := range map[string]func(l *Labels){
		"org":     func(l *Labels) { l.Org = "globex" },
		"account": func(l *Labels) { l.Account = "acme/team" },
		"type":    func(l *Labels) { l.Type = "io.example.pong" },
		"source":  func(l *Labels) { l.Source = "/providers/p2" },
		"id":      func(l *Labels) { l.ID = "2" },
		// Moving a character from one field to the next must change the mac.
		"shift": func(l *Labels) { l.Type, l.Source = "io.example.ping/", "providers/p1" },
	} {
		l := LabelsOf(e)
		change(&l)
		require.ErrorIs(t, keys.Verify(sig, l), ErrBadSignature, name)
	}

	_, err = NewSigner(keys, "k3")
	require.Error(t, err)
}

func TestLoadKeys(t *testing.T) {
	dir := t.TempDir()
	_, err := LoadKeys(dir)
	require.Error(t, err, "no keys")
	require.NoError(t, os.WriteFile(filepath.Join(dir, "k1"), append(k1, '\n'), 0o600))
	require.NoError(t, os.Mkdir(filepath.Join(dir, "..data"), 0o700))
	keys, err := LoadKeys(dir)
	require.NoError(t, err)
	assert.Equal(t, Keys{"k1": k1}, keys, "trimmed, hidden entries skipped")

	require.NoError(t, os.WriteFile(filepath.Join(dir, "short"), []byte("x"), 0o600))
	_, err = LoadKeys(dir)
	require.ErrorContains(t, err, "shorter")

	_, err = LoadKeys(filepath.Join(dir, "missing"))
	require.Error(t, err)
}
