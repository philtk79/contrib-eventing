/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package signing

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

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
	_ = s.Sign(e)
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

// A rotation reaches a running guard: the ring reads the directory again, and
// keeps the old keys while the directory is broken.
func TestKeyRing(t *testing.T) {
	dir := t.TempDir()
	_, _, err := NewKeyRing(dir)
	require.Error(t, err, "no keys")
	require.NoError(t, os.WriteFile(filepath.Join(dir, "k1"), k1, 0o600))
	ring, _, err := NewKeyRing(dir)
	require.NoError(t, err)

	s, err := NewSigner(Keys{"k2": k2}, "k2")
	require.NoError(t, err)
	e := event()
	_ = s.Sign(e)
	sig, _ := e.Extensions()[Extension].(string)
	require.ErrorIs(t, ring.Verify(sig, LabelsOf(e)), ErrUnknownKey)

	changed, err := ring.Reload()
	require.NoError(t, err)
	assert.False(t, changed, "nothing new")

	require.NoError(t, os.WriteFile(filepath.Join(dir, "k2"), k2, 0o600))
	changes := make(chan Keys, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stopped := make(chan struct{})
	go func() {
		ring.Watch(ctx, time.Millisecond, func(k Keys) { changes <- k }, func(err error) { t.Error(err) })
		close(stopped)
	}()
	select {
	case k := <-changes:
		assert.Equal(t, []string{"k1", "k2"}, k.IDs())
	case <-time.After(5 * time.Second):
		t.Fatal("the new key wasn't read")
	}
	cancel()
	<-stopped
	require.NoError(t, ring.Verify(sig, LabelsOf(e)))

	require.NoError(t, os.WriteFile(filepath.Join(dir, "k3"), []byte("short"), 0o600))
	_, err = ring.Reload()
	require.Error(t, err)
	assert.Equal(t, []string{"k1", "k2"}, ring.Keys().IDs(), "the valid keys stay")

	// A key removed together with a broken file being added is removed: a
	// broken file can't keep a revoked key alive.
	require.NoError(t, os.Remove(filepath.Join(dir, "k1")))
	changed, err = ring.Reload()
	require.Error(t, err, "k3 is still broken")
	assert.True(t, changed)
	assert.Equal(t, []string{"k2"}, ring.Keys().IDs())

	// Nothing valid left: keep what there is.
	require.NoError(t, os.Remove(filepath.Join(dir, "k2")))
	changed, err = ring.Reload()
	require.Error(t, err)
	assert.False(t, changed)
	assert.Equal(t, []string{"k2"}, ring.Keys().IDs())
}

// The ingress signs with the key as the ring has it now, and refuses to sign
// once the key is gone: the guards don't accept it any more either.
func TestRingSigner(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "k1"), k1, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "k2"), []byte("short"), 0o600))
	ring, problems, err := NewKeyRing(dir)
	require.NoError(t, err, "a broken file next to a valid key doesn't stop a start")
	require.Error(t, problems)
	require.NoError(t, os.Remove(filepath.Join(dir, "k2")))
	_, err = NewRingSigner(ring, "k9")
	require.Error(t, err)
	s, err := NewRingSigner(ring, "k1")
	require.NoError(t, err)

	verify := func(k []byte) error {
		e := event()
		if err := s.Sign(e); err != nil {
			return err
		}
		sig, _ := e.Extensions()[Extension].(string)
		return Keys{"k1": k}.Verify(sig, LabelsOf(e))
	}
	require.NoError(t, verify(k1))

	require.NoError(t, os.WriteFile(filepath.Join(dir, "k1"), k2, 0o600))
	_, err = ring.Reload()
	require.NoError(t, err)
	require.NoError(t, verify(k2), "the new content, without a restart")

	require.NoError(t, os.WriteFile(filepath.Join(dir, "k3"), k1, 0o600))
	require.NoError(t, os.Remove(filepath.Join(dir, "k1")))
	_, err = ring.Reload()
	require.NoError(t, err)
	require.ErrorIs(t, verify(k2), ErrNoSigningKey, "k1 gone: no event goes out with a key the guards dropped")
}
