/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

// Package signing signs the labels of an event in the ingress, so the
// delivery guard can tell that nobody changed them on the way: not a publisher,
// not anything else inside the cluster.
//
// The signature is an HMAC over the attributes the guard decides on, plus the
// id so it can't be moved to another event. Only the ingress and the guard
// hold the keys.
package signing

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"

	"github.com/platform-mesh/contrib-eventing/internal/contract"
)

// Extension holds "<key id>.<mac>". The ingress sets it on every event and
// overwrites what a publisher sent; the guard removes it before the sink.
const Extension = "pmsig"

// MinKeyLength is the shortest key LoadKeys accepts, in bytes.
const MinKeyLength = 32

// Keys maps key ids to HMAC keys. Two keys at a time allow a rotation: the
// ingress signs with one, the guard accepts both.
type Keys map[string][]byte

// LoadKeys reads every file in dir as a key named like the file, the way a
// mounted Secret looks. Hidden files (the Secret's ..data links) are skipped.
// Any file that isn't a valid key is an error.
func LoadKeys(dir string) (Keys, error) {
	keys, bad, err := readKeys(dir)
	if err != nil {
		return nil, err
	}
	if len(bad) > 0 {
		return nil, errors.Join(bad...)
	}
	return keys, nil
}

// readKeys returns the valid keys of dir and why the other files aren't. It
// fails only if dir can't be read or holds no valid key.
func readKeys(dir string) (Keys, []error, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, nil, err
	}
	keys := Keys{}
	var bad []error
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".") || e.IsDir() {
			continue
		}
		if strings.Contains(e.Name(), ".") {
			bad = append(bad, fmt.Errorf("key id %s contains a dot", e.Name()))
			continue
		}
		b, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			bad = append(bad, err)
			continue
		}
		k := []byte(strings.TrimSpace(string(b)))
		if len(k) < MinKeyLength {
			bad = append(bad, fmt.Errorf("key %s is shorter than %d bytes", e.Name(), MinKeyLength))
			continue
		}
		keys[e.Name()] = k
	}
	if len(keys) == 0 {
		return nil, bad, errors.Join(append([]error{errors.New("no valid keys in " + dir)}, bad...)...)
	}
	return keys, bad, nil
}

// Labels are the attributes the signature covers.
type Labels struct {
	ID, Type, Source, Org, Account string
}

// LabelsOf reads the covered attributes of an event.
func LabelsOf(e *cloudevents.Event) Labels {
	org, _ := e.Extensions()[contract.OrgExtension].(string)
	account, _ := e.Extensions()[contract.AccountExtension].(string)
	return Labels{ID: e.ID(), Type: e.Type(), Source: e.Source(), Org: org, Account: account}
}

// mac is over length-prefixed fields, so no two different sets of labels give
// the same input.
func mac(key []byte, l Labels) string {
	h := hmac.New(sha256.New, key)
	for _, f := range []string{l.ID, l.Type, l.Source, l.Org, l.Account} {
		_, _ = fmt.Fprintf(h, "%d:%s\n", len(f), f) // a hash never fails to write
	}
	return base64.RawURLEncoding.EncodeToString(h.Sum(nil))
}

// Signer signs with one of its keys.
type Signer struct {
	keys  func() Keys
	keyID string
}

// NewSigner checks that keyID is one of keys.
func NewSigner(keys Keys, keyID string) (*Signer, error) {
	return newSigner(func() Keys { return keys }, keyID)
}

// NewRingSigner signs with keyID as the ring has it now, so the ingress and
// the guard both follow the Secret without a restart.
func NewRingSigner(ring *KeyRing, keyID string) (*Signer, error) {
	return newSigner(ring.Keys, keyID)
}

func newSigner(keys func() Keys, keyID string) (*Signer, error) {
	if _, ok := keys()[keyID]; !ok {
		return nil, fmt.Errorf("no signing key %q", keyID)
	}
	return &Signer{keys: keys, keyID: keyID}, nil
}

// ErrNoSigningKey is returned by Sign when its key is gone from the ring. The
// guards no longer accept it either, so the event must not go out: the
// sender gets an error and can try again, rather than the event being lost
// behind the broker.
var ErrNoSigningKey = errors.New("the signing key is gone from the Secret")

// Sign sets the signature extension, replacing any there was.
func (s *Signer) Sign(e *cloudevents.Event) error {
	key, ok := s.keys()[s.keyID]
	if !ok {
		return ErrNoSigningKey
	}
	e.SetExtension(Extension, s.keyID+"."+mac(key, LabelsOf(e)))
	return nil
}

var (
	ErrNoSignature  = errors.New("no signature")
	ErrUnknownKey   = errors.New("unknown key")
	ErrBadSignature = errors.New("bad signature")
)

// Verify checks a signature against the labels.
func (k Keys) Verify(sig string, l Labels) error {
	if sig == "" {
		return ErrNoSignature
	}
	keyID, got, ok := strings.Cut(sig, ".")
	if !ok {
		return ErrBadSignature
	}
	key, ok := k[keyID]
	if !ok {
		return ErrUnknownKey
	}
	if !hmac.Equal([]byte(got), []byte(mac(key, l))) {
		return ErrBadSignature
	}
	return nil
}

// Verifier checks signatures. Keys and KeyRing are both one.
type Verifier interface {
	Verify(sig string, l Labels) error
}

// KeyRing holds the keys of a directory and reads them again when the
// directory changes, so a component that only checks signatures picks up a
// new key without a restart. A mounted Secret changes in place a minute or so
// after the Secret does.
type KeyRing struct {
	dir  string
	keys atomic.Pointer[Keys]
}

// NewKeyRing loads the valid keys of dir. It fails only if there is none;
// broken files next to them are returned as problems, as Reload does, so a
// pod that restarts while a file is broken still starts.
func NewKeyRing(dir string) (ring *KeyRing, problems, err error) {
	k, bad, err := readKeys(dir)
	if err != nil {
		return nil, nil, err
	}
	r := &KeyRing{dir: dir}
	r.keys.Store(&k)
	return r, errors.Join(bad...), nil
}

// Keys returns the keys loaded last.
func (r *KeyRing) Keys() Keys { return *r.keys.Load() }

// Verify checks a signature with the keys loaded last.
func (r *KeyRing) Verify(sig string, l Labels) error { return r.Keys().Verify(sig, l) }

// Reload reads the directory again. It takes the valid keys and reports the
// files that aren't, so a broken file next to them can't keep a removed key
// alive. If the directory can't be read or holds no valid key, it keeps the
// keys it has: a broken Secret must not lock everything out.
func (r *KeyRing) Reload() (changed bool, err error) {
	k, bad, err := readKeys(r.dir)
	if err != nil {
		return false, err
	}
	if !k.equal(r.Keys()) {
		r.keys.Store(&k)
		changed = true
	}
	return changed, errors.Join(bad...)
}

// Watch reloads every interval until ctx is done, and tells onChange the new
// keys and onError what went wrong; both, if some keys changed and a file is
// broken.
func (r *KeyRing) Watch(ctx context.Context, every time.Duration, onChange func(Keys), onError func(error)) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		changed, err := r.Reload()
		if err != nil {
			onError(err)
		}
		if changed {
			onChange(r.Keys())
		}
	}
}

// IDs returns the key ids, sorted.
func (k Keys) IDs() []string {
	ids := make([]string, 0, len(k))
	for id := range k {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func (k Keys) equal(o Keys) bool {
	if len(k) != len(o) {
		return false
	}
	for id, key := range k {
		if !hmac.Equal(key, o[id]) {
			return false
		}
	}
	return true
}
