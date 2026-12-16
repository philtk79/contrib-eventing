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
func LoadKeys(dir string) (Keys, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	keys := Keys{}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".") || e.IsDir() {
			continue
		}
		if strings.Contains(e.Name(), ".") {
			return nil, fmt.Errorf("key id %s contains a dot", e.Name())
		}
		b, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			return nil, err
		}
		k := []byte(strings.TrimSpace(string(b)))
		if len(k) < MinKeyLength {
			return nil, fmt.Errorf("key %s is shorter than %d bytes", e.Name(), MinKeyLength)
		}
		keys[e.Name()] = k
	}
	if len(keys) == 0 {
		return nil, errors.New("no keys in " + dir)
	}
	return keys, nil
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
	keys  Keys
	keyID string
}

// NewSigner checks that keyID is one of keys.
func NewSigner(keys Keys, keyID string) (*Signer, error) {
	if _, ok := keys[keyID]; !ok {
		return nil, fmt.Errorf("no signing key %q", keyID)
	}
	return &Signer{keys: keys, keyID: keyID}, nil
}

// Sign sets the signature extension, replacing any there was.
func (s *Signer) Sign(e *cloudevents.Event) {
	e.SetExtension(Extension, s.keyID+"."+mac(s.keys[s.keyID], LabelsOf(e)))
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

// NewKeyRing loads the keys of dir.
func NewKeyRing(dir string) (*KeyRing, error) {
	k, err := LoadKeys(dir)
	if err != nil {
		return nil, err
	}
	r := &KeyRing{dir: dir}
	r.keys.Store(&k)
	return r, nil
}

// Keys returns the keys loaded last.
func (r *KeyRing) Keys() Keys { return *r.keys.Load() }

// Verify checks a signature with the keys loaded last.
func (r *KeyRing) Verify(sig string, l Labels) error { return r.Keys().Verify(sig, l) }

// Reload reads the directory again. If it can't, or finds no valid keys, it
// keeps the keys it has: a half-written Secret must not lock everything out.
func (r *KeyRing) Reload() (changed bool, err error) {
	k, err := LoadKeys(r.dir)
	if err != nil {
		return false, err
	}
	if k.equal(r.Keys()) {
		return false, nil
	}
	r.keys.Store(&k)
	return true, nil
}

// Watch reloads every interval until ctx is done, and tells onChange the new
// keys and onError what went wrong.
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
		switch {
		case err != nil:
			onError(err)
		case changed:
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
