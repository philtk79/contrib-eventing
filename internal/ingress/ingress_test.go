/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package ingress

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/platform-mesh/contrib-eventing/internal/signing"
	"go.platform-mesh.io/golang-commons/logger/testlogger"
)

type fakeAuth map[string]string

func (f fakeAuth) Authenticate(_ context.Context, token string) (string, error) {
	if user, ok := f[token]; ok {
		return user, nil
	}
	return "", errors.New("unknown token")
}

func TestHandler(t *testing.T) {
	var forwarded []string
	h := &Handler{
		Auth:       fakeAuth{"adapter": "system:serviceaccount:contrib-eventing:openfga-adapter", "other": "system:serviceaccount:default:x"},
		Publishers: []string{"system:serviceaccount:contrib-eventing:openfga-adapter"},
		Log:        testlogger.New().HideLogOutput().Logger,
		Forward: func(_ context.Context, e cloudevents.Event) error {
			forwarded = append(forwarded, e.Extensions()["pmorg"].(string))
			return nil
		},
	}

	for _, tc := range []struct {
		name, token, org string
		want             int
	}{
		{"no token", "", "acme", http.StatusUnauthorized},
		{"unknown token", "forged", "acme", http.StatusUnauthorized},
		{"not a publisher", "other", "acme", http.StatusForbidden},
		{"no org", "adapter", "", http.StatusBadRequest},
		{"accepted", "adapter", "acme", http.StatusAccepted},
	} {
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader("{}"))
		req.Header.Set("Ce-Specversion", "1.0")
		req.Header.Set("Ce-Id", "1")
		req.Header.Set("Ce-Type", "t")
		req.Header.Set("Ce-Source", "s")
		req.Header.Set("Content-Type", "application/json")
		if tc.org != "" {
			req.Header.Set("Ce-Pmorg", tc.org)
		}
		if tc.token != "" {
			req.Header.Set("Authorization", "Bearer "+tc.token)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		assert.Equal(t, tc.want, rec.Code, "%s: %s", tc.name, rec.Body)
	}
	assert.Equal(t, []string{"acme"}, forwarded)
}

// Once the key the ingress signs with is gone from the Secret, the guards
// don't accept it any more: the sender gets 503 and can try again, rather
// than the event being lost behind the broker.
func TestHandlerSigningKeyGone(t *testing.T) {
	dir := t.TempDir()
	key := strings.Repeat("a", signing.MinKeyLength)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "k1"), []byte(key), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "k2"), []byte(key), 0o600))
	ring, _, err := signing.NewKeyRing(dir)
	require.NoError(t, err)
	signer, err := signing.NewRingSigner(ring, "k1")
	require.NoError(t, err)
	var sigs []string
	h := &Handler{
		Auth:       fakeAuth{"adapter": "system:serviceaccount:contrib-eventing:openfga-adapter"},
		Publishers: []string{"system:serviceaccount:contrib-eventing:openfga-adapter"},
		Signer:     signer,
		Log:        testlogger.New().HideLogOutput().Logger,
		Forward: func(_ context.Context, e cloudevents.Event) error {
			sigs = append(sigs, e.Extensions()[signing.Extension].(string))
			return nil
		},
	}
	post := func() int {
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader("{}"))
		for k, v := range map[string]string{"Ce-Specversion": "1.0", "Ce-Id": "1", "Ce-Type": "t", "Ce-Source": "s", "Ce-Pmorg": "acme", "Content-Type": "application/json", "Authorization": "Bearer adapter"} {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Code
	}
	assert.Equal(t, http.StatusAccepted, post())
	require.NoError(t, os.Remove(filepath.Join(dir, "k1")))
	_, err = ring.Reload()
	require.NoError(t, err)
	assert.Equal(t, http.StatusServiceUnavailable, post())
	assert.Len(t, sigs, 1, "nothing went out unsigned or with the old key")
	assert.True(t, strings.HasPrefix(sigs[0], "k1."))
}

func TestHandlerBodyLimit(t *testing.T) {
	forwarded := 0
	h := &Handler{
		Auth:       fakeAuth{"adapter": "system:serviceaccount:contrib-eventing:openfga-adapter"},
		Publishers: []string{"system:serviceaccount:contrib-eventing:openfga-adapter"},
		Log:        testlogger.New().HideLogOutput().Logger,
		Forward:    func(context.Context, cloudevents.Event) error { forwarded++; return nil },
	}
	for _, tc := range []struct {
		name string
		size int
		want int
	}{
		{"at the limit", MaxEventBytes, http.StatusAccepted},
		{"one byte over", MaxEventBytes + 1, http.StatusRequestEntityTooLarge},
	} {
		body := `"` + strings.Repeat("x", tc.size-2) + `"`
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body))
		req.Header.Set("Ce-Specversion", "1.0")
		req.Header.Set("Ce-Id", "1")
		req.Header.Set("Ce-Type", "t")
		req.Header.Set("Ce-Source", "s")
		req.Header.Set("Ce-Pmorg", "acme")
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer adapter")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		assert.Equal(t, tc.want, rec.Code, "%s: %s", tc.name, rec.Body)
	}
	assert.Equal(t, 1, forwarded)
}
