/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package sampleprovider

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/platform-mesh/contrib-eventing/internal/publish"
)

func TestObjects(t *testing.T) {
	s := &Setup{EventingPath: "root:eventing", ServiceAccount: "ns/sample-provider"}
	export, binding, pub := s.Objects()

	assert.Equal(t, ExportName, export.GetName())
	path, _, _ := unstructuredString(binding.Object, "spec", "reference", "export", "path")
	assert.Equal(t, "root:eventing", path)
	assert.Equal(t, providersExport, binding.GetName())
	assert.Equal(t, PublisherName, pub.GetName())
	assert.Equal(t, "providers.eventing.platform-mesh.io/v1alpha1", pub.GetAPIVersion())
}

func unstructuredString(o map[string]any, fields ...string) (string, bool, error) {
	var cur any = o
	for _, f := range fields {
		m, ok := cur.(map[string]any)
		if !ok {
			return "", false, nil
		}
		cur = m[f]
	}
	s, ok := cur.(string)
	return s, ok, nil
}

func TestRetryReportsLastError(t *testing.T) {
	s := &Setup{Poll: time.Millisecond}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	err := s.retry(ctx, "thing", func(context.Context) error { return errors.New("not yet") })
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not yet")

	calls := 0
	require.NoError(t, s.retry(context.Background(), "thing", func(context.Context) error {
		calls++
		if calls < 3 {
			return errors.New("not yet")
		}
		return nil
	}))
}

func TestHandler(t *testing.T) {
	var got struct{ typ, source, org, auth, account string }
	status := http.StatusAccepted
	ingress := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got.typ, got.source = r.Header.Get("Ce-Type"), r.Header.Get("Ce-Source")
		got.org, got.auth = r.Header.Get("Ce-Pmorg"), r.Header.Get("Authorization")
		got.account = r.Header.Get("Ce-Pmaccount")
		w.WriteHeader(status)
		if status != http.StatusAccepted {
			_, _ = w.Write([]byte("nope"))
		}
	}))
	defer ingress.Close()

	ready := true
	var urlErr error
	h := &Handler{
		URL:       func(context.Context) (string, error) { return ingress.URL, urlErr },
		Publisher: &publish.Publisher{Client: ingress.Client()},
		Ready:     func() bool { return ready },
	}
	do := func(method, target string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(method, target, nil))
		return rec
	}

	assert.Equal(t, http.StatusOK, do(http.MethodGet, "/healthz").Code)
	assert.Equal(t, http.StatusNotFound, do(http.MethodPost, "/other").Code)
	assert.Equal(t, http.StatusMethodNotAllowed, do(http.MethodGet, "/emit?org=a").Code)
	assert.Equal(t, http.StatusBadRequest, do(http.MethodPost, "/emit").Code)

	rec := do(http.MethodPost, "/emit?org=acme")
	assert.Equal(t, http.StatusAccepted, rec.Code)
	assert.Equal(t, EventType, got.typ)
	assert.Equal(t, "acme", got.org)

	assert.Empty(t, got.account)
	do(http.MethodPost, "/emit?org=acme&account=c1/team")
	assert.Equal(t, "c1/team", got.account)

	do(http.MethodPost, "/emit?org=acme&type=io.example.other&source=forged")
	assert.Equal(t, "io.example.other", got.typ)
	assert.Equal(t, "forged", got.source)

	status = http.StatusForbidden
	rec = do(http.MethodPost, "/emit?org=acme")
	assert.Equal(t, http.StatusForbidden, rec.Code, "the ingress's answer is relayed")
	assert.Contains(t, rec.Body.String(), "nope")

	urlErr = ErrNotReady
	assert.Equal(t, http.StatusServiceUnavailable, do(http.MethodPost, "/emit?org=acme").Code)
	ready = false
	assert.Equal(t, http.StatusServiceUnavailable, do(http.MethodPost, "/emit?org=acme").Code)
}

func TestCachedURL(t *testing.T) {
	calls := 0
	fail := false
	get := CachedURL(func(context.Context) (string, error) {
		calls++
		if fail {
			return "", errors.New("down")
		}
		return "http://x", nil
	}, time.Hour)
	for range 3 {
		u, err := get(context.Background())
		require.NoError(t, err)
		assert.Equal(t, "http://x", u)
	}
	assert.Equal(t, 1, calls)

	expired := CachedURL(func(context.Context) (string, error) { calls++; return "http://y", nil }, -time.Second)
	_, _ = expired(context.Background())
	_, _ = expired(context.Background())
	assert.Equal(t, 3, calls)

	fail = true
	failing := CachedURL(func(context.Context) (string, error) { return "", errors.New("down") }, time.Hour)
	_, err := failing(context.Background())
	assert.Error(t, err)
}
