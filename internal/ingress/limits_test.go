/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package ingress

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/platform-mesh/contrib-eventing/internal/signing"
	"go.platform-mesh.io/golang-commons/logger/testlogger"
)

func TestLimits(t *testing.T) {
	now := time.Unix(1000, 0)
	l := &Limits{PerOrg: Limit{Rate: 1, Burst: 2}, PerProvider: Limit{Rate: 1, Burst: 3}, Idle: time.Minute, now: func() time.Time { return now }}

	for range 2 {
		ok, _ := l.Allow("acme", "")
		require.True(t, ok)
	}
	ok, wait := l.Allow("acme", "")
	assert.False(t, ok, "acme used its burst")
	assert.Equal(t, time.Second, wait)
	ok, _ = l.Allow("globex", "p1")
	assert.True(t, ok, "other orgs are not affected")

	// The provider's bucket holds three, but globex's only two: the third
	// event is turned away and costs the provider nothing.
	ok, _ = l.Allow("globex", "p1")
	require.True(t, ok)
	ok, _ = l.Allow("globex", "p1")
	require.False(t, ok)
	ok, _ = l.Allow("initech", "p1")
	assert.True(t, ok, "the refused event didn't use the provider's third token")
	ok, _ = l.Allow("umbrella", "p1")
	assert.False(t, ok, "now the provider is at its limit, whatever the org")

	now = now.Add(time.Second)
	ok, _ = l.Allow("acme", "")
	assert.True(t, ok, "a token came back")

	now = now.Add(2 * time.Minute)
	l.Allow("acme", "")
	assert.Len(t, l.orgs, 1, "idle buckets are dropped")
	assert.Empty(t, l.providers)

	var none *Limits
	ok, _ = none.Allow("acme", "p1")
	assert.True(t, ok, "no limits")
	ok, _ = (&Limits{}).Allow("acme", "p1")
	assert.True(t, ok, "zero rates are no limit")
}

func adapterRequest(org, sig string) *http.Request {
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader("{}"))
	for k, v := range map[string]string{"Ce-Specversion": "1.0", "Ce-Id": "1", "Ce-Type": "t", "Ce-Source": "s", "Ce-Pmorg": org, "Content-Type": "application/json", "Authorization": "Bearer adapter"} {
		req.Header.Set(k, v)
	}
	if sig != "" {
		req.Header.Set("Ce-Pmsig", sig)
	}
	return req
}

func TestHandlerSignsAndLimits(t *testing.T) {
	keys := signing.Keys{"k1": []byte(strings.Repeat("k", 32))}
	signer, err := signing.NewSigner(keys, "k1")
	require.NoError(t, err)
	var forwarded []cloudevents.Event
	h := &Handler{
		Auth:       fakeAuth{"adapter": "system:serviceaccount:contrib-eventing:openfga-adapter"},
		Publishers: []string{"system:serviceaccount:contrib-eventing:openfga-adapter"},
		Signer:     signer,
		Limits:     &Limits{PerOrg: Limit{Rate: 0.001, Burst: 1}},
		Log:        testlogger.New().HideLogOutput().Logger,
		Forward:    func(_ context.Context, e cloudevents.Event) error { forwarded = append(forwarded, e); return nil },
	}

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, adapterRequest("acme", "k1.forged"))
	require.Equal(t, http.StatusAccepted, rec.Code)
	require.Len(t, forwarded, 1)
	e := forwarded[0]
	sig, _ := e.Extensions()[signing.Extension].(string)
	require.NoError(t, keys.Verify(sig, signing.LabelsOf(&e)), "signed by the ingress, not the publisher")

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, adapterRequest("acme", ""))
	assert.Equal(t, http.StatusTooManyRequests, rec.Code)
	assert.NotEmpty(t, rec.Header().Get("Retry-After"))
	assert.Len(t, forwarded, 1)

	// Without a signer, a publisher's signature doesn't get through either.
	h.Signer, h.Limits = nil, nil
	h.ServeHTTP(httptest.NewRecorder(), adapterRequest("acme", "k1.forged"))
	require.Len(t, forwarded, 2)
	assert.NotContains(t, forwarded[1].Extensions(), signing.Extension)
}
