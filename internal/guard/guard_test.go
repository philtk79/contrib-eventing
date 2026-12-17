/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package guard

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/platform-mesh/contrib-eventing/api/v1alpha1"
	"github.com/platform-mesh/contrib-eventing/internal/allowlist"
	"github.com/platform-mesh/contrib-eventing/internal/contract"
	"github.com/platform-mesh/contrib-eventing/internal/signing"
	"go.platform-mesh.io/golang-commons/logger/testlogger"
)

var keys = signing.Keys{"k1": []byte(strings.Repeat("k", 32))}

type fakeRules struct {
	rules  map[string]Rule
	synced bool
}

func (f fakeRules) Get(name string) (Rule, bool) { r, ok := f.rules[name]; return r, ok }
func (f fakeRules) HasSynced() bool              { return f.synced }

// sink records what it gets.
type sink struct {
	mu       sync.Mutex
	headers  []http.Header
	bodies   []string
	status   int
	requests int
}

func (s *sink) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b, _ := io.ReadAll(r.Body)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests++
	s.headers = append(s.headers, r.Header.Clone())
	s.bodies = append(s.bodies, string(b))
	w.WriteHeader(s.status)
}

type env struct {
	h          *Handler
	sink, dead *sink
}

func newEnv(t *testing.T, sub *v1alpha1.Subscription) *env {
	t.Helper()
	e := &env{sink: &sink{status: http.StatusOK}, dead: &sink{status: http.StatusOK}}
	sinkSrv := httptest.NewServer(e.sink)
	deadSrv := httptest.NewServer(e.dead)
	t.Cleanup(sinkSrv.Close)
	t.Cleanup(deadSrv.Close)
	sub.Spec.Sink.URI = sinkSrv.URL + "/in"
	sub.Spec.Delivery = &v1alpha1.Delivery{DeadLetterSink: &v1alpha1.Sink{URI: deadSrv.URL}}
	e.h = &Handler{
		Keys:           keys,
		Rules:          fakeRules{synced: true, rules: map[string]Rule{"sub-1": RuleOf(sub)}},
		Sinks:          allowlist.List{Platform: []string{"127.0.0.1"}},
		AllowPlainHTTP: true,
		Client:         http.DefaultClient,
		Log:            testlogger.New().HideLogOutput().Logger,
	}
	return e
}

func subscription(orgs ...string) *v1alpha1.Subscription {
	return &v1alpha1.Subscription{Spec: v1alpha1.SubscriptionSpec{Filter: v1alpha1.Filter{Types: []string{"io.example.ping"}, Orgs: orgs}}}
}

// signed is an event the ingress signed.
func signed(id, org string) *cloudevents.Event {
	e := cloudevents.NewEvent()
	e.SetID(id)
	e.SetType("io.example.ping")
	e.SetSource("platform-mesh.io/providers/p1/sample")
	e.SetExtension(contract.OrgExtension, org)
	_ = e.SetData(cloudevents.ApplicationJSON, map[string]string{"hello": "world"})
	s, _ := signing.NewSigner(keys, "k1")
	_ = s.Sign(&e)
	return &e
}

// post sends e to the guard the way Knative's broker filter does, in binary
// mode, or in structured mode.
func (e *env) post(t *testing.T, path string, ev *cloudevents.Event, structured bool) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, path, nil)
	if structured {
		b, err := json.Marshal(ev)
		require.NoError(t, err)
		req = httptest.NewRequest(http.MethodPost, path, bytes.NewReader(b))
		req.Header.Set("Content-Type", "application/cloudevents+json")
	} else {
		req.Header.Set("Ce-Specversion", "1.0")
		req.Header.Set("Ce-Id", ev.ID())
		req.Header.Set("Ce-Type", ev.Type())
		req.Header.Set("Ce-Source", ev.Source())
		for k, v := range ev.Extensions() {
			req.Header.Set("Ce-"+k, v.(string))
		}
		req.Header.Set("Content-Type", "application/json")
		req = req.WithContext(req.Context())
		req.Body = io.NopCloser(bytes.NewReader(ev.Data()))
	}
	rec := httptest.NewRecorder()
	e.h.ServeHTTP(rec, req)
	return rec
}

func TestGuardForwards(t *testing.T) {
	for _, structured := range []bool{false, true} {
		e := newEnv(t, subscription("acme"))
		rec := e.post(t, "/s/sub-1", signed("1", "acme"), structured)
		require.Equal(t, http.StatusOK, rec.Code, "the sink's status goes back")
		require.Equal(t, 1, e.sink.requests)
		got := e.sink.bodies[0] + strings.Join(e.sink.headers[0].Values("Ce-Pmsig"), "")
		assert.NotContains(t, got, "k1.", "the signature never reaches the sink (structured %v)", structured)
		if !structured {
			assert.Equal(t, "acme", e.sink.headers[0].Get("Ce-Pmorg"))
			assert.JSONEq(t, `{"hello":"world"}`, e.sink.bodies[0])
		} else {
			assert.Contains(t, e.sink.bodies[0], `"pmorg":"acme"`)
		}
	}
}

func TestGuardSinkStatus(t *testing.T) {
	e := newEnv(t, subscription())
	e.sink.status = http.StatusServiceUnavailable
	before := testutil.ToFloat64(sinkErrors)
	rec := e.post(t, "/s/sub-1", signed("1", "acme"), false)
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code, "so Knative retries")
	assert.InDelta(t, before+1, testutil.ToFloat64(sinkErrors), 0)

	rec = e.post(t, "/d/sub-1", signed("1", "acme"), false)
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, 1, e.dead.requests, "the dead letter sink is checked and reached through the guard too")

	e.h.Client = &http.Client{Transport: failing{}}
	rec = e.post(t, "/s/sub-1", signed("1", "acme"), false)
	assert.Equal(t, http.StatusBadGateway, rec.Code)
}

// The dead letter sink sees the Subscription's sink as the failed destination,
// not the guard Knative delivered to.
func TestGuardDeadLetterNamesTheSink(t *testing.T) {
	for _, structured := range []bool{false, true} {
		e := newEnv(t, subscription())
		ev := signed("1", "acme")
		ev.SetExtension(errorDestExtension, "http://guard/s/sub-1")
		rec := e.post(t, "/d/sub-1", ev, structured)
		require.Equal(t, http.StatusOK, rec.Code)
		sink := e.h.Rules.(fakeRules).rules["sub-1"].Sink
		got := e.dead.headers[0].Get(errorDestHeader) + e.dead.bodies[0]
		assert.Contains(t, got, sink, "structured %v", structured)
		assert.NotContains(t, got, "http://guard", "structured %v", structured)
	}
}

// A sink can't send events on to a host off the allowlist.
func TestGuardDoesNotFollowRedirects(t *testing.T) {
	elsewhere := &sink{status: http.StatusOK}
	srv := httptest.NewServer(elsewhere)
	t.Cleanup(srv.Close)
	e := newEnv(t, subscription())
	e.h.Client = NewClient(time.Second)
	redirect := httptest.NewServer(http.RedirectHandler(srv.URL, http.StatusPermanentRedirect))
	t.Cleanup(redirect.Close)
	e.h.Rules.(fakeRules).rules["sub-1"] = Rule{Types: map[string]bool{"io.example.ping": true}, Sink: redirect.URL}
	rec := e.post(t, "/s/sub-1", signed("1", "acme"), false)
	assert.Equal(t, http.StatusPermanentRedirect, rec.Code, "the redirect goes back to Knative")
	assert.Zero(t, elsewhere.requests)
}

type failing struct{}

func (failing) RoundTrip(*http.Request) (*http.Response, error) { return nil, io.ErrUnexpectedEOF }

func TestGuardDrops(t *testing.T) {
	forged := signed("1", "acme")
	forged.SetExtension(contract.OrgExtension, "globex") // signed for acme
	unsigned := signed("1", "acme")
	unsigned.SetExtension(signing.Extension, nil)
	otherType := signed("1", "acme")
	otherType.SetType("io.example.pong")
	s, _ := signing.NewSigner(keys, "k1")
	_ = s.Sign(otherType)
	noOrg := signed("1", "")

	for _, tc := range []struct {
		name   string
		sub    *v1alpha1.Subscription
		sinks  []string
		path   string
		event  *cloudevents.Event
		reason string
	}{
		{"another org's event, a Trigger with a wrong filter", subscription("acme"), nil, "/s/sub-1", signed("1", "globex"), DropOrg},
		{"a label changed after signing", subscription(), nil, "/s/sub-1", forged, DropSignature},
		{"no signature", subscription(), nil, "/s/sub-1", unsigned, DropSignature},
		{"a signature that isn't one", subscription(), nil, "/s/sub-1", withSig(signed("1", "acme"), "nodot"), DropSignature},
		{"a type the Subscription doesn't want", subscription(), nil, "/s/sub-1", otherType, DropType},
		{"no org", subscription(), nil, "/s/sub-1", noOrg, DropMalformed},
		{"a sink host not allowed for the org", subscription(), []string{"sink.example"}, "/s/sub-1", signed("1", "acme"), DropSink},
	} {
		e := newEnv(t, tc.sub)
		if tc.sinks != nil {
			e.h.Sinks = allowlist.List{Platform: tc.sinks}
		}
		before := testutil.ToFloat64(dropped.WithLabelValues(tc.reason))
		rec := e.post(t, tc.path, tc.event, false)
		assert.Equal(t, http.StatusAccepted, rec.Code, tc.name)
		assert.Zero(t, e.sink.requests, tc.name)
		assert.InDelta(t, before+1, testutil.ToFloat64(dropped.WithLabelValues(tc.reason)), 0, tc.name)
	}

	// Sources pin the senders.
	sub := subscription()
	sub.Spec.Filter.Sources = []string{"platform-mesh.io/providers/p2/other"}
	e := newEnv(t, sub)
	assert.Equal(t, http.StatusAccepted, e.post(t, "/s/sub-1", signed("1", "acme"), false).Code)
	assert.Zero(t, e.sink.requests)

	// A host allowed for acme only takes acme's events only.
	e = newEnv(t, subscription())
	e.h.Sinks = allowlist.List{Orgs: []allowlist.OrgHosts{{Host: "127.0.0.1", Orgs: []string{"acme"}}}}
	assert.Equal(t, http.StatusOK, e.post(t, "/s/sub-1", signed("1", "acme"), false).Code)
	assert.Equal(t, http.StatusAccepted, e.post(t, "/s/sub-1", signed("2", "globex"), false).Code)
	assert.Equal(t, 1, e.sink.requests)

	// Plain http only if the operator allowed it.
	e = newEnv(t, subscription())
	e.h.AllowPlainHTTP = false
	assert.Equal(t, http.StatusAccepted, e.post(t, "/s/sub-1", signed("1", "acme"), false).Code)
	assert.Zero(t, e.sink.requests)
}

func withSig(e *cloudevents.Event, sig string) *cloudevents.Event {
	e.SetExtension(signing.Extension, sig)
	return e
}

// A key the guard hasn't read yet is retried, not dropped: during a rotation
// the ingress may sign with the new key first. Once the guard has the key, the
// event goes through.
func TestGuardUnknownKeyIsRetried(t *testing.T) {
	dir := t.TempDir()
	k1 := strings.Repeat("a", signing.MinKeyLength)
	k2 := strings.Repeat("b", signing.MinKeyLength)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "k1"), []byte(k1), 0o600))
	ring, _, err := signing.NewKeyRing(dir)
	require.NoError(t, err)

	e := newEnv(t, subscription())
	e.h.Keys = ring
	s, err := signing.NewSigner(signing.Keys{"k2": []byte(k2)}, "k2")
	require.NoError(t, err)
	ev := signed("1", "acme")
	_ = s.Sign(ev)

	before := testutil.ToFloat64(unknownKeys)
	droppedBefore := testutil.ToFloat64(dropped.WithLabelValues(DropSignature))
	rec := e.post(t, "/s/sub-1", ev, false)
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code, "so Knative retries")
	assert.InDelta(t, before+1, testutil.ToFloat64(unknownKeys), 0)
	assert.InDelta(t, droppedBefore, testutil.ToFloat64(dropped.WithLabelValues(DropSignature)), 0, "not a drop")
	assert.Zero(t, e.sink.requests)

	require.NoError(t, os.WriteFile(filepath.Join(dir, "k2"), []byte(k2), 0o600))
	changed, err := ring.Reload()
	require.NoError(t, err)
	assert.True(t, changed)
	assert.Equal(t, http.StatusOK, e.post(t, "/s/sub-1", ev, false).Code)
	assert.Equal(t, 1, e.sink.requests)
}

// Knative puts the body of a failed answer into the dead letter's
// knativeerrordata, so the start of it goes back. A 2xx body doesn't.
func TestGuardPassesTheSinkError(t *testing.T) {
	body := `{"error":"order 42 unknown"}` + strings.Repeat(" ", 2*maxErrorBody)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	e := newEnv(t, subscription())
	e.h.Rules.(fakeRules).rules["sub-1"] = Rule{Types: map[string]bool{"io.example.ping": true}, Sink: srv.URL}
	rec := e.post(t, "/s/sub-1", signed("1", "acme"), false)
	assert.Equal(t, http.StatusInternalServerError, rec.Code)
	assert.Equal(t, "application/json", rec.Header().Get("Content-Type"))
	assert.True(t, strings.HasPrefix(rec.Body.String(), `{"error":"order 42 unknown"}`))
	assert.Len(t, rec.Body.String(), maxErrorBody)

	reply := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "a reply")
	}))
	t.Cleanup(reply.Close)
	e.h.Rules.(fakeRules).rules["sub-1"] = Rule{Types: map[string]bool{"io.example.ping": true}, Sink: reply.URL}
	rec = e.post(t, "/s/sub-1", signed("2", "acme"), false)
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Empty(t, rec.Body.String(), "no reply reaches Knative")
}

// Two features together: a dead letter signed with a key the guard doesn't
// have yet is retried too, and a failing dead letter sink's answer goes back.
func TestGuardDeadLetterRoute(t *testing.T) {
	e := newEnv(t, subscription())
	ev := withSig(signed("1", "acme"), "k9.abc")
	rec := e.post(t, "/d/sub-1", ev, false)
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
	assert.Zero(t, e.dead.requests)

	e.dead.status = http.StatusBadGateway
	rec = e.post(t, "/d/sub-1", signed("2", "acme"), false)
	assert.Equal(t, http.StatusBadGateway, rec.Code)
	assert.Equal(t, 1, e.dead.requests)
}

// A failing sink answers with what looks like a reply event: only the status,
// its Content-Type and the start of the body go back, never its ce- headers.
// A redirect is no success either.
func TestGuardHostileSinkAnswer(t *testing.T) {
	status := http.StatusInternalServerError
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/cloudevents+json")
		w.Header().Set("Ce-Id", "reply")
		w.Header().Set("Ce-Type", "io.example.reply")
		w.Header().Set("Location", "https://elsewhere.example")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, `{"specversion":"1.0","id":"reply"}`)
	}))
	t.Cleanup(srv.Close)
	e := newEnv(t, subscription())
	e.h.Client = NewClient(5 * time.Second)
	e.h.Rules.(fakeRules).rules["sub-1"] = Rule{Types: map[string]bool{"io.example.ping": true}, Sink: srv.URL}
	for _, s := range []int{http.StatusInternalServerError, http.StatusFound} {
		status = s
		rec := e.post(t, "/s/sub-1", signed("1", "acme"), false)
		assert.Equal(t, s, rec.Code)
		assert.Empty(t, rec.Header().Get("Ce-Id"))
		assert.Empty(t, rec.Header().Get("Ce-Type"))
		assert.Empty(t, rec.Header().Get("Location"))
	}
}

// A sink that sends its error status and then hangs in the body is given up
// on by the client's timeout, and counts as not reached.
func TestGuardSinkHangsInTheBody(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, "partial")
		w.(http.Flusher).Flush()
		<-release
	}))
	t.Cleanup(func() { close(release); srv.Close() })
	e := newEnv(t, subscription())
	e.h.Client = NewClient(200 * time.Millisecond)
	e.h.Rules.(fakeRules).rules["sub-1"] = Rule{Types: map[string]bool{"io.example.ping": true}, Sink: srv.URL}
	start := time.Now()
	rec := e.post(t, "/s/sub-1", signed("1", "acme"), false)
	assert.Less(t, time.Since(start), 5*time.Second)
	assert.Equal(t, http.StatusInternalServerError, rec.Code, "the status came, and Knative retries it")
}

func TestKeyIDIsCapped(t *testing.T) {
	assert.Equal(t, "k1", keyID("k1.abc"))
	long := keyID(strings.Repeat("x", 1<<20) + ".abc")
	assert.LessOrEqual(t, len(long), maxLoggedKeyID+len("…"))
}

func TestKeysLoaded(t *testing.T) {
	KeysLoaded([]string{"k1", "k2"})
	assert.InDelta(t, 1, testutil.ToFloat64(signingKeys.WithLabelValues("k2")), 0)
	KeysLoaded([]string{"k2"})
	assert.Equal(t, 1, testutil.CollectAndCount(signingKeys), "k1 is gone")
	before := testutil.ToFloat64(keyErrors)
	KeysBroken()
	assert.InDelta(t, before+1, testutil.ToFloat64(keyErrors), 0)
}

func TestGuardNotReady(t *testing.T) {
	e := newEnv(t, subscription())
	rec := e.post(t, "/s/unknown", signed("1", "acme"), false)
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code, "a Subscription the guard hasn't seen yet")
	e.h.Rules = fakeRules{}
	rec = e.post(t, "/s/sub-1", signed("1", "acme"), false)
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code, "not synced")
	assert.Zero(t, e.sink.requests)

	rec = httptest.NewRecorder()
	e.h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/s/sub-1", nil))
	assert.Equal(t, http.StatusMethodNotAllowed, rec.Code)
	rec = httptest.NewRecorder()
	e.h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/other", nil))
	assert.Equal(t, http.StatusNotFound, rec.Code)

	e = newEnv(t, subscription())
	rec = httptest.NewRecorder()
	e.h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/s/sub-1", strings.NewReader("not an event")))
	assert.Equal(t, http.StatusAccepted, rec.Code, "dropped as malformed")
}
