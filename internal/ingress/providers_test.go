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

	"github.com/platform-mesh/contrib-eventing/internal/declarations"
	"go.platform-mesh.io/golang-commons/logger/testlogger"
)

type fakeDeclarations struct {
	byName map[string]declarations.Declaration
	synced bool
}

func (f *fakeDeclarations) Get(cluster, name string) (declarations.Declaration, bool) {
	d, ok := f.byName[cluster+"/"+name]
	return d, ok
}
func (f *fakeDeclarations) HasSynced() bool { return f.synced }

type fakeClaims struct {
	owners map[string]string
	synced bool
}

func (f *fakeClaims) Owner(typ string) (string, bool) { o, ok := f.owners[typ]; return o, ok }
func (f *fakeClaims) HasSynced() bool                 { return f.synced }

type fakeBindings struct {
	providers map[string]bool
	allowed   map[string]bool // provider cluster/export/org[/account]
	synced    bool
}

func (f *fakeBindings) IsProvider(cluster string) bool { return f.providers[cluster] }

func (f *fakeBindings) Allowed(cluster, export, org, account string) bool {
	key := cluster + "/" + export + "/" + org
	if account != "" {
		key += "/" + account
	}
	return f.allowed[key]
}
func (f *fakeBindings) HasSynced() bool { return f.synced }

const (
	adapterSA  = "system:serviceaccount:platform-mesh-system:openfga-adapter"
	providerSA = "system:serviceaccount:providers:sample"
	otherSA    = "system:serviceaccount:providers:other"
)

type providerFixture struct {
	h         *Handler
	decls     *fakeDeclarations
	claims    *fakeClaims
	bindings  *fakeBindings
	forwarded []cloudevents.Event
}

func newProviderFixture() *providerFixture {
	f := &providerFixture{
		decls: &fakeDeclarations{synced: true, byName: map[string]declarations.Declaration{
			"prov1/pub": {Ready: true, ServiceAccounts: []string{"providers/sample"}, APIExport: "sample.example.io", Types: []string{"io.example.ping", "io.example.pong"}},
			// The same ServiceAccount in another provider's declaration.
			"prov2/pub": {Ready: true, ServiceAccounts: []string{"providers/sample", "providers/other"}, APIExport: "other.example.io", Types: []string{"io.other.ping"}},
			"prov3/pub": {Ready: false, ServiceAccounts: []string{"providers/sample"}, APIExport: "sample.example.io", Types: []string{"io.example.ping"}},
		}},
		claims: &fakeClaims{synced: true, owners: map[string]string{
			"io.example.ping": "prov1", "io.example.pong": "prov1", "io.other.ping": "prov2",
		}},
		bindings: &fakeBindings{synced: true, providers: map[string]bool{"prov1": true, "prov2": true, "prov3": true}, allowed: map[string]bool{
			"prov1/sample.example.io/acme":  true,
			"prov2/other.example.io/globex": true,
			"prov3/sample.example.io/acme":  true,
			// An account of globex that bound the export, not the org.
			"prov1/sample.example.io/globex/c1/team": true,
			// Acme covers its accounts.
			"prov1/sample.example.io/acme/c1/other": true,
		}},
	}
	f.h = &Handler{
		Auth:       fakeAuth{"adapter": adapterSA, "sample": providerSA, "other": otherSA, "stranger": "system:serviceaccount:default:x", "human": "alice"},
		Publishers: []string{adapterSA},
		Providers:  &Providers{Declarations: f.decls, Claims: f.claims, Bindings: f.bindings},
		Log:        testlogger.New().HideLogOutput().Logger,
		Forward: func(_ context.Context, e cloudevents.Event) error {
			f.forwarded = append(f.forwarded, e)
			return nil
		},
	}
	return f
}

type send struct {
	path, token, typ, org, account, source string
}

func (f *providerFixture) do(t *testing.T, s send) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, s.path, strings.NewReader("{}"))
	req.Header.Set("Ce-Specversion", "1.0")
	req.Header.Set("Ce-Id", "1")
	req.Header.Set("Ce-Type", s.typ)
	req.Header.Set("Ce-Source", cmpOr(s.source, "forged"))
	req.Header.Set("Content-Type", "application/json")
	if s.org != "" {
		req.Header.Set("Ce-Pmorg", s.org)
	}
	if s.account != "" {
		req.Header.Set("Ce-Pmaccount", s.account)
	}
	if s.token != "" {
		req.Header.Set("Authorization", "Bearer "+s.token)
	}
	rec := httptest.NewRecorder()
	f.h.ServeHTTP(rec, req)
	return rec
}

func cmpOr(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

func TestProviderPath(t *testing.T) {
	for _, tc := range []struct {
		name string
		s    send
		want int
	}{
		{"accepted", send{"/providers/prov1/pub", "sample", "io.example.ping", "acme", "", ""}, http.StatusAccepted},
		{"second declared type", send{"/providers/prov1/pub", "sample", "io.example.pong", "acme", "", ""}, http.StatusAccepted},
		{"no token", send{"/providers/prov1/pub", "", "io.example.ping", "acme", "", ""}, http.StatusUnauthorized},
		{"forged token", send{"/providers/prov1/pub", "forged", "io.example.ping", "acme", "", ""}, http.StatusUnauthorized},
		{"unknown declaration", send{"/providers/prov1/nope", "sample", "io.example.ping", "acme", "", ""}, http.StatusForbidden},
		{"unknown workspace", send{"/providers/nope/pub", "sample", "io.example.ping", "acme", "", ""}, http.StatusForbidden},
		{"declaration not ready", send{"/providers/prov3/pub", "sample", "io.example.ping", "acme", "", ""}, http.StatusForbidden},
		{"sender not listed", send{"/providers/prov1/pub", "other", "io.example.ping", "acme", "", ""}, http.StatusForbidden},
		{"platform adapter", send{"/providers/prov1/pub", "adapter", "io.example.ping", "acme", "", ""}, http.StatusForbidden},
		{"not a service account", send{"/providers/prov1/pub", "human", "io.example.ping", "acme", "", ""}, http.StatusForbidden},
		{"undeclared type", send{"/providers/prov1/pub", "sample", "io.example.other", "acme", "", ""}, http.StatusForbidden},
		{"type of another declaration", send{"/providers/prov1/pub", "sample", "io.other.ping", "acme", "", ""}, http.StatusForbidden},
		{"platform type", send{"/providers/prov1/pub", "sample", "io.platform-mesh.iam.user.created.v1alpha1", "acme", "", ""}, http.StatusForbidden},
		{"no org", send{"/providers/prov1/pub", "sample", "io.example.ping", "", "", ""}, http.StatusBadRequest},
		{"org without binding", send{"/providers/prov1/pub", "sample", "io.example.ping", "globex", "", ""}, http.StatusForbidden},
		{"org of another provider", send{"/providers/prov1/pub", "sample", "io.example.ping", "globex", "", ""}, http.StatusForbidden},
		{"account of an org that bound", send{"/providers/prov1/pub", "sample", "io.example.ping", "acme", "c1/other", ""}, http.StatusAccepted},
		{"account that bound itself", send{"/providers/prov1/pub", "sample", "io.example.ping", "globex", "c1/team", ""}, http.StatusAccepted},
		{"unknown account", send{"/providers/prov1/pub", "sample", "io.example.ping", "acme", "c1/nobody", ""}, http.StatusForbidden},
		{"account of another org", send{"/providers/prov1/pub", "sample", "io.example.ping", "acme", "c1/team", ""}, http.StatusForbidden},
		{"no name", send{"/providers/prov1", "sample", "io.example.ping", "acme", "", ""}, http.StatusNotFound},
		{"extra path", send{"/providers/prov1/pub/more", "sample", "io.example.ping", "acme", "", ""}, http.StatusNotFound},
	} {
		f := newProviderFixture()
		rec := f.do(t, tc.s)
		assert.Equal(t, tc.want, rec.Code, "%s: %s", tc.name, rec.Body)
		if tc.want != http.StatusAccepted {
			assert.Empty(t, f.forwarded, tc.name)
		}
	}
}

func TestProviderSetsSource(t *testing.T) {
	f := newProviderFixture()
	rec := f.do(t, send{"/providers/prov1/pub", "sample", "io.example.ping", "acme", "", "platform-mesh.io/orgs/globex/iam"})
	require.Equal(t, http.StatusAccepted, rec.Code, rec.Body)
	require.Len(t, f.forwarded, 1)
	assert.Equal(t, "platform-mesh.io/providers/prov1/sample.example.io", f.forwarded[0].Source())
	assert.Equal(t, "acme", f.forwarded[0].Extensions()["pmorg"])
}

func TestProviderServiceAccountInDeniedNamespace(t *testing.T) {
	f := newProviderFixture()
	f.h.Auth.(fakeAuth)["shared"] = "system:serviceaccount:platform-mesh-system:sample"
	d := f.decls.byName["prov1/pub"]
	d.ServiceAccounts = append(d.ServiceAccounts, "platform-mesh-system/sample")
	f.decls.byName["prov1/pub"] = d

	ok := send{"/providers/prov1/pub", "shared", "io.example.ping", "acme", "", ""}
	assert.Equal(t, http.StatusAccepted, f.do(t, ok).Code, "listed, no denylist")

	f.h.Providers.DeniedNamespaces = []string{"platform-mesh-system"}
	assert.Equal(t, http.StatusForbidden, f.do(t, ok).Code, "even if the declaration says Ready")
	assert.Equal(t, http.StatusAccepted, f.do(t, send{"/providers/prov1/pub", "sample", "io.example.ping", "acme", "", ""}).Code)
}

func TestProviderTypeOfAnotherProvider(t *testing.T) {
	f := newProviderFixture()
	// prov4 declares prov1's type later, and even says it is Ready.
	f.decls.byName["prov4/pub"] = declarations.Declaration{
		Ready: true, ServiceAccounts: []string{"providers/other"}, APIExport: "copy.example.io",
		Types: []string{"io.example.ping", "io.copy.own"}, Created: time.Unix(100, 0),
	}
	f.bindings.allowed["prov4/copy.example.io/acme"] = true
	f.bindings.providers["prov4"] = true
	f.claims.owners["io.copy.own"] = "prov4"

	assert.Equal(t, http.StatusForbidden, f.do(t, send{"/providers/prov4/pub", "other", "io.example.ping", "acme", "", ""}).Code)
	assert.Equal(t, http.StatusAccepted, f.do(t, send{"/providers/prov4/pub", "other", "io.copy.own", "acme", "", ""}).Code, "its own type")
	assert.Equal(t, http.StatusAccepted, f.do(t, send{"/providers/prov1/pub", "sample", "io.example.ping", "acme", "", ""}).Code, "the owner keeps it")
	require.Len(t, f.forwarded, 2)
}

func TestProviderTypeWithoutOwner(t *testing.T) {
	f := newProviderFixture()
	f.claims.owners["io.example.ping"] = ""
	rec := f.do(t, send{"/providers/prov1/pub", "sample", "io.example.ping", "acme", "", ""})
	assert.Equal(t, http.StatusForbidden, rec.Code)
	assert.Contains(t, rec.Body.String(), "has no owner")
	assert.Empty(t, f.forwarded)
}

func TestProviderSameServiceAccountInTwoDeclarations(t *testing.T) {
	f := newProviderFixture()
	// The sample provider also appears in prov2's declaration. That lets it
	// send as prov2, but for prov2's orgs and types only.
	assert.Equal(t, http.StatusAccepted, f.do(t, send{"/providers/prov2/pub", "sample", "io.other.ping", "globex", "", ""}).Code)
	assert.Equal(t, http.StatusForbidden, f.do(t, send{"/providers/prov2/pub", "sample", "io.other.ping", "acme", "", ""}).Code)
	// And prov1 keeps working, with its own source.
	assert.Equal(t, http.StatusAccepted, f.do(t, send{"/providers/prov1/pub", "sample", "io.example.ping", "acme", "", ""}).Code)
	require.Len(t, f.forwarded, 2)
	assert.Equal(t, "platform-mesh.io/providers/prov2/other.example.io", f.forwarded[0].Source())
	assert.Equal(t, "platform-mesh.io/providers/prov1/sample.example.io", f.forwarded[1].Source())
}

// A workspace that stopped being a provider's can still write Ready=True into
// its EventPublisher's status; the ingress doesn't take its word for it.
func TestProviderNoLongerAProvider(t *testing.T) {
	f := newProviderFixture()
	ok := send{path: "/providers/prov1/pub", token: "sample", typ: "io.example.ping", org: "acme"}
	require.Equal(t, http.StatusAccepted, f.do(t, ok).Code)

	delete(f.bindings.providers, "prov1")
	assert.Equal(t, http.StatusForbidden, f.do(t, ok).Code)
	assert.Len(t, f.forwarded, 1)
}

// A type nobody has claimed yet, as the ingress sees it: 503, so the provider
// retries once the claim is there.
func TestProviderTypeNotClaimedYet(t *testing.T) {
	f := newProviderFixture()
	delete(f.claims.owners, "io.example.pong")
	rec := f.do(t, send{path: "/providers/prov1/pub", token: "sample", typ: "io.example.pong", org: "acme"})
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
	assert.Empty(t, f.forwarded)
}

func TestProviderNotSynced(t *testing.T) {
	for name, set := range map[string]func(f *providerFixture){
		"declarations": func(f *providerFixture) { f.decls.synced = false },
		"bindings":     func(f *providerFixture) { f.bindings.synced = false },
	} {
		f := newProviderFixture()
		set(f)
		assert.Equal(t, http.StatusServiceUnavailable, f.do(t, send{"/providers/prov1/pub", "sample", "io.example.ping", "acme", "", ""}).Code, name)
		assert.Empty(t, f.forwarded)
	}
}

func TestAdaptersUnchanged(t *testing.T) {
	f := newProviderFixture()
	// The adapter posts to / as before and may label any org.
	assert.Equal(t, http.StatusAccepted, f.do(t, send{"/", "adapter", "io.platform-mesh.iam.user.created.v1alpha1", "globex", "", "platform-mesh.io/orgs/globex/iam"}).Code)
	require.Len(t, f.forwarded, 1)
	assert.Equal(t, "platform-mesh.io/orgs/globex/iam", f.forwarded[0].Source(), "adapters choose their source")

	// A provider can't use it, however it is declared.
	assert.Equal(t, http.StatusForbidden, f.do(t, send{"/", "sample", "io.example.ping", "acme", "", ""}).Code)
	assert.Len(t, f.forwarded, 1)
}

func TestProvidersPathWithoutProviders(t *testing.T) {
	f := newProviderFixture()
	f.h.Providers = nil
	assert.Equal(t, http.StatusNotFound, f.do(t, send{"/providers/prov1/pub", "sample", "io.example.ping", "acme", "", ""}).Code)
}

func TestServiceAccountName(t *testing.T) {
	assert.Equal(t, "ns/name", serviceAccountName("system:serviceaccount:ns:name"))
	assert.Empty(t, serviceAccountName("alice"))
	assert.Empty(t, serviceAccountName("system:node:x"))
}
