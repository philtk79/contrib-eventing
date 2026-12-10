/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package ingress

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type signer struct {
	key *rsa.PrivateKey
	kid string
}

func newSigner(t *testing.T, kid string) signer {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	return signer{key, kid}
}

func (s signer) public() jose.JSONWebKey {
	return jose.JSONWebKey{Key: &s.key.PublicKey, KeyID: s.kid, Algorithm: string(jose.RS256), Use: "sig"}
}

func (s signer) token(t *testing.T, aud string, exp time.Time) string {
	opts := (&jose.SignerOptions{}).WithType("JWT")
	if s.kid != "" {
		opts = opts.WithHeader(jose.HeaderKey("kid"), s.kid)
	}
	sig, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: s.key}, opts)
	require.NoError(t, err)
	tok, err := jwt.Signed(sig).Claims(jwt.Claims{
		Issuer:   "https://kubernetes.default.svc.cluster.local",
		Subject:  "system:serviceaccount:ns:sa",
		Audience: jwt.Audience{aud},
		Expiry:   jwt.NewNumericDate(exp),
	}).Serialize()
	require.NoError(t, err)
	return tok
}

type precheckFixture struct {
	p       *JWTPrecheck
	next    *countingAuth
	fetches *int
	keys    *jose.JSONWebKeySet
	now     *time.Time
}

func newPrecheck(fetchErr error, keys ...jose.JSONWebKey) precheckFixture {
	f := precheckFixture{
		next:    &countingAuth{fakeAuth: fakeAuth{}, calls: map[string]int{}},
		fetches: new(int),
		keys:    &jose.JSONWebKeySet{Keys: keys},
		now:     new(time.Time),
	}
	*f.now = time.Unix(1_000_000, 0)
	f.p = NewJWTPrecheck(f.next, "contrib-eventing", func(context.Context) (*jose.JSONWebKeySet, error) {
		*f.fetches++
		if fetchErr != nil {
			return nil, fetchErr
		}
		return &jose.JSONWebKeySet{Keys: append([]jose.JSONWebKey(nil), f.keys.Keys...)}, nil
	}, nil)
	f.p.now = func() time.Time { return *f.now }
	return f
}

func TestJWTPrecheck(t *testing.T) {
	cluster := newSigner(t, "k1")
	stranger := newSigner(t, "k1")
	noKid := newSigner(t, "")
	f := newPrecheck(nil, cluster.public())
	exp := f.now.Add(time.Hour)

	valid := cluster.token(t, "contrib-eventing", exp)
	f.next.fakeAuth[valid] = "system:serviceaccount:ns:sa"
	user, err := f.p.Authenticate(context.Background(), valid)
	require.NoError(t, err)
	assert.Equal(t, "system:serviceaccount:ns:sa", user)
	assert.Equal(t, 1, f.next.calls[valid])

	for name, token := range map[string]string{
		"garbage":            "SECTEST-garbage",
		"three dots":         "a.b.c",
		"wrong audience":     cluster.token(t, "kubernetes", exp),
		"expired":            cluster.token(t, "contrib-eventing", f.now.Add(-time.Hour)),
		"signed by stranger": stranger.token(t, "contrib-eventing", exp),
		"no key id, foreign": noKid.token(t, "contrib-eventing", exp),
	} {
		_, err := f.p.Authenticate(context.Background(), token)
		assert.Error(t, err, name)
		assert.Zero(t, f.next.calls[token], "%s must not cost a TokenReview", name)
	}
}

func TestJWTPrecheckUnknownKeyIDRefetchesRarely(t *testing.T) {
	cluster := newSigner(t, "k1")
	f := newPrecheck(nil, cluster.public())
	exp := f.now.Add(time.Hour)

	_, _ = f.p.Authenticate(context.Background(), cluster.token(t, "contrib-eventing", exp))
	require.Equal(t, 1, *f.fetches)

	other := newSigner(t, "made-up")
	for range 50 {
		_, err := f.p.Authenticate(context.Background(), other.token(t, "contrib-eventing", exp))
		assert.Error(t, err)
	}
	assert.Equal(t, 1, *f.fetches, "made-up key ids don't fetch again within minRefetch")

	// The cluster rotates to a new key; it is picked up after minRefetch.
	rotated := newSigner(t, "k2")
	f.keys.Keys = append(f.keys.Keys, rotated.public())
	tok := rotated.token(t, "contrib-eventing", exp)
	f.next.fakeAuth[tok] = "system:serviceaccount:ns:sa"
	*f.now = f.now.Add(31 * time.Second)
	_, err := f.p.Authenticate(context.Background(), tok)
	require.NoError(t, err)
	assert.Equal(t, 2, *f.fetches)
}

func TestJWTPrecheckWithoutKeys(t *testing.T) {
	someone := newSigner(t, "k1")
	f := newPrecheck(errors.New("forbidden"))
	exp := f.now.Add(time.Hour)

	// Without keys, well-formed tokens for the audience go to the TokenReview.
	tok := someone.token(t, "contrib-eventing", exp)
	f.next.fakeAuth[tok] = "system:serviceaccount:ns:sa"
	_, err := f.p.Authenticate(context.Background(), tok)
	require.NoError(t, err)

	// Everything else is still turned away locally.
	for _, bad := range []string{"garbage", someone.token(t, "other", exp)} {
		_, err := f.p.Authenticate(context.Background(), bad)
		assert.Error(t, err)
		assert.Zero(t, f.next.calls[bad])
	}
}

func TestJWTPrecheckFetchOutlivesTheCaller(t *testing.T) {
	cluster := newSigner(t, "k1")
	f := newPrecheck(nil, cluster.public())
	fetch := f.p.fetch
	f.p.fetch = func(ctx context.Context) (*jose.JSONWebKeySet, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return fetch(ctx)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	tok := cluster.token(t, "contrib-eventing", f.now.Add(time.Hour))
	f.next.fakeAuth[tok] = "system:serviceaccount:ns:sa"
	_, _ = f.p.Authenticate(ctx, tok)

	f.p.mu.Lock()
	defer f.p.mu.Unlock()
	assert.NotNil(t, f.p.keys, "the keys were fetched although the caller had hung up")
}

func TestFetchJWKS(t *testing.T) {
	cluster := newSigner(t, "k1")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/openid/v1/jwks" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{cluster.public()}})
	}))
	defer srv.Close()

	keys, err := FetchJWKS(srv.Client(), srv.URL+"/")(context.Background())
	require.NoError(t, err)
	assert.Len(t, keys.Key("k1"), 1)

	_, err = FetchJWKS(srv.Client(), srv.URL+"/nope")(context.Background())
	assert.Error(t, err)
}

// blockingAuth holds every review until release is closed.
type blockingAuth struct {
	calls   atomic.Int32
	release chan struct{}
}

func (b *blockingAuth) Authenticate(context.Context, string) (string, error) {
	b.calls.Add(1)
	<-b.release
	return "user", nil
}

// ctxAuth holds every review until release is closed, then reports whether
// its context was still alive.
type ctxAuth struct {
	once    sync.Once
	started chan struct{}
	release chan struct{}
}

func (a *ctxAuth) Authenticate(ctx context.Context, _ string) (string, error) {
	a.once.Do(func() { close(a.started) })
	<-a.release
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return "user", nil
}

func TestCachingAuthenticatorReviewOutlivesTheCaller(t *testing.T) {
	next := &ctxAuth{started: make(chan struct{}), release: make(chan struct{})}
	c := NewCachingAuthenticator(next, time.Minute, 10)

	first, hangUp := context.WithCancel(context.Background())
	firstErr := make(chan error)
	go func() {
		_, err := c.Authenticate(first, "a")
		firstErr <- err
	}()
	<-next.started
	second := make(chan error)
	go func() {
		user, err := c.Authenticate(context.Background(), "a")
		assert.Equal(t, "user", user)
		second <- err
	}()

	hangUp()
	assert.ErrorIs(t, <-firstErr, context.Canceled, "the caller that hung up returns at once")
	close(next.release)
	assert.NoError(t, <-second, "the other caller still gets the review")
}

func TestCachingAuthenticatorSharesConcurrentMisses(t *testing.T) {
	next := &blockingAuth{release: make(chan struct{})}
	c := NewCachingAuthenticator(next, time.Minute, 10)

	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			user, err := c.Authenticate(context.Background(), "a")
			assert.NoError(t, err)
			assert.Equal(t, "user", user)
		})
	}
	require.Eventually(t, func() bool { return next.calls.Load() >= 1 }, time.Second, time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	close(next.release)
	wg.Wait()
	assert.Equal(t, int32(1), next.calls.Load())
}
