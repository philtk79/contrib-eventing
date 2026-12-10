/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package ingress

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"

	"go.platform-mesh.io/golang-commons/logger"
)

// signatureAlgorithms are the ones Kubernetes signs ServiceAccount tokens with.
var signatureAlgorithms = []jose.SignatureAlgorithm{
	jose.RS256, jose.RS384, jose.RS512, jose.ES256, jose.ES384, jose.ES512, jose.PS256, jose.PS384, jose.PS512,
}

// JWTPrecheck turns away tokens that can't be valid before they cost a
// TokenReview: anything that is not a JWT, is not for Audience, has expired,
// or is not signed by one of the cluster's ServiceAccount keys. Only tokens
// that pass go to next, which still makes the real decision (a deleted
// ServiceAccount or pod, a revoked Secret).
//
// The keys come from the API server's /openid/v1/jwks. Until they could be
// fetched once, signatures are not checked and everything that passes the
// other checks goes to next, as it did before the precheck existed.
type JWTPrecheck struct {
	next     Authenticator
	audience string
	fetch    func(ctx context.Context) (*jose.JSONWebKeySet, error)
	log      *logger.Logger
	now      func() time.Time
	// refreshEvery is how old the keys may get; minRefetch is how often an
	// unknown key id may trigger a fetch, so made-up key ids can't turn the
	// precheck into a load on the API server.
	refreshEvery, minRefetch time.Duration

	mu          sync.Mutex
	keys        *jose.JSONWebKeySet
	fetchedAt   time.Time
	lastAttempt time.Time
}

func NewJWTPrecheck(next Authenticator, audience string, fetch func(ctx context.Context) (*jose.JSONWebKeySet, error), log *logger.Logger) *JWTPrecheck {
	return &JWTPrecheck{
		next:         next,
		audience:     audience,
		fetch:        fetch,
		log:          log,
		now:          time.Now,
		refreshEvery: 10 * time.Minute,
		minRefetch:   30 * time.Second,
	}
}

// clockLeeway allows for clocks of the API server and the ingress that differ.
const clockLeeway = time.Minute

func (p *JWTPrecheck) Authenticate(ctx context.Context, token string) (string, error) {
	tok, err := jwt.ParseSigned(token, signatureAlgorithms)
	if err != nil {
		return "", errors.New("not a signed JWT")
	}
	var claims jwt.Claims
	if err := tok.UnsafeClaimsWithoutVerification(&claims); err != nil {
		return "", errors.New("unreadable claims")
	}
	if err := claims.ValidateWithLeeway(jwt.Expected{AnyAudience: jwt.Audience{p.audience}, Time: p.now()}, clockLeeway); err != nil {
		return "", fmt.Errorf("token rejected: %w", err)
	}

	keys, known := p.keysFor(ctx, tok.Headers[0].KeyID)
	if known {
		if len(keys) == 0 {
			return "", errors.New("token is not signed by a key of this cluster")
		}
		verified := false
		for _, k := range keys {
			if err := tok.Claims(k.Key, &jwt.Claims{}); err == nil {
				verified = true
				break
			}
		}
		if !verified {
			return "", errors.New("token signature does not verify")
		}
	}
	return p.next.Authenticate(ctx, token)
}

// keysFor returns the cluster's keys that match kid (all keys if kid is
// empty). known is false if the keys could never be fetched.
func (p *JWTPrecheck) keysFor(ctx context.Context, kid string) ([]jose.JSONWebKey, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.now()
	if p.keys == nil || now.Sub(p.fetchedAt) >= p.refreshEvery {
		p.refresh(ctx, now)
	}
	if p.keys == nil {
		return nil, false
	}
	match := p.match(kid)
	if len(match) == 0 {
		// A key the cluster started using since the last fetch.
		p.refresh(ctx, now)
		match = p.match(kid)
	}
	return match, true
}

// refresh fetches the keys unless it tried less than minRefetch ago. Callers
// hold p.mu.
func (p *JWTPrecheck) refresh(ctx context.Context, now time.Time) {
	if !p.lastAttempt.IsZero() && now.Sub(p.lastAttempt) < p.minRefetch {
		return
	}
	p.lastAttempt = now
	// Not the caller's context alone: a caller that hangs up mid-fetch would
	// fail it, and unknown key ids would then wait minRefetch for everyone.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	keys, err := p.fetch(ctx)
	if err != nil {
		if p.log != nil {
			p.log.Warn().Err(err).Msg("unable to fetch the cluster's ServiceAccount keys; token signatures are checked by TokenReview only")
		}
		return
	}
	p.keys, p.fetchedAt = keys, now
}

func (p *JWTPrecheck) match(kid string) []jose.JSONWebKey {
	if kid == "" {
		return p.keys.Keys
	}
	return p.keys.Key(kid)
}

// FetchJWKS returns a fetch function that reads the API server's
// ServiceAccount signing keys from /openid/v1/jwks with client, which must
// carry the ingress' credentials. ServiceAccounts may read it by default
// (ClusterRole system:service-account-issuer-discovery).
func FetchJWKS(client *http.Client, host string) func(ctx context.Context) (*jose.JSONWebKeySet, error) {
	url := strings.TrimSuffix(host, "/") + "/openid/v1/jwks"
	return func(ctx context.Context) (*jose.JSONWebKeySet, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return nil, err
		}
		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("GET %s: %s", url, resp.Status)
		}
		keys := &jose.JSONWebKeySet{}
		if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(keys); err != nil {
			return nil, fmt.Errorf("GET %s: %w", url, err)
		}
		if len(keys.Keys) == 0 {
			return nil, fmt.Errorf("GET %s: no keys", url)
		}
		return keys, nil
	}
}
