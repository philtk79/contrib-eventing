/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package ingress

import (
	"context"
	"crypto/sha256"
	"sync"
	"time"

	"github.com/go-jose/go-jose/v4/jwt"
	"golang.org/x/sync/singleflight"
)

// CachingAuthenticator remembers successful authentications for a short
// while, so a publisher sending many events does not cost a TokenReview each.
// Failures are never cached. Only a hash of the token is kept. A token that is
// revoked stays accepted for at most TTL, and none past its exp.
type CachingAuthenticator struct {
	next    Authenticator
	ttl     time.Duration
	maxSize int
	now     func() time.Time

	mu      sync.Mutex
	entries map[[sha256.Size]byte]cacheEntry

	// inflight lets concurrent misses for the same token share one review.
	inflight singleflight.Group
}

// reviewTimeout bounds a review that no single caller's context bounds.
const reviewTimeout = 10 * time.Second

type cacheEntry struct {
	user    string
	expires time.Time
}

func NewCachingAuthenticator(next Authenticator, ttl time.Duration, maxSize int) *CachingAuthenticator {
	return &CachingAuthenticator{
		next:    next,
		ttl:     ttl,
		maxSize: maxSize,
		now:     time.Now,
		entries: map[[sha256.Size]byte]cacheEntry{},
	}
}

func (c *CachingAuthenticator) Authenticate(ctx context.Context, token string) (string, error) {
	key := sha256.Sum256([]byte(token))

	c.mu.Lock()
	e, ok := c.entries[key]
	if ok && c.now().Before(e.expires) {
		c.mu.Unlock()
		return e.user, nil
	}
	c.mu.Unlock()

	// Not holding the lock here, so reviews of different tokens run in
	// parallel; concurrent misses for the same token share one review. It
	// doesn't run on the context of the caller that started it: the others
	// wait for it too, and that caller hanging up must not fail theirs.
	review := c.inflight.DoChan(string(key[:]), func() (any, error) {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), reviewTimeout)
		defer cancel()
		user, err := c.next.Authenticate(ctx, token)
		if err == nil {
			c.store(key, token, user)
		}
		return user, err
	})
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case res := <-review:
		if res.Err != nil {
			return "", res.Err
		}
		return res.Val.(string), nil
	}
}

// store caches a successful review. It runs as part of the review, so the
// result is kept even if every caller waiting for it hung up.
func (c *CachingAuthenticator) store(key [sha256.Size]byte, token, user string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	if _, exists := c.entries[key]; !exists && len(c.entries) >= c.maxSize {
		c.evict(now)
	}
	expires := now.Add(c.ttl)
	if exp, ok := tokenExpiry(token); ok && exp.Before(expires) {
		expires = exp
	}
	c.entries[key] = cacheEntry{user: user, expires: expires}
}

// tokenExpiry reads exp from a JWT without checking its signature. That is
// fine here: next has accepted the token, and exp only ever shortens how long
// it stays cached.
func tokenExpiry(token string) (time.Time, bool) {
	tok, err := jwt.ParseSigned(token, signatureAlgorithms)
	if err != nil {
		return time.Time{}, false
	}
	var claims jwt.Claims
	if err := tok.UnsafeClaimsWithoutVerification(&claims); err != nil || claims.Expiry == nil {
		return time.Time{}, false
	}
	return claims.Expiry.Time(), true
}

// evict drops all expired entries; if none were expired it drops the one that
// would expire first. Callers hold c.mu.
func (c *CachingAuthenticator) evict(now time.Time) {
	var oldest [sha256.Size]byte
	var oldestExpires time.Time
	removed := false
	for k, e := range c.entries {
		if !now.Before(e.expires) {
			delete(c.entries, k)
			removed = true
			continue
		}
		if oldestExpires.IsZero() || e.expires.Before(oldestExpires) {
			oldest, oldestExpires = k, e.expires
		}
	}
	if !removed && !oldestExpires.IsZero() {
		delete(c.entries, oldest)
	}
}
