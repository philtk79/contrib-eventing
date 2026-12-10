/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package ingress

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type countingAuth struct {
	fakeAuth
	calls map[string]int
}

func (c *countingAuth) Authenticate(ctx context.Context, token string) (string, error) {
	c.calls[token]++
	return c.fakeAuth.Authenticate(ctx, token)
}

func newTestCache(maxSize int) (*CachingAuthenticator, *countingAuth, *time.Time) {
	next := &countingAuth{fakeAuth: fakeAuth{"a": "user-a", "b": "user-b", "c": "user-c"}, calls: map[string]int{}}
	now := time.Unix(0, 0)
	c := NewCachingAuthenticator(next, time.Minute, maxSize)
	c.now = func() time.Time { return now }
	return c, next, &now
}

func TestCachingAuthenticatorHit(t *testing.T) {
	c, next, now := newTestCache(10)
	for range 3 {
		user, err := c.Authenticate(context.Background(), "a")
		require.NoError(t, err)
		assert.Equal(t, "user-a", user)
		*now = now.Add(10 * time.Second)
	}
	assert.Equal(t, 1, next.calls["a"])
}

func TestCachingAuthenticatorExpiry(t *testing.T) {
	c, next, now := newTestCache(10)
	_, err := c.Authenticate(context.Background(), "a")
	require.NoError(t, err)
	*now = now.Add(time.Minute)
	user, err := c.Authenticate(context.Background(), "a")
	require.NoError(t, err)
	assert.Equal(t, "user-a", user)
	assert.Equal(t, 2, next.calls["a"])
}

func TestCachingAuthenticatorStopsAtTheTokensExpiry(t *testing.T) {
	c, next, now := newTestCache(10)
	soon := newSigner(t, "k1").token(t, "contrib-eventing", now.Add(20*time.Second))
	late := newSigner(t, "k1").token(t, "contrib-eventing", now.Add(time.Hour))
	next.fakeAuth[soon], next.fakeAuth[late] = "user-soon", "user-late"
	for _, tok := range []string{soon, late} {
		_, err := c.Authenticate(context.Background(), tok)
		require.NoError(t, err)
	}

	*now = now.Add(20 * time.Second)
	for _, tok := range []string{soon, late} {
		_, err := c.Authenticate(context.Background(), tok)
		require.NoError(t, err)
	}
	assert.Equal(t, 2, next.calls[soon], "reviewed again at its exp")
	assert.Equal(t, 1, next.calls[late], "cached for the TTL")
}

func TestCachingAuthenticatorDoesNotCacheFailures(t *testing.T) {
	c, next, _ := newTestCache(10)
	for range 2 {
		_, err := c.Authenticate(context.Background(), "forged")
		assert.Error(t, err)
	}
	assert.Equal(t, 2, next.calls["forged"])
	assert.Empty(t, c.entries)
}

func TestCachingAuthenticatorLimit(t *testing.T) {
	c, next, now := newTestCache(2)
	for _, token := range []string{"a", "b", "c"} {
		_, err := c.Authenticate(context.Background(), token)
		require.NoError(t, err)
		*now = now.Add(time.Second)
	}
	assert.Len(t, c.entries, 2)

	// "a" expired first and was dropped; "b" and "c" are still cached.
	for _, token := range []string{"b", "c", "a"} {
		_, err := c.Authenticate(context.Background(), token)
		require.NoError(t, err)
	}
	assert.Equal(t, map[string]int{"a": 2, "b": 1, "c": 1}, next.calls)
	assert.Len(t, c.entries, 2)
}
