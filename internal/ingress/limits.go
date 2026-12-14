/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package ingress

import (
	"sync"
	"time"

	"golang.org/x/time/rate"
)

// Limit is a rate in events per second and the burst on top of it. A zero
// Rate is no limit.
type Limit struct {
	Rate  float64
	Burst int
}

// Limits keeps one busy org or provider from filling the stream all orgs
// share, and so pushing other orgs' events out before their time. An event
// counts against its org, and a provider's event also against the provider.
type Limits struct {
	PerOrg, PerProvider Limit
	// Idle is how long a bucket is kept without events.
	Idle time.Duration

	mu        sync.Mutex
	orgs      map[string]*bucket
	providers map[string]*bucket
	swept     time.Time
	now       func() time.Time
}

type bucket struct {
	*rate.Limiter
	used time.Time
}

// Allow reports whether an event of org, sent by provider (empty for the
// platform's own adapters), may go through now, and if not, after how long
// it may be tried again. An event that is turned away costs nothing.
func (l *Limits) Allow(org, provider string) (bool, time.Duration) {
	if l == nil {
		return true, 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	if l.now != nil {
		now = l.now()
	}
	l.sweep(now)

	var rs []*rate.Reservation
	if r, ok := l.reserve(&l.orgs, l.PerOrg, org, now); ok {
		rs = append(rs, r)
	}
	if provider != "" {
		if r, ok := l.reserve(&l.providers, l.PerProvider, provider, now); ok {
			rs = append(rs, r)
		}
	}
	var wait time.Duration
	for _, r := range rs {
		wait = max(wait, r.DelayFrom(now))
	}
	if wait > 0 {
		for _, r := range rs {
			r.CancelAt(now)
		}
		return false, wait
	}
	return true, 0
}

func (l *Limits) reserve(m *map[string]*bucket, lim Limit, key string, now time.Time) (*rate.Reservation, bool) {
	if lim.Rate <= 0 {
		return nil, false
	}
	if *m == nil {
		*m = map[string]*bucket{}
	}
	b, ok := (*m)[key]
	if !ok {
		b = &bucket{Limiter: rate.NewLimiter(rate.Limit(lim.Rate), max(lim.Burst, 1))}
		(*m)[key] = b
	}
	b.used = now
	return b.ReserveN(now, 1), true
}

// sweep drops buckets that saw no event for Idle, at most once per Idle. A
// dropped bucket starts full again, which an idle org has earned anyway.
func (l *Limits) sweep(now time.Time) {
	idle := l.Idle
	if idle <= 0 {
		idle = 10 * time.Minute
	}
	if now.Sub(l.swept) < idle {
		return
	}
	l.swept = now
	for _, m := range []map[string]*bucket{l.orgs, l.providers} {
		for k, b := range m {
			if now.Sub(b.used) >= idle {
				delete(m, k)
			}
		}
	}
}
