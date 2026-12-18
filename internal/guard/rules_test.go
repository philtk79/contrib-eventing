/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package guard

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/platform-mesh/contrib-eventing/api/v1alpha1"
	"github.com/platform-mesh/contrib-eventing/internal/delivery"
	"go.platform-mesh.io/golang-commons/logger/testlogger"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	toolscache "k8s.io/client-go/tools/cache"
	ctrlruntimeclient "sigs.k8s.io/controller-runtime/pkg/client"
)

// fakeKCP stands in for the endpoint slice and the shards. It can hang, fail
// and report not synced.
type fakeKCP struct {
	mu        sync.Mutex
	urls      []string
	sliceErr  error
	hangSlice bool
	reads     int
	// failStart makes a shard's watch fail to start. hangStart makes it
	// hang, ignoring its context like a client without a timeout, until
	// release is closed.
	failStart, hangStart map[string]bool
	release              chan struct{}
	starts               map[string]int
	shards               map[string]*fakeShard
}

// fakeShard is one shard's watch and what the shard itself lists. Events
// sent through h reach both, like a healthy watch; onServer changes only what
// the shard lists, like a watch that is stuck.
type fakeShard struct {
	ctx    context.Context
	h      toolscache.ResourceEventHandler
	synced atomic.Bool
	// checkErr fails its checks; hangCheck makes them wait for their
	// context.
	checkErr  atomic.Pointer[error]
	hangCheck atomic.Bool
	lists     atomic.Int32

	mu      sync.Mutex
	objects map[string]string
}

// server is a handler that records on the fake shard what it forwards to
// the watch.
type server struct {
	s     *fakeShard
	watch toolscache.ResourceEventHandler
}

func (h server) OnAdd(o any, initial bool) { h.s.onServer(o, false); h.watch.OnAdd(o, initial) }
func (h server) OnUpdate(old, o any)       { h.s.onServer(o, false); h.watch.OnUpdate(old, o) }
func (h server) OnDelete(o any)            { h.s.onServer(o, true); h.watch.OnDelete(o) }

// onServer changes what the shard lists, without the watch seeing it.
func (s *fakeShard) onServer(o any, deleted bool) {
	name, sub, ok := nameOf(o)
	if !ok {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if deleted {
		delete(s.objects, name)
		return
	}
	s.objects[name] = sub.ResourceVersion
}

func newFakeKCP(urls ...string) *fakeKCP {
	return &fakeKCP{
		urls: urls, failStart: map[string]bool{}, hangStart: map[string]bool{},
		release: make(chan struct{}), starts: map[string]int{}, shards: map[string]*fakeShard{},
	}
}

func (f *fakeKCP) readSlice(ctx context.Context) ([]string, error) {
	f.mu.Lock()
	f.reads++
	hang, urls, err := f.hangSlice, append([]string(nil), f.urls...), f.sliceErr
	f.mu.Unlock()
	if hang {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return urls, err
}

func (f *fakeKCP) startShard(ctx context.Context, url string, h toolscache.ResourceEventHandler) (shardWatch, error) {
	f.mu.Lock()
	f.starts[url]++
	fail, hang := f.failStart[url], f.hangStart[url]
	f.mu.Unlock()
	if hang {
		<-f.release
	}
	if fail {
		return shardWatch{}, errors.New("forbidden")
	}
	s := &fakeShard{ctx: ctx, objects: map[string]string{}}
	s.h = server{s: s, watch: h}
	f.mu.Lock()
	f.shards[url] = s
	f.mu.Unlock()
	return shardWatch{synced: s.synced.Load, list: s.list}, nil
}

func (s *fakeShard) list(ctx context.Context) (map[string]string, error) {
	s.lists.Add(1)
	if s.hangCheck.Load() {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if err := s.checkErr.Load(); err != nil {
		return nil, *err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]string, len(s.objects))
	for k, v := range s.objects {
		out[k] = v
	}
	return out, nil
}

func (s *fakeShard) fail(err error) { s.checkErr.Store(&err) }

func (f *fakeKCP) shard(t *testing.T, url string) *fakeShard {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.shards[url]
	require.True(t, ok, "no watch of %s", url)
	return s
}

func (f *fakeKCP) startsOf(url string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.starts[url]
}

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) add(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func newTestRules(f *fakeKCP) (*Rules, *clock) {
	c := &clock{t: time.Date(2026, 12, 17, 9, 0, 0, 0, time.UTC)}
	return &Rules{
		Timeout: 50 * time.Millisecond, Grace: 2 * time.Minute,
		Log:       testlogger.New().HideLogOutput().Logger,
		readSlice: f.readSlice, startShard: f.startShard, now: c.now,
	}, c
}

// syncedRules is a Rules watching the shards of f, all of them loaded.
func syncedRules(t *testing.T, f *fakeKCP) (*Rules, *clock) {
	t.Helper()
	r, c := newTestRules(f)
	require.NoError(t, r.syncShards(context.Background()))
	for _, url := range f.urls {
		f.shard(t, url).synced.Store(true)
	}
	require.True(t, r.HasSynced())
	return r, c
}

func sub(cluster, name string) *v1alpha1.Subscription {
	s := subscription("acme")
	s.Name = name
	s.Annotations = map[string]string{clusterAnnotation: cluster}
	s.Spec.Sink.URI = "https://sink.example"
	return s
}

// Ready only with at least one shard, every shard watched and loaded.
func TestRulesSynced(t *testing.T) {
	f := newFakeKCP()
	r, _ := newTestRules(f)
	assert.False(t, r.HasSynced(), "nothing read")

	require.ErrorIs(t, r.syncShards(context.Background()), errNoShards)
	assert.False(t, r.HasSynced(), "a slice that names no shard is no proof that there are no Subscriptions")

	f.urls = []string{"https://shard-1", "https://shard-2"}
	require.NoError(t, r.syncShards(context.Background()))
	assert.False(t, r.HasSynced(), "the shards are still loading")
	f.shard(t, "https://shard-1").synced.Store(true)
	assert.False(t, r.HasSynced(), "one shard is still loading")
	f.shard(t, "https://shard-2").synced.Store(true)
	assert.True(t, r.HasSynced())

	f.urls = nil
	require.ErrorIs(t, r.syncShards(context.Background()), errNoShards)
	assert.False(t, r.HasSynced(), "the slice lost every shard")
}

// A read of the slice that hangs is given up on, and changes nothing.
func TestRulesSliceHangs(t *testing.T) {
	f := newFakeKCP("https://shard-1")
	r, _ := syncedRules(t, f)

	f.hangSlice = true
	start := time.Now()
	require.Error(t, r.syncShards(context.Background()))
	assert.Less(t, time.Since(start), 2*time.Second, "the timeout ends the read")
	assert.True(t, r.HasSynced(), "the watched shard doesn't depend on the slice")

	f.hangSlice, f.sliceErr = false, errors.New("500")
	require.Error(t, r.syncShards(context.Background()))
	assert.True(t, r.HasSynced())
}

// A shard whose watch doesn't start keeps the guard unready next to healthy
// shards. A start that hangs past the timeout is given up on, and not started
// again while it still runs; once it returns, the next try works.
func TestRulesShardDoesNotStart(t *testing.T) {
	f := newFakeKCP("https://shard-1", "https://shard-2", "https://shard-3")
	f.hangStart["https://shard-2"] = true
	f.failStart["https://shard-3"] = true
	r, _ := newTestRules(f)
	start := time.Now()
	err := r.syncShards(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "shard-2")
	assert.Contains(t, err.Error(), "shard-3")
	assert.Less(t, time.Since(start), 2*time.Second)
	f.shard(t, "https://shard-1").synced.Store(true)
	assert.False(t, r.HasSynced(), "two of three shards aren't watched")

	f.mu.Lock()
	f.failStart["https://shard-3"] = false
	f.mu.Unlock()
	err = r.syncShards(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "hasn't finished")
	assert.Equal(t, 1, f.startsOf("https://shard-2"), "no second start while the first hangs")
	f.shard(t, "https://shard-3").synced.Store(true)
	assert.False(t, r.HasSynced())

	f.mu.Lock()
	f.hangStart["https://shard-2"] = false
	f.mu.Unlock()
	close(f.release)
	require.Eventually(t, func() bool { return r.syncShards(context.Background()) == nil }, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, 2, f.startsOf("https://shard-2"))
	f.shard(t, "https://shard-2").synced.Store(true)
	assert.True(t, r.HasSynced())
}

// A start that returns after the guard gave up on it changes nothing: its
// shard isn't the guard's any more.
func TestRulesLateStart(t *testing.T) {
	f := newFakeKCP("https://shard-1")
	f.hangStart["https://shard-1"] = true
	r, _ := newTestRules(f)
	require.Error(t, r.syncShards(context.Background()))
	close(f.release)
	require.Eventually(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.shards["https://shard-1"] != nil
	}, 5*time.Second, time.Millisecond)
	late := f.shard(t, "https://shard-1")
	assert.Error(t, late.ctx.Err(), "its context was cancelled")
	late.h.OnAdd(sub("c1", "a"), true)
	_, ok := r.Get(delivery.Name("c1", "a"))
	assert.False(t, ok)
	assert.False(t, r.HasSynced())
}

// A shard that refuses, throttles or hangs after its first sync fails the
// checks, and the guard is unready after the grace period; it is ready again
// once the shard answers.
func TestRulesShardStopsAnswering(t *testing.T) {
	f := newFakeKCP("https://shard-1", "https://shard-2")
	r, c := syncedRules(t, f)
	s := f.shard(t, "https://shard-1")

	s.fail(errors.New("connection refused"))
	r.checkShards(context.Background())
	c.add(time.Minute)
	r.checkShards(context.Background())
	assert.True(t, r.HasSynced(), "within the grace")

	s.checkErr.Store(nil)
	s.hangCheck.Store(true)
	start := time.Now()
	c.add(time.Minute)
	r.checkShards(context.Background())
	assert.Less(t, time.Since(start), 2*time.Second, "a hanging shard is given up on")
	assert.False(t, r.HasSynced(), "no answer for the grace period")

	s.hangCheck.Store(false)
	r.checkShards(context.Background())
	require.NoError(t, r.syncShards(context.Background()))
	assert.True(t, r.HasSynced())
}

func subAt(cluster, name, rv string, orgs ...string) *v1alpha1.Subscription {
	s := sub(cluster, name)
	s.ResourceVersion = rv
	if len(orgs) > 0 {
		s.Spec.Filter.Orgs = orgs
	}
	return s
}

// A watch that is stuck while its shard still answers: the shard narrowed a
// Subscription's orgs, the watch never delivered it. The second check that
// finds the same difference stops the watch, so the old wider rule is gone
// and the guard is unready; the new watch loads the narrowed rule.
func TestRulesWatchStuck(t *testing.T) {
	f := newFakeKCP("https://shard-1", "https://shard-2")
	r, c := syncedRules(t, f)
	s := f.shard(t, "https://shard-1")
	name := delivery.Name("c1", "a")
	s.h.OnAdd(subAt("c1", "a", "1", "acme", "globex"), true)
	f.shard(t, "https://shard-2").h.OnAdd(subAt("c2", "b", "7"), true)
	before := testutil.ToFloat64(watchRestarts)

	tick(r, c)
	tick(r, c)
	assert.Equal(t, 1, f.startsOf("https://shard-1"), "watch and list agree")

	s.onServer(subAt("c1", "a", "2", "acme"), false)
	tick(r, c)
	rule, ok := r.Get(name)
	require.True(t, ok, "one difference may be a watch a moment behind")
	assert.True(t, rule.Orgs["globex"])

	tick(r, c)
	_, ok = r.Get(name)
	assert.False(t, ok, "the stuck watch's rule is gone")
	assert.False(t, r.HasSynced())
	assert.Error(t, s.ctx.Err(), "the stuck watch is stopped")
	assert.Equal(t, before+1, testutil.ToFloat64(watchRestarts))
	_, ok = r.Get(delivery.Name("c2", "b"))
	assert.True(t, ok, "the other shard keeps its rules")

	require.NoError(t, r.syncShards(context.Background()))
	again := f.shard(t, "https://shard-1")
	require.NotSame(t, s, again)
	assert.Equal(t, 2, f.startsOf("https://shard-1"))
	again.h.OnAdd(subAt("c1", "a", "2", "acme"), true)
	again.synced.Store(true)
	assert.True(t, r.HasSynced())
	rule, ok = r.Get(name)
	require.True(t, ok)
	assert.Equal(t, map[string]bool{"acme": true}, rule.Orgs)
}

// What isn't a stuck watch: a watch that catches up by the next check, a
// Subscription that keeps changing, and a watch that is still loading.
func TestRulesWatchNotStuck(t *testing.T) {
	f := newFakeKCP("https://shard-1")
	r, c := syncedRules(t, f)
	s := f.shard(t, "https://shard-1")
	watch := s.h.(server).watch
	s.h.OnAdd(subAt("c1", "a", "1"), true)

	s.onServer(subAt("c1", "a", "2"), false)
	tick(r, c)
	watch.OnUpdate(nil, subAt("c1", "a", "2"))
	tick(r, c)
	tick(r, c)
	assert.Equal(t, 1, f.startsOf("https://shard-1"), "the watch caught up")

	s.onServer(subAt("c1", "a", "3"), false)
	tick(r, c)
	s.onServer(subAt("c1", "a", "4"), false)
	tick(r, c)
	assert.Equal(t, 1, f.startsOf("https://shard-1"), "it changed between the checks")
	tick(r, c)
	_, ok := r.Get(delivery.Name("c1", "a"))
	assert.False(t, ok, "unchanged for a check, still missed: stuck")
	require.NoError(t, r.syncShards(context.Background()))

	loading := f.shard(t, "https://shard-1")
	loading.onServer(subAt("c1", "x", "9"), false)
	for range 3 {
		tick(r, c)
	}
	assert.Equal(t, 2, f.startsOf("https://shard-1"), "a watch still loading isn't compared")
	assert.Equal(t, int32(3), loading.lists.Load(), "but the shard is asked")
}

// A deletion the watch missed, and one it saw only as going away.
func TestRulesWatchMissedDelete(t *testing.T) {
	f := newFakeKCP("https://shard-1")
	r, c := syncedRules(t, f)
	s := f.shard(t, "https://shard-1")
	s.h.OnAdd(subAt("c1", "a", "1"), true)
	s.onServer(subAt("c1", "a", "1"), true)
	tick(r, c)
	_, ok := r.Get(delivery.Name("c1", "a"))
	assert.True(t, ok)
	tick(r, c)
	_, ok = r.Get(delivery.Name("c1", "a"))
	assert.False(t, ok, "deleted on the shard, so the watch is stuck")

	require.NoError(t, r.syncShards(context.Background()))
	s = f.shard(t, "https://shard-1")
	s.synced.Store(true)
	going := subAt("c1", "b", "5")
	now := metav1.Now()
	going.DeletionTimestamp = &now
	s.h.OnUpdate(nil, going)
	for range 3 {
		tick(r, c)
	}
	assert.Equal(t, 2, f.startsOf("https://shard-1"), "going away is in both the list and the watch")
}

// Checks closer together than half an interval don't count as two: a watch
// a moment behind isn't stuck because two checks ran back to back.
func TestRulesWatchChecksTooSoon(t *testing.T) {
	f := newFakeKCP("https://shard-1")
	r, c := syncedRules(t, f)
	s := f.shard(t, "https://shard-1")
	s.h.OnAdd(subAt("c1", "a", "1"), true)
	s.onServer(subAt("c1", "a", "2"), false)
	tick(r, c)
	for range 4 {
		c.add(time.Second)
		r.checkShards(context.Background())
	}
	_, ok := r.Get(delivery.Name("c1", "a"))
	assert.True(t, ok, "4 s later is too soon")
	c.add(time.Second)
	r.checkShards(context.Background())
	_, ok = r.Get(delivery.Name("c1", "a"))
	assert.False(t, ok, "5 s after the first difference, still behind")
}

// A watch that keeps delivering is slow, not stuck: restarting it would only
// add load. A resync, which delivers what the watch has, isn't news; once
// nothing new arrives, the old difference counts.
func TestRulesWatchSlowNotStuck(t *testing.T) {
	f := newFakeKCP("https://shard-1")
	r, c := syncedRules(t, f)
	s := f.shard(t, "https://shard-1")
	watch := s.h.(server).watch
	s.h.OnAdd(subAt("c1", "a", "1"), true)
	s.onServer(subAt("c1", "a", "2"), false)
	for i := range 5 {
		tick(r, c)
		s.h.OnAdd(subAt("c1", fmt.Sprint("other", i), "1"), false)
	}
	assert.Equal(t, 1, f.startsOf("https://shard-1"), "it keeps delivering")

	tick(r, c)
	watch.OnUpdate(nil, subAt("c1", "a", "1")) // resync
	tick(r, c)
	_, ok := r.Get(delivery.Name("c1", "a"))
	assert.False(t, ok, "only a resync since the last list: stuck")
}

// tick lets one check interval pass and checks the shards.
func tick(r *Rules, c *clock) {
	c.add(defaultEvery)
	r.checkShards(context.Background())
}

// listShard reads every page and gives up after listPages.
func TestListShard(t *testing.T) {
	c := &pagedReader{total: listPage*2 + 3}
	got, err := listShard(context.Background(), c)
	require.NoError(t, err)
	assert.Len(t, got, listPage*2+3)
	assert.Equal(t, "7", got[delivery.Name("c1", "s7")])
	assert.Equal(t, 3, c.calls)

	c = &pagedReader{total: listPage * (listPages + 1)}
	_, err = listShard(context.Background(), c)
	require.Error(t, err)
	assert.Equal(t, listPages, c.calls, "no more than listPages requests")

	c = &pagedReader{total: 10, err: errors.New("429")}
	_, err = listShard(context.Background(), c)
	assert.Error(t, err)
}

// pagedReader lists total Subscriptions in pages, as the API server does.
type pagedReader struct {
	ctrlruntimeclient.Reader
	total, calls int
	err          error
}

func (p *pagedReader) List(_ context.Context, list ctrlruntimeclient.ObjectList, opts ...ctrlruntimeclient.ListOption) error {
	p.calls++
	if p.err != nil {
		return p.err
	}
	o := (&ctrlruntimeclient.ListOptions{}).ApplyOptions(opts)
	from := 0
	if o.Continue != "" {
		from, _ = strconv.Atoi(o.Continue)
	}
	to := min(from+int(o.Limit), p.total)
	l := list.(*v1alpha1.SubscriptionList)
	for i := from; i < to; i++ {
		l.Items = append(l.Items, *subAt("c1", fmt.Sprint("s", i), fmt.Sprint(i)))
	}
	if to < p.total {
		l.Continue = strconv.Itoa(to)
	}
	return nil
}

// A shard gone from the slice keeps its rules for the grace period, then
// loses them; its watch stops, and a late event of it changes nothing. Back
// in the slice, it is watched anew.
func TestRulesShardGone(t *testing.T) {
	f := newFakeKCP("https://shard-1", "https://shard-2")
	r, c := syncedRules(t, f)
	s1 := f.shard(t, "https://shard-1")
	s1.h.OnAdd(sub("c1", "a"), true)
	name := delivery.Name("c1", "a")

	f.urls = []string{"https://shard-2"}
	require.NoError(t, r.syncShards(context.Background()))
	_, ok := r.Get(name)
	assert.True(t, ok, "missing once is not gone")

	c.add(2 * time.Minute)
	r.checkShards(context.Background())
	require.NoError(t, r.syncShards(context.Background()))
	_, ok = r.Get(name)
	assert.False(t, ok, "gone for the grace period takes its rules along")
	assert.Error(t, s1.ctx.Err(), "its watch stops")
	assert.True(t, r.HasSynced(), "the other shard is fine")

	s1.h.OnAdd(sub("c1", "a"), false)
	s1.h.OnUpdate(nil, sub("c1", "b"))
	_, ok = r.Get(name)
	assert.False(t, ok, "a stopped watch can't bring rules back")
	_, ok = r.Get(delivery.Name("c1", "b"))
	assert.False(t, ok)

	f.urls = []string{"https://shard-1", "https://shard-2"}
	require.NoError(t, r.syncShards(context.Background()))
	again := f.shard(t, "https://shard-1")
	assert.NotSame(t, s1, again)
	again.synced.Store(true)
	again.h.OnAdd(sub("c1", "a"), true)
	_, ok = r.Get(name)
	assert.True(t, ok)
	assert.True(t, r.HasSynced())
}

// A workspace that moves shards: both shards may have the Subscription for a
// while, in any order of events. While both do, only what both copies allow
// passes; the old shard's delete leaves the new copy.
func TestRulesWorkspaceMoves(t *testing.T) {
	f := newFakeKCP("https://shard-1", "https://shard-2")
	r, _ := syncedRules(t, f)
	s1, s2 := f.shard(t, "https://shard-1"), f.shard(t, "https://shard-2")
	name := delivery.Name("c1", "a")

	wide := sub("c1", "a")
	wide.Spec.Filter.Orgs = []string{"acme", "globex"}
	s1.h.OnAdd(wide, true)
	s2.h.OnAdd(sub("c1", "a"), true)
	s1.h.OnUpdate(nil, wide) // a late, stale update of the old shard
	rule, ok := r.Get(name)
	require.True(t, ok)
	assert.Equal(t, map[string]bool{"acme": true}, rule.Orgs, "the stale wider copy doesn't widen it")

	s1.h.OnDelete(toolscache.DeletedFinalStateUnknown{Obj: wide})
	rule, ok = r.Get(name)
	require.True(t, ok, "the old shard's delete doesn't remove the new shard's copy")
	assert.Equal(t, map[string]bool{"acme": true}, rule.Orgs)

	going := sub("c1", "a")
	now := metav1.Now()
	going.DeletionTimestamp = &now
	s2.h.OnUpdate(nil, going)
	_, ok = r.Get(name)
	assert.False(t, ok, "a Subscription that is going away gets nothing")
}

// A Subscription deleted on the shard it moved to, while the old shard still
// has a stale copy: the stale copy lets nothing through. Made again there, it
// gets events again.
func TestRulesDeletedWhileMoving(t *testing.T) {
	f := newFakeKCP("https://shard-1", "https://shard-2")
	r, _ := syncedRules(t, f)
	s1, s2 := f.shard(t, "https://shard-1"), f.shard(t, "https://shard-2")
	name := delivery.Name("c1", "a")
	s1.h.OnAdd(sub("c1", "a"), true)
	s2.h.OnAdd(sub("c1", "a"), true)

	going := sub("c1", "a")
	now := metav1.Now()
	going.DeletionTimestamp = &now
	s2.h.OnUpdate(nil, going)
	_, ok := r.Get(name)
	assert.False(t, ok, "going away on the new shard")
	s2.h.OnDelete(going)
	s1.h.OnUpdate(nil, sub("c1", "a")) // stale
	_, ok = r.Get(name)
	assert.False(t, ok, "the old shard's stale copy lets nothing through")

	s2.h.OnAdd(sub("c1", "a"), true)
	_, ok = r.Get(name)
	assert.True(t, ok, "made again on the new shard")

	s1.h.OnDelete(sub("c1", "a"))
	_, ok = r.Get(name)
	assert.True(t, ok)
}

// A slice that can't be read for the grace period makes the guard unready:
// it wouldn't see shards come and go.
func TestRulesSliceUnreadable(t *testing.T) {
	f := newFakeKCP("https://shard-1")
	r, c := syncedRules(t, f)
	f.sliceErr = errors.New("forbidden")
	c.add(time.Minute)
	r.checkShards(context.Background())
	require.Error(t, r.syncShards(context.Background()))
	assert.True(t, r.HasSynced(), "within the grace")
	c.add(time.Minute)
	r.checkShards(context.Background())
	require.Error(t, r.syncShards(context.Background()))
	assert.False(t, r.HasSynced())
	f.sliceErr = nil
	require.NoError(t, r.syncShards(context.Background()))
	assert.True(t, r.HasSynced())
}

// Two copies that send to different places give no rule at all: the guard
// can't tell which is right, so it answers 503 until one is gone.
func TestRulesCopiesDisagree(t *testing.T) {
	f := newFakeKCP("https://shard-1", "https://shard-2")
	r, _ := syncedRules(t, f)
	other := sub("c1", "a")
	other.Spec.Sink.URI = "https://elsewhere.example"
	f.shard(t, "https://shard-1").h.OnAdd(sub("c1", "a"), true)
	f.shard(t, "https://shard-2").h.OnAdd(other, true)
	_, ok := r.Get(delivery.Name("c1", "a"))
	assert.False(t, ok)
}

func TestBoth(t *testing.T) {
	a := Rule{Orgs: nil, Types: map[string]bool{"t1": true, "t2": true}, Sources: map[string]bool{"s1": true}, Sink: "x"}
	b := Rule{Orgs: map[string]bool{"acme": true}, Types: map[string]bool{"t2": true}, Sources: nil, Sink: "x"}
	got, ok := both(a, b)
	require.True(t, ok)
	assert.Equal(t, map[string]bool{"acme": true}, got.Orgs, "nil is every org")
	assert.Equal(t, map[string]bool{"t2": true}, got.Types)
	assert.Equal(t, map[string]bool{"s1": true}, got.Sources, "nil is every source")
	got, ok = both(Rule{Types: map[string]bool{"t1": true}}, Rule{})
	require.True(t, ok)
	assert.Empty(t, got.Types, "nil types are none")
}

// Cancelling the guard's context stops every watch.
func TestRulesRunStops(t *testing.T) {
	f := newFakeKCP("https://shard-1")
	r, _ := newTestRules(f)
	r.Every = time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() { r.run(ctx); close(stopped) }()
	require.Eventually(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.shards["https://shard-1"] != nil && f.reads > 2
	}, 5*time.Second, time.Millisecond)
	s := f.shard(t, "https://shard-1")
	cancel()
	<-stopped
	assert.Error(t, s.ctx.Err())
	assert.False(t, r.HasSynced())
}

// 500 Subscriptions arriving while events are checked, the shards are checked
// and the slice is read.
func TestRulesLoad(t *testing.T) {
	f := newFakeKCP("https://shard-1")
	r, _ := syncedRules(t, f)
	s := f.shard(t, "https://shard-1")
	var wg sync.WaitGroup
	for i := range 500 {
		wg.Add(2)
		go func() { defer wg.Done(); s.h.OnAdd(sub("c1", fmt.Sprint("s", i)), true) }()
		go func() {
			defer wg.Done()
			_ = r.HasSynced()
			_, _ = r.Get(delivery.Name("c1", fmt.Sprint("s", i)))
			if i%50 == 0 {
				_ = r.syncShards(context.Background())
				r.checkShards(context.Background())
			}
		}()
	}
	wg.Wait()
	for i := range 500 {
		_, ok := r.Get(delivery.Name("c1", fmt.Sprint("s", i)))
		require.True(t, ok, i)
	}
}

func TestRuleOf(t *testing.T) {
	rule := RuleOf(sub("c1", "s"))
	assert.Equal(t, map[string]bool{"acme": true}, rule.Orgs)
	assert.Nil(t, rule.Sources)

	f := newFakeKCP("https://shard-1")
	r, _ := syncedRules(t, f)
	h := f.shard(t, "https://shard-1").h
	h.OnAdd(&v1alpha1.Subscription{ObjectMeta: metav1.ObjectMeta{Name: "x"}}, true)
	_, ok := r.Get(delivery.Name("", "x"))
	assert.False(t, ok, "no workspace, no rule")
	h.OnAdd("not a Subscription", true)
}
