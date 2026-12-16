/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package guard

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/platform-mesh/contrib-eventing/api/v1alpha1"
	"github.com/platform-mesh/contrib-eventing/internal/delivery"
	"go.platform-mesh.io/golang-commons/logger"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/rest"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	ctrlruntimeclient "sigs.k8s.io/controller-runtime/pkg/client"

	mcpcache "github.com/kcp-dev/multicluster-provider/pkg/cache"
	"github.com/kcp-dev/multicluster-provider/pkg/provider"
	kcpapisv1alpha1 "github.com/kcp-dev/sdk/apis/apis/v1alpha1"
)

// clusterAnnotation names the workspace an object came from, through the
// virtual workspace of an export.
const clusterAnnotation = "kcp.io/cluster"

// Rule is what one Subscription may get, read from the Subscription itself.
// The guard never reads the Triggers: it is the second check, and has to hold
// when the first one is wrong.
type Rule struct {
	// Orgs the Subscription may get. Nil is every org: today only platform
	// admins subscribe, and a platform admin Subscription without
	// filter.orgs gets every org.
	Orgs    map[string]bool
	Types   map[string]bool
	Sources map[string]bool
	// Sink and DeadLetterSink are where the guard sends what passes.
	Sink, DeadLetterSink string
}

func set(values []string) map[string]bool {
	if len(values) == 0 {
		return nil
	}
	m := make(map[string]bool, len(values))
	for _, v := range values {
		m[v] = true
	}
	return m
}

// RuleOf turns a Subscription into its rule.
func RuleOf(sub *v1alpha1.Subscription) Rule {
	r := Rule{
		Orgs:    set(sub.Spec.Filter.Orgs),
		Types:   set(sub.Spec.Filter.Types),
		Sources: set(sub.Spec.Filter.Sources),
		Sink:    sub.Spec.Sink.URI,
	}
	if d := sub.Spec.Delivery; d != nil && d.DeadLetterSink != nil {
		r.DeadLetterSink = d.DeadLetterSink.URI
	}
	return r
}

// Rules keeps the rules of all Subscriptions, by the name the controller
// gives their delivery (delivery.Name). Its zero value is empty and not
// synced.
type Rules struct {
	// Config points at eventing's workspace, EndpointSlice is the eventing
	// export's APIExportEndpointSlice.
	Config        *rest.Config
	EndpointSlice string
	// Every is how often the endpoint slice is read again for shards that
	// came or went. Zero is 10 seconds.
	Every time.Duration
	Log   *logger.Logger

	mu sync.RWMutex
	// rules by delivery name, each with the shard it came from.
	rules map[string]shardRule
	// shards by the URL of their virtual workspace.
	shards map[string]*shard
	// sliceRead is set once the endpoint slice was read: before that the
	// guard doesn't know which shards there are.
	sliceRead bool
}

type shardRule struct {
	Rule
	shard string
}

type shard struct {
	cancel context.CancelFunc
	synced func() bool
}

// Start watches the Subscriptions on every shard the eventing export's
// endpoint slice names, until ctx is done or a shard's watch stops. It returns
// that error, and the guard exits. A shard whose watch can't be set up is
// tried again at the next interval and keeps the guard unready meanwhile: a
// guard that watches only some shards must not pass for ready.
//
// It doesn't use the apiexport provider: its aggregate informer counts as
// synced while no shard is watched yet, and the guard would be ready with no
// rules at all.
func (r *Rules) Start(ctx context.Context) error { // coverage-ignore
	scheme := runtime.NewScheme()
	utilruntime.Must(kcpapisv1alpha1.AddToScheme(scheme))
	utilruntime.Must(v1alpha1.AddToScheme(scheme))
	c, err := ctrlruntimeclient.New(r.Config, ctrlruntimeclient.Options{Scheme: scheme})
	if err != nil {
		return err
	}
	every := r.Every
	if every <= 0 {
		every = 10 * time.Second
	}
	failed := make(chan error, 1)
	defer r.stopShards()
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		if err := r.syncShards(ctx, c, scheme, failed); err != nil {
			// Tried again at the next interval; the shards that are
			// watched stay watched.
			r.Log.Info().Err(err).Str("endpointSlice", r.EndpointSlice).Msg("not watching every shard yet")
		}
		select {
		case <-ctx.Done():
			return nil
		case err := <-failed:
			return err
		case <-t.C:
		}
	}
}

// syncShards starts a watch for every shard in the endpoint slice and stops
// the watches of shards that are gone.
func (r *Rules) syncShards(ctx context.Context, c ctrlruntimeclient.Client, scheme *runtime.Scheme, failed chan<- error) error { // coverage-ignore
	slice := &kcpapisv1alpha1.APIExportEndpointSlice{}
	if err := c.Get(ctx, ctrlruntimeclient.ObjectKey{Name: r.EndpointSlice}, slice); err != nil {
		return err
	}
	urls, err := provider.DefaultExtractURLsFromEndpointSlice(slice)
	if err != nil {
		return err
	}
	for _, url := range urls {
		r.mu.RLock()
		_, ok := r.shards[url]
		r.mu.RUnlock()
		if ok {
			continue
		}
		s, err := r.watchShard(ctx, url, scheme, failed)
		if err != nil {
			// A shard the guard doesn't watch keeps it from being ready
			// until the next try.
			r.mu.Lock()
			r.sliceRead = false
			r.mu.Unlock()
			return fmt.Errorf("shard %s: %w", url, err)
		}
		r.mu.Lock()
		if r.shards == nil {
			r.shards = map[string]*shard{}
		}
		r.shards[url] = s
		r.mu.Unlock()
		r.Log.Info().Str("url", url).Msg("watching Subscriptions on a shard")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for url, s := range r.shards {
		if !slices.Contains(urls, url) {
			s.cancel()
			delete(r.shards, url)
			r.dropShard(url)
			r.Log.Info().Str("url", url).Msg("shard gone")
		}
	}
	r.sliceRead = true
	return nil
}

// watchShard starts a watch of the Subscriptions on the shard behind url.
func (r *Rules) watchShard(ctx context.Context, url string, scheme *runtime.Scheme, failed chan<- error) (*shard, error) { // coverage-ignore
	cfg := rest.CopyConfig(r.Config)
	cfg.Host = url
	wc, err := mcpcache.NewWildcardCache(cfg, cache.Options{Scheme: scheme})
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	inf, err := wc.GetInformer(ctx, &v1alpha1.Subscription{}, cache.BlockUntilSynced(false))
	if err != nil {
		cancel()
		return nil, err
	}
	reg, err := inf.AddEventHandler(r.handler(url))
	if err != nil {
		cancel()
		return nil, err
	}
	go func() {
		if err := wc.Start(ctx); err != nil && ctx.Err() == nil {
			select {
			case failed <- fmt.Errorf("shard %s: %w", url, err):
			default:
			}
		}
	}()
	return &shard{cancel: cancel, synced: reg.HasSynced}, nil
}

func (r *Rules) handler(url string) toolscache.ResourceEventHandler {
	return toolscache.ResourceEventHandlerFuncs{
		AddFunc:    func(o any) { r.set(url, o) },
		UpdateFunc: func(_, o any) { r.set(url, o) },
		DeleteFunc: r.delete,
	}
}

func (r *Rules) stopShards() { // coverage-ignore
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, s := range r.shards {
		s.cancel()
	}
	r.shards = nil
}

// dropShard forgets the rules that came from a shard. r.mu is held.
func (r *Rules) dropShard(url string) {
	for name, rule := range r.rules {
		if rule.shard == url {
			delete(r.rules, name)
		}
	}
}

// HasSynced reports whether the endpoint slice was read and the Subscriptions
// of every shard in it are loaded.
func (r *Rules) HasSynced() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if !r.sliceRead {
		return false
	}
	for _, s := range r.shards {
		if !s.synced() {
			return false
		}
	}
	return true
}

// Get returns the rule of the delivery name.
func (r *Rules) Get(name string) (Rule, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	rule, ok := r.rules[name]
	return rule.Rule, ok
}

func (r *Rules) set(shard string, obj any) {
	sub, ok := obj.(*v1alpha1.Subscription)
	if !ok {
		return
	}
	cluster := sub.GetAnnotations()[clusterAnnotation]
	if cluster == "" {
		return
	}
	name := delivery.Name(cluster, sub.Name)
	r.mu.Lock()
	defer r.mu.Unlock()
	if !sub.DeletionTimestamp.IsZero() {
		// Going away: nothing more is delivered for it.
		delete(r.rules, name)
		return
	}
	if r.rules == nil {
		r.rules = map[string]shardRule{}
	}
	r.rules[name] = shardRule{Rule: RuleOf(sub), shard: shard}
}

func (r *Rules) delete(obj any) {
	if t, ok := obj.(toolscache.DeletedFinalStateUnknown); ok {
		obj = t.Obj
	}
	sub, ok := obj.(*v1alpha1.Subscription)
	if !ok {
		return
	}
	cluster := sub.GetAnnotations()[clusterAnnotation]
	r.mu.Lock()
	delete(r.rules, delivery.Name(cluster, sub.Name))
	r.mu.Unlock()
}
