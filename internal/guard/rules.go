/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package guard

import (
	"context"
	"sync"

	"github.com/platform-mesh/contrib-eventing/api/v1alpha1"
	"github.com/platform-mesh/contrib-eventing/internal/delivery"
	"go.platform-mesh.io/golang-commons/logger"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/rest"
	toolscache "k8s.io/client-go/tools/cache"

	"github.com/kcp-dev/multicluster-provider/apiexport"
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
	Log           *logger.Logger

	mu     sync.RWMutex
	rules  map[string]Rule
	synced func() bool
}

// Start watches the Subscriptions in every workspace that bound the eventing
// export, until ctx is done.
func (r *Rules) Start(ctx context.Context) error { // coverage-ignore
	scheme := runtime.NewScheme()
	utilruntime.Must(kcpapisv1alpha1.AddToScheme(scheme))
	utilruntime.Must(v1alpha1.AddToScheme(scheme))
	providerLog := r.Log.ComponentLogger("kcp-provider").Logr().V(1)
	provider, err := apiexport.New(r.Config, r.EndpointSlice, apiexport.Options{Scheme: scheme, Log: &providerLog})
	if err != nil {
		return err
	}
	inf, err := provider.GetAggregateInformer(&v1alpha1.Subscription{})
	if err != nil {
		return err
	}
	reg, err := inf.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
		AddFunc:    r.set,
		UpdateFunc: func(_, o any) { r.set(o) },
		DeleteFunc: r.delete,
	})
	if err != nil {
		return err
	}
	r.mu.Lock()
	r.synced = reg.HasSynced
	r.mu.Unlock()
	go func() {
		if err := provider.Start(ctx, nil); err != nil {
			r.Log.Error().Err(err).Msg("Subscription watch stopped")
		}
	}()
	return nil
}

// HasSynced reports whether the Subscriptions that exist are loaded.
func (r *Rules) HasSynced() bool {
	r.mu.RLock()
	synced := r.synced
	r.mu.RUnlock()
	return synced != nil && synced()
}

// Get returns the rule of the delivery name.
func (r *Rules) Get(name string) (Rule, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	rule, ok := r.rules[name]
	return rule, ok
}

func (r *Rules) set(obj any) {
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
		r.rules = map[string]Rule{}
	}
	r.rules[name] = RuleOf(sub)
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
