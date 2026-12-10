/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

// Package declarations keeps the EventPublishers of all provider workspaces in
// memory, for the ingress. It watches them through the virtual workspace of the
// providers.eventing.platform-mesh.io export.
package declarations

import (
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	providersv1alpha1 "github.com/platform-mesh/contrib-eventing/api/providers/v1alpha1"
	"go.platform-mesh.io/golang-commons/logger"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/rest"
	toolscache "k8s.io/client-go/tools/cache"

	"github.com/kcp-dev/multicluster-provider/apiexport"
	kcpapisv1alpha1 "github.com/kcp-dev/sdk/apis/apis/v1alpha1"
)

// clusterAnnotation holds the logical cluster of an object that kcp serves
// through a virtual workspace.
const clusterAnnotation = "kcp.io/cluster"

var apiBindingGVK = schema.GroupVersionKind{Group: "apis.kcp.io", Version: "v1alpha2", Kind: "APIBinding"}

// Declaration is what the ingress needs of an EventPublisher.
type Declaration struct {
	// Ready is true while the controller accepts the declaration.
	Ready bool
	// ServiceAccounts are namespace/name.
	ServiceAccounts []string
	APIExport       string
	Types           []string
	// Created is when the EventPublisher was created. Of the declarations of
	// a type nobody has claimed, the oldest gets it (see Declarers).
	Created time.Time
}

// Store is safe for concurrent use.
type Store struct {
	// Config reaches the workspace of the APIExportEndpointSlice.
	Config        *rest.Config
	EndpointSlice string
	Log           *logger.Logger

	mu       sync.RWMutex
	byName   map[string]Declaration // by cluster/name
	bindings map[string]struct{}    // APIBindings of the providers export, by cluster/name
	synced   func() bool
}

// New returns a Store that is not connected to kcp.
func New() *Store {
	s := &Store{}
	s.init()
	return s
}

func (s *Store) init() {
	s.byName = map[string]Declaration{}
	s.bindings = map[string]struct{}{}
	s.synced = func() bool { return false }
}

// Start watches the EventPublishers until ctx is done.
func (s *Store) Start(ctx context.Context) error {
	s.init()
	scheme := runtime.NewScheme()
	utilruntime.Must(kcpapisv1alpha1.AddToScheme(scheme))
	utilruntime.Must(providersv1alpha1.AddToScheme(scheme))
	providerLog := s.Log.ComponentLogger("kcp-provider").Logr().V(1)
	provider, err := apiexport.New(s.Config, s.EndpointSlice, apiexport.Options{Scheme: scheme, Log: &providerLog})
	if err != nil {
		return err
	}
	inf, err := provider.GetAggregateInformer(&providersv1alpha1.EventPublisher{})
	if err != nil {
		return err
	}
	reg, err := inf.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
		AddFunc:    s.set,
		UpdateFunc: func(_, o any) { s.set(o) },
		DeleteFunc: s.delete,
	})
	if err != nil {
		return err
	}
	binding := &unstructured.Unstructured{}
	binding.SetGroupVersionKind(apiBindingGVK)
	bindingInf, err := provider.GetAggregateInformer(binding)
	if err != nil {
		return err
	}
	bindingReg, err := bindingInf.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
		AddFunc:    s.setBinding,
		UpdateFunc: func(_, o any) { s.setBinding(o) },
		DeleteFunc: s.deleteBinding,
	})
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.synced = func() bool { return reg.HasSynced() && bindingReg.HasSynced() && s.hasBindings() }
	s.mu.Unlock()
	go func() {
		if err := provider.Start(ctx, nil); err != nil {
			s.Log.Error().Err(err).Msg("EventPublisher watch stopped")
		}
	}()
	return nil
}

// HasSynced reports whether the EventPublishers that exist are loaded.
func (s *Store) HasSynced() bool {
	s.mu.RLock()
	synced := s.synced
	s.mu.RUnlock()
	return synced()
}

// SetSynced replaces HasSynced, for tests.
func (s *Store) SetSynced(f func() bool) {
	s.mu.Lock()
	s.synced = f
	s.mu.Unlock()
}

// Get returns the declaration name in the workspace cluster.
func (s *Store) Get(cluster, name string) (Declaration, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	d, ok := s.byName[cluster+"/"+name]
	return d, ok
}

// Declarer is an EventPublisher that declares a type.
type Declarer struct {
	Cluster, Name string
	Created       time.Time
}

// Declarers returns the EventPublishers that declare the type, oldest first,
// ties broken by cluster/name. Who owns a type is recorded in its
// EventTypeClaim; the declarers decide who gets a type nobody has claimed.
func (s *Store) Declarers(typ string) []Declarer {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []Declarer
	for key, d := range s.byName {
		if !slices.Contains(d.Types, typ) {
			continue
		}
		cluster, name, _ := strings.Cut(key, "/")
		out = append(out, Declarer{Cluster: cluster, Name: name, Created: d.Created})
	}
	slices.SortFunc(out, func(a, b Declarer) int {
		if c := a.Created.Compare(b.Created); c != 0 {
			return c
		}
		return strings.Compare(a.Cluster+"/"+a.Name, b.Cluster+"/"+b.Name)
	})
	return out
}

func (s *Store) set(obj any) {
	ep, ok := obj.(*providersv1alpha1.EventPublisher)
	if !ok {
		return
	}
	cluster := ep.GetAnnotations()[clusterAnnotation]
	if cluster == "" {
		return
	}
	cond := meta.FindStatusCondition(ep.Status.Conditions, "Ready")
	d := Declaration{
		// A declaration the controller hasn't seen in its current form isn't
		// accepted: its types or accounts may be new.
		Ready:           cond != nil && cond.Status == "True" && cond.ObservedGeneration == ep.Generation,
		ServiceAccounts: ep.Spec.ServiceAccounts,
		APIExport:       ep.Spec.APIExport,
		Types:           ep.Spec.Types,
		Created:         ep.CreationTimestamp.Time,
	}
	s.mu.Lock()
	s.byName[cluster+"/"+ep.Name] = d
	s.mu.Unlock()
}

// hasBindings guards HasSynced. The informers count as synced while they have
// no shards yet, right after a restart. Every workspace with an EventPublisher
// has bound the providers export, so seeing no binding means the shards aren't
// there yet, or there is no provider whose events could be dropped.
func (s *Store) hasBindings() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.bindings) > 0
}

// setBinding only counts the APIBinding: any binding the virtual workspace
// shows means its shard is connected.
func (s *Store) setBinding(obj any) {
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return
	}
	s.mu.Lock()
	s.bindings[u.GetAnnotations()[clusterAnnotation]+"/"+u.GetName()] = struct{}{}
	s.mu.Unlock()
}

func (s *Store) deleteBinding(obj any) {
	if t, ok := obj.(toolscache.DeletedFinalStateUnknown); ok {
		obj = t.Obj
	}
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return
	}
	s.mu.Lock()
	delete(s.bindings, u.GetAnnotations()[clusterAnnotation]+"/"+u.GetName())
	s.mu.Unlock()
}

func (s *Store) delete(obj any) {
	if t, ok := obj.(toolscache.DeletedFinalStateUnknown); ok {
		obj = t.Obj
	}
	ep, ok := obj.(*providersv1alpha1.EventPublisher)
	if !ok {
		return
	}
	s.mu.Lock()
	delete(s.byName, ep.GetAnnotations()[clusterAnnotation]+"/"+ep.Name)
	s.mu.Unlock()
}
