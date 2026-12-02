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
	"sync"

	providersv1alpha1 "github.com/platform-mesh/contrib-eventing/api/providers/v1alpha1"
	"go.platform-mesh.io/golang-commons/logger"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/rest"
	toolscache "k8s.io/client-go/tools/cache"

	"github.com/kcp-dev/multicluster-provider/apiexport"
	kcpapisv1alpha1 "github.com/kcp-dev/sdk/apis/apis/v1alpha1"
)

// clusterAnnotation holds the logical cluster of an object that kcp serves
// through a virtual workspace.
const clusterAnnotation = "kcp.io/cluster"

// Declaration is what the ingress needs of an EventPublisher.
type Declaration struct {
	// Ready is true while the controller accepts the declaration.
	Ready bool
	// ServiceAccounts are namespace/name.
	ServiceAccounts []string
	APIExport       string
	Types           []string
}

// Store is safe for concurrent use.
type Store struct {
	// Config reaches the workspace of the APIExportEndpointSlice.
	Config        *rest.Config
	EndpointSlice string
	Log           *logger.Logger

	mu     sync.RWMutex
	byName map[string]Declaration // by cluster/name
	synced func() bool
}

// New returns a Store that is not connected to kcp.
func New() *Store {
	s := &Store{}
	s.init()
	return s
}

func (s *Store) init() {
	s.byName = map[string]Declaration{}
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
	s.mu.Lock()
	s.synced = reg.HasSynced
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
	}
	s.mu.Lock()
	s.byName[cluster+"/"+ep.Name] = d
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
