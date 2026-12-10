/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package claims

import (
	"context"
	"sync"

	"github.com/platform-mesh/contrib-eventing/api/v1alpha1"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/rest"
	toolscache "k8s.io/client-go/tools/cache"
)

// Index keeps the claims in memory, for the ingress, which only reads them.
// Its zero value has no claims and has not synced.
type Index struct {
	mu     sync.RWMutex
	owners map[string]string // by type
	synced func() bool
}

// Start watches the claims in the workspace Config points at, until ctx is
// done.
func (i *Index) Start(ctx context.Context, cfg *rest.Config) error { // coverage-ignore
	scheme := runtime.NewScheme()
	utilruntime.Must(v1alpha1.AddToScheme(scheme))
	client, err := rest.RESTClientFor(restConfigFor(cfg, scheme))
	if err != nil {
		return err
	}
	lw := toolscache.NewListWatchFromClient(client, "eventtypeclaims", "", fields.Everything())
	inf := toolscache.NewSharedIndexInformer(lw, &v1alpha1.EventTypeClaim{}, 0, toolscache.Indexers{})
	reg, err := inf.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
		AddFunc:    i.set,
		UpdateFunc: func(_, o any) { i.set(o) },
		DeleteFunc: i.delete,
	})
	if err != nil {
		return err
	}
	i.mu.Lock()
	if i.owners == nil {
		i.owners = map[string]string{}
	}
	i.synced = reg.HasSynced
	i.mu.Unlock()
	go inf.Run(ctx.Done())
	return nil
}

// Owner returns the workspace that owns the type.
func (i *Index) Owner(typ string) (string, bool) {
	i.mu.RLock()
	defer i.mu.RUnlock()
	owner, ok := i.owners[typ]
	return owner, ok
}

// HasSynced reports whether the claims that exist are loaded.
func (i *Index) HasSynced() bool {
	i.mu.RLock()
	synced := i.synced
	i.mu.RUnlock()
	return synced != nil && synced()
}

func (i *Index) set(obj any) {
	c, ok := obj.(*v1alpha1.EventTypeClaim)
	if !ok {
		return
	}
	i.mu.Lock()
	if i.owners == nil {
		i.owners = map[string]string{}
	}
	i.owners[c.Name] = c.Spec.Owner
	i.mu.Unlock()
}

func (i *Index) delete(obj any) {
	if t, ok := obj.(toolscache.DeletedFinalStateUnknown); ok {
		obj = t.Obj
	}
	c, ok := obj.(metav1.Object)
	if !ok {
		return
	}
	i.mu.Lock()
	delete(i.owners, c.GetName())
	i.mu.Unlock()
}

// restConfigFor is cfg for a REST client of the eventing.platform-mesh.io API.
func restConfigFor(cfg *rest.Config, scheme *runtime.Scheme) *rest.Config {
	c := rest.CopyConfig(cfg)
	c.GroupVersion = &v1alpha1.GroupVersion
	c.APIPath = "/apis"
	c.NegotiatedSerializer = serializer.NewCodecFactory(scheme).WithoutConversion()
	return c
}
