/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

// Package coreindex answers which workspaces are providers and which orgs
// have bound a provider's APIExport. It watches every APIBinding and every
// AccountInfo through the virtual workspace of the core.platform-mesh.io
// export, which claims apibindings in all workspaces, read-only.
package coreindex

import (
	"context"
	"fmt"
	"slices"
	"sync"

	"github.com/platform-mesh/contrib-eventing/internal/contract"
	"go.platform-mesh.io/golang-commons/logger"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/rest"
	toolscache "k8s.io/client-go/tools/cache"
	ctrlruntimeclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kcp-dev/multicluster-provider/apiexport"
	kcpapisv1alpha1 "github.com/kcp-dev/sdk/apis/apis/v1alpha1"
)

const (
	// ClusterAnnotation holds the logical cluster of an object that kcp serves
	// through a virtual workspace.
	ClusterAnnotation = "kcp.io/cluster"
	// ProvidersExport is the export every provider workspace binds by default:
	// the APIs a provider needs. Org workspaces don't have it and can't create
	// the binding.
	ProvidersExport = "providers.platform-mesh.io"

	accountTypeOrg = "org"
)

var (
	apiBindingGVK  = schema.GroupVersionKind{Group: "apis.kcp.io", Version: "v1alpha2", Kind: "APIBinding"}
	accountInfoGVK = schema.GroupVersionKind{Group: "core.platform-mesh.io", Version: "v1alpha1", Kind: "AccountInfo"}
)

// Index is safe for concurrent use. Fill in the exported fields and call
// Start; New gives an Index that is ready for tests.
type Index struct {
	// Config reaches the workspace of the core export's APIExportEndpointSlice.
	Config        *rest.Config
	EndpointSlice string
	Log           *logger.Logger

	mu sync.RWMutex
	// coreCluster is the logical cluster of the core export's workspace.
	coreCluster string
	bindings    map[string]binding // by cluster/name
	byExport    map[exportKey]map[string]struct{}
	accounts    map[string]account // by cluster of the workspace
	accountIDs  map[string]string  // account id to the cluster of its workspace
	synced      func() bool
	changed     chan struct{}
}

// binding is the part of an APIBinding we need.
type binding struct {
	cluster       string // workspace of the binding
	exportCluster string // status.apiExportClusterName
	exportName    string
}

type exportKey struct{ cluster, name string }

// account is what an AccountInfo says about its workspace.
type account struct {
	org  bool
	name string
	// id is the account id as events carry it: originClusterId/name.
	id string
	// orgName is the org the account belongs to: its own name for an org.
	orgName string
}

// New returns an Index that is not connected to kcp; Start connects it.
func New(coreCluster string) *Index {
	i := &Index{coreCluster: coreCluster}
	i.init()
	return i
}

func (i *Index) init() {
	i.bindings = map[string]binding{}
	i.byExport = map[exportKey]map[string]struct{}{}
	i.accounts = map[string]account{}
	i.accountIDs = map[string]string{}
	i.changed = make(chan struct{}, 1)
	i.synced = func() bool { return false }
}

// Start finds the core cluster, then watches until ctx is done. The index
// answers nothing meaningful until HasSynced.
func (i *Index) Start(ctx context.Context) error {
	i.init()

	c, err := ctrlruntimeclient.New(i.Config, ctrlruntimeclient.Options{})
	if err != nil {
		return err
	}
	slice := &unstructured.Unstructured{}
	slice.SetAPIVersion("apis.kcp.io/v1alpha1")
	slice.SetKind("APIExportEndpointSlice")
	if err := c.Get(ctx, ctrlruntimeclient.ObjectKey{Name: i.EndpointSlice}, slice); err != nil {
		return fmt.Errorf("read APIExportEndpointSlice %s: %w", i.EndpointSlice, err)
	}
	// The endpoint slice lives in the workspace of the export, so its cluster
	// is the cluster the bindings of the core export point at.
	cluster := slice.GetAnnotations()[ClusterAnnotation]
	if cluster == "" {
		return fmt.Errorf("APIExportEndpointSlice %s has no %s annotation", i.EndpointSlice, ClusterAnnotation)
	}
	i.mu.Lock()
	i.coreCluster = cluster
	i.mu.Unlock()

	scheme := runtime.NewScheme()
	// The provider reads the APIExportEndpointSlice with it.
	utilruntime.Must(kcpapisv1alpha1.AddToScheme(scheme))
	// The provider logs every workspace it sees; keep that for debug.
	providerLog := i.Log.ComponentLogger("kcp-provider").Logr().V(1)
	provider, err := apiexport.New(i.Config, i.EndpointSlice, apiexport.Options{Scheme: scheme, Log: &providerLog})
	if err != nil {
		return err
	}

	handlers := []struct {
		gvk schema.GroupVersionKind
		h   toolscache.ResourceEventHandlerFuncs
	}{
		{apiBindingGVK, toolscache.ResourceEventHandlerFuncs{AddFunc: i.setBinding, UpdateFunc: func(_, o any) { i.setBinding(o) }, DeleteFunc: i.deleteBinding}},
		{accountInfoGVK, toolscache.ResourceEventHandlerFuncs{AddFunc: i.setAccount, UpdateFunc: func(_, o any) { i.setAccount(o) }, DeleteFunc: i.deleteAccount}},
	}
	regs := make([]toolscache.ResourceEventHandlerRegistration, 0, len(handlers))
	for _, h := range handlers {
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(h.gvk)
		inf, err := provider.GetAggregateInformer(obj)
		if err != nil {
			return err
		}
		reg, err := inf.AddEventHandler(h.h)
		if err != nil {
			return err
		}
		regs = append(regs, reg)
	}
	i.mu.Lock()
	i.synced = func() bool {
		for _, r := range regs {
			if !r.HasSynced() {
				return false
			}
		}
		// The informer counts as synced while it has no shards yet. Every
		// workspace of the platform has at least one binding, so seeing none
		// means the shards aren't there yet.
		i.mu.RLock()
		defer i.mu.RUnlock()
		return len(i.bindings) > 0
	}
	i.mu.Unlock()
	go func() {
		if err := provider.Start(ctx, nil); err != nil {
			i.Log.Error().Err(err).Msg("core export watch stopped")
		}
	}()
	return nil
}

// HasSynced reports whether the APIBindings and AccountInfos of all workspaces
// that exist are loaded.
func (i *Index) HasSynced() bool {
	i.mu.RLock()
	synced := i.synced
	i.mu.RUnlock()
	return synced()
}

// SetSynced replaces HasSynced, for tests.
func (i *Index) SetSynced(f func() bool) {
	i.mu.Lock()
	i.synced = f
	i.mu.Unlock()
}

// Changed has a value after the providers or the bindings changed. It
// coalesces: one value stands for any number of changes.
func (i *Index) Changed() <-chan struct{} { return i.changed }

// ProviderWorkspaces are the logical clusters of the workspaces that bind
// providers.platform-mesh.io from the core cluster. We check the cluster, not
// only the export's name: an org could create an export with that name.
func (i *Index) ProviderWorkspaces() []string {
	i.mu.RLock()
	defer i.mu.RUnlock()
	out := make([]string, 0, len(i.byExport[exportKey{i.coreCluster, ProvidersExport}]))
	for key := range i.byExport[exportKey{i.coreCluster, ProvidersExport}] {
		out = append(out, i.bindings[key].cluster)
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// IsProvider reports whether the workspace is a provider workspace.
func (i *Index) IsProvider(cluster string) bool {
	return slices.Contains(i.ProviderWorkspaces(), cluster)
}

// Allowed reports whether an event for org, and for account if it is not empty,
// may go out for the APIExport apiExport of the provider workspace
// providerCluster.
//
// Without an account the org itself must have bound the export. With one, the
// account must belong to the org and either the org bound the export, which
// covers all its accounts, or the account bound it, which covers only that
// account. A binding in another account of the org covers nothing.
func (i *Index) Allowed(providerCluster, apiExport, org, accountID string) bool {
	i.mu.RLock()
	defer i.mu.RUnlock()
	accountOrg := ""
	if accountID != "" {
		a, ok := i.accounts[i.accountIDs[accountID]]
		if !ok || a.orgName != org {
			return false
		}
		accountOrg = a.orgName
	}
	for key := range i.byExport[exportKey{providerCluster, apiExport}] {
		a, ok := i.accounts[i.bindings[key].cluster]
		switch {
		case !ok:
		case a.org && a.name == org:
			return true
		case accountID != "" && !a.org && a.id == accountID && a.orgName == accountOrg:
			return true
		}
	}
	return false
}

func (i *Index) notify() {
	select {
	case i.changed <- struct{}{}:
	default:
	}
}

func clusterOf(u *unstructured.Unstructured) string { return u.GetAnnotations()[ClusterAnnotation] }

func (i *Index) setBinding(obj any) {
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return
	}
	cluster := clusterOf(u)
	exportCluster, _, _ := unstructured.NestedString(u.Object, "status", "apiExportClusterName")
	exportName, _, _ := unstructured.NestedString(u.Object, "spec", "reference", "export", "name")
	if cluster == "" || exportCluster == "" || exportName == "" {
		// Not bound yet. If it was before, it isn't now.
		i.deleteBinding(obj)
		return
	}
	i.mu.Lock()
	key := cluster + "/" + u.GetName()
	i.removeLocked(key)
	i.bindings[key] = binding{cluster: cluster, exportCluster: exportCluster, exportName: exportName}
	ek := exportKey{exportCluster, exportName}
	if i.byExport[ek] == nil {
		i.byExport[ek] = map[string]struct{}{}
	}
	i.byExport[ek][key] = struct{}{}
	i.mu.Unlock()
	i.notify()
}

func (i *Index) deleteBinding(obj any) {
	if t, ok := obj.(toolscache.DeletedFinalStateUnknown); ok {
		obj = t.Obj
	}
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return
	}
	i.mu.Lock()
	i.removeLocked(clusterOf(u) + "/" + u.GetName())
	i.mu.Unlock()
	i.notify()
}

func (i *Index) removeLocked(key string) {
	old, ok := i.bindings[key]
	if !ok {
		return
	}
	delete(i.bindings, key)
	ek := exportKey{old.exportCluster, old.exportName}
	delete(i.byExport[ek], key)
	if len(i.byExport[ek]) == 0 {
		delete(i.byExport, ek)
	}
}

func (i *Index) setAccount(obj any) {
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return
	}
	cluster := clusterOf(u)
	typ, _, _ := unstructured.NestedString(u.Object, "spec", "account", "type")
	name, _, _ := unstructured.NestedString(u.Object, "spec", "account", "name")
	origin, _, _ := unstructured.NestedString(u.Object, "spec", "account", "originClusterId")
	orgName, _, _ := unstructured.NestedString(u.Object, "spec", "organization", "name")
	if cluster == "" || name == "" {
		return
	}
	a := account{org: typ == accountTypeOrg, name: name, orgName: orgName}
	if a.org {
		a.orgName = name
	}
	if origin != "" {
		a.id = contract.AccountID(origin, name)
	}
	i.mu.Lock()
	i.removeAccountLocked(cluster)
	i.accounts[cluster] = a
	if a.id != "" {
		i.accountIDs[a.id] = cluster
	}
	i.mu.Unlock()
	i.notify()
}

func (i *Index) deleteAccount(obj any) {
	if t, ok := obj.(toolscache.DeletedFinalStateUnknown); ok {
		obj = t.Obj
	}
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return
	}
	i.mu.Lock()
	i.removeAccountLocked(clusterOf(u))
	i.mu.Unlock()
	i.notify()
}

func (i *Index) removeAccountLocked(cluster string) {
	if old, ok := i.accounts[cluster]; ok && i.accountIDs[old.id] == cluster {
		delete(i.accountIDs, old.id)
	}
	delete(i.accounts, cluster)
}
