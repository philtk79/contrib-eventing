/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

// Package publisher reconciles the EventPublishers of the provider workspaces:
// it says in their status whether the ingress accepts their events, and it
// lets exactly the provider workspaces bind the export they are declared in.
package publisher

import (
	"context"
	"slices"
	"strings"
	"time"

	providersv1alpha1 "github.com/platform-mesh/contrib-eventing/api/providers/v1alpha1"
	"github.com/platform-mesh/contrib-eventing/internal/contract"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlruntimeclient "sigs.k8s.io/controller-runtime/pkg/client"
	mcbuilder "sigs.k8s.io/multicluster-runtime/pkg/builder"
	mcmanager "sigs.k8s.io/multicluster-runtime/pkg/manager"
	mcreconcile "sigs.k8s.io/multicluster-runtime/pkg/reconcile"
)

// recheck is how often declarations are looked at again. A workspace can stop
// being a provider's without its EventPublishers changing.
const recheck = time.Minute

// Providers tells which workspaces are provider workspaces.
type Providers interface {
	IsProvider(cluster string) bool
	ProviderWorkspaces() []string
	// Changed has a value when the provider workspaces may have changed.
	Changed() <-chan struct{}
	HasSynced() bool
}

// TypeOwners tells which workspace declared an event type first.
type TypeOwners interface {
	Owner(typ string) (string, bool)
	HasSynced() bool
}

type Reconciler struct {
	Manager mcmanager.Manager
	Index   Providers
	// Owners finds types that another provider declared first. Nil turns the
	// check off.
	Owners TypeOwners
	// DeniedNamespaces are runtime namespaces whose ServiceAccounts can't
	// publish for providers: namespaces shared with the platform or with other
	// providers, where anyone could create a ServiceAccount of the declared
	// name.
	DeniedNamespaces []string
	// IngressURL is where providers post, without a trailing slash. A
	// declaration's status.url is IngressURL/providers/<cluster>/<name>.
	IngressURL string
}

func (r *Reconciler) SetupWithManager(mgr mcmanager.Manager) error {
	return mcbuilder.ControllerManagedBy(mgr).
		Named("publisher").
		For(&providersv1alpha1.EventPublisher{}).
		Complete(r)
}

func (r *Reconciler) Reconcile(ctx context.Context, req mcreconcile.Request) (ctrl.Result, error) {
	cl, err := r.Manager.GetCluster(ctx, req.ClusterName)
	if err != nil {
		return ctrl.Result{}, err
	}
	return r.reconcile(ctx, cl.GetClient(), string(req.ClusterName), req.NamespacedName)
}

// reconcile works on one workspace, through a client for that workspace.
func (r *Reconciler) reconcile(ctx context.Context, c ctrlruntimeclient.Client, cluster string, key types.NamespacedName) (ctrl.Result, error) {
	ep := &providersv1alpha1.EventPublisher{}
	if err := c.Get(ctx, key, ep); err != nil {
		return ctrl.Result{}, ctrlruntimeclient.IgnoreNotFound(err)
	}
	if !r.Index.HasSynced() || (r.Owners != nil && !r.Owners.HasSynced()) {
		// Not knowing the provider workspaces or the other declarations yet
		// is not "not a provider" or "no conflict".
		return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
	}

	url, cond := r.decide(cluster, ep)
	cond.Type = "Ready"
	cond.ObservedGeneration = ep.Generation

	before := ep.Status.DeepCopy()
	ep.Status.URL = url
	ep.Status.ObservedGeneration = ep.Generation
	meta.SetStatusCondition(&ep.Status.Conditions, cond)
	if !equality.Semantic.DeepEqual(before, &ep.Status) {
		if err := c.Status().Update(ctx, ep); err != nil {
			return ctrl.Result{}, ctrlruntimeclient.IgnoreNotFound(err)
		}
	}
	return ctrl.Result{RequeueAfter: recheck}, nil
}

// decide returns the URL (empty unless accepted) and the Ready condition.
func (r *Reconciler) decide(cluster string, ep *providersv1alpha1.EventPublisher) (string, metav1.Condition) {
	if !r.Index.IsProvider(cluster) {
		return "", metav1.Condition{
			Status:  metav1.ConditionFalse,
			Reason:  providersv1alpha1.ReasonNotAProvider,
			Message: "this workspace is not a provider workspace",
		}
	}
	for _, t := range ep.Spec.Types {
		if contract.IsReservedType(t) {
			return "", metav1.Condition{
				Status:  metav1.ConditionFalse,
				Reason:  providersv1alpha1.ReasonReservedType,
				Message: "type " + t + " is, or looks like, " + contract.ReservedTypePrefix + "*, which is reserved for the platform",
			}
		}
	}
	for _, sa := range ep.Spec.ServiceAccounts {
		if ns, _, _ := strings.Cut(sa, "/"); slices.Contains(r.DeniedNamespaces, ns) {
			return "", metav1.Condition{
				Status:  metav1.ConditionFalse,
				Reason:  providersv1alpha1.ReasonServiceAccountNotAllowed,
				Message: "ServiceAccount " + sa + " is in namespace " + ns + ", which is shared; run the provider in a namespace of its own",
			}
		}
	}
	if r.Owners != nil {
		for _, t := range ep.Spec.Types {
			if owner, ok := r.Owners.Owner(t); ok && owner != cluster {
				return "", metav1.Condition{
					Status:  metav1.ConditionFalse,
					Reason:  providersv1alpha1.ReasonTypeConflict,
					Message: "type " + t + " belongs to the provider workspace " + owner + ", which declared it first",
				}
			}
		}
	}
	return strings.TrimSuffix(r.IngressURL, "/") + "/providers/" + cluster + "/" + ep.Name, metav1.Condition{
		Status:  metav1.ConditionTrue,
		Reason:  providersv1alpha1.ReasonAccepted,
		Message: "the ingress accepts events at status.url",
	}
}
