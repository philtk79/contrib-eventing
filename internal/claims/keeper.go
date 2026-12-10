/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

// Package claims records which provider workspace owns which event type, in
// an EventTypeClaim per type in eventing's workspace.
//
// A claim is made when a provider workspace first declares a type: for that
// workspace if no other provider workspace declares the type, and without an
// owner if one does. It stays: the type is the owner's even while it has no
// EventPublisher for it, so replacing an EventPublisher, or deleting and
// recreating it, can't hand the type to someone who declared it in the
// meantime. Only a platform operator changes the owner, and the controller
// never gives a type to anyone on its own. The claim's status shows whether
// the owner is still a provider, and who else declares the type.
package claims

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/platform-mesh/contrib-eventing/api/v1alpha1"
	"github.com/platform-mesh/contrib-eventing/internal/declarations"
	"go.platform-mesh.io/golang-commons/logger"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrlruntimeclient "sigs.k8s.io/controller-runtime/pkg/client"
)

// Declarations are the EventPublishers of all workspaces.
type Declarations interface {
	Declarers(typ string) []declarations.Declarer
	HasSynced() bool
}

// Providers tells provider workspaces from the others.
type Providers interface {
	IsProvider(cluster string) bool
	HasSynced() bool
}

// Keeper creates the claims and keeps their status. It never changes an
// owner and never deletes a claim.
type Keeper struct {
	// Client is a client for eventing's workspace.
	Client       ctrlruntimeclient.Client
	Declarations Declarations
	Providers    Providers
	// Resync is how often the status of the claims is rewritten.
	Resync time.Duration
	Log    *logger.Logger
}

// HasSynced reports whether the Keeper knows enough to decide who gets a type.
func (k *Keeper) HasSynced() bool {
	return k.Declarations.HasSynced() && k.Providers.HasSynced()
}

// Claim returns the first of types that cluster may not have, with its
// owner, empty if the type has none; typ is empty if cluster may have them
// all. A type nobody has claimed yet is claimed for cluster if no other
// provider workspace declares it. If one does, it gets a claim without an
// owner, which a platform operator has to assign. A declaration that is turned
// away for an uncontested type claims nothing, but contested types get their
// claim either way, so the operator sees them.
func (k *Keeper) Claim(ctx context.Context, cluster string, types []string) (typ, owner string, err error) {
	var unclaimed, contested []string
	for _, t := range types {
		c := &v1alpha1.EventTypeClaim{}
		err := k.Client.Get(ctx, ctrlruntimeclient.ObjectKey{Name: t}, c)
		switch {
		case err == nil:
			if c.Spec.Owner != cluster && typ == "" {
				typ, owner = t, c.Spec.Owner
			}
		case apierrors.IsNotFound(err):
			if k.declaredElsewhere(t, cluster) {
				contested = append(contested, t)
				if typ == "" {
					typ, owner = t, ""
				}
				continue
			}
			unclaimed = append(unclaimed, t)
		default:
			return "", "", fmt.Errorf("get EventTypeClaim %s: %w", t, err)
		}
	}
	for _, t := range contested {
		err := k.create(ctx, t, "")
		if apierrors.IsAlreadyExists(err) {
			// Another declaration got there first; its claim decides.
			return k.Claim(ctx, cluster, types)
		}
		if err != nil {
			return "", "", err
		}
	}
	if typ != "" {
		return typ, owner, nil
	}
	for _, t := range unclaimed {
		err := k.create(ctx, t, cluster)
		if apierrors.IsAlreadyExists(err) {
			// Another declaration got there first.
			c := &v1alpha1.EventTypeClaim{}
			if err := k.Client.Get(ctx, ctrlruntimeclient.ObjectKey{Name: t}, c); err != nil {
				return "", "", fmt.Errorf("get EventTypeClaim %s: %w", t, err)
			}
			if c.Spec.Owner != cluster {
				return t, c.Spec.Owner, nil
			}
			continue
		}
		if err != nil {
			return "", "", err
		}
	}
	return "", "", nil
}

// create makes the claim of typ for owner, empty for none.
func (k *Keeper) create(ctx context.Context, typ, owner string) error {
	c := &v1alpha1.EventTypeClaim{ObjectMeta: metav1.ObjectMeta{Name: typ}, Spec: v1alpha1.EventTypeClaimSpec{Owner: owner}}
	if err := k.Client.Create(ctx, c); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return err
		}
		return fmt.Errorf("create EventTypeClaim %s: %w", typ, err)
	}
	if owner == "" {
		k.Log.Info().Str("type", typ).Msg("event type is declared by more than one provider workspace; it needs an owner")
	} else {
		k.Log.Info().Str("type", typ).Str("owner", owner).Msg("claimed event type")
	}
	// So kubectl shows it right away, not only after the next Sync.
	c.Status = k.status(c)
	if err := k.Client.Status().Update(ctx, c); err != nil {
		k.Log.Warn().Err(err).Str("type", typ).Msg("unable to write the status of a new EventTypeClaim; the next sync will")
	}
	return nil
}

// declaredElsewhere is whether a provider workspace other than cluster
// declares typ.
func (k *Keeper) declaredElsewhere(typ, cluster string) bool {
	for _, d := range k.Declarations.Declarers(typ) {
		if d.Cluster != cluster && k.Providers.IsProvider(d.Cluster) {
			return true
		}
	}
	return false
}

// Start keeps the status of the claims until ctx is done. It does nothing
// before the declarations and the providers are loaded.
func (k *Keeper) Start(ctx context.Context) error { // coverage-ignore
	t := time.NewTicker(k.Resync)
	defer t.Stop()
	for {
		if k.HasSynced() {
			if err := k.Sync(ctx); err != nil {
				k.Log.Error().Err(err).Msg("updating the status of the EventTypeClaims failed")
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// NeedLeaderElection makes the manager start the Keeper on the leader only.
func (k *Keeper) NeedLeaderElection() bool { return true }

// Sync rewrites the status of every claim from the current declarations.
func (k *Keeper) Sync(ctx context.Context) error {
	list := &v1alpha1.EventTypeClaimList{}
	if err := k.Client.List(ctx, list); err != nil {
		return fmt.Errorf("list EventTypeClaims: %w", err)
	}
	for i := range list.Items {
		c := &list.Items[i]
		want := k.status(c)
		if equality.Semantic.DeepEqual(c.Status, want) {
			continue
		}
		c.Status = want
		if err := k.Client.Status().Update(ctx, c); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("update the status of EventTypeClaim %s: %w", c.Name, err)
		}
	}
	return nil
}

// status is what the claim's status should say: conflicts are declarations
// of the type in other provider workspaces, which the controller turns away.
func (k *Keeper) status(c *v1alpha1.EventTypeClaim) v1alpha1.EventTypeClaimStatus {
	s := v1alpha1.EventTypeClaimStatus{OwnerActive: k.Providers.IsProvider(c.Spec.Owner)}
	var names []string
	for _, d := range k.Declarations.Declarers(c.Name) {
		if d.Cluster == c.Spec.Owner || !k.Providers.IsProvider(d.Cluster) {
			continue
		}
		s.Conflicts = append(s.Conflicts, v1alpha1.Conflict{Workspace: d.Cluster, EventPublisher: d.Name, Since: metav1.NewTime(d.Created)})
		names = append(names, d.Cluster+"/"+d.Name)
	}
	s.ConflictCount = len(s.Conflicts)
	s.ConflictList = strings.Join(names, ", ")
	return s
}
