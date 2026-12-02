/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package publisher

import (
	"context"
	"slices"
	"time"

	"go.platform-mesh.io/golang-commons/logger"

	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrlruntimeclient "sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	// ClusterRoleName is the role that allows binding the providers export.
	ClusterRoleName = "eventing-providers-bind"
	// grantPrefix starts the name of the ClusterRoleBinding of a provider
	// workspace; the logical cluster follows.
	grantPrefix = "eventing-providers-bind-"

	managedByLabel = "app.kubernetes.io/managed-by"
	managedBy      = "eventing-publisher-controller"
	// groupPrefix is the group kcp gives the ServiceAccounts of a workspace when
	// they act in another one.
	groupPrefix = "system:cluster:"
)

// Grants lets the provider workspaces, and only them, bind the providers
// export. kcp checks the right to bind in the workspace of the export, that is
// eventing's, so the grant is a ClusterRoleBinding there.
type Grants struct {
	// Client is a client for eventing's workspace.
	Client ctrlruntimeclient.Client
	// Export is the name of the providers export.
	Export string
	Index  Providers
	// Resync is how often the grants are checked without a change, in case
	// someone edited them by hand.
	Resync time.Duration
	Log    *logger.Logger
}

// Start syncs the grants until ctx is done. It does nothing before the index
// has loaded: until then it would remove the grants of every provider.
func (g *Grants) Start(ctx context.Context) error {
	t := time.NewTicker(g.Resync)
	defer t.Stop()
	for {
		if g.Index.HasSynced() {
			if err := g.Sync(ctx); err != nil {
				g.Log.Error().Err(err).Msg("syncing the grants for provider workspaces failed")
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-g.Index.Changed():
		case <-t.C:
		}
	}
}

// NeedLeaderElection makes the manager start the syncer on the leader only.
func (g *Grants) NeedLeaderElection() bool { return true }

// Sync makes the grants match the provider workspaces: the ClusterRole, one
// ClusterRoleBinding per workspace, and none for workspaces that are not
// providers (any more).
func (g *Grants) Sync(ctx context.Context) error {
	if err := g.ensureRole(ctx); err != nil {
		return err
	}
	want := map[string]bool{}
	for _, cluster := range g.Index.ProviderWorkspaces() {
		want[grantPrefix+cluster] = true
		if err := g.ensureBinding(ctx, cluster); err != nil {
			return err
		}
	}

	list := &rbacv1.ClusterRoleBindingList{}
	if err := g.Client.List(ctx, list, ctrlruntimeclient.MatchingLabels{managedByLabel: managedBy}); err != nil {
		return err
	}
	for i := range list.Items {
		b := &list.Items[i]
		if want[b.Name] {
			continue
		}
		if err := g.Client.Delete(ctx, b); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		g.Log.Info().Str("name", b.Name).Msg("removed grant of a workspace that is no provider")
	}
	return nil
}

func (g *Grants) ensureRole(ctx context.Context) error {
	role := &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: ClusterRoleName, Labels: map[string]string{managedByLabel: managedBy}}}
	wantRules := []rbacv1.PolicyRule{{
		APIGroups:     []string{"apis.kcp.io"},
		Resources:     []string{"apiexports"},
		ResourceNames: []string{g.Export},
		Verbs:         []string{"bind"},
	}}
	err := g.Client.Get(ctx, ctrlruntimeclient.ObjectKeyFromObject(role), role)
	if apierrors.IsNotFound(err) {
		role.Rules = wantRules
		return g.Client.Create(ctx, role)
	}
	if err != nil {
		return err
	}
	if slices.EqualFunc(role.Rules, wantRules, ruleEqual) {
		return nil
	}
	role.Rules = wantRules
	return g.Client.Update(ctx, role)
}

func ruleEqual(a, b rbacv1.PolicyRule) bool {
	return slices.Equal(a.APIGroups, b.APIGroups) && slices.Equal(a.Resources, b.Resources) &&
		slices.Equal(a.ResourceNames, b.ResourceNames) && slices.Equal(a.Verbs, b.Verbs)
}

func (g *Grants) ensureBinding(ctx context.Context, cluster string) error {
	b := &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: grantPrefix + cluster, Labels: map[string]string{managedByLabel: managedBy}}}
	roleRef := rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: ClusterRoleName}
	subjects := []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: rbacv1.GroupKind, Name: groupPrefix + cluster}}

	err := g.Client.Get(ctx, ctrlruntimeclient.ObjectKeyFromObject(b), b)
	if apierrors.IsNotFound(err) {
		b.RoleRef, b.Subjects = roleRef, subjects
		return g.Client.Create(ctx, b)
	}
	if err != nil {
		return err
	}
	if b.RoleRef == roleRef && slices.Equal(b.Subjects, subjects) {
		return nil
	}
	if b.RoleRef != roleRef {
		// A roleRef can't be changed.
		if err := g.Client.Delete(ctx, b); err != nil {
			return err
		}
		b = &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: grantPrefix + cluster, Labels: map[string]string{managedByLabel: managedBy}}}
		b.RoleRef, b.Subjects = roleRef, subjects
		return g.Client.Create(ctx, b)
	}
	b.Subjects = subjects
	return g.Client.Update(ctx, b)
}
