/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package claims

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/platform-mesh/contrib-eventing/api/v1alpha1"
	"github.com/platform-mesh/contrib-eventing/internal/declarations"
	"go.platform-mesh.io/golang-commons/logger/testlogger"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	toolscache "k8s.io/client-go/tools/cache"
	ctrlruntimeclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type fakeDecls map[string][]declarations.Declarer // by type, oldest first

func (f fakeDecls) Declarers(typ string) []declarations.Declarer { return f[typ] }
func (f fakeDecls) HasSynced() bool                              { return true }

type fakeProviders []string

func (f fakeProviders) IsProvider(cluster string) bool { return slices.Contains(f, cluster) }
func (f fakeProviders) HasSynced() bool                { return true }

func at(cluster, name string, created int64) declarations.Declarer {
	return declarations.Declarer{Cluster: cluster, Name: name, Created: time.Unix(created, 0)}
}

func newKeeper(t *testing.T, decls fakeDecls, providers fakeProviders, objs ...ctrlruntimeclient.Object) *Keeper {
	t.Helper()
	s := runtime.NewScheme()
	require.NoError(t, v1alpha1.AddToScheme(s))
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(objs...).WithStatusSubresource(&v1alpha1.EventTypeClaim{}).Build()
	return &Keeper{Client: c, Declarations: decls, Providers: providers, Resync: time.Minute, Log: testlogger.New().HideLogOutput().Logger}
}

func claim(typ, owner string) *v1alpha1.EventTypeClaim {
	return &v1alpha1.EventTypeClaim{ObjectMeta: metav1.ObjectMeta{Name: typ}, Spec: v1alpha1.EventTypeClaimSpec{Owner: owner}}
}

func ownerOf(t *testing.T, k *Keeper, typ string) string {
	t.Helper()
	c := &v1alpha1.EventTypeClaim{}
	if err := k.Client.Get(context.Background(), ctrlruntimeclient.ObjectKey{Name: typ}, c); err != nil {
		return ""
	}
	return c.Spec.Owner
}

func TestClaim(t *testing.T) {
	ctx := context.Background()
	decls := fakeDecls{
		"io.a.ping": {at("old", "pub", 100), at("new", "pub", 200)},
		"io.a.pong": {at("new", "pub", 200)},
		// The other declaration is in a workspace that isn't a provider's.
		"io.b.ping": {at("gone", "pub", 50), at("new", "pub", 200)},
	}
	k := newKeeper(t, decls, fakeProviders{"old", "new"}, claim("io.c.ping", "old"))

	typ, owner, err := k.Claim(ctx, "new", []string{"io.a.pong", "io.a.ping"})
	require.NoError(t, err)
	assert.Equal(t, "io.a.ping", typ, "a type two providers declare goes to neither")
	assert.Empty(t, owner)
	c := &v1alpha1.EventTypeClaim{}
	require.NoError(t, k.Client.Get(ctx, ctrlruntimeclient.ObjectKey{Name: "io.a.ping"}, c))
	assert.Empty(t, c.Spec.Owner, "the contested type gets a claim without an owner")
	assert.False(t, c.Status.OwnerActive)
	assert.Equal(t, 2, c.Status.ConflictCount, "a new claim has its status at once")
	assert.Empty(t, ownerOf(t, k, "io.a.pong"), "a declaration turned away claims nothing else")

	typ, owner, err = k.Claim(ctx, "old", []string{"io.a.ping"})
	require.NoError(t, err)
	assert.Equal(t, "io.a.ping", typ, "the older declaration doesn't get it either")
	assert.Empty(t, owner)

	typ, _, err = k.Claim(ctx, "new", []string{"io.a.pong", "io.b.ping"})
	require.NoError(t, err)
	assert.Empty(t, typ, "only provider workspaces contest a type")
	assert.Equal(t, "new", ownerOf(t, k, "io.a.pong"))
	assert.Equal(t, "new", ownerOf(t, k, "io.b.ping"))

	typ, owner, err = k.Claim(ctx, "new", []string{"io.c.ping"})
	require.NoError(t, err)
	assert.Equal(t, "io.c.ping", typ, "a claim holds while its owner has no declaration")
	assert.Equal(t, "old", owner)

	// An operator assigns the contested type.
	require.NoError(t, k.Client.Get(ctx, ctrlruntimeclient.ObjectKey{Name: "io.a.ping"}, c))
	c.Spec.Owner = "old"
	require.NoError(t, k.Client.Update(ctx, c))
	typ, _, err = k.Claim(ctx, "old", []string{"io.a.ping"})
	require.NoError(t, err)
	assert.Empty(t, typ)
	typ, owner, err = k.Claim(ctx, "new", []string{"io.a.ping"})
	require.NoError(t, err)
	assert.Equal(t, "io.a.ping", typ)
	assert.Equal(t, "old", owner)
}

// The claim stays with the owner when it replaces its EventPublisher, even if
// another workspace declared the type in between, and it stays with whoever an
// operator gives it to.
func TestClaimSurvivesReplacement(t *testing.T) {
	ctx := context.Background()
	decls := fakeDecls{"io.a.ping": {at("owner", "v1", 100)}}
	k := newKeeper(t, decls, fakeProviders{"owner", "squatter"})
	typ, _, err := k.Claim(ctx, "owner", []string{"io.a.ping"})
	require.NoError(t, err)
	require.Empty(t, typ)

	decls["io.a.ping"] = []declarations.Declarer{at("squatter", "pub", 150), at("owner", "v2", 300)}
	typ, _, err = k.Claim(ctx, "owner", []string{"io.a.ping"})
	require.NoError(t, err)
	assert.Empty(t, typ, "the owner's new EventPublisher keeps the type")
	typ, owner, err := k.Claim(ctx, "squatter", []string{"io.a.ping"})
	require.NoError(t, err)
	assert.Equal(t, "io.a.ping", typ)
	assert.Equal(t, "owner", owner)

	// An operator releases the type: nobody gets it until one is assigned.
	c := &v1alpha1.EventTypeClaim{}
	require.NoError(t, k.Client.Get(ctx, ctrlruntimeclient.ObjectKey{Name: "io.a.ping"}, c))
	c.Spec.Owner = ""
	require.NoError(t, k.Client.Update(ctx, c))
	for _, cl := range []string{"owner", "squatter"} {
		typ, owner, err = k.Claim(ctx, cl, []string{"io.a.ping"})
		require.NoError(t, err)
		assert.Equal(t, "io.a.ping", typ, cl)
		assert.Empty(t, owner, cl)
	}

	// Deleting the claim forgets the type: still contested, so again no owner.
	require.NoError(t, k.Client.Delete(ctx, claim("io.a.ping", "")))
	typ, _, err = k.Claim(ctx, "squatter", []string{"io.a.ping"})
	require.NoError(t, err)
	assert.Equal(t, "io.a.ping", typ)
	assert.Empty(t, ownerOf(t, k, "io.a.ping"))

	// Once the squatter is gone, a deleted claim goes to the only declarer.
	require.NoError(t, k.Client.Delete(ctx, claim("io.a.ping", "")))
	decls["io.a.ping"] = []declarations.Declarer{at("owner", "v2", 300)}
	typ, _, err = k.Claim(ctx, "owner", []string{"io.a.ping"})
	require.NoError(t, err)
	assert.Empty(t, typ)
	assert.Equal(t, "owner", ownerOf(t, k, "io.a.ping"))
}

func TestSync(t *testing.T) {
	ctx := context.Background()
	decls := fakeDecls{
		"io.a.ping": {at("b", "copy", 50), at("owner", "pub", 100), at("c", "copy", 200), at("not-a-provider", "x", 10), at("b", "again", 300)},
		"io.a.pong": {at("owner", "pub", 100)},
	}
	k := newKeeper(t, decls, fakeProviders{"owner", "b", "c"},
		claim("io.a.ping", "owner"), claim("io.a.pong", "owner"), claim("io.gone.ping", "gone"))
	require.NoError(t, k.Sync(ctx))

	get := func(typ string) v1alpha1.EventTypeClaimStatus {
		c := &v1alpha1.EventTypeClaim{}
		require.NoError(t, k.Client.Get(ctx, ctrlruntimeclient.ObjectKey{Name: typ}, c))
		return c.Status
	}
	s := get("io.a.ping")
	assert.True(t, s.OwnerActive)
	assert.Equal(t, 3, s.ConflictCount)
	assert.Equal(t, "b/copy, c/copy, b/again", s.ConflictList)
	assert.Equal(t, v1alpha1.Conflict{Workspace: "c", EventPublisher: "copy", Since: metav1.Unix(200, 0)}, s.Conflicts[1])

	s = get("io.a.pong")
	assert.True(t, s.OwnerActive)
	assert.Zero(t, s.ConflictCount)

	assert.False(t, get("io.gone.ping").OwnerActive, "an owner that is no provider any more")

	// Conflicts that go away drop out.
	decls["io.a.ping"] = []declarations.Declarer{at("owner", "pub", 100)}
	require.NoError(t, k.Sync(ctx))
	s = get("io.a.ping")
	assert.Zero(t, s.ConflictCount)
	assert.Empty(t, s.Conflicts)
	assert.Empty(t, s.ConflictList)
}

func TestIndex(t *testing.T) {
	var i Index
	assert.False(t, i.HasSynced(), "not started")
	_, ok := i.Owner("io.a.ping")
	assert.False(t, ok)

	i.set(claim("io.a.ping", "owner"))
	i.set(claim("io.a.pong", "other"))
	owner, ok := i.Owner("io.a.ping")
	assert.True(t, ok)
	assert.Equal(t, "owner", owner)

	i.delete(claim("io.a.ping", "owner"))
	i.delete(toolscache.DeletedFinalStateUnknown{Obj: claim("io.a.pong", "other")})
	_, ok = i.Owner("io.a.ping")
	assert.False(t, ok)
	_, ok = i.Owner("io.a.pong")
	assert.False(t, ok)
}
