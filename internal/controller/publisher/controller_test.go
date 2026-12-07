/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package publisher

import (
	"context"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	providersv1alpha1 "github.com/platform-mesh/contrib-eventing/api/providers/v1alpha1"
	"go.platform-mesh.io/golang-commons/logger/testlogger"

	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrlruntimeclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type fakeIndex struct {
	providers []string
	synced    bool
	changed   chan struct{}
}

func newFakeIndex(providers ...string) *fakeIndex {
	return &fakeIndex{providers: providers, synced: true, changed: make(chan struct{}, 1)}
}

func (f *fakeIndex) IsProvider(cluster string) bool { return slices.Contains(f.providers, cluster) }
func (f *fakeIndex) ProviderWorkspaces() []string   { return f.providers }
func (f *fakeIndex) Changed() <-chan struct{}       { return f.changed }
func (f *fakeIndex) HasSynced() bool                { return f.synced }

func scheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	require.NoError(t, providersv1alpha1.AddToScheme(s))
	require.NoError(t, rbacv1.AddToScheme(s))
	return s
}

func publisher(types ...string) *providersv1alpha1.EventPublisher {
	ep := &providersv1alpha1.EventPublisher{
		ObjectMeta: metav1.ObjectMeta{Name: "pub", Generation: 3},
		Spec: providersv1alpha1.EventPublisherSpec{
			ServiceAccounts: []string{"providers/sample"},
			APIExport:       "sample.example.io",
			Types:           types,
		},
	}
	return ep
}

func TestReconcile(t *testing.T) {
	for _, tc := range []struct {
		name       string
		providers  []string
		types      []string
		wantStatus metav1.ConditionStatus
		wantReason string
		wantURL    string
	}{
		{"accepted", []string{"prov1"}, []string{"io.example.ping"}, metav1.ConditionTrue, "Accepted", "http://ingress.example/providers/prov1/pub"},
		{"not a provider", []string{"prov2"}, []string{"io.example.ping"}, metav1.ConditionFalse, "NotAProvider", ""},
		{"reserved type", []string{"prov1"}, []string{"io.example.ping", "io.platform-mesh.iam.user.created.v1alpha1"}, metav1.ConditionFalse, "ReservedType", ""},
		{"look-alike of a reserved type", []string{"prov1"}, []string{"io.platform-mesh-iam.membership.granted"}, metav1.ConditionFalse, "ReservedType", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ep := publisher(tc.types...)
			c := fake.NewClientBuilder().WithScheme(scheme(t)).WithObjects(ep).WithStatusSubresource(ep).Build()
			r := &Reconciler{Index: newFakeIndex(tc.providers...), IngressURL: "http://ingress.example/"}

			res, err := r.reconcile(context.Background(), c, "prov1", types.NamespacedName{Name: "pub"})
			require.NoError(t, err)
			assert.Equal(t, recheck, res.RequeueAfter)

			got := &providersv1alpha1.EventPublisher{}
			require.NoError(t, c.Get(context.Background(), ctrlruntimeclient.ObjectKey{Name: "pub"}, got))
			cond := meta.FindStatusCondition(got.Status.Conditions, "Ready")
			require.NotNil(t, cond)
			assert.Equal(t, tc.wantStatus, cond.Status)
			assert.Equal(t, tc.wantReason, cond.Reason)
			assert.Equal(t, ep.Generation, cond.ObservedGeneration)
			assert.Equal(t, tc.wantURL, got.Status.URL)
		})
	}
}

func TestReconcileFollowsTheIndex(t *testing.T) {
	ep := publisher("io.example.ping")
	c := fake.NewClientBuilder().WithScheme(scheme(t)).WithObjects(ep).WithStatusSubresource(ep).Build()
	idx := newFakeIndex("prov1")
	r := &Reconciler{Index: idx, IngressURL: "http://ingress.example"}
	key := types.NamespacedName{Name: "pub"}
	reason := func() (string, string) {
		got := &providersv1alpha1.EventPublisher{}
		require.NoError(t, c.Get(context.Background(), ctrlruntimeclient.ObjectKey{Name: "pub"}, got))
		return meta.FindStatusCondition(got.Status.Conditions, "Ready").Reason, got.Status.URL
	}

	_, err := r.reconcile(context.Background(), c, "prov1", key)
	require.NoError(t, err)
	got, url := reason()
	assert.Equal(t, "Accepted", got)
	assert.NotEmpty(t, url)

	// The workspace stopped being a provider's: the URL goes with it.
	idx.providers = nil
	_, err = r.reconcile(context.Background(), c, "prov1", key)
	require.NoError(t, err)
	got, url = reason()
	assert.Equal(t, "NotAProvider", got)
	assert.Empty(t, url)
}

func TestReconcileWaitsForTheIndex(t *testing.T) {
	ep := publisher("io.example.ping")
	c := fake.NewClientBuilder().WithScheme(scheme(t)).WithObjects(ep).WithStatusSubresource(ep).Build()
	idx := newFakeIndex()
	idx.synced = false
	r := &Reconciler{Index: idx}

	res, err := r.reconcile(context.Background(), c, "prov1", types.NamespacedName{Name: "pub"})
	require.NoError(t, err)
	assert.NotZero(t, res.RequeueAfter)
	got := &providersv1alpha1.EventPublisher{}
	require.NoError(t, c.Get(context.Background(), ctrlruntimeclient.ObjectKey{Name: "pub"}, got))
	assert.Empty(t, got.Status.Conditions, "no verdict before the provider workspaces are known")
}

func TestReconcileGone(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(scheme(t)).Build()
	r := &Reconciler{Index: newFakeIndex()}
	_, err := r.reconcile(context.Background(), c, "prov1", types.NamespacedName{Name: "pub"})
	assert.NoError(t, err)
}

func grantNames(t *testing.T, c ctrlruntimeclient.Client) []string {
	t.Helper()
	list := &rbacv1.ClusterRoleBindingList{}
	require.NoError(t, c.List(context.Background(), list))
	names := make([]string, 0, len(list.Items))
	for _, b := range list.Items {
		names = append(names, b.Name)
	}
	slices.Sort(names)
	return names
}

func TestGrants(t *testing.T) {
	unrelated := &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "unrelated"}}
	c := fake.NewClientBuilder().WithScheme(scheme(t)).WithObjects(unrelated).Build()
	idx := newFakeIndex("prov1", "prov2")
	g := &Grants{Client: c, Export: "providers.eventing.platform-mesh.io", Index: idx, Log: testlogger.New().HideLogOutput().Logger}
	ctx := context.Background()

	require.NoError(t, g.Sync(ctx))
	assert.Equal(t, []string{"eventing-providers-bind-prov1", "eventing-providers-bind-prov2", "unrelated"}, grantNames(t, c))

	role := &rbacv1.ClusterRole{}
	require.NoError(t, c.Get(ctx, ctrlruntimeclient.ObjectKey{Name: ClusterRoleName}, role))
	assert.Equal(t, []rbacv1.PolicyRule{{
		APIGroups: []string{"apis.kcp.io"}, Resources: []string{"apiexports"},
		ResourceNames: []string{"providers.eventing.platform-mesh.io"}, Verbs: []string{"bind"},
	}}, role.Rules, "bind on this export only")

	b := &rbacv1.ClusterRoleBinding{}
	require.NoError(t, c.Get(ctx, ctrlruntimeclient.ObjectKey{Name: "eventing-providers-bind-prov1"}, b))
	assert.Equal(t, ClusterRoleName, b.RoleRef.Name)
	assert.Equal(t, []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: "Group", Name: "system:cluster:prov1"}}, b.Subjects)

	// Syncing again changes nothing.
	require.NoError(t, g.Sync(ctx))
	assert.Len(t, grantNames(t, c), 3)

	// prov2 is not a provider any more: its grant goes, the unrelated binding stays.
	idx.providers = []string{"prov1"}
	require.NoError(t, g.Sync(ctx))
	assert.Equal(t, []string{"eventing-providers-bind-prov1", "unrelated"}, grantNames(t, c))
}

func TestGrantsRepairEdits(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(scheme(t)).Build()
	g := &Grants{Client: c, Export: "providers.eventing.platform-mesh.io", Index: newFakeIndex("prov1"), Log: testlogger.New().HideLogOutput().Logger}
	ctx := context.Background()
	require.NoError(t, g.Sync(ctx))

	role := &rbacv1.ClusterRole{}
	require.NoError(t, c.Get(ctx, ctrlruntimeclient.ObjectKey{Name: ClusterRoleName}, role))
	role.Rules = []rbacv1.PolicyRule{{APIGroups: []string{"*"}, Resources: []string{"*"}, Verbs: []string{"*"}}}
	require.NoError(t, c.Update(ctx, role))
	b := &rbacv1.ClusterRoleBinding{}
	require.NoError(t, c.Get(ctx, ctrlruntimeclient.ObjectKey{Name: "eventing-providers-bind-prov1"}, b))
	b.Subjects = append(b.Subjects, rbacv1.Subject{Kind: "Group", Name: "system:authenticated"})
	require.NoError(t, c.Update(ctx, b))

	require.NoError(t, g.Sync(ctx))
	require.NoError(t, c.Get(ctx, ctrlruntimeclient.ObjectKey{Name: ClusterRoleName}, role))
	assert.Equal(t, []string{"bind"}, role.Rules[0].Verbs)
	require.NoError(t, c.Get(ctx, ctrlruntimeclient.ObjectKey{Name: "eventing-providers-bind-prov1"}, b))
	assert.Len(t, b.Subjects, 1)
}

func TestGrantsStartWaitsForTheIndex(t *testing.T) {
	existing := &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{
		Name: "eventing-providers-bind-prov1", Labels: map[string]string{managedByLabel: managedBy},
	}}
	c := fake.NewClientBuilder().WithScheme(scheme(t)).WithObjects(existing).Build()
	idx := newFakeIndex()
	idx.synced = false
	g := &Grants{Client: c, Export: "x", Index: idx, Resync: 10, Log: testlogger.New().HideLogOutput().Logger}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = g.Start(ctx); close(done) }()
	idx.changed <- struct{}{}
	cancel()
	<-done
	assert.Equal(t, []string{"eventing-providers-bind-prov1"}, grantNames(t, c), "nothing is removed before the providers are known")
}

type fakeOwners struct {
	owners map[string]string
	synced bool
}

func (f *fakeOwners) Owner(typ string) (string, bool) { o, ok := f.owners[typ]; return o, ok }
func (f *fakeOwners) HasSynced() bool                 { return f.synced }

func readyReason(t *testing.T, c ctrlruntimeclient.Client) (string, string) {
	t.Helper()
	got := &providersv1alpha1.EventPublisher{}
	require.NoError(t, c.Get(context.Background(), ctrlruntimeclient.ObjectKey{Name: "pub"}, got))
	cond := meta.FindStatusCondition(got.Status.Conditions, "Ready")
	if cond == nil {
		return "", got.Status.URL
	}
	return cond.Reason, got.Status.URL
}

func TestReconcileTypeConflict(t *testing.T) {
	owners := &fakeOwners{synced: true, owners: map[string]string{
		"io.example.ping": "prov1",
		"io.other.ping":   "prov2",
	}}
	key := types.NamespacedName{Name: "pub"}

	ep := publisher("io.example.ping")
	c := fake.NewClientBuilder().WithScheme(scheme(t)).WithObjects(ep).WithStatusSubresource(ep).Build()
	r := &Reconciler{Index: newFakeIndex("prov1"), Owners: owners, IngressURL: "http://ingress.example"}
	_, err := r.reconcile(context.Background(), c, "prov1", key)
	require.NoError(t, err)
	reason, url := readyReason(t, c)
	assert.Equal(t, "Accepted", reason, "its own type")
	assert.NotEmpty(t, url)

	ep = publisher("io.example.ping", "io.other.ping")
	c = fake.NewClientBuilder().WithScheme(scheme(t)).WithObjects(ep).WithStatusSubresource(ep).Build()
	_, err = r.reconcile(context.Background(), c, "prov1", key)
	require.NoError(t, err)
	reason, url = readyReason(t, c)
	assert.Equal(t, "TypeConflict", reason)
	assert.Empty(t, url)

	// Until the other declarations are known, no verdict.
	owners.synced = false
	ep = publisher("io.example.ping")
	c = fake.NewClientBuilder().WithScheme(scheme(t)).WithObjects(ep).WithStatusSubresource(ep).Build()
	res, err := r.reconcile(context.Background(), c, "prov1", key)
	require.NoError(t, err)
	assert.NotZero(t, res.RequeueAfter)
	reason, _ = readyReason(t, c)
	assert.Empty(t, reason)
}

func TestReconcileDeniedNamespace(t *testing.T) {
	key := types.NamespacedName{Name: "pub"}
	for sa, want := range map[string]string{
		"providers/sample":                 "Accepted",
		"platform-mesh-system/sample":      "ServiceAccountNotAllowed",
		"contrib-eventing/openfga-adapter": "ServiceAccountNotAllowed",
	} {
		ep := publisher("io.example.ping")
		ep.Spec.ServiceAccounts = []string{"providers/ok", sa}
		c := fake.NewClientBuilder().WithScheme(scheme(t)).WithObjects(ep).WithStatusSubresource(ep).Build()
		r := &Reconciler{Index: newFakeIndex("prov1"), DeniedNamespaces: []string{"platform-mesh-system", "contrib-eventing"}, IngressURL: "http://ingress.example"}
		_, err := r.reconcile(context.Background(), c, "prov1", key)
		require.NoError(t, err)
		reason, _ := readyReason(t, c)
		assert.Equal(t, want, reason, sa)
	}
}
