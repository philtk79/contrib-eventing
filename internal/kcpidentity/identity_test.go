/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package kcpidentity

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.platform-mesh.io/golang-commons/logger/testlogger"

	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	ctrlruntimeclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

const (
	export = "providers.eventing.platform-mesh.io"
	host   = "https://kcp.example:6443/clusters/abc"
)

var start = time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)

type env struct {
	id       *Identity
	kcp      ctrlruntimeclient.Client
	local    ctrlruntimeclient.Client
	now      time.Time
	requests int
	failKCP  error
	// maxLifetime, if set, is the longest token kcp hands out.
	maxLifetime time.Duration
}

func newEnv(t *testing.T) *env {
	t.Helper()
	e := &env{now: start}
	e.kcp = fake.NewClientBuilder().WithScheme(scheme.Scheme).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, c ctrlruntimeclient.WithWatch, obj ctrlruntimeclient.Object, opts ...ctrlruntimeclient.CreateOption) error {
				if e.failKCP != nil {
					return e.failKCP
				}
				if sa, ok := obj.(*corev1.ServiceAccount); ok && sa.UID == "" {
					sa.UID = types.UID("uid-1")
				}
				return c.Create(ctx, obj, opts...)
			},
			SubResourceCreate: func(_ context.Context, _ ctrlruntimeclient.Client, sub string, obj, subObj ctrlruntimeclient.Object, _ ...ctrlruntimeclient.SubResourceCreateOption) error {
				require.Equal(t, "token", sub)
				require.Equal(t, IngressName, obj.GetName())
				tr := subObj.(*authenticationv1.TokenRequest)
				e.requests++
				tr.Status.Token = "token-" + string(rune('0'+e.requests))
				lifetime := time.Duration(*tr.Spec.ExpirationSeconds) * time.Second
				if e.maxLifetime > 0 {
					lifetime = min(lifetime, e.maxLifetime)
				}
				tr.Status.ExpirationTimestamp = metav1.NewTime(e.now.Add(lifetime))
				return nil
			},
		}).Build()
	// The chart creates the Secret empty.
	e.local = fake.NewClientBuilder().WithScheme(scheme.Scheme).WithObjects(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "platform-mesh-system", Name: "eventing-ingress-kcp", Labels: map[string]string{"app.kubernetes.io/managed-by": "Helm"}},
		Type:       corev1.SecretTypeOpaque,
	}).Build()
	e.id = &Identity{
		Name:            IngressName,
		ExtraRules:      IngressClaimRules,
		KCP:             e.kcp,
		KCPConfig:       &rest.Config{Host: host, TLSClientConfig: rest.TLSClientConfig{CAData: []byte("ca"), ServerName: "kcp.example"}},
		Local:           e.local,
		SecretNamespace: "platform-mesh-system",
		SecretName:      "eventing-ingress-kcp",
		Export:          export,
		EndpointSlice:   export,
		Lifetime:        24 * time.Hour,
		Log:             testlogger.New().HideLogOutput().Logger,
		Now:             func() time.Time { return e.now },
	}
	return e
}

func (e *env) secret(t *testing.T) *corev1.Secret {
	t.Helper()
	s := &corev1.Secret{}
	require.NoError(t, e.local.Get(context.Background(), ctrlruntimeclient.ObjectKey{Namespace: "platform-mesh-system", Name: "eventing-ingress-kcp"}, s))
	return s
}

func TestReconcileCreatesIdentity(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()

	next, err := e.id.Reconcile(ctx)
	require.NoError(t, err)
	assert.Equal(t, 12*time.Hour, next, "renewed half way")
	assert.Equal(t, 1, e.requests)

	role := &rbacv1.ClusterRole{}
	require.NoError(t, e.kcp.Get(ctx, ctrlruntimeclient.ObjectKey{Name: IngressName}, role))
	assert.Equal(t, e.id.Rules(), role.Rules)
	binding := &rbacv1.ClusterRoleBinding{}
	require.NoError(t, e.kcp.Get(ctx, ctrlruntimeclient.ObjectKey{Name: IngressName}, binding))
	assert.Equal(t, rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: IngressName}, binding.RoleRef)
	assert.Equal(t, []rbacv1.Subject{{Kind: "ServiceAccount", Namespace: Namespace, Name: IngressName}}, binding.Subjects)

	s := e.secret(t)
	assert.Equal(t, "token-1", string(s.Data[TokenKey]))
	assert.Equal(t, start.Format(time.RFC3339), s.Annotations[IssuedAnnotation])
	assert.Equal(t, start.Add(24*time.Hour).Format(time.RFC3339), s.Annotations[ExpiresAnnotation])
	assert.Equal(t, "uid-1", s.Annotations[ServiceAccountAnnotation])
	assert.Equal(t, "Helm", s.Labels["app.kubernetes.io/managed-by"], "what the chart set stays")

	// The kubeconfig reaches the workspace with the token from the file next
	// to it, wherever the Secret is mounted.
	dir := t.TempDir()
	for k, v := range s.Data {
		require.NoError(t, os.WriteFile(filepath.Join(dir, k), v, 0o600))
	}
	cfg, err := clientcmd.BuildConfigFromFlags("", filepath.Join(dir, KubeconfigKey))
	require.NoError(t, err)
	assert.Equal(t, host, cfg.Host)
	assert.Equal(t, filepath.Join(dir, TokenKey), cfg.BearerTokenFile)
	assert.Equal(t, []byte("ca"), cfg.CAData)
	assert.Equal(t, "kcp.example", cfg.ServerName)
}

func TestRulesOnlyReadTheExport(t *testing.T) {
	e := newEnv(t)
	for _, r := range e.id.Rules() {
		if r.Resources[0] == "eventtypeclaims" {
			assert.Equal(t, []string{"eventing.platform-mesh.io"}, r.APIGroups)
		} else {
			assert.Equal(t, []string{"apis.kcp.io"}, r.APIGroups)
		}
		assert.Len(t, r.Resources, 1)
		for _, v := range r.Verbs {
			assert.Contains(t, []string{"get", "list", "watch"}, v)
		}
		if r.Resources[0] == "apiexports/content" {
			assert.Equal(t, []string{export}, r.ResourceNames)
		}
	}
}

// The guard only gets its slice by name: it can't list the other exports'
// endpoint slices.
func TestRulesGetSliceOnly(t *testing.T) {
	e := newEnv(t)
	e.id.GetSliceOnly = true
	slices := 0
	for _, r := range e.id.Rules() {
		if r.Resources[0] == "apiexportendpointslices" {
			slices++
			assert.Equal(t, []string{"get"}, r.Verbs)
			assert.Equal(t, []string{e.id.EndpointSlice}, r.ResourceNames)
		}
	}
	assert.Equal(t, 1, slices, "only the get by name")

	// An identity made before keeps the wider role until the next
	// reconcile, which shrinks it.
	e.id.GetSliceOnly = false
	_, err := e.id.Reconcile(context.Background())
	require.NoError(t, err)
	e.id.GetSliceOnly = true
	_, err = e.id.Reconcile(context.Background())
	require.NoError(t, err)
	role := &rbacv1.ClusterRole{}
	require.NoError(t, e.kcp.Get(context.Background(), ctrlruntimeclient.ObjectKey{Name: e.id.Name}, role))
	assert.Equal(t, e.id.Rules(), role.Rules)
}

func TestReconcileRenewsHalfWay(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	_, err := e.id.Reconcile(ctx)
	require.NoError(t, err)

	e.now = start.Add(11 * time.Hour)
	next, err := e.id.Reconcile(ctx)
	require.NoError(t, err)
	assert.Equal(t, time.Hour, next)
	assert.Equal(t, 1, e.requests, "not due yet")

	e.now = start.Add(12 * time.Hour)
	next, err = e.id.Reconcile(ctx)
	require.NoError(t, err)
	assert.Equal(t, 12*time.Hour, next)
	assert.Equal(t, 2, e.requests)
	assert.Equal(t, "token-2", string(e.secret(t).Data[TokenKey]))
}

func TestReconcileRenewsWhenTheLifetimeShrinks(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	_, err := e.id.Reconcile(ctx)
	require.NoError(t, err)

	e.id.Lifetime = 10 * time.Minute
	next, err := e.id.Reconcile(ctx)
	require.NoError(t, err)
	assert.Equal(t, 2, e.requests, "the 24h token outlives the new lifetime")
	assert.Equal(t, 5*time.Minute, next)
	assert.Equal(t, start.Add(10*time.Minute).Format(time.RFC3339), e.secret(t).Annotations[ExpiresAnnotation])
}

func TestReconcileShorterTokenThanAskedFor(t *testing.T) {
	e := newEnv(t)
	e.maxLifetime = time.Hour
	ctx := context.Background()

	next, err := e.id.Reconcile(ctx)
	require.NoError(t, err)
	assert.Equal(t, 30*time.Minute, next, "half of the hour kcp gave, not of the 24h asked for")

	e.now = start.Add(time.Minute)
	next, err = e.id.Reconcile(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, e.requests, "the token isn't due again at once")
	assert.Equal(t, 29*time.Minute, next)

	e.now = start.Add(30 * time.Minute)
	_, err = e.id.Reconcile(ctx)
	require.NoError(t, err)
	assert.Equal(t, 2, e.requests)
}

func TestWait(t *testing.T) {
	assert.Equal(t, minWait, wait(0, time.Minute), "a token due at once waits minWait")
	assert.Equal(t, minWait, wait(-time.Hour, time.Minute))
	assert.Equal(t, 45*time.Second, wait(45*time.Second, time.Minute))
	assert.Equal(t, time.Minute, wait(time.Hour, time.Minute), "looks again every interval")
}

func TestReconcileRenewsWhenTheSecretIsStale(t *testing.T) {
	for name, change := range map[string]func(*corev1.Secret){
		"new ServiceAccount": func(s *corev1.Secret) { s.Annotations[ServiceAccountAnnotation] = "old" },
		"other kubeconfig":   func(s *corev1.Secret) { s.Data[KubeconfigKey] = []byte("old") },
		"no token":           func(s *corev1.Secret) { delete(s.Data, TokenKey) },
		"bad expiry":         func(s *corev1.Secret) { s.Annotations[ExpiresAnnotation] = "soon" },
		"no issue time":      func(s *corev1.Secret) { delete(s.Annotations, IssuedAnnotation) },
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			ctx := context.Background()
			_, err := e.id.Reconcile(ctx)
			require.NoError(t, err)
			s := e.secret(t)
			change(s)
			require.NoError(t, e.local.Update(ctx, s))

			_, err = e.id.Reconcile(ctx)
			require.NoError(t, err)
			assert.Equal(t, 2, e.requests)
			assert.Equal(t, "token-2", string(e.secret(t).Data[TokenKey]))
		})
	}
}

func TestReconcileNeedsTheSecret(t *testing.T) {
	e := newEnv(t)
	require.NoError(t, e.local.Delete(context.Background(), e.secret(t)))
	_, err := e.id.Reconcile(context.Background())
	assert.ErrorContains(t, err, "the chart creates it")
	assert.Zero(t, e.requests, "no token for a Secret that isn't there")
}

func TestReconcileKeepsRulesCurrent(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	require.NoError(t, e.kcp.Create(ctx, &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: IngressName},
		Rules:      []rbacv1.PolicyRule{{APIGroups: []string{"*"}, Resources: []string{"*"}, Verbs: []string{"*"}}},
	}))
	_, err := e.id.Reconcile(ctx)
	require.NoError(t, err)
	role := &rbacv1.ClusterRole{}
	require.NoError(t, e.kcp.Get(ctx, ctrlruntimeclient.ObjectKey{Name: IngressName}, role))
	assert.Equal(t, e.id.Rules(), role.Rules)
}

func TestReconcileErrors(t *testing.T) {
	e := newEnv(t)
	e.failKCP = errors.New("kcp is down")
	_, err := e.id.Reconcile(context.Background())
	assert.ErrorContains(t, err, "kcp is down")

	e = newEnv(t)
	e.id.KCPConfig = &rest.Config{Host: host, TLSClientConfig: rest.TLSClientConfig{CAFile: filepath.Join(t.TempDir(), "missing")}}
	_, err = e.id.Reconcile(context.Background())
	assert.ErrorContains(t, err, "read the kcp CA")
}

func TestKubeconfigReadsCAFile(t *testing.T) {
	e := newEnv(t)
	ca := filepath.Join(t.TempDir(), "ca.crt")
	require.NoError(t, os.WriteFile(ca, []byte("from file"), 0o600))
	e.id.KCPConfig = &rest.Config{Host: host, TLSClientConfig: rest.TLSClientConfig{CAFile: ca}}
	data, err := e.id.kubeconfig()
	require.NoError(t, err)
	cfg, err := clientcmd.Load(data)
	require.NoError(t, err)
	assert.Equal(t, []byte("from file"), cfg.Clusters["kcp"].CertificateAuthorityData)
}
