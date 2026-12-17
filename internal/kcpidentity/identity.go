/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

// Package kcpidentity gives the ingress and the delivery guard each their own
// kcp identity. They only read through one export each, and the ingress is the
// one component reachable from outside the cluster, so neither may hold the
// admin kubeconfig of eventing's workspace. The subscription controller, which
// does, keeps a ServiceAccount per component in that workspace that may only
// read the export, and writes a short-lived token for it into a Secret the
// component mounts. The chart creates those Secrets empty, so the controller
// needs no right to create Secrets, and helm removes them on uninstall.
//
// The Secret has the layout of the platform-mesh-operator's connection
// Secrets: kubeconfig, whose user reads the token from the file next to it,
// and token. client-go re-reads the file, so a renewed token takes effect
// without a restart.
package kcpidentity

import (
	"context"
	"fmt"
	"os"
	"time"

	"go.platform-mesh.io/golang-commons/logger"

	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"k8s.io/utils/ptr"
	ctrlruntimeclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const (
	// IngressName and GuardName are the ServiceAccount, ClusterRole and
	// ClusterRoleBinding of the ingress and of the delivery guard in
	// eventing's workspace.
	IngressName = "contrib-eventing-ingress"
	GuardName   = "contrib-eventing-guard"
	// Namespace holds the ServiceAccount in eventing's workspace.
	Namespace = "default"

	// KubeconfigKey and TokenKey are the keys of the Secret.
	KubeconfigKey = "kubeconfig"
	TokenKey      = "token"

	// ExpiresAnnotation is when the token in the Secret expires, RFC 3339.
	ExpiresAnnotation = "eventing.platform-mesh.io/token-expires"
	// IssuedAnnotation is when it was requested, RFC 3339. kcp may give a
	// token a shorter life than asked for; the renewal goes by the real one.
	IssuedAnnotation = "eventing.platform-mesh.io/token-issued"
	// ServiceAccountAnnotation is the UID of the ServiceAccount the token is
	// for. A ServiceAccount made anew invalidates its old tokens.
	ServiceAccountAnnotation = "eventing.platform-mesh.io/service-account-uid"
)

// Identity keeps a component's ServiceAccount, its rights and its token.
type Identity struct {
	// Name is the ServiceAccount, ClusterRole and ClusterRoleBinding.
	Name string
	// KCP is admin in eventing's workspace, KCPConfig its config. The
	// kubeconfig the ingress gets points at the same workspace.
	KCP       ctrlruntimeclient.Client
	KCPConfig *rest.Config
	// Local writes the Secret in the runtime cluster.
	Local ctrlruntimeclient.Client
	// SecretNamespace and SecretName are the Secret the component mounts. It
	// must exist; the controller only fills it in.
	SecretNamespace, SecretName string
	// Export is the export the component reads through, EndpointSlice its
	// APIExportEndpointSlice.
	Export, EndpointSlice string
	// GetSliceOnly is set for a component that only gets its endpoint
	// slice by name and never lists or watches it.
	GetSliceOnly bool
	// ExtraRules are rights in eventing's workspace on top of reading the
	// export.
	ExtraRules []rbacv1.PolicyRule
	// Lifetime is how long a token is asked to be valid. It is renewed half
	// way through the life kcp gave it.
	Lifetime time.Duration
	Log      *logger.Logger
	// Now is time.Now, for tests.
	Now func() time.Time
}

// Rules are all the component may do in eventing's workspace: find the
// virtual workspace of the export, read through it, and ExtraRules. Nothing
// else, not even read anything else in the workspace.
func (i *Identity) Rules() []rbacv1.PolicyRule {
	rules := []rbacv1.PolicyRule{{
		APIGroups:     []string{"apis.kcp.io"},
		Resources:     []string{"apiexportendpointslices"},
		ResourceNames: []string{i.EndpointSlice},
		Verbs:         []string{"get"},
	}}
	if !i.GetSliceOnly {
		// The apiexport provider watches the slice; list and watch can't be
		// limited by name without a field selector, so they reach every
		// endpoint slice in the workspace.
		rules = append(rules, rbacv1.PolicyRule{
			APIGroups: []string{"apis.kcp.io"},
			Resources: []string{"apiexportendpointslices"},
			Verbs:     []string{"list", "watch"},
		})
	}
	rules = append(rules, rbacv1.PolicyRule{
		APIGroups:     []string{"apis.kcp.io"},
		Resources:     []string{"apiexports/content"},
		ResourceNames: []string{i.Export},
		Verbs:         []string{"get", "list", "watch"},
	})
	return append(rules, i.ExtraRules...)
}

// IngressClaimRules let the ingress read who owns which event type.
var IngressClaimRules = []rbacv1.PolicyRule{{
	APIGroups: []string{"eventing.platform-mesh.io"},
	Resources: []string{"eventtypeclaims"},
	Verbs:     []string{"get", "list", "watch"},
}}

// minWait is the least time between two reconciles, so a token that is due
// at once, whatever the reason, can't make Run ask kcp for tokens in a loop.
const minWait = 30 * time.Second

// wait is how long Run waits for the next reconcile.
func wait(next, interval time.Duration) time.Duration {
	return max(min(next, interval), minWait)
}

// Run reconciles until ctx is done: at once, then when the token is due, at
// least every interval, and at most every minWait.
func (i *Identity) Run(ctx context.Context, interval time.Duration) error { // coverage-ignore
	for {
		next, err := i.Reconcile(ctx)
		if err != nil {
			i.Log.Error().Err(err).Str("identity", i.Name).Msg("unable to keep a kcp identity")
			next = minWait
		}
		next = wait(next, interval)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(next):
		}
	}
}

// Reconcile makes sure the ServiceAccount, its rights and a token that is
// not due are there. It returns when the token is due.
func (i *Identity) Reconcile(ctx context.Context) (time.Duration, error) {
	sa, err := i.ensureRBAC(ctx)
	if err != nil {
		return 0, err
	}
	kubeconfig, err := i.kubeconfig()
	if err != nil {
		return 0, err
	}

	secret := &corev1.Secret{}
	if err := i.Local.Get(ctx, ctrlruntimeclient.ObjectKey{Namespace: i.SecretNamespace, Name: i.SecretName}, secret); err != nil {
		if apierrors.IsNotFound(err) {
			return 0, fmt.Errorf("the Secret %s/%s is missing; the chart creates it", i.SecretNamespace, i.SecretName)
		}
		return 0, fmt.Errorf("get Secret %s/%s: %w", i.SecretNamespace, i.SecretName, err)
	}
	if due, ok := i.due(secret, sa, kubeconfig); ok {
		return due, nil
	}

	issued := i.now()
	token, expires, err := i.requestToken(ctx, sa)
	if err != nil {
		return 0, err
	}
	if secret.Annotations == nil {
		secret.Annotations = map[string]string{}
	}
	secret.Annotations[IssuedAnnotation] = issued.UTC().Format(time.RFC3339)
	secret.Annotations[ExpiresAnnotation] = expires.UTC().Format(time.RFC3339)
	secret.Annotations[ServiceAccountAnnotation] = string(sa.UID)
	secret.Data = map[string][]byte{KubeconfigKey: kubeconfig, TokenKey: []byte(token)}
	if err := i.Local.Update(ctx, secret); err != nil {
		return 0, fmt.Errorf("write Secret %s/%s: %w", i.SecretNamespace, i.SecretName, err)
	}
	i.Log.Info().Str("secret", i.SecretNamespace+"/"+i.SecretName).Time("expires", expires).Msg("renewed the kcp token")
	// issued is taken before the request, so the life always looks a little
	// shorter; only a real cut is worth a warning.
	if lifetime := expires.Sub(issued); lifetime < i.Lifetime-time.Minute {
		i.Log.Warn().Dur("asked", i.Lifetime).Dur("got", lifetime).Msg("kcp gave the ingress' token a shorter life than asked for")
	}
	return renewAt(issued, expires).Sub(i.now()), nil
}

// due reports when the token in the Secret needs renewing, and false if it
// already does.
func (i *Identity) due(secret *corev1.Secret, sa *corev1.ServiceAccount, kubeconfig []byte) (time.Duration, bool) {
	if secret.Annotations[ServiceAccountAnnotation] != string(sa.UID) ||
		string(secret.Data[KubeconfigKey]) != string(kubeconfig) || len(secret.Data[TokenKey]) == 0 {
		return 0, false
	}
	issued, err := time.Parse(time.RFC3339, secret.Annotations[IssuedAnnotation])
	if err != nil {
		return 0, false
	}
	expires, err := time.Parse(time.RFC3339, secret.Annotations[ExpiresAnnotation])
	if err != nil {
		return 0, false
	}
	// A token that outlives the lifetime was made before it was shortened.
	if expires.After(i.now().Add(i.Lifetime)) {
		return 0, false
	}
	left := renewAt(issued, expires).Sub(i.now())
	return left, left > 0
}

// renewAt is half way through the life the token got.
func renewAt(issued, expires time.Time) time.Time {
	return issued.Add(expires.Sub(issued) / 2)
}

func (i *Identity) now() time.Time {
	if i.Now != nil {
		return i.Now()
	}
	return time.Now()
}

func (i *Identity) ensureRBAC(ctx context.Context) (*corev1.ServiceAccount, error) {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: Namespace}}
	if err := i.KCP.Create(ctx, ns); err != nil && !apierrors.IsAlreadyExists(err) {
		return nil, fmt.Errorf("create namespace %s: %w", Namespace, err)
	}
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: Namespace, Name: i.Name}}
	if err := i.KCP.Create(ctx, sa); err != nil && !apierrors.IsAlreadyExists(err) {
		return nil, fmt.Errorf("create ServiceAccount %s: %w", i.Name, err)
	}
	if err := i.KCP.Get(ctx, ctrlruntimeclient.ObjectKeyFromObject(sa), sa); err != nil {
		return nil, fmt.Errorf("get ServiceAccount %s: %w", i.Name, err)
	}

	role := &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: i.Name}}
	if _, err := controllerutil.CreateOrUpdate(ctx, i.KCP, role, func() error {
		role.Rules = i.Rules()
		return nil
	}); err != nil {
		return nil, fmt.Errorf("write ClusterRole %s: %w", i.Name, err)
	}
	binding := &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: i.Name}}
	if _, err := controllerutil.CreateOrUpdate(ctx, i.KCP, binding, func() error {
		binding.RoleRef = rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: i.Name}
		binding.Subjects = []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: Namespace, Name: i.Name}}
		return nil
	}); err != nil {
		return nil, fmt.Errorf("write ClusterRoleBinding %s: %w", i.Name, err)
	}
	return sa, nil
}

func (i *Identity) requestToken(ctx context.Context, sa *corev1.ServiceAccount) (string, time.Time, error) {
	tr := &authenticationv1.TokenRequest{
		Spec: authenticationv1.TokenRequestSpec{ExpirationSeconds: ptr.To(int64(i.Lifetime / time.Second))},
	}
	if err := i.KCP.SubResource("token").Create(ctx, sa, tr); err != nil {
		return "", time.Time{}, fmt.Errorf("request a token for ServiceAccount %s: %w", i.Name, err)
	}
	if tr.Status.Token == "" {
		return "", time.Time{}, fmt.Errorf("kcp returned no token for ServiceAccount %s", i.Name)
	}
	return tr.Status.Token, tr.Status.ExpirationTimestamp.Time, nil
}

// kubeconfig points at eventing's workspace, like KCPConfig, and reads the
// token from the file next to it.
func (i *Identity) kubeconfig() ([]byte, error) {
	ca := i.KCPConfig.CAData
	if len(ca) == 0 && i.KCPConfig.CAFile != "" {
		var err error
		if ca, err = os.ReadFile(i.KCPConfig.CAFile); err != nil {
			return nil, fmt.Errorf("read the kcp CA: %w", err)
		}
	}
	cfg := clientcmdapi.Config{
		Clusters: map[string]*clientcmdapi.Cluster{"kcp": {
			Server:                   i.KCPConfig.Host,
			CertificateAuthorityData: ca,
			TLSServerName:            i.KCPConfig.ServerName,
			InsecureSkipTLSVerify:    i.KCPConfig.Insecure,
		}},
		// Relative to the kubeconfig, so the Secret mounts anywhere.
		AuthInfos:      map[string]*clientcmdapi.AuthInfo{i.Name: {TokenFile: TokenKey}},
		Contexts:       map[string]*clientcmdapi.Context{"kcp": {Cluster: "kcp", AuthInfo: i.Name}},
		CurrentContext: "kcp",
	}
	return clientcmd.Write(cfg)
}
