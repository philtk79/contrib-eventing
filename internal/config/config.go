/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

// Package config holds the settings of each component. The settings every
// Platform Mesh component shares (logging, health probes, shutdown) come
// from golang-commons.
package config

import (
	"os"
	"slices"
	"strings"
	"time"

	"github.com/spf13/pflag"
)

type SubscriptionControllerConfig struct {
	KCPKubeconfig          string
	APIExportEndpointSlice string
	// BrokerNamespace holds the Knative Broker and the Triggers.
	BrokerNamespace string
	// AllowedSinkHosts are the hosts sinks may point at for every org. Empty
	// allows none.
	AllowedSinkHosts []string
	// OrgSinkHosts are hosts for the events of some orgs only, as JSON:
	// [{"host": "*.acme.example", "orgs": ["acme"]}].
	OrgSinkHosts string
	// AllowPlainHTTPSinks lets sinks use http instead of https.
	AllowPlainHTTPSinks bool

	// ProvidersEndpointSlice is the APIExportEndpointSlice EventPublishers are
	// watched through, in the same workspace as APIExportEndpointSlice.
	ProvidersEndpointSlice string
	// CoreKubeconfig reaches the workspace of the core.platform-mesh.io export,
	// to see which workspaces are providers. Empty turns the handling of
	// EventPublishers off.
	CoreKubeconfig    string
	CoreEndpointSlice string
	// IngressURL is where providers post; it goes into the status of their
	// EventPublishers.
	IngressURL string
	// ProviderDeniedNamespaces are runtime namespaces whose ServiceAccounts
	// can't publish for providers, on top of the built-in ones.
	ProviderDeniedNamespaces []string

	// IngressKCPSecret is the Secret in BrokerNamespace the controller writes
	// the ingress' own kcp kubeconfig into, read-only for the providers
	// export. The chart creates it. Empty turns it off.
	// IngressTokenLifetime is how long its token is valid.
	IngressKCPSecret     string
	IngressTokenLifetime time.Duration

	// GuardURL is the delivery guard; every Trigger delivers to it, never to
	// a sink. GuardKCPSecret is the Secret the controller writes the guard's
	// own kcp kubeconfig into, read-only for Subscriptions; empty turns it
	// off. Its token lives as long as the ingress'.
	GuardURL       string
	GuardKCPSecret string
}

// builtinProviderDeniedNamespaces are shared with the platform: anyone who can
// create a ServiceAccount there could take a name a provider declared. They
// are always denied; --provider-denied-namespaces adds to them.
//
// platform-mesh-system belongs on this list but isn't on it: today every
// ManagedProvider has to live next to the PlatformMesh in platform-mesh-system
// (the operator looks the PlatformMesh up in the ManagedProvider's namespace),
// so every provider's ServiceAccounts are there, and eventing's too. Denying it
// would stop all providers. Installs whose providers run elsewhere add it with
// --provider-denied-namespaces. Security test 2026-12-04, finding F4; the fix
// needs Platform Mesh (issue drafts PM-2, PM-3).
var builtinProviderDeniedNamespaces = []string{"kube-system", "kube-public", "kube-node-lease", "default", "knative-eventing", "nats-io", "flux-system"}

// DeniedNamespaces are the built-in denied namespaces and extra.
func DeniedNamespaces(extra []string) []string {
	return slices.Concat(builtinProviderDeniedNamespaces, extra)
}

var deniedNamespacesUsage = "runtime namespaces whose ServiceAccounts can't publish for providers, on top of " + strings.Join(builtinProviderDeniedNamespaces, ", ")

func NewSubscriptionControllerConfig() SubscriptionControllerConfig {
	return SubscriptionControllerConfig{
		KCPKubeconfig:          "/kcp/kubeconfig",
		APIExportEndpointSlice: "eventing.platform-mesh.io",
		BrokerNamespace:        os.Getenv("POD_NAMESPACE"),

		ProvidersEndpointSlice: "providers.eventing.platform-mesh.io",
		CoreEndpointSlice:      "core.platform-mesh.io",
		IngressURL:             "http://eventing-ingress.platform-mesh-system.svc.cluster.local",

		IngressTokenLifetime: 24 * time.Hour,
		GuardURL:             "http://eventing-guard.platform-mesh-system.svc.cluster.local",
	}
}

func (c *SubscriptionControllerConfig) AddFlags(fs *pflag.FlagSet) {
	fs.StringVar(&c.KCPKubeconfig, "kcp-kubeconfig", c.KCPKubeconfig, "kubeconfig for the provider workspace in kcp")
	fs.StringVar(&c.APIExportEndpointSlice, "apiexport-endpointslice", c.APIExportEndpointSlice, "APIExportEndpointSlice to watch Subscriptions through")
	fs.StringVar(&c.BrokerNamespace, "broker-namespace", c.BrokerNamespace, "namespace of the Knative Broker and Triggers (default from POD_NAMESPACE)")
	fs.StringSliceVar(&c.AllowedSinkHosts, "allowed-sink-hosts", c.AllowedSinkHosts, "hosts sinks and dead letter sinks may point at for every org, exact or *.suffix; empty allows none")
	fs.StringVar(&c.OrgSinkHosts, "org-sink-hosts", c.OrgSinkHosts, `hosts sinks may point at for some orgs only, as JSON: [{"host": "*.acme.example", "orgs": ["acme"]}]`)
	fs.BoolVar(&c.AllowPlainHTTPSinks, "allow-plain-http-sinks", c.AllowPlainHTTPSinks, "let sinks and dead letter sinks use http instead of https")
	fs.StringVar(&c.ProvidersEndpointSlice, "providers-endpointslice", c.ProvidersEndpointSlice, "APIExportEndpointSlice to watch EventPublishers through")
	fs.StringVar(&c.CoreKubeconfig, "core-kubeconfig", c.CoreKubeconfig, "kubeconfig for the workspace of the core.platform-mesh.io export, to see which workspaces are providers; empty turns EventPublishers off")
	fs.StringVar(&c.CoreEndpointSlice, "core-endpointslice", c.CoreEndpointSlice, "APIExportEndpointSlice of the core export")
	fs.StringVar(&c.IngressURL, "ingress-url", c.IngressURL, "where providers post events, for the status of their EventPublishers")
	fs.StringSliceVar(&c.ProviderDeniedNamespaces, "provider-denied-namespaces", c.ProviderDeniedNamespaces, deniedNamespacesUsage)
	fs.StringVar(&c.IngressKCPSecret, "ingress-kcp-secret", c.IngressKCPSecret, "existing Secret to write the ingress' read-only kcp kubeconfig into; empty turns it off")
	fs.DurationVar(&c.IngressTokenLifetime, "ingress-token-lifetime", c.IngressTokenLifetime, "how long the kcp tokens of the ingress and the guard are valid; they are renewed at half of it")
	fs.StringVar(&c.GuardURL, "guard-url", c.GuardURL, "the delivery guard, which every Trigger delivers to")
	fs.StringVar(&c.GuardKCPSecret, "guard-kcp-secret", c.GuardKCPSecret, "existing Secret to write the guard's read-only kcp kubeconfig into; empty turns it off")
}

type KCPSetupConfig struct {
	KCPKubeconfig string
	Timeout       time.Duration
}

func NewKCPSetupConfig() KCPSetupConfig {
	return KCPSetupConfig{KCPKubeconfig: "/kcp/kubeconfig", Timeout: 2 * time.Minute}
}

func (c *KCPSetupConfig) AddFlags(fs *pflag.FlagSet) {
	fs.StringVar(&c.KCPKubeconfig, "kcp-kubeconfig", c.KCPKubeconfig, "kubeconfig for the provider workspace in kcp")
	fs.DurationVar(&c.Timeout, "timeout", c.Timeout, "how long to wait for the APIBinding and the APIExportEndpointSlice")
}

// KeycloakConfig is how components reach Keycloak, with a client of the master
// realm that only has view-events and view-users.
type KeycloakConfig struct {
	URL string
	// ClientIDFile and ClientSecretFile are the keys of the mounted Secret, named
	// like the ones Platform Mesh writes for its Keycloak clients.
	ClientIDFile     string
	ClientSecretFile string
	// UserClaim is the claim Platform Mesh uses as user id: email or sub.
	UserClaim string
	// NameTTL is how long a member's profile is remembered for snapshots.
	NameTTL time.Duration
}

func NewKeycloakConfig() KeycloakConfig {
	return KeycloakConfig{
		URL:              "http://keycloak-service.platform-mesh-system.svc.cluster.local:8080/keycloak",
		ClientIDFile:     "/var/run/secrets/keycloak/client_id",
		ClientSecretFile: "/var/run/secrets/keycloak/client_secret",
		UserClaim:        "email",
		NameTTL:          5 * time.Minute,
	}
}

func (c *KeycloakConfig) AddFlags(fs *pflag.FlagSet) {
	fs.StringVar(&c.URL, "keycloak-url", c.URL, "Keycloak URL including its relative path")
	fs.StringVar(&c.ClientIDFile, "keycloak-client-id-file", c.ClientIDFile, "file with the id of the client of the master realm that has view-events and view-users")
	fs.StringVar(&c.ClientSecretFile, "keycloak-client-secret-file", c.ClientSecretFile, "file with the client's secret")
	fs.StringVar(&c.UserClaim, "user-claim", c.UserClaim, "claim Platform Mesh uses as user id, email or sub")
	fs.DurationVar(&c.NameTTL, "name-ttl", c.NameTTL, "how long member profiles are remembered for snapshots")
}

type KeycloakAdapterConfig struct {
	KeycloakConfig
	// SkipRealms are realms that do not belong to an org.
	SkipRealms []string
	IngressURL string
	TokenFile  string
	Interval   time.Duration
	// Namespace holds the adapter's state ConfigMap.
	Namespace string
}

func NewKeycloakAdapterConfig() KeycloakAdapterConfig {
	return KeycloakAdapterConfig{
		KeycloakConfig: NewKeycloakConfig(),
		SkipRealms:     []string{"master", "welcome"},
		IngressURL:     "http://eventing-ingress.platform-mesh-system.svc.cluster.local",
		TokenFile:      "/var/run/secrets/contrib-eventing/token",
		Interval:       5 * time.Second,
		Namespace:      os.Getenv("POD_NAMESPACE"),
	}
}

func (c *KeycloakAdapterConfig) AddFlags(fs *pflag.FlagSet) {
	c.KeycloakConfig.AddFlags(fs)
	fs.StringSliceVar(&c.SkipRealms, "skip-realms", c.SkipRealms, "Keycloak realms that do not belong to an org")
	fs.StringVar(&c.IngressURL, "ingress-url", c.IngressURL, "where to send events")
	fs.StringVar(&c.TokenFile, "token-file", c.TokenFile, "ServiceAccount token the ingress accepts")
	fs.DurationVar(&c.Interval, "interval", c.Interval, "how often to read the events")
	fs.StringVar(&c.Namespace, "namespace", c.Namespace, "namespace of the state ConfigMap (default from POD_NAMESPACE)")
}

type OpenFGAAdapterConfig struct {
	// KeycloakConfig is optional: without the secret file snapshots have no names.
	KeycloakConfig
	OpenFGAURL string
	// SkipStores are OpenFGA stores that do not belong to an org.
	SkipStores []string
	IngressURL string
	TokenFile  string
	Interval   time.Duration
	// Namespace holds the adapter's state ConfigMap.
	Namespace string
	// CoreKubeconfig reaches the workspace of the core.platform-mesh.io export,
	// to read account paths. Empty means events have no accountPath.
	CoreKubeconfig    string
	CoreEndpointSlice string
}

func NewOpenFGAAdapterConfig() OpenFGAAdapterConfig {
	return OpenFGAAdapterConfig{
		KeycloakConfig: NewKeycloakConfig(),
		OpenFGAURL:     "http://openfga.platform-mesh-system.svc.cluster.local:8080",
		SkipStores:     []string{"orgs"},
		IngressURL:     "http://eventing-ingress.platform-mesh-system.svc.cluster.local",
		TokenFile:      "/var/run/secrets/contrib-eventing/token",
		Interval:       5 * time.Second,
		Namespace:      os.Getenv("POD_NAMESPACE"),

		CoreKubeconfig:    "/kcp/kubeconfig",
		CoreEndpointSlice: "core.platform-mesh.io",
	}
}

func (c *OpenFGAAdapterConfig) AddFlags(fs *pflag.FlagSet) {
	c.KeycloakConfig.AddFlags(fs)
	fs.StringVar(&c.OpenFGAURL, "openfga-url", c.OpenFGAURL, "OpenFGA HTTP API")
	fs.StringSliceVar(&c.SkipStores, "skip-stores", c.SkipStores, "OpenFGA stores that do not belong to an org")
	fs.StringVar(&c.IngressURL, "ingress-url", c.IngressURL, "where to send events")
	fs.StringVar(&c.TokenFile, "token-file", c.TokenFile, "ServiceAccount token the ingress accepts")
	fs.DurationVar(&c.Interval, "interval", c.Interval, "how often to read the changelog")
	fs.StringVar(&c.Namespace, "namespace", c.Namespace, "namespace of the state ConfigMap (default from POD_NAMESPACE)")
	fs.StringVar(&c.CoreKubeconfig, "core-kubeconfig", c.CoreKubeconfig, "kubeconfig for the workspace of the core.platform-mesh.io export, to read account paths; empty leaves them out")
	fs.StringVar(&c.CoreEndpointSlice, "core-endpointslice", c.CoreEndpointSlice, "APIExportEndpointSlice to read AccountInfo through")
}

// GuardConfig is the delivery guard's.
type GuardConfig struct {
	ListenAddress string
	// KCPKubeconfig is the guard's own, read-only for Subscriptions through
	// EndpointSlice.
	KCPKubeconfig string
	EndpointSlice string
	// SigningKeys is a directory with the keys the ingress signs with.
	SigningKeys string
	// AllowedSinkHosts, OrgSinkHosts and AllowPlainHTTPSinks as for the
	// subscription controller; the guard checks them again for every event.
	AllowedSinkHosts    []string
	OrgSinkHosts        string
	AllowPlainHTTPSinks bool
	// SinkTimeout is the longest the guard waits for a sink.
	SinkTimeout time.Duration
}

func NewGuardConfig() GuardConfig {
	return GuardConfig{
		ListenAddress: ":8080",
		KCPKubeconfig: "/kcp/kubeconfig",
		EndpointSlice: "eventing.platform-mesh.io",
		SigningKeys:   "/signing",
		SinkTimeout:   5 * time.Minute,
	}
}

func (c *GuardConfig) AddFlags(fs *pflag.FlagSet) {
	fs.StringVar(&c.ListenAddress, "listen-address", c.ListenAddress, "address Knative delivers to")
	fs.StringVar(&c.KCPKubeconfig, "kcp-kubeconfig", c.KCPKubeconfig, "the guard's kubeconfig for eventing's workspace in kcp")
	fs.StringVar(&c.EndpointSlice, "apiexport-endpointslice", c.EndpointSlice, "APIExportEndpointSlice to read Subscriptions through")
	fs.StringVar(&c.SigningKeys, "signing-keys", c.SigningKeys, "directory with the keys the ingress signs events with, one file per key")
	fs.StringSliceVar(&c.AllowedSinkHosts, "allowed-sink-hosts", c.AllowedSinkHosts, "hosts sinks and dead letter sinks may point at for every org, exact or *.suffix; empty allows none")
	fs.StringVar(&c.OrgSinkHosts, "org-sink-hosts", c.OrgSinkHosts, `hosts sinks may point at for some orgs only, as JSON: [{"host": "*.acme.example", "orgs": ["acme"]}]`)
	fs.BoolVar(&c.AllowPlainHTTPSinks, "allow-plain-http-sinks", c.AllowPlainHTTPSinks, "let sinks and dead letter sinks use http instead of https")
	fs.DurationVar(&c.SinkTimeout, "sink-timeout", c.SinkTimeout, "the longest the guard waits for a sink; a Subscription's own timeout is shorter")
}

type IngressConfig struct {
	ListenAddress string
	Audience      string
	// Publishers may send events for any org.
	Publishers    []string
	BrokerIngress string
	// BrokerNamespace holds the Knative Broker.
	BrokerNamespace string

	// Providers publish at /providers/<cluster>/<name>. The ingress reads their
	// EventPublishers through ProvidersEndpointSlice in the workspace of
	// KCPKubeconfig, and the bindings of their exports through CoreEndpointSlice
	// in the workspace of CoreKubeconfig. Without both, /providers/ is off.
	KCPKubeconfig          string
	ProvidersEndpointSlice string
	CoreKubeconfig         string
	CoreEndpointSlice      string
	// ProviderDeniedNamespaces are runtime namespaces whose ServiceAccounts
	// can't publish for providers, on top of the built-in ones.
	ProviderDeniedNamespaces []string

	// SigningKeys is a directory with the keys the ingress signs events
	// with, one file per key, and SigningKeyID the one it signs with. The
	// delivery guard drops events that aren't signed.
	SigningKeys  string
	SigningKeyID string
	// Limits in events per second, with a burst on top; 0 is no limit.
	LimitPerOrg, LimitPerProvider           float64
	LimitPerOrgBurst, LimitPerProviderBurst int
}

func NewIngressConfig() IngressConfig {
	return IngressConfig{
		ListenAddress:   ":8080",
		Audience:        "contrib-eventing",
		BrokerIngress:   "http://broker-ingress.knative-eventing.svc.cluster.local",
		BrokerNamespace: os.Getenv("POD_NAMESPACE"),

		ProvidersEndpointSlice: "providers.eventing.platform-mesh.io",
		CoreEndpointSlice:      "core.platform-mesh.io",
	}
}

func (c *IngressConfig) AddFlags(fs *pflag.FlagSet) {
	fs.StringVar(&c.ListenAddress, "listen-address", c.ListenAddress, "address to accept events on")
	fs.StringVar(&c.Audience, "audience", c.Audience, "audience publishers' tokens must be issued for")
	fs.StringSliceVar(&c.Publishers, "publishers", c.Publishers, "users that may publish for any org")
	fs.StringVar(&c.BrokerIngress, "broker-ingress", c.BrokerIngress, "Knative broker ingress")
	fs.StringVar(&c.BrokerNamespace, "broker-namespace", c.BrokerNamespace, "namespace of the Knative Broker (default from POD_NAMESPACE)")
	fs.StringVar(&c.KCPKubeconfig, "kcp-kubeconfig", c.KCPKubeconfig, "kubeconfig for the provider workspace in kcp, to read EventPublishers; empty turns /providers/ off")
	fs.StringVar(&c.ProvidersEndpointSlice, "providers-endpointslice", c.ProvidersEndpointSlice, "APIExportEndpointSlice to read EventPublishers through")
	fs.StringVar(&c.CoreKubeconfig, "core-kubeconfig", c.CoreKubeconfig, "kubeconfig for the workspace of the core.platform-mesh.io export, to read the bindings of providers' exports; empty turns /providers/ off")
	fs.StringVar(&c.CoreEndpointSlice, "core-endpointslice", c.CoreEndpointSlice, "APIExportEndpointSlice of the core export")
	fs.StringSliceVar(&c.ProviderDeniedNamespaces, "provider-denied-namespaces", c.ProviderDeniedNamespaces, deniedNamespacesUsage)
	fs.StringVar(&c.SigningKeys, "signing-keys", c.SigningKeys, "directory with the keys events are signed with, one file per key; empty sends events unsigned, which the delivery guard drops")
	fs.StringVar(&c.SigningKeyID, "signing-key-id", c.SigningKeyID, "the key in --signing-keys to sign with")
	fs.Float64Var(&c.LimitPerOrg, "limit-per-org", c.LimitPerOrg, "events per second an org may get; 0 is no limit")
	fs.IntVar(&c.LimitPerOrgBurst, "limit-per-org-burst", c.LimitPerOrgBurst, "events an org may get at once on top of --limit-per-org")
	fs.Float64Var(&c.LimitPerProvider, "limit-per-provider", c.LimitPerProvider, "events per second a provider may send; 0 is no limit")
	fs.IntVar(&c.LimitPerProviderBurst, "limit-per-provider-burst", c.LimitPerProviderBurst, "events a provider may send at once on top of --limit-per-provider")
}
