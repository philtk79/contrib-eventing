/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package ingress

import (
	"net/http"
	"slices"
	"strings"

	cehttp "github.com/cloudevents/sdk-go/v2/protocol/http"

	"github.com/platform-mesh/contrib-eventing/internal/contract"
	"github.com/platform-mesh/contrib-eventing/internal/declarations"
)

// providersPath is where providers post: /providers/<cluster>/<name>, with the
// logical cluster of the provider's workspace and the name of its
// EventPublisher, as the EventPublisher's status.url says.
const providersPath = "/providers/"

// serviceAccountPrefix is how the API server names the users of ServiceAccounts.
const serviceAccountPrefix = "system:serviceaccount:"

// Declarations are the EventPublishers of all provider workspaces.
type Declarations interface {
	Get(cluster, name string) (declarations.Declaration, bool)
	HasSynced() bool
}

// Claims tell which provider workspace owns an event type.
type Claims interface {
	Owner(typ string) (string, bool)
	HasSynced() bool
}

// Bindings knows which workspaces are providers and which orgs bound them.
type Bindings interface {
	// IsProvider reports whether the workspace is a provider workspace.
	IsProvider(cluster string) bool
	// Allowed reports whether the org bound the APIExport apiExport of the
	// provider workspace.
	Allowed(providerCluster, apiExport, org, account string) bool
	HasSynced() bool
}

// Providers is what the ingress checks provider events against.
type Providers struct {
	Declarations Declarations
	Claims       Claims
	Bindings     Bindings
	// DeniedNamespaces are runtime namespaces whose ServiceAccounts never
	// publish for providers, whatever a declaration says.
	DeniedNamespaces []string
}

func (p *Providers) synced() bool {
	return p.Declarations.HasSynced() && p.Claims.HasSynced() && p.Bindings.HasSynced()
}

// serveProvider checks an event a provider sends, in this order: the
// declaration and the sender (403), the type (403), the org (400, 403). The
// source is the provider's, whatever the event says.
func (h *Handler) serveProvider(w http.ResponseWriter, r *http.Request, sender, path string) {
	cluster, name, ok := strings.Cut(path, "/")
	if !ok || cluster == "" || name == "" || strings.Contains(name, "/") {
		http.NotFound(w, r)
		return
	}
	if !h.Providers.synced() {
		// Answering 403 now would drop events of a provider that is fine; senders
		// retry on 503.
		http.Error(w, "the ingress has not loaded the providers yet", http.StatusServiceUnavailable)
		return
	}

	decl, found := h.Providers.Declarations.Get(cluster, name)
	sa := serviceAccountName(sender)
	ns, _, _ := strings.Cut(sa, "/")
	// Ready is status, which the admin of the provider's workspace can write
	// too. So the ingress checks itself what it can: here that the workspace
	// is still a provider's, below the types and their owner.
	if !found || !decl.Ready || !h.Providers.Bindings.IsProvider(cluster) || sa == "" ||
		!slices.Contains(decl.ServiceAccounts, sa) || slices.Contains(h.Providers.DeniedNamespaces, ns) {
		// One answer for all three, so a sender learns nothing about other
		// providers' declarations.
		h.Log.Info().Str("sender", sender).Str("cluster", cluster).Str("publisher", name).Msg("rejected sender")
		http.Error(w, sender+" may not publish at "+providersPath+cluster+"/"+name, http.StatusForbidden)
		return
	}

	e, err := cehttp.NewEventFromHTTPRequest(r)
	if err != nil {
		http.Error(w, "not a CloudEvent: "+err.Error(), http.StatusBadRequest)
		return
	}
	if contract.IsReservedType(e.Type()) || !slices.Contains(decl.Types, e.Type()) {
		h.Log.Info().Str("sender", sender).Str("cluster", cluster).Str("type", e.Type()).Msg("rejected type")
		http.Error(w, "type "+e.Type()+" is not declared by this publisher", http.StatusForbidden)
		return
	}
	// Checked here as well as by the controller: the ingress doesn't rely on
	// status alone for who owns a type. The controller claims a declaration's
	// types before it accepts it, so a missing claim is one the ingress
	// hasn't seen yet, or one an operator just deleted.
	owner, claimed := h.Providers.Claims.Owner(e.Type())
	if !claimed {
		http.Error(w, "type "+e.Type()+" is not claimed yet", http.StatusServiceUnavailable)
		return
	}
	if owner == "" {
		h.Log.Info().Str("sender", sender).Str("cluster", cluster).Str("type", e.Type()).Msg("rejected type without an owner")
		http.Error(w, "type "+e.Type()+" has no owner; a platform operator has to assign it", http.StatusForbidden)
		return
	}
	if owner != cluster {
		h.Log.Info().Str("sender", sender).Str("cluster", cluster).Str("type", e.Type()).Str("owner", owner).Msg("rejected type of another provider")
		http.Error(w, "type "+e.Type()+" belongs to another provider", http.StatusForbidden)
		return
	}
	org, _ := e.Extensions()[contract.OrgExtension].(string)
	if org == "" {
		http.Error(w, "missing extension "+contract.OrgExtension, http.StatusBadRequest)
		return
	}
	account := ""
	if v, ok := e.Extensions()[contract.AccountExtension]; ok {
		account, _ = v.(string)
		if account == "" {
			http.Error(w, "extension "+contract.AccountExtension+" must be an account id", http.StatusBadRequest)
			return
		}
	}
	if !h.Providers.Bindings.Allowed(cluster, decl.APIExport, org, account) {
		h.Log.Info().Str("sender", sender).Str("cluster", cluster).Str("org", org).Str("account", account).Msg("rejected org or account")
		if account != "" {
			http.Error(w, "account "+account+" of org "+org+" has not bound "+decl.APIExport+", and neither has the org", http.StatusForbidden)
			return
		}
		http.Error(w, "org "+org+" has not bound "+decl.APIExport, http.StatusForbidden)
		return
	}

	e.SetSource(contract.ProviderSource(cluster, decl.APIExport))
	if err := h.Forward(r.Context(), *e); err != nil {
		h.Log.Error().Err(err).Str("org", org).Str("id", e.ID()).Msg("forwarding failed")
		http.Error(w, "broker did not accept the event", http.StatusBadGateway)
		return
	}
	h.Log.Info().Str("sender", sender).Str("provider", cluster).Str("org", org).Str("type", e.Type()).Str("id", e.ID()).Msg("forwarded")
	w.WriteHeader(http.StatusAccepted)
}

// serviceAccountName turns the user of a ServiceAccount token into the
// namespace/name an EventPublisher lists. Other users are empty and match
// nothing.
func serviceAccountName(user string) string {
	rest, ok := strings.CutPrefix(user, serviceAccountPrefix)
	if !ok {
		return ""
	}
	ns, name, _ := strings.Cut(rest, ":")
	return ns + "/" + name
}
