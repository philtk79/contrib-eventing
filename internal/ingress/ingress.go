/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

// Package ingress is the only way into the broker. It checks who sends an
// event before handing it on; the broker itself accepts anything that reaches
// it, so a NetworkPolicy keeps everyone else out.
package ingress

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	cehttp "github.com/cloudevents/sdk-go/v2/protocol/http"

	"github.com/platform-mesh/contrib-eventing/internal/contract"
	"github.com/platform-mesh/contrib-eventing/internal/signing"
	"go.platform-mesh.io/golang-commons/logger"

	authenticationv1 "k8s.io/api/authentication/v1"
	ctrlruntimeclient "sigs.k8s.io/controller-runtime/pkg/client"
)

// MaxEventBytes caps the body of an event. NATS JetStream, behind the broker,
// takes about 1 MiB per message by default, so a larger event couldn't be
// delivered anyway; reading it whole could take the ingress down, and the
// adapters' events with it.
const MaxEventBytes = 1 << 20

// readBody reads the body, up to MaxEventBytes, so a too large event is turned
// away before it is parsed. It answers 413 for one, and reports false.
func readBody(w http.ResponseWriter, r *http.Request) bool {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxEventBytes))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, fmt.Sprintf("an event may have at most %d bytes", MaxEventBytes), http.StatusRequestEntityTooLarge)
			return false
		}
		http.Error(w, "reading the event failed", http.StatusBadRequest)
		return false
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	return true
}

// Authenticator returns the user a bearer token belongs to.
type Authenticator interface {
	Authenticate(ctx context.Context, token string) (string, error)
}

type Handler struct {
	Auth Authenticator
	// Publishers may send events for any org, to /. These are the platform's
	// own adapters. Providers publish at /providers/<cluster>/<name> instead,
	// see Providers.
	Publishers []string
	// Providers is what the ingress needs to accept provider events. Without
	// it /providers/ answers 404.
	Providers *Providers
	// Signer signs the labels of every accepted event for the delivery
	// guard. Without it events go out unsigned, and the guard drops them.
	Signer *signing.Signer
	// Limits caps events per org and per provider. Nil is no limit.
	Limits *Limits
	// Forward hands an accepted event to the broker.
	Forward func(ctx context.Context, e cloudevents.Event) error
	Log     *logger.Logger
}

// send hands an accepted event of org to the broker, within the limits, and
// answers the request. provider is empty for the platform's own adapters.
func (h *Handler) send(w http.ResponseWriter, r *http.Request, e *cloudevents.Event, sender, org, provider string) {
	if ok, wait := h.Limits.Allow(org, provider); !ok {
		h.Log.Info().Str("sender", sender).Str("provider", provider).Str("org", org).Msg("over the limit")
		w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(wait.Seconds()))))
		http.Error(w, "too many events for this org or provider", http.StatusTooManyRequests)
		return
	}
	if h.Signer != nil {
		if err := h.Signer.Sign(e); err != nil {
			h.Log.Error().Err(err).Msg("unable to sign: set signing.keyID to a key in the Secret")
			http.Error(w, "unable to sign the event", http.StatusServiceUnavailable)
			return
		}
	} else {
		// Whatever a publisher put there must not reach the guard.
		e.SetExtension(signing.Extension, nil)
	}
	if err := h.Forward(r.Context(), *e); err != nil {
		h.Log.Error().Err(err).Str("org", org).Str("id", e.ID()).Msg("forwarding failed")
		http.Error(w, "broker did not accept the event", http.StatusBadGateway)
		return
	}
	h.Log.Info().Str("sender", sender).Str("provider", provider).Str("org", org).Str("type", e.Type()).Str("id", e.ID()).Msg("forwarded")
	w.WriteHeader(http.StatusAccepted)
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "only POST", http.StatusMethodNotAllowed)
		return
	}
	provider, isProvider := strings.CutPrefix(r.URL.Path, providersPath)
	if isProvider && h.Providers == nil {
		http.NotFound(w, r)
		return
	}
	sender, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	if !readBody(w, r) {
		return
	}
	if isProvider {
		h.serveProvider(w, r, sender, provider)
		return
	}
	if !slices.Contains(h.Publishers, sender) {
		h.Log.Info().Str("sender", sender).Msg("rejected sender")
		http.Error(w, sender+" may not publish", http.StatusForbidden)
		return
	}

	e, err := cehttp.NewEventFromHTTPRequest(r)
	if err != nil {
		http.Error(w, "not a CloudEvent: "+err.Error(), http.StatusBadRequest)
		return
	}
	org, _ := e.Extensions()[contract.OrgExtension].(string)
	if org == "" {
		http.Error(w, "missing extension "+contract.OrgExtension, http.StatusBadRequest)
		return
	}
	h.send(w, r, e, sender, org, "")
}

// authenticate answers the request itself if the sender has no valid token.
func (h *Handler) authenticate(w http.ResponseWriter, r *http.Request) (string, bool) {
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || token == "" {
		http.Error(w, "missing bearer token", http.StatusUnauthorized)
		return "", false
	}
	sender, err := h.Auth.Authenticate(r.Context(), token)
	if err != nil {
		h.Log.Info().Err(err).Msg("rejected unauthenticated request")
		http.Error(w, "invalid token", http.StatusUnauthorized)
		return "", false
	}
	return sender, true
}

// TokenReviewer authenticates Kubernetes ServiceAccount tokens that were
// issued for Audience.
type TokenReviewer struct {
	Kube     ctrlruntimeclient.Client
	Audience string
}

func (t *TokenReviewer) Authenticate(ctx context.Context, token string) (string, error) {
	review := &authenticationv1.TokenReview{Spec: authenticationv1.TokenReviewSpec{Token: token, Audiences: []string{t.Audience}}}
	if err := t.Kube.Create(ctx, review); err != nil {
		return "", err
	}
	if !review.Status.Authenticated {
		return "", errors.New(review.Status.Error)
	}
	if !slices.Contains(review.Status.Audiences, t.Audience) {
		return "", errors.New("token is not meant for " + t.Audience)
	}
	return review.Status.User.Username, nil
}
