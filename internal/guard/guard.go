/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

// Package guard is the delivery guard: the last step before an event leaves
// the platform. Every Trigger delivers to the guard instead of to the
// Subscription's sink, with the Subscription in the path. The guard checks the
// event again, by rules it reads from the Subscriptions themselves, and only
// then sends it on. So an event of one org reaches another org's sink only if
// both the Trigger's filter and the guard are wrong.
//
// It checks, for each event: the ingress' signature over the labels, the org,
// the type and the source against the Subscription, and the sink against the
// allowlist for the event's org. What fails is dropped: answered with 202, so
// Knative doesn't retry it, counted and logged. A signature with a key the
// guard doesn't have yet gets 503 instead: during a key rotation the ingress
// may sign with the new key before the guard has read it. What passes goes to
// the sink without the signature. The sink's status goes back to Knative, and
// for a failure the start of its body too, so retries and the dead letter sink
// work as without the guard.
package guard

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	cehttp "github.com/cloudevents/sdk-go/v2/protocol/http"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/platform-mesh/contrib-eventing/internal/allowlist"
	"github.com/platform-mesh/contrib-eventing/internal/delivery"
	"github.com/platform-mesh/contrib-eventing/internal/signing"
	"go.platform-mesh.io/golang-commons/logger"

	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
)

// Reasons an event is dropped, the label of the drop counter.
const (
	DropMalformed    = "malformed"
	DropSignature    = "bad_signature"
	DropOrg          = "org_not_allowed"
	DropType         = "type_not_allowed"
	DropSource       = "source_not_allowed"
	DropSink         = "sink_not_allowed"
	DropNoDeadLetter = "no_dead_letter_sink"
	// unknownKey is no drop: Knative retries until the guard has the key.
	unknownKey = "unknown_key"
	maxBody    = 1 << 20
	// maxErrorBody is how much of a failed sink's answer goes back to
	// Knative, which puts it in the dead letter's knativeerrordata. Knative
	// v1.23 reads a failed answer whole before it cuts it, so this cap is
	// what protects the broker filter and the channel dispatcher.
	maxErrorBody       = 1 << 10
	signatureHeader    = "Ce-" + signing.Extension
	structuredMIMEType = "application/cloudevents+json"
	errorDestExtension = "knativeerrordest"
	errorDestHeader    = "Ce-" + errorDestExtension
)

var (
	forwarded = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "eventing_guard_forwarded_total",
		Help: "Events the delivery guard sent to a sink, whatever the sink answered.",
	})
	dropped = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "eventing_guard_dropped_total",
		Help: "Events the delivery guard dropped, by reason. Anything but zero for org_not_allowed or bad_signature needs a look.",
	}, []string{"reason"})
	sinkErrors = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "eventing_guard_sink_errors_total",
		Help: "Events a sink didn't accept or couldn't be reached for. Knative retries them.",
	})
	unknownKeys = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "eventing_guard_unknown_key_total",
		Help: "Events signed with a key the guard doesn't have, answered with 503 so Knative retries. Expected only for a minute or two during a key rotation.",
	})
	signingKeys = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "eventing_guard_signing_key",
		Help: "1 for each signing key the guard has. During a rotation, the ingress may sign with a new key only once every guard has it.",
	}, []string{"key"})
	keyErrors = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "eventing_guard_signing_key_errors_total",
		Help: "Reads of the signing keys that found a file that isn't a valid key, or no valid key at all. The guard keeps the valid keys.",
	})
	watchRestarts = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "eventing_guard_watch_restarts_total",
		Help: "Watches of a shard's Subscriptions that the guard started again because they fell behind what the shard lists.",
	})
)

func init() {
	ctrlmetrics.Registry.MustRegister(forwarded, dropped, sinkErrors, unknownKeys, signingKeys, keyErrors, watchRestarts)
}

// KeysLoaded reports the keys the guard has now.
func KeysLoaded(ids []string) {
	signingKeys.Reset()
	for _, id := range ids {
		signingKeys.WithLabelValues(id).Set(1)
	}
}

// KeysBroken counts a read of the keys that found a broken file.
func KeysBroken() { keyErrors.Inc() }

// NewClient is the client the guard sends with. It doesn't follow redirects:
// the allowlist covers the sink's own host, and a redirect elsewhere goes back
// to Knative as the sink's answer, a failed delivery.
func NewClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout:       timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// RuleSource gives the rule of a Subscription by its delivery name.
type RuleSource interface {
	Get(name string) (Rule, bool)
	HasSynced() bool
}

// Handler is the guard.
type Handler struct {
	// Keys are the keys the ingress signs with.
	Keys  signing.Verifier
	Rules RuleSource
	// Sinks is the allowlist, checked for the org of each event.
	Sinks          allowlist.List
	AllowPlainHTTP bool
	Client         *http.Client
	Log            *logger.Logger
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "only POST", http.StatusMethodNotAllowed)
		return
	}
	name, deadLetter := strings.CutPrefix(r.URL.Path, delivery.GuardDeadLetterPath)
	if !deadLetter {
		var ok bool
		if name, ok = strings.CutPrefix(r.URL.Path, delivery.GuardSinkPath); !ok {
			http.NotFound(w, r)
			return
		}
	}
	if !h.Rules.HasSynced() {
		// Not knowing the Subscriptions yet is no reason to let anything
		// through, nor to lose it: Knative tries again.
		http.Error(w, "not ready", http.StatusServiceUnavailable)
		return
	}
	rule, ok := h.Rules.Get(name)
	if !ok {
		// Usually a Subscription the guard hasn't seen yet. If it is gone,
		// the controller deletes its Trigger soon.
		h.Log.Info().Str("delivery", clip(name)).Msg("no Subscription for this delivery")
		http.Error(w, "unknown subscription", http.StatusServiceUnavailable)
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
	if err != nil || len(body) > maxBody {
		h.drop(w, DropMalformed, name, signing.Labels{})
		return
	}
	parse := r.Clone(r.Context())
	parse.Body = io.NopCloser(bytes.NewReader(body))
	e, err := cehttp.NewEventFromHTTPRequest(parse)
	if err != nil {
		h.drop(w, DropMalformed, name, signing.Labels{})
		return
	}
	labels := signing.LabelsOf(e)
	sig, _ := e.Extensions()[signing.Extension].(string)
	target := rule.Sink
	if deadLetter {
		target = rule.DeadLetterSink
	}
	switch reason := h.check(rule, labels, sig, target); reason {
	case "":
	case unknownKey:
		unknownKeys.Inc()
		h.Log.Info().Str("delivery", clip(name)).Str("id", clip(labels.ID)).Str("key", keyID(sig)).Msg("signed with a key the guard doesn't have yet")
		http.Error(w, "unknown signing key", http.StatusServiceUnavailable)
		return
	default:
		h.drop(w, reason, name, labels)
		return
	}

	header := r.Header
	if deadLetter {
		header = errorDestination(r.Header, e, rule.Sink)
	}
	answer, err := h.send(r.Context(), target, header, body, e)
	if err != nil {
		sinkErrors.Inc()
		h.Log.Info().Err(err).Str("delivery", clip(name)).Str("id", clip(labels.ID)).Msg("sink not reached")
		http.Error(w, "sink not reached", http.StatusBadGateway)
		return
	}
	forwarded.Inc()
	if answer.status/100 == 2 {
		// Only the status goes back. A body would be a reply event, which
		// the platform doesn't take.
		w.WriteHeader(answer.status)
		return
	}
	sinkErrors.Inc()
	// The start of the body tells the dead letter sink what went wrong.
	if answer.contentType != "" {
		w.Header().Set("Content-Type", answer.contentType)
	}
	w.WriteHeader(answer.status)
	_, _ = w.Write(answer.body)
}

// check returns why the event may not go to target, or empty if it may.
func (h *Handler) check(rule Rule, l signing.Labels, sig, target string) string {
	if l.Org == "" {
		return DropMalformed
	}
	if err := h.Keys.Verify(sig, l); errors.Is(err, signing.ErrUnknownKey) {
		return unknownKey
	} else if err != nil {
		return DropSignature
	}
	switch {
	case rule.Orgs != nil && !rule.Orgs[l.Org]:
		return DropOrg
	case !rule.Types[l.Type]:
		return DropType
	case rule.Sources != nil && !rule.Sources[l.Source]:
		return DropSource
	case target == "":
		return DropNoDeadLetter
	}
	if ok, err := h.Sinks.AllowedURL(target, []string{l.Org}); err != nil || !ok {
		return DropSink
	}
	if allowlist.SchemeAllowed(target, h.AllowPlainHTTP) != nil {
		return DropSink
	}
	return ""
}

func (h *Handler) drop(w http.ResponseWriter, reason, name string, l signing.Labels) {
	dropped.WithLabelValues(reason).Inc()
	h.Log.Warn().Str("reason", reason).Str("delivery", clip(name)).Str("id", clip(l.ID)).Str("org", clip(l.Org)).Str("type", clip(l.Type)).Str("source", clip(l.Source)).Msg("dropped event")
	// Accepted, so Knative doesn't retry an event that will never pass.
	w.WriteHeader(http.StatusAccepted)
}

// errorDestination names the Subscription's sink as the destination that
// failed, where Knative named the guard. The dead letter sink then sees the
// sink it knows.
func errorDestination(h http.Header, e *cloudevents.Event, sink string) http.Header {
	h = h.Clone()
	if h.Get(errorDestHeader) != "" {
		h.Set(errorDestHeader, sink)
	}
	if _, ok := e.Extensions()[errorDestExtension]; ok {
		e.SetExtension(errorDestExtension, sink)
	}
	return h
}

// hopByHop are headers the guard doesn't pass on: the connection's own, and
// the signature, which is no business of the sink.
var hopByHop = map[string]bool{
	"Connection": true, "Keep-Alive": true, "Proxy-Authenticate": true, "Proxy-Authorization": true,
	"Te": true, "Trailer": true, "Transfer-Encoding": true, "Upgrade": true, "Content-Length": true,
	http.CanonicalHeaderKey(signatureHeader): true,
}

const (
	// maxLoggedKeyID and maxLogged are as many bytes of a field as go into
	// the log: the fields come from whoever sent the event.
	maxLoggedKeyID = 32
	maxLogged      = 256
)

// keyID is the key part of a signature, for the log.
func keyID(sig string) string {
	id, _, _ := strings.Cut(sig, ".")
	return clipTo(id, maxLoggedKeyID)
}

// clip shortens a field from the event for the log.
func clip(s string) string { return clipTo(s, maxLogged) }

// clipTo cuts s to at most n bytes, not inside a UTF-8 character, and marks
// the cut.
func clipTo(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n] + "…"
}

// sinkAnswer is what the guard passes back of the sink's answer.
type sinkAnswer struct {
	status      int
	contentType string
	// body is the start of the body, kept only for a failure.
	body []byte
}

// send posts the event to target as it came, without the signature, and
// returns the sink's answer.
func (h *Handler) send(ctx context.Context, target string, header http.Header, body []byte, e *cloudevents.Event) (sinkAnswer, error) {
	if strings.HasPrefix(header.Get("Content-Type"), structuredMIMEType) {
		// The signature is in the body.
		e.SetExtension(signing.Extension, nil)
		b, err := json.Marshal(e)
		if err != nil {
			return sinkAnswer{}, err
		}
		body = b
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		return sinkAnswer{}, err
	}
	for k, v := range header {
		if !hopByHop[http.CanonicalHeaderKey(k)] {
			req.Header[k] = v
		}
	}
	resp, err := h.Client.Do(req)
	if err != nil {
		return sinkAnswer{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	a := sinkAnswer{status: resp.StatusCode}
	if a.status/100 != 2 {
		a.contentType = resp.Header.Get("Content-Type")
		a.body, _ = io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
	}
	// Read the rest, so the connection can be used again.
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxBody))
	return a, nil
}
