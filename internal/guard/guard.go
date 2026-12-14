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
// Knative doesn't retry it, counted and logged. What passes goes to the sink
// without the signature, and the sink's status goes back to Knative, so
// retries and the dead letter sink work as without the guard.
package guard

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"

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
	DropMalformed      = "malformed"
	DropSignature      = "bad_signature"
	DropOrg            = "org_not_allowed"
	DropType           = "type_not_allowed"
	DropSource         = "source_not_allowed"
	DropSink           = "sink_not_allowed"
	DropNoDeadLetter   = "no_dead_letter_sink"
	maxBody            = 1 << 20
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
)

func init() {
	ctrlmetrics.Registry.MustRegister(forwarded, dropped, sinkErrors)
}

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
	Keys  signing.Keys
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
		h.Log.Info().Str("delivery", name).Msg("no Subscription for this delivery")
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
	if reason := h.check(rule, labels, sig, target); reason != "" {
		h.drop(w, reason, name, labels)
		return
	}

	header := r.Header
	if deadLetter {
		header = errorDestination(r.Header, e, rule.Sink)
	}
	status, err := h.send(r.Context(), target, header, body, e)
	if err != nil {
		sinkErrors.Inc()
		h.Log.Info().Err(err).Str("delivery", name).Str("id", labels.ID).Msg("sink not reached")
		http.Error(w, "sink not reached", http.StatusBadGateway)
		return
	}
	forwarded.Inc()
	if status/100 != 2 {
		sinkErrors.Inc()
	}
	// Only the status goes back. A reply body would be a reply event, which
	// the platform doesn't take.
	w.WriteHeader(status)
}

// check returns why the event may not go to target, or empty if it may.
func (h *Handler) check(rule Rule, l signing.Labels, sig, target string) string {
	switch {
	case l.Org == "":
		return DropMalformed
	case h.Keys.Verify(sig, l) != nil:
		return DropSignature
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
	h.Log.Warn().Str("reason", reason).Str("delivery", name).Str("id", l.ID).Str("org", l.Org).Str("type", l.Type).Str("source", l.Source).Msg("dropped event")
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

// send posts the event to target as it came, without the signature, and
// returns the sink's status.
func (h *Handler) send(ctx context.Context, target string, header http.Header, body []byte, e *cloudevents.Event) (int, error) {
	if strings.HasPrefix(header.Get("Content-Type"), structuredMIMEType) {
		// The signature is in the body.
		e.SetExtension(signing.Extension, nil)
		b, err := json.Marshal(e)
		if err != nil {
			return 0, err
		}
		body = b
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	for k, v := range header {
		if !hopByHop[http.CanonicalHeaderKey(k)] {
			req.Header[k] = v
		}
	}
	resp, err := h.Client.Do(req)
	if err != nil {
		return 0, err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxBody))
	_ = resp.Body.Close()
	return resp.StatusCode, nil
}
