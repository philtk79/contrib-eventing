/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

// Package sampleprovider is a provider that publishes its own events, for the
// provider guide and the end-to-end tests. It does what every provider does:
// it has an APIExport, binds the eventing providers export, declares what it
// publishes in an EventPublisher, and posts events to the URL in the
// EventPublisher's status with its ServiceAccount token.
package sampleprovider

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"

	providersv1alpha1 "github.com/platform-mesh/contrib-eventing/api/providers/v1alpha1"
	"github.com/platform-mesh/contrib-eventing/internal/contract"
	"github.com/platform-mesh/contrib-eventing/internal/publish"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/wait"
	ctrlruntimeclient "sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	// ExportName is the provider's APIExport. Orgs that bind it get the
	// provider's events. It has no resources: this provider has no API of its own.
	ExportName = "sample.provider.example.io"
	// EventType is the one type the provider declares.
	EventType = "io.example.sample.ping.v1alpha1"
	// PublisherName is the name of the provider's EventPublisher.
	PublisherName = "sample"

	providersExport = "providers.eventing.platform-mesh.io"
	fieldOwner      = "sample-provider"
)

// Setup puts the provider's objects into its workspace.
type Setup struct {
	// Client is a client for the provider's workspace.
	Client ctrlruntimeclient.Client
	// EventingPath is the path of eventing's workspace, where the providers
	// export is.
	EventingPath string
	// ServiceAccount is the provider's ServiceAccount as namespace/name.
	ServiceAccount string
	Poll           time.Duration
}

// Objects are what the provider applies, in order: its export, the binding of
// the eventing providers export, and the declaration. The declaration can only
// be applied after the binding is Ready.
func (s *Setup) Objects() (export, binding, publisher *unstructured.Unstructured) {
	export = &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apis.kcp.io/v1alpha2",
		"kind":       "APIExport",
		"metadata":   map[string]any{"name": ExportName},
		"spec":       map[string]any{},
	}}
	binding = &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apis.kcp.io/v1alpha2",
		"kind":       "APIBinding",
		"metadata":   map[string]any{"name": providersExport},
		"spec": map[string]any{
			"reference": map[string]any{"export": map[string]any{"path": s.EventingPath, "name": providersExport}},
		},
	}}
	publisher = &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": providersv1alpha1.GroupVersion.String(),
		"kind":       "EventPublisher",
		"metadata":   map[string]any{"name": PublisherName},
		"spec": map[string]any{
			"serviceAccounts": []any{s.ServiceAccount},
			"apiExport":       ExportName,
			"types":           []any{EventType},
		},
	}}
	return export, binding, publisher
}

// Run applies the objects and waits for the binding. Binding is refused until
// the eventing controller has seen that this is a provider workspace, and the
// EventPublisher API is served only after the binding, so both are retried.
func (s *Setup) Run(ctx context.Context) error {
	export, binding, publisher := s.Objects()
	if err := s.apply(ctx, export); err != nil {
		return err
	}
	if err := s.retry(ctx, "bind "+providersExport, func(ctx context.Context) error { return s.apply(ctx, binding) }); err != nil {
		return err
	}
	if err := s.retry(ctx, "wait for the binding", func(ctx context.Context) error {
		b := &unstructured.Unstructured{}
		b.SetAPIVersion("apis.kcp.io/v1alpha2")
		b.SetKind("APIBinding")
		if err := s.Client.Get(ctx, ctrlruntimeclient.ObjectKey{Name: providersExport}, b); err != nil {
			return err
		}
		if phase, _, _ := unstructured.NestedString(b.Object, "status", "phase"); phase != "Bound" {
			return fmt.Errorf("phase %q", phase)
		}
		return nil
	}); err != nil {
		return err
	}
	return s.retry(ctx, "declare the EventPublisher", func(ctx context.Context) error { return s.apply(ctx, publisher) })
}

func (s *Setup) apply(ctx context.Context, o *unstructured.Unstructured) error {
	err := s.Client.Apply(ctx, ctrlruntimeclient.ApplyConfigurationFromUnstructured(o.DeepCopy()),
		ctrlruntimeclient.FieldOwner(fieldOwner), ctrlruntimeclient.ForceOwnership)
	if err != nil {
		return fmt.Errorf("apply %s %s: %w", o.GetKind(), o.GetName(), err)
	}
	return nil
}

// retry runs f until it succeeds or ctx is done, and returns the last error.
func (s *Setup) retry(ctx context.Context, what string, f func(context.Context) error) error {
	var last error
	err := wait.PollUntilContextCancel(ctx, s.Poll, true, func(ctx context.Context) (bool, error) {
		last = f(ctx)
		return last == nil, nil
	})
	if err != nil {
		return fmt.Errorf("%s: %w (last error: %v)", what, err, last)
	}
	return nil
}

// ErrNotReady is returned while the EventPublisher is not Ready.
var ErrNotReady = errors.New("the EventPublisher is not ready")

// PublisherURL reads where the provider posts its events from the status of its
// EventPublisher.
func PublisherURL(ctx context.Context, c ctrlruntimeclient.Client) (string, error) {
	ep := &providersv1alpha1.EventPublisher{}
	if err := c.Get(ctx, ctrlruntimeclient.ObjectKey{Name: PublisherName}, ep); err != nil {
		return "", err
	}
	cond := meta.FindStatusCondition(ep.Status.Conditions, "Ready")
	if cond == nil || cond.Status != "True" || ep.Status.URL == "" {
		return "", ErrNotReady
	}
	return ep.Status.URL, nil
}

// CachedURL remembers the URL f returned for ttl, so that emitting an event
// does not read the EventPublisher from kcp every time. Errors are not cached.
// A real provider reads the URL regularly, as this does, because it can change.
func CachedURL(f func(context.Context) (string, error), ttl time.Duration) func(context.Context) (string, error) {
	var (
		mu      sync.Mutex
		url     string
		expires time.Time
	)
	return func(ctx context.Context) (string, error) {
		mu.Lock()
		defer mu.Unlock()
		if url != "" && time.Now().Before(expires) {
			return url, nil
		}
		u, err := f(ctx)
		if err != nil {
			url = ""
			return "", err
		}
		url, expires = u, time.Now().Add(ttl)
		return u, nil
	}
}

// Handler emits events when asked to:
//
//	POST /emit?org=<org>[&account=<account id>][&type=<type>][&source=<source>]
//
// It answers with what the ingress answered. type and source exist to show
// what the ingress does with an undeclared type and a source the provider
// chose; a real provider has no reason to set them.
type Handler struct {
	// URL returns where to post events.
	URL       func(ctx context.Context) (string, error)
	Publisher *publish.Publisher
	// Ready is true once Setup has run.
	Ready func() bool
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == "/healthz":
		w.WriteHeader(http.StatusOK)
		return
	case r.URL.Path != "/emit":
		http.NotFound(w, r)
		return
	case r.Method != http.MethodPost:
		http.Error(w, "only POST", http.StatusMethodNotAllowed)
		return
	case !h.Ready():
		http.Error(w, "not set up yet", http.StatusServiceUnavailable)
		return
	}
	q := r.URL.Query()
	org := q.Get("org")
	if org == "" {
		http.Error(w, "missing org", http.StatusBadRequest)
		return
	}
	typ := q.Get("type")
	if typ == "" {
		typ = EventType
	}
	source := q.Get("source")
	if source == "" {
		source = "sample-provider"
	}
	url, err := h.URL(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}

	e := cloudevents.NewEvent()
	e.SetID(randomID())
	e.SetType(typ)
	e.SetSource(source)
	e.SetTime(time.Now())
	e.SetExtension(contract.OrgExtension, org)
	if account := q.Get("account"); account != "" {
		e.SetExtension(contract.AccountExtension, account)
	}
	if err := e.SetData(cloudevents.ApplicationJSON, map[string]string{"message": "ping for " + org}); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if err := h.Publisher.Publish(r.Context(), url, e); err != nil {
		var se *publish.StatusError
		if errors.As(err, &se) {
			http.Error(w, se.Message, se.Code)
			return
		}
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	w.WriteHeader(http.StatusAccepted)
	_, _ = fmt.Fprintln(w, e.ID())
}

func randomID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
