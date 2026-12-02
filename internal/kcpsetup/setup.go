/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

// Package kcpsetup puts the eventing API into the provider workspace: the
// APIResourceSchemas, the two APIExports and an APIBinding of the eventing
// export in the same workspace, so platform admins can create Subscriptions
// there. Providers bind the other export, to declare what they publish.
package kcpsetup

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"slices"
	"time"

	provider "github.com/platform-mesh/contrib-eventing/config/kcp/provider"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/wait"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	ctrlruntimeclient "sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	// ExportName is the export with Subscription. Only this workspace binds it.
	ExportName = "eventing.platform-mesh.io"
	// ProvidersExportName is the export with EventPublisher, for provider
	// workspaces. Nobody binds it in this workspace.
	ProvidersExportName = "providers.eventing.platform-mesh.io"
	FieldOwner          = "eventing-kcp-setup"
)

// exportNames are the exports the manifests must have, and Apply waits for.
var exportNames = []string{ExportName, ProvidersExportName}

// Objects returns what Apply applies, in order: the schemas, the exports, the
// binding of ExportName.
func Objects() ([]*unstructured.Unstructured, error) {
	files, err := fs.Glob(provider.Manifests, "*.yaml")
	if err != nil {
		return nil, err
	}
	var schemas, exports []*unstructured.Unstructured
	for _, f := range files {
		data, err := provider.Manifests.ReadFile(f)
		if err != nil {
			return nil, err
		}
		objs, err := decode(data)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", f, err)
		}
		for _, o := range objs {
			switch o.GetKind() {
			case "APIResourceSchema":
				schemas = append(schemas, o)
			case "APIExport":
				exports = append(exports, o)
			default:
				return nil, fmt.Errorf("%s: unexpected kind %s", f, o.GetKind())
			}
		}
	}
	if err := checkExports(exports); err != nil {
		return nil, err
	}
	if err := checkSchemas(exports, schemas); err != nil {
		return nil, err
	}

	// No path: the export is in the binding's own workspace.
	binding := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apis.kcp.io/v1alpha2",
		"kind":       "APIBinding",
		"metadata":   map[string]any{"name": ExportName},
		"spec": map[string]any{
			"reference": map[string]any{"export": map[string]any{"name": ExportName}},
		},
	}}
	return append(append(schemas, exports...), binding), nil
}

// checkExports makes sure the manifests have exactly the exports we know.
func checkExports(exports []*unstructured.Unstructured) error {
	got := make([]string, 0, len(exports))
	for _, e := range exports {
		got = append(got, e.GetName())
	}
	slices.Sort(got)
	want := slices.Sorted(slices.Values(exportNames))
	if !slices.Equal(got, want) {
		return fmt.Errorf("want exactly the APIExports %v in the manifests, have %v", want, got)
	}
	return nil
}

// checkSchemas makes sure the exports name only schemas that are applied with
// them, and every schema is exported.
func checkSchemas(exports, schemas []*unstructured.Unstructured) error {
	have := map[string]bool{}
	for _, s := range schemas {
		have[s.GetName()] = false
	}
	for _, export := range exports {
		resources, _, err := unstructured.NestedSlice(export.Object, "spec", "resources")
		if err != nil {
			return err
		}
		if len(resources) == 0 {
			return fmt.Errorf("the APIExport %s has no resources", export.GetName())
		}
		for _, r := range resources {
			name, _, _ := unstructured.NestedString(r.(map[string]any), "schema")
			if _, ok := have[name]; !ok {
				return fmt.Errorf("the APIExport %s names schema %q, which is not in the manifests", export.GetName(), name)
			}
			have[name] = true
		}
	}
	for name, exported := range have {
		if !exported {
			return fmt.Errorf("schema %q is in no APIExport", name)
		}
	}
	return nil
}

func decode(data []byte) ([]*unstructured.Unstructured, error) {
	var objs []*unstructured.Unstructured
	d := utilyaml.NewYAMLOrJSONDecoder(bytes.NewReader(data), 4096)
	for {
		o := &unstructured.Unstructured{}
		if err := d.Decode(&o.Object); err != nil {
			if errors.Is(err, io.EOF) {
				return objs, nil
			}
			return nil, err
		}
		if len(o.Object) > 0 {
			objs = append(objs, o)
		}
	}
}

// Apply server-side applies the objects, then waits until the binding is Ready
// and kcp has created the exports' endpoint slices, which the controllers
// watch through. Schemas are immutable: applying one with a known name but a
// different spec fails.
func Apply(ctx context.Context, c ctrlruntimeclient.Client, objs []*unstructured.Unstructured, poll time.Duration) error {
	for _, o := range objs {
		if err := c.Apply(ctx, ctrlruntimeclient.ApplyConfigurationFromUnstructured(o.DeepCopy()),
			ctrlruntimeclient.FieldOwner(FieldOwner), ctrlruntimeclient.ForceOwnership); err != nil {
			return fmt.Errorf("apply %s %s: %w", o.GetKind(), o.GetName(), err)
		}
	}

	var reason string
	err := wait.PollUntilContextCancel(ctx, poll, true, func(ctx context.Context) (bool, error) {
		b := &unstructured.Unstructured{}
		b.SetAPIVersion("apis.kcp.io/v1alpha2")
		b.SetKind("APIBinding")
		if err := c.Get(ctx, ctrlruntimeclient.ObjectKey{Name: ExportName}, b); err != nil {
			return false, err
		}
		ready, why := readyCondition(b)
		reason = "APIBinding " + ExportName + " not Ready: " + why
		return ready, nil
	})
	if err != nil {
		return fmt.Errorf("%s: %w", reason, err)
	}

	for _, name := range exportNames {
		err = wait.PollUntilContextCancel(ctx, poll, true, func(ctx context.Context) (bool, error) {
			s := &unstructured.Unstructured{}
			s.SetAPIVersion("apis.kcp.io/v1alpha1")
			s.SetKind("APIExportEndpointSlice")
			err := c.Get(ctx, ctrlruntimeclient.ObjectKey{Name: name}, s)
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			return err == nil, err
		})
		if err != nil {
			return fmt.Errorf("APIExportEndpointSlice %s: %w", name, err)
		}
	}
	return nil
}

func readyCondition(o *unstructured.Unstructured) (bool, string) {
	conds, _, _ := unstructured.NestedSlice(o.Object, "status", "conditions")
	for _, c := range conds {
		m, ok := c.(map[string]any)
		if !ok || m["type"] != "Ready" {
			continue
		}
		if m["status"] == "True" {
			return true, ""
		}
		return false, fmt.Sprintf("%v: %v", m["reason"], m["message"])
	}
	return false, "no Ready condition yet"
}
