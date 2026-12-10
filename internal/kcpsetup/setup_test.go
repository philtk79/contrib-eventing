/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package kcpsetup

import (
	"context"
	slices "slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	ctrlruntimeclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestObjects(t *testing.T) {
	objs, err := Objects()
	require.NoError(t, err)

	kinds := make([]string, 0, len(objs))
	for _, o := range objs {
		kinds = append(kinds, o.GetKind())
	}
	assert.Equal(t, []string{"APIResourceSchema", "APIResourceSchema", "APIResourceSchema", "APIExport", "APIExport", "APIBinding"}, kinds)

	var exports []string
	for _, o := range objs {
		if o.GetKind() == "APIExport" {
			exports = append(exports, o.GetName())
		}
	}
	assert.ElementsMatch(t, []string{ExportName, ProvidersExportName}, exports)

	binding := objs[len(objs)-1]
	assert.Equal(t, ExportName, binding.GetName(), "only the eventing export is bound here, providers bind the other")
	ref, _, _ := unstructured.NestedMap(binding.Object, "spec", "reference", "export")
	assert.Equal(t, map[string]any{"name": ExportName}, ref, "no path, so the export of the binding's own workspace")
}

func TestCheckSchemas(t *testing.T) {
	export := func(name, schema string) *unstructured.Unstructured {
		e := &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{
			"resources": []any{map[string]any{"schema": schema}},
		}}}
		e.SetName(name)
		return e
	}
	schema := func(name string) *unstructured.Unstructured {
		s := &unstructured.Unstructured{}
		s.SetName(name)
		return s
	}
	exports := []*unstructured.Unstructured{export("a", "v1.a"), export("b", "v1.b")}

	assert.NoError(t, checkSchemas(exports, []*unstructured.Unstructured{schema("v1.a"), schema("v1.b")}))
	assert.ErrorContains(t, checkSchemas(exports, []*unstructured.Unstructured{schema("v1.a"), schema("v0.b")}), `APIExport b names schema "v1.b"`)
	assert.ErrorContains(t, checkSchemas(exports, []*unstructured.Unstructured{schema("v1.a"), schema("v1.b"), schema("v1.c")}), `schema "v1.c" is in no APIExport`)
	assert.ErrorContains(t, checkSchemas([]*unstructured.Unstructured{export("a", "v1.a")}, nil), `APIExport a names schema "v1.a"`)
}

func TestCheckExports(t *testing.T) {
	export := func(name string) *unstructured.Unstructured {
		e := &unstructured.Unstructured{}
		e.SetName(name)
		return e
	}
	assert.NoError(t, checkExports([]*unstructured.Unstructured{export(ProvidersExportName), export(ExportName)}))
	assert.Error(t, checkExports([]*unstructured.Unstructured{export(ExportName)}))
	assert.Error(t, checkExports([]*unstructured.Unstructured{export(ExportName), export(ProvidersExportName), export("third")}))
}

// fakeKCP stands in for kcp: it takes every apply and sets the binding's
// status the way kcp would.
func fakeKCP(t *testing.T, bindingStatus map[string]any, present ...string) ctrlruntimeclient.Client {
	t.Helper()
	applied := map[string]bool{}
	return fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Apply: func(ctx context.Context, c ctrlruntimeclient.WithWatch, obj runtime.ApplyConfiguration, opts ...ctrlruntimeclient.ApplyOption) error {
			applied[obj.(interface{ GetKind() string }).GetKind()] = true
			return nil
		},
		Get: func(ctx context.Context, c ctrlruntimeclient.WithWatch, key ctrlruntimeclient.ObjectKey, obj ctrlruntimeclient.Object, opts ...ctrlruntimeclient.GetOption) error {
			u := obj.(*unstructured.Unstructured)
			switch u.GetKind() {
			case "APIBinding":
				require.True(t, applied["APIBinding"], "binding read before it was applied")
				u.Object["status"] = bindingStatus
				return nil
			case "APIExportEndpointSlice":
				if slices.Contains(present, key.Name) {
					return nil
				}
			}
			return c.Get(ctx, key, obj, opts...)
		},
	}).Build()
}

func TestApply(t *testing.T) {
	objs, err := Objects()
	require.NoError(t, err)
	ready := map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "True"}}}

	require.NoError(t, Apply(context.Background(), fakeKCP(t, ready, ExportName, ProvidersExportName), objs, time.Millisecond))
}

func TestApplyNotReady(t *testing.T) {
	objs, err := Objects()
	require.NoError(t, err)
	notReady := map[string]any{"conditions": []any{map[string]any{
		"type": "Ready", "status": "False", "reason": "APIExportNotFound", "message": "no export",
	}}}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err = Apply(ctx, fakeKCP(t, notReady, ExportName, ProvidersExportName), objs, time.Millisecond)
	assert.ErrorContains(t, err, "APIBinding eventing.platform-mesh.io not Ready: APIExportNotFound: no export")
}

func TestApplyNoEndpointSlice(t *testing.T) {
	objs, err := Objects()
	require.NoError(t, err)
	ready := map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "True"}}}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	assert.ErrorContains(t, Apply(ctx, fakeKCP(t, ready), objs, time.Millisecond), "APIExportEndpointSlice eventing.platform-mesh.io")
}

func TestApplyNoProvidersEndpointSlice(t *testing.T) {
	objs, err := Objects()
	require.NoError(t, err)
	ready := map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "True"}}}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	assert.ErrorContains(t, Apply(ctx, fakeKCP(t, ready, ExportName), objs, time.Millisecond), "APIExportEndpointSlice providers.eventing.platform-mesh.io")
}
