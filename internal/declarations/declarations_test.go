/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package declarations

import (
	"testing"

	"github.com/stretchr/testify/assert"

	providersv1alpha1 "github.com/platform-mesh/contrib-eventing/api/providers/v1alpha1"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	toolscache "k8s.io/client-go/tools/cache"
)

func publisher(generation, observed int64, ready metav1.ConditionStatus) *providersv1alpha1.EventPublisher {
	ep := &providersv1alpha1.EventPublisher{
		Spec: providersv1alpha1.EventPublisherSpec{
			ServiceAccounts: []string{"ns/sa"},
			APIExport:       "export",
			Types:           []string{"io.example.a"},
		},
	}
	ep.Name = "pub"
	ep.Generation = generation
	ep.SetAnnotations(map[string]string{clusterAnnotation: "prov1"})
	if ready != "" {
		ep.Status.Conditions = []metav1.Condition{{Type: "Ready", Status: ready, ObservedGeneration: observed}}
	}
	return ep
}

func TestStore(t *testing.T) {
	s := New()
	assert.False(t, s.HasSynced())
	s.SetSynced(func() bool { return true })
	assert.True(t, s.HasSynced())

	_, ok := s.Get("prov1", "pub")
	assert.False(t, ok)

	s.set(publisher(1, 1, metav1.ConditionTrue))
	d, ok := s.Get("prov1", "pub")
	assert.True(t, ok)
	assert.Equal(t, Declaration{Ready: true, ServiceAccounts: []string{"ns/sa"}, APIExport: "export", Types: []string{"io.example.a"}, Created: d.Created}, d)
	_, ok = s.Get("prov2", "pub")
	assert.False(t, ok, "the name is only unique in its workspace")

	// The spec changed and the controller hasn't looked at it yet.
	s.set(publisher(2, 1, metav1.ConditionTrue))
	d, _ = s.Get("prov1", "pub")
	assert.False(t, d.Ready)

	s.set(publisher(2, 2, metav1.ConditionFalse))
	d, _ = s.Get("prov1", "pub")
	assert.False(t, d.Ready)

	s.set(publisher(1, 0, ""))
	d, _ = s.Get("prov1", "pub")
	assert.False(t, d.Ready, "no status yet")

	s.delete(toolscache.DeletedFinalStateUnknown{Obj: publisher(1, 1, metav1.ConditionTrue)})
	_, ok = s.Get("prov1", "pub")
	assert.False(t, ok)
}

func binding(cluster, name string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(apiBindingGVK)
	u.SetName(name)
	u.SetAnnotations(map[string]string{clusterAnnotation: cluster})
	return u
}

func TestHasBindings(t *testing.T) {
	s := New()
	assert.False(t, s.hasBindings(), "no shard connected yet")

	s.setBinding(binding("prov1", "providers"))
	s.setBinding(binding("prov2", "providers"))
	s.setBinding(binding("prov1", "providers"))
	assert.True(t, s.hasBindings())

	s.deleteBinding(binding("prov1", "providers"))
	assert.True(t, s.hasBindings())
	s.deleteBinding(toolscache.DeletedFinalStateUnknown{Obj: binding("prov2", "providers")})
	assert.False(t, s.hasBindings())

	s.setBinding("not a binding")
	s.deleteBinding("not a binding")
	assert.False(t, s.hasBindings())
}

func TestStoreIgnoresObjectsWithoutCluster(t *testing.T) {
	s := New()
	ep := publisher(1, 1, metav1.ConditionTrue)
	ep.SetAnnotations(nil)
	s.set(ep)
	_, ok := s.Get("", "pub")
	assert.False(t, ok)
}

func TestStoreOwner(t *testing.T) {
	s := New()
	at := func(cluster, name string, created int64, types ...string) *providersv1alpha1.EventPublisher {
		ep := publisher(1, 1, metav1.ConditionTrue)
		ep.Name = name
		ep.Spec.Types = types
		ep.CreationTimestamp = metav1.Unix(created, 0)
		ep.SetAnnotations(map[string]string{clusterAnnotation: cluster})
		return ep
	}
	_, ok := s.Owner("io.example.a")
	assert.False(t, ok)

	s.set(at("late", "pub", 200, "io.example.a"))
	s.set(at("early", "pub", 100, "io.example.a", "io.example.b"))
	s.set(at("early", "second", 300, "io.example.c"))
	s.set(at("tie-b", "pub", 50, "io.example.d"))
	s.set(at("tie-a", "pub", 50, "io.example.d"))

	for typ, want := range map[string]string{
		"io.example.a": "early",
		"io.example.b": "early",
		"io.example.c": "early",
		"io.example.d": "tie-a",
	} {
		owner, ok := s.Owner(typ)
		assert.True(t, ok, typ)
		assert.Equal(t, want, owner, typ)
	}

	// The owner deletes its declaration; the next one takes the type.
	s.delete(at("early", "pub", 100))
	owner, _ := s.Owner("io.example.a")
	assert.Equal(t, "late", owner)
}
