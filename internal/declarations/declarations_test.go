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
	assert.Equal(t, Declaration{Ready: true, ServiceAccounts: []string{"ns/sa"}, APIExport: "export", Types: []string{"io.example.a"}}, d)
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
