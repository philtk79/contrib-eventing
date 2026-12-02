/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

// Package v1alpha1 contains the providers.eventing.platform-mesh.io API,
// which providers use to declare the events they publish.
// +kubebuilder:object:generate=true
// +groupName=providers.eventing.platform-mesh.io
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var (
	GroupVersion  = schema.GroupVersion{Group: "providers.eventing.platform-mesh.io", Version: "v1alpha1"}
	SchemeBuilder = runtime.NewSchemeBuilder(addKnownTypes)
	AddToScheme   = SchemeBuilder.AddToScheme
)

func addKnownTypes(scheme *runtime.Scheme) error {
	scheme.AddKnownTypes(GroupVersion, &EventPublisher{}, &EventPublisherList{})
	metav1.AddToGroupVersion(scheme, GroupVersion)
	return nil
}
