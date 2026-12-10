/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Reasons of the Ready condition.
const (
	ReasonAccepted     = "Accepted"
	ReasonReservedType = "ReservedType"
	ReasonNotAProvider = "NotAProvider"
	// ReasonTypeConflict: another provider declared one of the types first.
	ReasonTypeConflict = "TypeConflict"
	// ReasonServiceAccountNotAllowed: a ServiceAccount is in a namespace that
	// the platform or other providers share.
	ReasonServiceAccountNotAllowed = "ServiceAccountNotAllowed"
)

// EventPublisherSpec says who publishes which events for the provider.
type EventPublisherSpec struct {
	// ServiceAccounts may send events in the provider's name, as
	// namespace/name of ServiceAccounts in the platform's runtime cluster.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:items:Pattern=`^[a-z0-9]([-a-z0-9.]*[a-z0-9])?/[a-z0-9]([-a-z0-9.]*[a-z0-9])?$`
	ServiceAccounts []string `json:"serviceAccounts"`
	// APIExport is the name of the provider's APIExport in this workspace.
	// Only orgs and accounts that bound it receive the provider's events.
	// +kubebuilder:validation:MinLength=1
	APIExport string `json:"apiExport"`
	// Types are the event types the provider sends. They must not start with
	// io.platform-mesh., which is reserved for the platform. Use names under
	// the provider's own domain.
	//
	// A type belongs to the provider workspace that declared it first. The
	// platform records that in an EventTypeClaim named after the type, so
	// types are lowercase names of dot-separated parts, like
	// io.example.thing.created.v1. Types can't be changed: to send new types,
	// create another EventPublisher.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:items:MaxLength=253
	// +kubebuilder:validation:items:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="types can't be changed; create another EventPublisher for new types"
	Types []string `json:"types"`
}

type EventPublisherStatus struct {
	// URL is where the provider posts its events.
	// +optional
	URL string `json:"url,omitempty"`
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// EventPublisher declares the events a provider publishes. The provider
// creates it in its own workspace; the ingress accepts the provider's events
// only while it is Ready.
// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].reason`
// +kubebuilder:printcolumn:name="URL",type=string,JSONPath=`.status.url`
type EventPublisher struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   EventPublisherSpec   `json:"spec"`
	Status EventPublisherStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type EventPublisherList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []EventPublisher `json:"items"`
}
