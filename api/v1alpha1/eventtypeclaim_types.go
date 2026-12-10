/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EventTypeClaimSpec says who owns the event type the claim is named after.
type EventTypeClaimSpec struct {
	// Owner is the logical cluster of the provider workspace that owns the
	// type. Only its EventPublishers may declare the type, and only its
	// events of the type reach subscribers. Empty means nobody: the type was
	// contested when it was first declared, or an operator released it. A
	// platform operator assigns, hands over or releases the type by setting
	// it.
	// +optional
	Owner string `json:"owner"`
}

// Conflict is an EventPublisher of another provider workspace that declares
// the claimed type, and is refused with TypeConflict for it.
type Conflict struct {
	// Workspace is the logical cluster of the EventPublisher.
	Workspace string `json:"workspace"`
	// EventPublisher is its name.
	EventPublisher string `json:"eventPublisher"`
	// Since is when the EventPublisher was created.
	Since metav1.Time `json:"since"`
}

// EventTypeClaimStatus shows whether the claim is in use and who else wants
// the type. The controller rewrites it from the current EventPublishers.
type EventTypeClaimStatus struct {
	// OwnerActive is whether the owner is still a provider workspace. A claim
	// whose owner is not only blocks the type; an operator may release it.
	OwnerActive bool `json:"ownerActive"`
	// Conflicts are the EventPublishers of other provider workspaces that
	// declare the type, oldest first.
	// +optional
	Conflicts []Conflict `json:"conflicts,omitempty"`
	// ConflictCount is how many Conflicts there are.
	ConflictCount int `json:"conflictCount"`
	// ConflictList is Conflicts as workspace/eventPublisher, comma separated,
	// for kubectl get -o wide.
	// +optional
	ConflictList string `json:"conflictList,omitempty"`
}

// EventTypeClaim records which provider workspace owns an event type. It is
// named after the type. The controller creates it when a provider workspace
// first declares the type: owned by that workspace if it is the only one that
// declares it, without an owner if others do too. It never changes the owner
// and never deletes a claim: the type stays with its owner even while the
// owner has no EventPublisher for it, so no one can take it over by waiting.
// Only a platform operator changes the owner. Deleting a claim forgets the
// type; the controller then claims it anew by the same rule.
// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Owner",type=string,JSONPath=`.spec.owner`
// +kubebuilder:printcolumn:name="Owner Active",type=boolean,JSONPath=`.status.ownerActive`
// +kubebuilder:printcolumn:name="Conflicts",type=integer,JSONPath=`.status.conflictCount`
// +kubebuilder:printcolumn:name="All Conflicts",type=string,JSONPath=`.status.conflictList`,priority=1
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type EventTypeClaim struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   EventTypeClaimSpec   `json:"spec"`
	Status EventTypeClaimStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type EventTypeClaimList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []EventTypeClaim `json:"items"`
}
