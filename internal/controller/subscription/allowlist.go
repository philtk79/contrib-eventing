/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package subscription

import (
	"fmt"

	"github.com/platform-mesh/contrib-eventing/api/v1alpha1"
	"github.com/platform-mesh/contrib-eventing/internal/allowlist"
)

// checkSinks returns an error if the sink or the dead letter sink of the
// Subscription is not on the allowlist for the orgs it gets. A Subscription
// without filter.orgs gets every org, so only platform-wide hosts allow it.
// The delivery guard checks each event again.
func checkSinks(sub *v1alpha1.Subscription, allowed allowlist.List) error {
	for _, uri := range sinkURIs(sub) {
		ok, err := allowed.AllowedURL(uri, sub.Spec.Filter.Orgs)
		if err != nil {
			return err
		}
		if !ok {
			if len(sub.Spec.Filter.Orgs) == 0 {
				return fmt.Errorf("sink %s is not allowed by the platform operator for every org; set filter.orgs, or ask for the host to be allowed", uri)
			}
			return fmt.Errorf("sink %s is not allowed by the platform operator for the orgs %v", uri, sub.Spec.Filter.Orgs)
		}
	}
	return nil
}

// checkSchemes returns an error if the sink or the dead letter sink is not
// https. Events carry user ids and, with names, personal data, so they don't
// travel in plain text unless the platform operator allowed it.
func checkSchemes(sub *v1alpha1.Subscription, allowPlainHTTP bool) error {
	for _, uri := range sinkURIs(sub) {
		if err := allowlist.SchemeAllowed(uri, allowPlainHTTP); err != nil {
			return err
		}
	}
	return nil
}

func sinkURIs(sub *v1alpha1.Subscription) []string {
	uris := []string{sub.Spec.Sink.URI}
	if d := sub.Spec.Delivery; d != nil && d.DeadLetterSink != nil {
		uris = append(uris, d.DeadLetterSink.URI)
	}
	return uris
}
