/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

// Package allowlist says which hosts sinks may point at. Events carry user ids,
// so the platform operator decides where they may go: some hosts for every
// org, others only for the orgs they belong to. The controller checks a
// Subscription's sinks against it, and the delivery guard each event again.
package allowlist

import (
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"strings"
)

// OrgHosts are hosts that only the events of some orgs may go to.
type OrgHosts struct {
	// Host is a host name, or *.suffix for every host below suffix.
	Host string   `json:"host"`
	Orgs []string `json:"orgs"`
}

// List is the allowlist. No entries allow nothing.
type List struct {
	// Platform are hosts events of every org may go to, as host names or
	// *.suffix.
	Platform []string
	// Orgs are hosts for the events of some orgs only.
	Orgs []OrgHosts
}

// ParseOrgHosts reads org entries as JSON: [{"host": ..., "orgs": [...]}].
func ParseOrgHosts(s string) ([]OrgHosts, error) {
	if strings.TrimSpace(s) == "" {
		return nil, nil
	}
	var hosts []OrgHosts
	if err := json.Unmarshal([]byte(s), &hosts); err != nil {
		return nil, fmt.Errorf("org sink hosts: %w", err)
	}
	for _, h := range hosts {
		if h.Host == "" || len(h.Orgs) == 0 {
			return nil, fmt.Errorf("org sink hosts: an entry needs a host and orgs, got %+v", h)
		}
	}
	return hosts, nil
}

// Empty reports whether the list allows nothing.
func (l List) Empty() bool { return len(l.Platform) == 0 && len(l.Orgs) == 0 }

// Allowed reports whether events of orgs may go to host. Empty orgs means
// every org, which only platform-wide hosts allow.
func (l List) Allowed(host string, orgs []string) bool {
	host = strings.ToLower(host)
	if host == "" {
		return false
	}
	if slices.ContainsFunc(l.Platform, func(p string) bool { return matches(host, p) }) {
		return true
	}
	if len(orgs) == 0 {
		return false
	}
	var allowed []string
	for _, o := range l.Orgs {
		if matches(host, o.Host) {
			allowed = append(allowed, o.Orgs...)
		}
	}
	for _, org := range orgs {
		if !slices.Contains(allowed, org) {
			return false
		}
	}
	return true
}

// AllowedURL is Allowed for the host of a URL.
func (l List) AllowedURL(uri string, orgs []string) (bool, error) {
	u, err := url.Parse(uri)
	if err != nil {
		return false, fmt.Errorf("sink %q is not a URL", uri)
	}
	return l.Allowed(u.Hostname(), orgs), nil
}

// matches tells whether host is entry: a host name, or *.suffix for every
// host below suffix.
func matches(host, entry string) bool {
	entry = strings.ToLower(entry)
	if suffix, ok := strings.CutPrefix(entry, "*."); ok {
		return strings.HasSuffix(host, "."+suffix)
	}
	return host == entry
}

// SchemeAllowed reports whether a sink URL may be used: https, or http if the
// operator allowed plain http.
func SchemeAllowed(uri string, plainHTTP bool) error {
	u, err := url.Parse(uri)
	if err != nil {
		return fmt.Errorf("sink %q is not a URL", uri)
	}
	switch strings.ToLower(u.Scheme) {
	case "https":
		return nil
	case "http":
		if plainHTTP {
			return nil
		}
		return fmt.Errorf("sink %s is plain http; the platform operator allows https only", uri)
	default:
		return fmt.Errorf("sink %s is neither http nor https", uri)
	}
}
