/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package allowlist

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAllowed(t *testing.T) {
	l := List{
		Platform: []string{"*.platform.example", "ops.example"},
		Orgs: []OrgHosts{
			{Host: "*.acme.example", Orgs: []string{"acme"}},
			{Host: "shared.example", Orgs: []string{"acme"}},
			{Host: "shared.example", Orgs: []string{"globex"}},
		},
	}
	for _, tc := range []struct {
		host string
		orgs []string
		want bool
	}{
		{"a.platform.example", nil, true},
		{"A.Platform.Example", []string{"acme"}, true},
		{"platform.example", nil, false},
		{"ops.example", nil, true},
		{"x.ops.example", nil, false},
		{"hooks.acme.example", []string{"acme"}, true},
		{"hooks.acme.example", nil, false},
		{"hooks.acme.example", []string{"acme", "globex"}, false},
		{"hooks.acme.example", []string{"globex"}, false},
		{"shared.example", []string{"acme", "globex"}, true},
		{"shared.example", []string{"initech"}, false},
		{"", nil, false},
	} {
		assert.Equal(t, tc.want, l.Allowed(tc.host, tc.orgs), "%s %v", tc.host, tc.orgs)
	}
	assert.False(t, List{}.Allowed("a.example", []string{"acme"}))
	assert.True(t, List{}.Empty())

	ok, err := l.AllowedURL("https://hooks.acme.example:8443/in", []string{"acme"})
	require.NoError(t, err)
	assert.True(t, ok)
	_, err = l.AllowedURL("://", nil)
	require.Error(t, err)
}

func TestParseOrgHosts(t *testing.T) {
	hosts, err := ParseOrgHosts(`[{"host": "*.acme.example", "orgs": ["acme"]}]`)
	require.NoError(t, err)
	assert.Equal(t, []OrgHosts{{Host: "*.acme.example", Orgs: []string{"acme"}}}, hosts)
	hosts, err = ParseOrgHosts(" ")
	require.NoError(t, err)
	assert.Empty(t, hosts)
	_, err = ParseOrgHosts(`[{"host": "a.example"}]`)
	require.Error(t, err, "no orgs")
	_, err = ParseOrgHosts(`{`)
	require.Error(t, err)
}

func TestSchemeAllowed(t *testing.T) {
	require.NoError(t, SchemeAllowed("HTTPS://a.example", false))
	require.Error(t, SchemeAllowed("http://a.example", false))
	require.NoError(t, SchemeAllowed("http://a.example", true))
	require.Error(t, SchemeAllowed("ftp://a.example", true))
	require.Error(t, SchemeAllowed("://", true))
}
