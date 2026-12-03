/*
Copyright The Platform Mesh Authors.
SPDX-License-Identifier: Apache-2.0
*/

package coreindex

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	toolscache "k8s.io/client-go/tools/cache"
)

const core = "corecluster"

func apiBinding(cluster, name, exportName, exportCluster string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{"reference": map[string]any{"export": map[string]any{"name": exportName}}},
	}}
	u.SetName(name)
	u.SetAnnotations(map[string]string{ClusterAnnotation: cluster})
	if exportCluster != "" {
		u.Object["status"] = map[string]any{"apiExportClusterName": exportCluster}
	}
	return u
}

func accountInfo(cluster, typ, name string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{"account": map[string]any{"type": typ, "name": name}},
	}}
	u.SetName("account")
	u.SetAnnotations(map[string]string{ClusterAnnotation: cluster})
	return u
}

// accountIn is the AccountInfo of an account workspace in org.
func accountIn(cluster, name, origin, org string) *unstructured.Unstructured {
	u := accountInfo(cluster, "account", name)
	_ = unstructured.SetNestedField(u.Object, origin, "spec", "account", "originClusterId")
	_ = unstructured.SetNestedField(u.Object, org, "spec", "organization", "name")
	return u
}

func TestProviderWorkspaces(t *testing.T) {
	i := New(core)
	i.setBinding(apiBinding("prov1", "providers.platform-mesh.io", ProvidersExport, core))
	i.setBinding(apiBinding("prov2", "providers.platform-mesh.io", ProvidersExport, core))
	// An org that made its own export of the same name, in its own workspace.
	i.setBinding(apiBinding("evil", "providers.platform-mesh.io", ProvidersExport, "evil"))
	// A binding of something else from the core cluster.
	i.setBinding(apiBinding("org1", "core.platform-mesh.io", "core.platform-mesh.io", core))
	// A binding that isn't bound yet.
	i.setBinding(apiBinding("prov3", "providers.platform-mesh.io", ProvidersExport, ""))

	assert.Equal(t, []string{"prov1", "prov2"}, i.ProviderWorkspaces())
	assert.True(t, i.IsProvider("prov1"))
	assert.False(t, i.IsProvider("evil"), "an export of the same name in another cluster doesn't make a provider")
	assert.False(t, i.IsProvider("org1"))
	assert.False(t, i.IsProvider("prov3"))

	i.deleteBinding(apiBinding("prov1", "providers.platform-mesh.io", ProvidersExport, core))
	assert.Equal(t, []string{"prov2"}, i.ProviderWorkspaces())

	// Bound before, not bound now.
	i.setBinding(apiBinding("prov2", "providers.platform-mesh.io", ProvidersExport, ""))
	assert.Empty(t, i.ProviderWorkspaces())
}

func TestAllowed(t *testing.T) {
	i := New(core)
	i.setAccount(accountInfo("orgA", "org", "acme"))
	i.setAccount(accountInfo("orgB", "org", "globex"))
	i.setAccount(accountInfo("accA", "account", "team"))

	assert.False(t, i.Allowed("prov1", "export1", "acme", ""), "no binding yet")

	i.setBinding(apiBinding("orgA", "export1", "export1", "prov1"))
	assert.True(t, i.Allowed("prov1", "export1", "acme", ""))
	assert.False(t, i.Allowed("prov1", "export1", "globex", ""), "another org")
	assert.False(t, i.Allowed("prov1", "other", "acme", ""), "another export")
	assert.False(t, i.Allowed("prov2", "export1", "acme", ""), "another provider workspace with the same export name")

	// A binding in an account workspace doesn't allow the org as a whole.
	i.setBinding(apiBinding("accA", "export1", "export1", "prov1"))
	assert.False(t, i.Allowed("prov1", "export1", "team", ""))

	// A binding from a workspace without AccountInfo allows nothing.
	i.setBinding(apiBinding("nowhere", "export1", "export1", "prov1"))
	assert.False(t, i.Allowed("prov1", "export1", "", ""))

	// The binding is renamed to point somewhere else: the old pair is gone.
	i.setBinding(apiBinding("orgA", "export1", "export1", "prov2"))
	assert.False(t, i.Allowed("prov1", "export1", "acme", ""))
	assert.True(t, i.Allowed("prov2", "export1", "acme", ""))

	// Unbinding ends the permission, also through a tombstone.
	i.deleteBinding(toolscache.DeletedFinalStateUnknown{Key: "orgA/export1", Obj: apiBinding("orgA", "export1", "export1", "prov2")})
	assert.False(t, i.Allowed("prov2", "export1", "acme", ""))
}

func TestAccountDeleted(t *testing.T) {
	i := New(core)
	i.setAccount(accountInfo("orgA", "org", "acme"))
	i.setBinding(apiBinding("orgA", "export1", "export1", "prov1"))
	assert.True(t, i.Allowed("prov1", "export1", "acme", ""))

	i.deleteAccount(accountInfo("orgA", "org", "acme"))
	assert.False(t, i.Allowed("prov1", "export1", "acme", ""))
}

func TestChanged(t *testing.T) {
	i := New(core)
	assert.Empty(t, i.Changed())
	i.setBinding(apiBinding("prov1", "providers.platform-mesh.io", ProvidersExport, core))
	i.setBinding(apiBinding("prov2", "providers.platform-mesh.io", ProvidersExport, core))
	assert.Len(t, i.Changed(), 1, "changes coalesce")
	<-i.Changed()
	assert.Empty(t, i.Changed())
}

func TestHasSynced(t *testing.T) {
	i := New(core)
	assert.False(t, i.HasSynced())
	i.SetSynced(func() bool { return true })
	assert.True(t, i.HasSynced())
}

func TestAllowedAccount(t *testing.T) {
	i := New(core)
	i.setAccount(accountInfo("orgA", "org", "acme"))
	i.setAccount(accountInfo("orgB", "org", "globex"))
	i.setAccount(accountIn("accA", "team-a", "orgA", "acme"))
	i.setAccount(accountIn("accB", "team-b", "orgA", "acme"))
	i.setAccount(accountIn("accG", "team-g", "orgB", "globex"))

	assert.False(t, i.Allowed("prov1", "export1", "acme", "orgA/team-a"), "no binding yet")

	// An account binding allows that account, and nothing else.
	i.setBinding(apiBinding("accA", "export1", "export1", "prov1"))
	assert.True(t, i.Allowed("prov1", "export1", "acme", "orgA/team-a"))
	assert.False(t, i.Allowed("prov1", "export1", "acme", "orgA/team-b"), "another account of the org")
	assert.False(t, i.Allowed("prov1", "export1", "acme", ""), "the org did not bind")
	assert.False(t, i.Allowed("prov1", "export1", "globex", "orgA/team-a"), "the account is not in that org")
	assert.False(t, i.Allowed("prov2", "export1", "acme", "orgA/team-a"), "another provider")
	assert.False(t, i.Allowed("prov1", "export1", "acme", "orgA/unknown"), "unknown account")

	// An org binding allows the org and all its accounts, and no other org's.
	i.setBinding(apiBinding("orgA", "export1", "export1", "prov1"))
	assert.True(t, i.Allowed("prov1", "export1", "acme", ""))
	assert.True(t, i.Allowed("prov1", "export1", "acme", "orgA/team-b"))
	assert.False(t, i.Allowed("prov1", "export1", "acme", "orgB/team-g"), "an account of another org")
	assert.False(t, i.Allowed("prov1", "export1", "globex", "orgB/team-g"))

	// Deleting the account's AccountInfo ends its permission.
	i.deleteBinding(apiBinding("orgA", "export1", "export1", "prov1"))
	i.deleteAccount(accountIn("accA", "team-a", "orgA", "acme"))
	assert.False(t, i.Allowed("prov1", "export1", "acme", "orgA/team-a"))
}
