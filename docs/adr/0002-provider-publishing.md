# ADR 0002: Providers publish their own events

| Status  | Proposed   |
|---------|------------|
| Date    | 2026-12-02 |

## Context and Problem Statement

Today only the platform's own adapters publish. The ingress accepts a ServiceAccount token, checks it with a TokenReview, and accepts the sender if its username is on a fixed list (`--publishers`). It requires `pmorg` and checks nothing else: `type` and `source` pass through unchanged.

[Milestone 6](../milestone-6.md) part A lets providers publish their own events. Org isolation requires that a provider:

- may label an event only with orgs, and accounts, that bound its APIExport;
- may send only the types it declared, and never `io.platform-mesh.*`;
- cannot choose `source`.

This ADR decides how a provider authenticates, how it declares what it sends, and how the ingress checks both. It settles decision 1 of milestone 6. Decision 7 is already decided: the bindings are read through the core export.

It describes what is built.

## Decision

1. **Authentication: the provider's ServiceAccount token.**
   - It is a token of a ServiceAccount in the runtime cluster, with audience `contrib-eventing`, checked by the TokenReview the ingress already does (decision 1 a of milestone 6).
   - Successful reviews are cached for a minute, so the ingress no longer makes one review per event.
   - `ManagedProvider` deploys providers into the platform's runtime cluster by default. A provider in another runtime cluster (`runtimeKubeconfigSecretName`) can't publish until we support b) or c) of decision 1.

2. **Declaration: an `EventPublisher` in the provider's workspace.** It is cluster-scoped.

   ```yaml
   apiVersion: providers.eventing.platform-mesh.io/v1alpha1
   kind: EventPublisher
   metadata:
     name: publisher
   spec:
     serviceAccounts:                          # namespace/name in the runtime cluster
       - platform-mesh-system/sample-provider
     apiExport: sample.provider.example.io     # an APIExport in this workspace
     types:
       - io.example.sample.ping.v1alpha1
   status:
     url: http://eventing-ingress.platform-mesh-system.svc.cluster.local/providers/2r8h73m65zf513hz/publisher
     conditions:
       - type: Ready
         status: "True"
         reason: Accepted
   ```

   - **Where events go.** The provider posts its events to `status.url`. The URL contains the workspace's logical cluster and the declaration's name, so the ingress finds the declaration without searching.
   - **No global uniqueness.** A declaration only says which ServiceAccounts may send in this provider's name. The same ServiceAccount may appear in several declarations, and naming someone else's ServiceAccount only lets that account send as you. So one provider can't take over or block another by naming its ServiceAccount, and nothing needs to be unique across providers.

   The eventing controller sets `Ready` and the reason:

   | Reason | Meaning |
   | --- | --- |
   | `Accepted` | The ingress accepts events at `status.url` |
   | `ReservedType` | A type starts with `io.platform-mesh.` |
   | `NotAProvider` | The workspace is not, or no longer, a provider workspace (see 3) |

   The status is looked at again once a minute, because a workspace can stop being a provider's without its declarations changing. Without `Accepted`, `status.url` is empty.

   There is no `ExportNotFound`. Declaring an APIExport that does not exist is harmless: nobody can bind it, so no org is allowed and no event passes. Checking it would need a watch on every provider workspace, for a message that does nothing a missing binding doesn't already do.

3. **A second export, `providers.eventing.platform-mesh.io`, bindable by provider workspaces only.** It carries `EventPublisher` and nothing else. The eventing export with `Subscription` stays bindable only in eventing's own workspace.
   - **Why not the eventing export.** Milestone 6 put the declaration into the eventing export. If providers bound that export, they could also create a `Subscription` with any `filter.orgs`, which only platform admins may do.
   - **Which workspaces are providers.** A workspace counts as a provider's if it has an APIBinding to `providers.platform-mesh.io` whose `status.apiExportClusterName` is the cluster that also exports `core.platform-mesh.io` (`root:platform-mesh-system`). We check the cluster, not the export's name, because an org could create its own export with that name and bind it.
     - The `provider` workspace type binds `providers.platform-mesh.io` by default.
     - Org workspaces don't have that binding, and their owners can't create it: kcp answers "no permission to bind". Tested on a local Platform Mesh.
     - The controller sees these bindings through the core export, which it watches anyway (4).
   - **How the right to bind is granted.** For every provider workspace the controller creates, in eventing's own workspace, a ClusterRoleBinding that gives `bind` on the export to the group `system:cluster:<cluster>`. kcp gives this group to the ServiceAccounts of that workspace when they act in other workspaces. The controller deletes the ClusterRoleBinding when the workspace stops being a provider's, and puts back what someone edited.
     - The grants follow the provider workspaces, not the EventPublishers. A provider must be able to bind the export before it can create its first declaration.
     - Nothing is removed before the list of provider workspaces has loaded, or a restart would take every provider's right away.
     - Only the elected leader of the controller syncs them.
   - **Nothing manual.** Neither the platform operator nor the provider grants anything by hand.
   - **No `APIExportPolicy`.** It grants org workspaces through OpenFGA, and a group for all of `root:providers:*` doesn't exist.
   - **Later.** Part D of milestone 6 can add the provider's `Subscription` type to this export.

4. **Which orgs and accounts may be labelled.** The ingress watches every `APIBinding` and every `AccountInfo` through the read-only core export.

   An APIBinding counts for a declaration if its `status.apiExportClusterName` is the provider's workspace and its export name is `spec.apiExport`. The AccountInfo of the bound workspace then says what the binding covers:
   - **A binding in an org workspace** (`spec.account.type: org`) allows events for that org, with or without `pmaccount`, and for every account of the org.
   - **A binding in an account workspace** allows events for that account only. `pmorg` must be the account's org (`spec.organization.name`), and `pmaccount` is required. A binding in another account of the same org allows nothing for this one.
   - An account the index does not know (no AccountInfo yet, or deleted) is never allowed, even if its org bound the export.

   A binding stops counting as soon as it is deleted. A bind and an unbind reached the watch in under half a second in our test.

5. **The ingress, at `/providers/<cluster>/<name>`:**
   1. **Declaration.** The `EventPublisher` `<name>` in `<cluster>` must exist, be `Ready`, and list the sender's ServiceAccount. Otherwise the ingress answers 403.
   2. **Type.** `type` must be one of the declared types and must not start with `io.platform-mesh.`. Otherwise 403.
   3. **Org and account.** `pmorg` is required (400). `pmaccount`, if present, must be a non-empty string (400). `pmorg`, and `pmaccount` if present, must be allowed by a binding as in 4. Otherwise 403.
   4. **Source.** The ingress sets `source` to `platform-mesh.io/providers/<cluster>/<apiExport>`. Any `source` the provider sent is replaced.
   5. **Before sync.** Until its watches have synced, the ingress answers 503, so senders retry. A 403 for a provider that is only not known yet would drop its events. Right after a restart the informers count as synced before any shard is connected, so the ingress also waits until it has seen an APIBinding of the providers export: every workspace with an EventPublisher has one.
   6. **Declarations that changed.** A declaration whose spec changed since the controller last looked at it (`status.observedGeneration` behind `metadata.generation`) is not accepted. A provider can't widen its types and send them before the controller has checked them.

   7. **Size.** A body over 1 MiB gets 413, before it is parsed. NATS takes about that much per message, so a larger event couldn't be delivered anyway.

   Order of the checks: token (401), size (413), synced (503), declaration and sender (403), the event parses (400), type (403), `pmorg` (400), `pmaccount` (400), org and account (403).

   The platform's adapters keep posting to `/` exactly as today. Provider ServiceAccounts are rejected there, and adapter ServiceAccounts are rejected under `/providers/`.

6. **`pmaccount`** is a new optional extension. It holds the account's `accountId` (`<originClusterId>/<name>`), the same value as `data.accountId` in the contract.

7. **Where the controller runs, and how it finds the core export.**
   - **A second manager in the subscription controller's process.** The subscription controller's manager has exactly one multicluster provider, for the eventing export. The publisher controller watches another export. Making one manager serve two exports would mean changing that setup; a second manager with its own provider and its own leader election lease is a few lines of wiring and leaves the Subscription path as it is. It shares the process, so it has no metrics or probes of its own.
   - **The core export is found by its endpoint slice.** The kubeconfig that the platform-mesh-operator writes for core points at `root:platform-mesh-system`. The controller and the ingress read the APIExportEndpointSlice `core.platform-mesh.io` there, use its virtual workspace URL for the `APIBinding` and `AccountInfo` watches, and take the logical cluster of the export's workspace from the `kcp.io/cluster` annotation of the slice. That cluster is what a provider workspace's `status.apiExportClusterName` has to equal (3).
   - **Without the core kubeconfig, providers can't publish.** The controller then handles no EventPublishers and the ingress has no `/providers/` path. The chart sets both from `core.kubeconfigSecret`.

8. **What the platform guarantees** for a provider event: the type, the org, the account and the source. It does not check or guarantee the data. A provider that puts one org's data into an event labelled with another org has a bug of its own. The contract and the provider guide say so.

## Considered Options

### Authentication

| Option | Good | Bad |
| --- | --- | --- |
| A. ServiceAccount token and TokenReview (chosen) | The ingress already does it; nothing new to run or trust | Only providers in the platform's runtime cluster |
| B. Token of the provider's kcp workspace | Providers anywhere | The ingress has to validate kcp tokens and map them to workspaces |
| C. Client credentials from the platform's IdP | Providers anywhere, standard | A client per provider to manage in Keycloak; nothing ties it to the provider's workspace yet |

B or C can later be added next to A without changing what a declaration means. Only `spec.serviceAccounts` would get siblings.

### Where the declaration lives

| Option | Good | Bad |
| --- | --- | --- |
| A. Own export for providers (chosen) | Providers can't reach `Subscription` | A second export to install and maintain |
| B. In the eventing export | One export, as milestone 6 wrote | Providers could bind it and create Subscriptions for any org, unless the controller rejects every Subscription outside eventing's workspace |
| C. A list the platform operator keeps | No new API | Every provider needs an operator change, and the types change with the provider's releases |

### Who may bind the providers export

| Option | Good | Bad |
| --- | --- | --- |
| A. The controller grants each provider workspace (chosen) | Nothing manual; orgs can't bind at all, and kcp enforces it, not only our code | The controller manages RBAC in its own workspace |
| B. `bind` for `system:authenticated`, and the controller ignores declarations outside provider workspaces | Simplest | Every user can bind; isolation rests on one check in our controller; unsafe once part D adds `Subscription` to the export |
| C. The platform operator grants each provider by hand | No code | A manual step per provider, with the workspace's cluster id |
| D. Add the export to the default bindings of the `provider` workspace type | Cleanest: every provider workspace has it from the start | Changes Platform Mesh itself; fits when eventing moves to core |

### How the ingress finds the declaration

| Option | Good | Bad |
| --- | --- | --- |
| A. By the URL the provider posts to, checked against the declaration's ServiceAccounts (chosen) | No uniqueness across providers; nobody can block or impersonate another provider | The provider reads its URL from the status |
| B. By the sender's ServiceAccount | One URL for everyone | A ServiceAccount must be unique across all declarations; a provider that names another's ServiceAccount blocks it |

### Who may label which org

| Option | Good | Bad |
| --- | --- | --- |
| A. Bindings of the provider's export, read through the core export (chosen, decision 7) | Nothing to set up per provider; covers orgs and accounts | Depends on the core export claiming `apibindings` |
| B. The provider says which orgs it serves | Simple | That is what the ingress has to check, so it can't be the source |

## Consequences

- Good, because a provider publishes with nothing but a ServiceAccount, its APIExport and one declaration.
- Good, because the ingress decides from facts the provider can't change: the TokenReview, the orgs' bindings and the AccountInfo of their workspaces.
- Good, because orgs can't bind the providers export, and `Subscription` stays out of providers' reach until part D decides how they subscribe.
- Bad, because the ingress now needs two kcp connections: the providers export for declarations and the core export for bindings. Until both have synced it accepts no provider events.
- Bad, because the ingress learns about a deleted binding or declaration from a watch. In our tests that took under half a second; a stalled watch keeps the old state until it recovers.
- Event types are owned (changed after the security test of 2026-12-04, finding F3): a type belongs to the workspace whose EventPublisher declared it first, by creation time; `spec.types` is immutable so a later edit can't take a type over. The controller sets `TypeConflict`, and the ingress checks the owner itself. Subscriptions can pin senders with `filter.sources`.
- ServiceAccounts in shared runtime namespaces are refused (`ServiceAccountNotAllowed`, finding F4), in the controller and in the ingress. `platform-mesh-system` is left off the default list on purpose: ManagedProviders have to live there today, so denying it would stop every provider. Tying a provider to its own runtime namespace needs Platform Mesh to record it.
- Still open from the security test: F1, a pod in `platform-mesh-system` with the ingress' labels can post to the broker. Eventing can't move to a namespace of its own while ManagedProviders must sit next to the PlatformMesh. Closing it from eventing's side needs the delivery guard with signed labels (milestone 6 B.3/B.4).
- Bad, because providers outside the platform's runtime cluster can't publish yet.
- Bad, because today an APIBinding in a provider workspace can't be deleted.
  - `pm-openfga-operator` adds the finalizer `core.platform-mesh.io/apibinding-finalizer` to every APIBinding. In a workspace without `AccountInfo` it never removes it again. Seen on a local Platform Mesh, also for eventing's own binding.
  - Until that is fixed in Platform Mesh, uninstall and the e2e remove the finalizer from our own bindings.
