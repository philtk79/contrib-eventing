# Security

This page explains how eventing keeps events safe, from the moment someone sends one to the moment a subscriber gets it. It covers who is trusted, what is checked at each step, why, and what is still open.

The details live in other pages. This one shows how they fit together. See also the [architecture](architecture.md), the [provider guide](providers.md), the [subscriber guide](subscribing.md) and [ADR 0002](adr/0002-provider-publishing.md).

## TL;DR

- **One front door.** Every event enters through eventing's own ingress. Knative's broker accepts anything that reaches it, so NetworkPolicies make sure only the ingress can reach it, and nothing can reach NATS except Knative's channel.
- **Every sender proves who it is.** A sender shows a Kubernetes ServiceAccount token for the audience `contrib-eventing`. The ingress throws out tokens that can't be valid on its own. It checks the rest with a TokenReview.
- **Every sender may only say what it is allowed to say.**
  - The platform's own adapters post to `/`, and only they may.
  - A provider posts to `/providers/<workspace>/<publisher>`. It may only send:
    - types it declared and owns, never `io.platform-mesh.*` or anything that looks like it;
    - for orgs and accounts that bound its APIExport.
  - The ingress writes `source` itself, so it can't be faked.
- **Labels are signed, and checked again at delivery.** The ingress signs every event's id, type, source, org and account. A delivery guard between Knative and the sinks checks the signature and the Subscription a second time, independent of the Trigger.
- **Events can't be faked, and orgs are kept apart.** See [why events can't be faked](#why-events-cant-be-faked) and [how orgs are kept apart](#how-orgs-are-kept-apart).
- **Only platform admins decide where events go.** Subscriptions live in eventing's own kcp workspace. Their sinks must be on the operator's allowlist, for every org or for some, and use https.
- **The install checks itself.** The chart refuses to install without its prerequisites. `helm test` proves that the broker, the guard and NATS are closed to other pods.
- **Not everything is closed.** Some gaps need changes in Platform Mesh itself. See [what is still open](#what-is-still-open).

## The chain at a glance

```mermaid
flowchart LR
  subgraph Senders
    ad["Platform adapters<br/>(OpenFGA, Keycloak)"]
    pr[Provider]
    ext[Publisher outside the cluster]
  end
  gw["Gateway<br/>(optional route,<br/>host guarded by admission policy)"]
  subgraph Ingress[eventing ingress]
    a1["1 Token precheck<br/>JWT, audience, expiry, signature"]
    a2["2 TokenReview<br/>cached for 1 min"]
    a3["3 Who may say what<br/>adapters: fixed list<br/>providers: declaration, type,<br/>owner, org binding"]
    a4["4 source set,<br/>limits per org and provider,<br/>labels signed"]
  end
  subgraph Knative["Knative + NATS, closed by NetworkPolicies"]
    bi[Broker ingress]
    ch[Channel dispatcher]
    nats[(NATS JetStream)]
    bf[Broker filter]
  end
  guard["Delivery guard<br/>signature, org, type, source,<br/>sink allowed for the org"]
  sink["Subscriber sink<br/>allowlisted host, https"]
  ad --> a1
  pr --> a1
  ext --> gw --> a1
  a1 --> a2 --> a3 --> a4 --> bi
  bi --> ch <--> nats
  ch --> bf --> guard --> sink
```

Each link in the chain only trusts the link before it:

| Link | Accepts traffic only from | Enforced by |
| --- | --- | --- |
| Eventing ingress | Anyone, but checks every request | The ingress' own code |
| Knative broker ingress | The eventing ingress pods | NetworkPolicy `<ns>-<release>-broker-ingress` |
| Channel dispatcher | The broker ingress | NetworkPolicy `<ns>-<release>-channel` |
| NATS | The JetStream channel's controller and dispatcher | NetworkPolicy `<ns>-<release>-nats` |
| Broker filter | The channel dispatcher | NetworkPolicy `<ns>-<release>-broker-filter` |
| Delivery guard | The broker filter, and the channel dispatcher for dead letters | NetworkPolicy `<release>-guard`; the broker filter and the dispatcher may send nowhere else but to each other, the guard, NATS, DNS and the API server (`<ns>-<release>-broker-filter-egress`, `<ns>-<release>-channel-egress`) |
| Subscriber sink | The guard, which sends only what the Trigger matched and the Subscription allows, signed by the ingress | Triggers made by the subscription controller, and the guard |

## Who is trusted

| Who | Trusted for | Why |
| --- | --- | --- |
| Kubernetes API server | Who a token belongs to (TokenReview), and the keys that sign tokens | It issues the tokens |
| kcp | Who may bind which export, and the bindings and AccountInfos of all workspaces | It is the platform's source of truth for orgs and accounts |
| The platform's adapters | Any org, any type | They are part of eventing and read the systems of record themselves |
| Providers | Only what they declared, only for orgs that bound them | They are third parties |
| Platform admins | Where events go (Subscriptions) | Events carry user ids, names and emails |
| Platform operator | The sink allowlist, plain http, the denied namespaces, the route | They own the cluster |
| Event data | Nothing | Nobody checks what a provider puts in `data` |

### What each component holds in kcp

The ingress is the one component reachable from outside, so it holds the least.

| Component | kcp identity | May |
| --- | --- | --- |
| Subscription controller, its `kcp-setup` init container | The provider kubeconfig the operator writes for the ManagedProvider | Everything in eventing's own workspace, nothing elsewhere |
| Ingress | Its own ServiceAccount `contrib-eventing-ingress` in eventing's workspace, Secret `<release>-ingress-kcp` | Read the providers export's endpoint slice and its content (`apiexports/content`, get, list, watch), and the `EventTypeClaims`. No Subscriptions, no APIExports, no Secrets, no writes |
| Delivery guard | Its own ServiceAccount `contrib-eventing-guard` in eventing's workspace, Secret `<release>-guard-kcp` | Read Subscriptions through eventing's export (`apiexports/content`, get, list, watch) and get its endpoint slice by name; it can't list other endpoint slices. Nothing else; no access to the runtime cluster's API at all |
| Ingress, OpenFGA adapter, subscription controller | The `core.platform-mesh.io` connection, read-only | Read bindings and AccountInfos |

The subscription controller keeps the identities of the ingress and the guard the same way. For the ingress: it creates the ServiceAccount, its ClusterRole and binding, and writes a token valid for 24 hours with a kubeconfig into the Secret. The chart creates that Secret empty, so the controller may only get and update it, not create Secrets, and helm removes it on uninstall. It renews the token half way through the life kcp gave it, which may be shorter than asked for, at most every 30 seconds, and resets the role if someone widened it. The kubeconfig reads the token from the file next to it, so the ingress picks up a new one without a restart. Until the Secret is there, on a new install, the ingress answers providers with 503.

Eventing also has to trust whoever can change the cluster itself, such as Flux, cluster admins and anyone who can create pods in eventing's namespace. See [what is still open](#what-is-still-open).

## 1. Reaching the ingress

Inside the cluster, senders post to the Service `<release>-ingress.<namespace>.svc` (`eventing-ingress` with the usual release name). Adapters and providers in the runtime cluster use this.

From outside, the ingress can be exposed at `eventing.services.<baseDomain>` through the platform's Gateway, with `httpRoute.enabled: true`. **It is off by default**, because the Gateway's `terminate-services` listener accepts routes from every namespace:

- Gateway API lets the most specific route win across namespaces. Anyone who could create an HTTPRoute for eventing's host with the path `/providers` would get providers' requests, tokens included. The security test of 2026-12-04 did exactly that.
- When the route is on, the chart also installs a ValidatingAdmissionPolicy `<ns>-<release>-route-host`. It refuses HTTPRoutes and GRPCRoutes from any other namespace that name eventing's host or a wildcard that covers it, such as `*.services.<baseDomain>`.
- A route with no host names takes on the listener's wildcard. Under Gateway API's precedence it always loses against a route with the exact host name, so it can't take eventing's paths.

The real fix, a listener that only takes routes from the right namespaces, is in Platform Mesh (PM-4).

## 2. Authentication: who is sending

Every request needs `Authorization: Bearer <token>`, where the token belongs to a Kubernetes ServiceAccount and has the audience `contrib-eventing`. Otherwise the answer is 401.

The check has three layers, cheapest first:

```mermaid
flowchart TD
  t[Token] --> c{"Seen in the last minute?<br/>(cache, 1000 entries)"}
  c -- yes --> ok[Sender known]
  c -- no --> p{"Precheck, no network call:<br/>a JWT? audience contrib-eventing?<br/>not expired? signed by a cluster key?"}
  p -- no --> r401[401, no TokenReview]
  p -- yes --> s{"Same token already<br/>being reviewed?"}
  s -- yes --> wait[Wait for that answer]
  s -- no --> tr{TokenReview}
  tr -- valid --> ok
  tr -- invalid --> r401
```

- **Precheck.** The ingress reads the cluster's ServiceAccount signing keys from the API server (`/openid/v1/jwks`) and refreshes them every 10 minutes. A token signed with an unknown key id triggers at most one refetch every 30 seconds, so made-up key ids can't flood the API server. Garbage, tokens for another audience, expired tokens and forged signatures never reach the API server. Before this check existed, about 58 bad requests a second slowed a valid token from 0.007 s to 2.4 s.
- **TokenReview.** It makes the real decision. It also catches what a signature can't show: a deleted ServiceAccount, pod or Secret.
- **Cache.** Valid answers are kept for a minute, so a sender that reuses its token costs one TokenReview a minute. Concurrent requests with the same new token share one review.
- If the keys could never be fetched, the precheck skips the signature and the TokenReview decides alone, as before.
- The precheck doesn't check the token's issuer. The signature already ties the token to this cluster.

## 3. Authorization: what the sender may say

The sender is now a user name such as `system:serviceaccount:<namespace>:<name>`. What it may do depends on the path.

### The platform's adapters, at `/`

- The sender must be on the fixed list `--publishers`. The chart fills it with the OpenFGA adapter and, if configured, the Keycloak adapter. Nobody else may post here, providers included (403).
- The event must parse (400) and carry `pmorg` (400).
- Adapters are trusted for every org and type, so nothing else is checked.

### Providers, at `/providers/<cluster>/<name>`

`<cluster>` is the provider's kcp workspace and `<name>` its `EventPublisher`, as the EventPublisher's `status.url` says. The checks run in this order:

| # | Check | Answer if it fails |
| --- | --- | --- |
| 1 | Token valid (section 2) | 401 |
| 2 | The ingress has loaded all EventPublishers and bindings | 503, so the sender retries instead of losing the event |
| 3 | The EventPublisher exists and is `Ready` for its current spec, and its workspace is still a provider's. The sender's ServiceAccount is listed in it, and is not in a denied namespace | 403, the same answer for each, so a sender learns nothing about other providers |
| 4 | The body is a CloudEvent | 400 |
| 5 | The type is declared in this EventPublisher and is not reserved | 403 |
| 6 | No other provider owns the type | 403 |
| 7 | `pmorg` is set, and `pmaccount` is not empty if present | 400 |
| 8 | The org bound the provider's APIExport. For an event with `pmaccount`: the org did, or that account itself did, and the account is in the org | 403 |
| 9 | The ingress sets `source` to `platform-mesh.io/providers/<cluster>/<apiExport>`, replacing whatever was sent | — |

What each rule protects against:

- **Declaration and ServiceAccount (3).** Only the accounts a provider named may speak for it. Naming another provider's ServiceAccount only lets that account send *as you*, never the other way round. The ingress checks the controller's verdict: a declaration whose `spec` changed after the controller last looked at it doesn't count. So a provider can't add something to its declaration and use it before the controller has checked it.
- **Denied namespaces (3).** Anyone who can create a ServiceAccount in a shared namespace could take a name a provider declared. ServiceAccounts in `kube-system`, `kube-public`, `kube-node-lease`, `default`, `knative-eventing`, `nats-io` and `flux-system` never publish for a provider. The operator can add to the list with `providers.deniedNamespaces`; the built-in namespaces stay denied. `platform-mesh-system` is not on it, see [what is still open](#what-is-still-open).
- **Reserved types (5).** `io.platform-mesh.*` belongs to the platform's own events. The check ignores case, dots and dashes, so `io.platform-mesh-iam.…` and `IO.PlatformMesh.…` are refused too.
- **Type owner (6).** A type belongs to the provider workspace that declared it first. Without this, provider B could declare provider A's type and send events that subscribers take for A's. The controller records the owner in an `EventTypeClaim` named after the type, in eventing's workspace, when it first accepts a declaration of the type. If another provider workspace declares the type too at that point, the claim gets no owner and nobody may send the type until an operator assigns it. The controller never changes an owner and never deletes a claim. So the type stays with its owner while the owner replaces its EventPublishers, or has none for a while: B can't take it by declaring it and waiting. `spec.types` can't be changed after creation. The controller marks B's declaration `TypeConflict`, but the ingress doesn't rely on that status: it checks the claim itself, answers 403 for a type with another owner or none, and 503 for a type without a claim. See [type claims](#type-claims) for how an operator assigns a type.
- **Org and account binding (8).** An org only gets a provider's events if it chose to use that provider. The bindings are read live through the core export and are facts the provider can't change. An unbind takes effect in well under a second.
- **Source (9).** Subscribers can tell providers apart by `source`, and can pin it with `filter.sources` (section 6).

The platform does **not** check `data`. A provider that writes one org's data into an event labelled with another org has a bug, and the platform can't catch it.

## 4. Who may be a provider

Declarations are kcp objects, and kcp's own permissions decide who can create one:

- `EventPublisher` is in its own export, `providers.eventing.platform-mesh.io`, separate from the `Subscription` API. A provider can declare what it sends, but can't subscribe to anything.
- Nobody can bind that export by default. The publisher controller grants `bind` to each provider workspace: a ClusterRoleBinding in eventing's workspace for the group `system:cluster:<cluster>`. It removes the grant when the workspace stops being a provider's.
- A workspace counts as a provider's only if it bound `providers.platform-mesh.io` from the cluster that exports `core.platform-mesh.io`. The controller checks the cluster, not the export's name, so an org can't fake it with an export of the same name. Org owners can't create that binding: kcp answers "no permission to bind".
- An EventPublisher in a workspace that is no longer a provider's goes to `NotAProvider`. The ingress then refuses it.

## 5. Inside Knative: no way around the ingress

Knative's broker ingress, its channel and its broker filter accept any event from inside the cluster, and NATS has no authentication. Each part is therefore closed to everything except the part before it (see [the chain at a glance](#the-chain-at-a-glance)):

- Nobody can post to the broker directly and skip the checks.
- Nobody can read every org's events from NATS, or write to or delete the stream.
- Replies are dropped. The guard passes a sink's status back, and for a failure the first KiB of its body for the dead letter sink, but never the body of a 2xx, so never a reply event. The broker ingress wouldn't let a reply in anyway. A subscriber can't inject events into other subscribers' streams.
- Nobody but the broker filter and the channel dispatcher, which sends dead letters, reaches the guard. Both reach nothing but each other, the guard, NATS, DNS and the API server. So a Trigger whose subscriber or dead letter sink was changed by hand still can't send events past the guard.
- The API server's addresses are read from the `kubernetes` Service and Endpoints at install. If they change, Knative's pods lose the API server until the next `helm upgrade`; a stable range can be allowed with `knative.filterEgress.extra`.

These policies cover parts that every Broker in the cluster shares, so Knative must be used by eventing only. The chart refuses to install if another namespace has a Broker. The policies stay behind on uninstall (`helm.sh/resource-policy: keep`), so the Broker is never left open. The README gives the removal order.

NetworkPolicies only work if the CNI enforces them. `helm test` checks that (section 7).

## 6. Delivery: who gets events

- **Only platform admins subscribe.** `Subscription`s live in eventing's provider workspace `root:providers:eventing-<id>`. Its export has no `APIExportPolicy`, so orgs can't bind it. Providers can't reach it, because it's not in the providers export.
- **Sinks are on an allowlist.** Sink and dead letter sink hosts must match `allowedSinkHosts` (exact or `*.suffix`). Otherwise the Subscription is `Ready=False` with `SinkNotAllowed`. An empty list allows no sinks at all.
- **https only.** An `http://` sink or dead letter sink gets `InsecureSink`, unless the operator set `allowPlainHTTPSinks: true`. Events carry user ids, emails and names.
- **Filters.**
  - `filter.types` and `filter.orgs` limit what a Subscription gets.
  - `filter.sources` limits it to some senders. It is safe to rely on, because the ingress sets `source` itself (section 3, check 9).
- **Sinks for some orgs.** An `orgSinkHosts` entry allows a host only for the orgs it lists. A Subscription may use it only if it names its orgs in `filter.orgs` and the entry covers every one. A Subscription without `filter.orgs` needs a platform-wide host.
- **The guard checks every event again.** See [how orgs are kept apart](#how-orgs-are-kept-apart).
- **Redirects aren't followed.** The guard hands a 3xx back to Knative as a failed delivery. A sink can still forward events itself: the allowlist decides who gets events first-hand.

## 7. Install-time checks and `helm test`

These protections depend on the cluster around eventing. The chart checks that cluster rather than trusting an install guide:

| Check | When | What it prevents |
| --- | --- | --- |
| Knative Broker, Trigger and NatsJetStreamChannel exist | install | Installing without the prerequisites |
| No Broker of anyone else | install | Locking out other Brokers, or sharing the broker ingress with them |
| `config-br-default-channel` uses NatsJetStreamChannel | install | Events kept only in memory and lost on a restart |
| The NATS namespace and `config-nats` exist | install | A NATS NetworkPolicy that protects nothing |
| `httpRoute.baseDomain` is set when the route is on | install | A route without the host guard |
| `helm test` | after install | NetworkPolicies that the CNI doesn't enforce |

`helm test <release>` starts a plain pod. The pod checks that it can't connect to the broker ingress, the broker filter, the delivery guard or NATS, and that it *can* reach eventing's ingress. The last check proves that the test's own network works, so "can't connect" means blocked. Run it after every install and upgrade.

## 8. Settings that matter for security

| Chart value | Default | What it does |
| --- | --- | --- |
| `allowedSinkHosts` | `[]` (no sinks) | Hosts that sinks may point at, for every org |
| `orgSinkHosts` | `[]` | Hosts that sinks may point at for the listed orgs only |
| `signing.keyID` | `k1` | The key in `<release>-signing` the ingress signs with |
| `signing.createSecret` | `true` | The chart makes `<release>-signing` at install and reads it back on upgrades. Set `false` with `helm template` or Argo CD, which can't read it back, and create it yourself. A Secret made by hand can't go back to `true` without helm's ownership labels and annotations on it |
| `limits.perOrg`, `limits.perProvider` | 1000 events/s, burst 2000 | Events the ingress lets through per org and per provider workspace; 0 is no limit |
| `knative.filterEgress.enabled` | `true` | Lets the broker filter send only to the guard |
| `allowPlainHTTPSinks` | `false` | Allows `http://` sinks |
| `httpRoute.enabled` | `false` | Exposes the ingress through the Gateway, with the host admission policy |
| `providers.deniedNamespaces` | empty | Namespaces whose ServiceAccounts never publish for a provider, on top of the built-in ones |
| `nats.namespace`, `nats.podLabels`, `nats.port`, `nats.clusterPort` | `nats-io`, the labels of the official NATS chart, `4222`, `6222` | Where the NATS NetworkPolicy applies |
| `core.kubeconfigSecret` | — | Without it, providers can't publish at all |

The local setup (`hack/`) turns on the route and plain-http sinks for the demo. Production shouldn't.

## Why events can't be faked

An event is "faked" if a subscriber gets something that looks like it came from somewhere it didn't. That would take one of these, and each one is blocked:

| To fake an event, someone would have to… | Why that fails |
| --- | --- |
| Post without proving who they are | No valid token, no event (401). The token must belong to a ServiceAccount of this cluster, be meant for `contrib-eventing`, and still be valid |
| Reuse a token meant for another service | The audience must be `contrib-eventing`. Tokens for the API server or other services are refused |
| Post as one of the platform's adapters | Only the adapters' own ServiceAccounts may post to `/`. Their tokens exist only inside the adapter pods (but see F2 under [what is still open](#what-is-still-open)) |
| Post as another provider | A provider's path only accepts the ServiceAccounts that provider listed. Listing someone else's ServiceAccount only lets *them* send as *you* |
| Send a platform event type, such as `membership.granted` | `io.platform-mesh.*` and anything that looks like it is refused for every provider, in the controller and in the ingress |
| Send another provider's event type | A type belongs to the provider that declared it first, as its claim records. The ingress refuses it from anyone else |
| Pretend to be another sender through `source` | The ingress overwrites `source` for every provider event. A subscriber can pin it with `filter.sources` |
| Skip the ingress and post to the broker, the channel or NATS | NetworkPolicies let only the ingress reach the broker, and nothing but Knative reach NATS. `helm test` proves this on every install. A pod that gets past them anyway (F1) can't sign its events, and the guard drops them |
| Change an event's org or type between the ingress and the sink | The labels are signed. The guard drops an event whose signature doesn't match, with `bad_signature` |
| Post straight to the guard | Only the broker filter reaches it, and it needs a valid signature anyway |
| Answer a delivered event with a forged one | The guard drops replies, and the broker ingress wouldn't take them |
| Catch a sender's token on its way in and replay it | Inside the cluster, tokens go straight to the ingress Service. From outside, other namespaces can't put a route on eventing's host. A token is only good for `contrib-eventing` and expires (the provider guide uses one hour) |

What a valid sender *can* still do: send the same event twice (subscribers drop duplicates by `id`), and put anything into `data`. The platform guarantees who sent an event, its type, its org, its account and its source, but not the content.

## How orgs are kept apart

All orgs share one broker, so separation comes from labels that can't be forged on the way in and filters on the way out.

**On the way in, every event is labelled with exactly one org (`pmorg`), and the label is checked:**

- The platform's adapters take the org from where the change happened: the org's OpenFGA store, or the org's Keycloak realm. They are trusted to label correctly.
- A provider may only label an event with an org that bound its APIExport. An org that doesn't use a provider never gets that provider's events, even if the provider names it.
- With `pmaccount`, the account must belong to that org, and the org or that account must have bound the provider. A binding in a sibling account doesn't count.
- The ingress reads bindings and AccountInfos from kcp itself. The provider can't influence them.

**On the way out, nobody gets events they didn't ask for, and only admins can ask:**

- Only platform admins can create Subscriptions. Orgs, accounts and providers can't, because they can't reach eventing's workspace or its export.
- A Subscription with `filter.orgs` becomes a Trigger that matches `pmorg` exactly, so it gets only those orgs' events. Without `filter.orgs` it gets every org's events. Admins choose that on purpose.
- **A second check at delivery.** Every Trigger delivers to the delivery guard, with the Subscription in the path. The guard reads the Subscriptions from kcp itself, never the Triggers, and sends an event on only if its signature is valid and its org, type and source match the Subscription. A Trigger with a wrong or missing org filter, by a bug or by hand, therefore still leaks nothing: the guard drops the event as `org_not_allowed`. The guard is ready only while the eventing export's endpoint slice names at least one shard, and it watches and has loaded the Subscriptions of every shard in it. Otherwise it answers 503 to every event, so Knative waits rather than anything passing unchecked. Every 10 seconds the guard also lists each shard's Subscriptions (pages of 500, at most 10,000 per shard; more make the list fail); a shard that hasn't answered for 2 minutes, because it refuses, throttles or hangs, makes the guard unready too, rather than deliver by Subscriptions that may have changed. The guard also compares each list with what the shard's watch delivered, by resourceVersion. If, between two lists at least 5 seconds apart, the watch delivered nothing new while a Subscription that didn't change still differs from it, the watch is stuck: the guard stops it, counts it in `eventing_guard_watch_restarts_total`, starts it again, and is unready until the new watch has loaded. A watch that keeps delivering is only slow and isn't restarted. So a watch that is stuck while its shard still answers delivers by an old rule for about two checks after the Subscription's last change, usually 10 to 30 seconds; longer if the checks fall behind, and up to the 2 minutes above if the lists fail. If the shard's API server serves the list from the same stuck cache as the watch, the two agree and nothing is noticed. An endpoint slice that can't be read for 2 minutes makes the guard unready as well. Reading the slice and each check time out after 10 seconds, starting a shard's watch after 30. A shard gone from the slice keeps its rules for about 2 minutes, then loses them. While a workspace moves between shards and both have its Subscription, only what both copies allow passes; nothing passes if they name different sinks, which ends in 503 and lost events until the old shard drops its copy, or once either shard says the Subscription is going away.
- **Signed labels.** The ingress signs `id`, `type`, `source`, `pmorg` and `pmaccount` with HMAC-SHA256 and a key from `<release>-signing`, mounted only into the ingress and the guard. The signature travels as `pmsig` and is taken off before the sink. The guard accepts every valid key in the Secret. The ingress and the guard both read the Secret again every 15 seconds; Kubernetes takes a minute or two to update a mounted Secret, and not in every pod at the same moment. To rotate without losing events:
  1. Add a new key, under a new id, to `<release>-signing`.
  2. Wait until every guard pod has it: `eventing_guard_signing_key{key="<new id>"}` is 1, or the guard logs `signing keys changed` with it.
  3. Set `signing.keyID` to the new id with a `helm upgrade`, which restarts the ingress.
  4. Remove the old key once the events signed with it are delivered (a day at most).

  Skipping step 2 costs events: one signed with a key the guard doesn't have yet gets 503 and counts in `eventing_guard_unknown_key_total`, and once Knative's retries are used up, the dead letter, which also passes the guard, gets 503 too. **Never change a key in place**: the guard drops what doesn't verify, and between the two pods seeing the change, every event would. A file in the Secret that isn't a valid key is reported in `eventing_guard_signing_key_errors_total` and the log; the valid keys next to it still count, also when a pod starts, so a removed key is gone even if a broken one was added with it. If the key `signing.keyID` names is removed from the Secret, the ingress refuses events with 503 and logs it, rather than send events no guard accepts. A missing or wrong signature is dropped. The chart makes the first key at install and keeps it. Once the guard runs, an upgrade that can't read the Secret fails rather than make a new key.
- Sinks must be on the operator's allowlist and use https. The allowlist decides where any org's data can go; `orgSinkHosts` entries only for the orgs they list, checked by the controller and again by the guard for each event.
- **Limits per org.** One stream holds all orgs' events. The ingress limits events per org and per provider (429 with `Retry-After`), so one org can't push the others' events out of it.
- Providers can't read events at all. Publishing gives them no way to subscribe.

Org-level self-service subscriptions don't exist yet. When they do, the guard's org check already covers them (see the [roadmap](roadmap.md)).

The isolation e2e (`test/isolation-e2e.sh`) checks all of this on kind: two orgs, Subscriptions for each and for both, a Trigger whose org filter was removed by hand, forged and unsigned events posted straight to the guard, the NetworkPolicy in front of it, and sink hosts allowed for one org.

## Questions and answers

**Can provider A send events for an org that only uses provider B?**
No. The org must have bound A's APIExport (403 otherwise).

**Can a provider send events for one account into another org?**
No. The account must be in `pmorg`, and the org or that account must have bound the provider.

**Can an org stop a provider's events?**
Yes, by removing its binding of the provider's APIExport. That takes effect in well under a second.

**Can a provider see other orgs' events, or other providers' events?**
No. Providers can only publish. Only platform admins subscribe.

**Can a provider make its events look like the platform's?**
No. The reserved prefix is refused, and `source` is always `platform-mesh.io/providers/<workspace>/<apiExport>`. The platform's own events have `platform-mesh.io/orgs/<org>/iam`.

**Can a provider change its declaration to add types, or swap in someone else's ServiceAccount?**
It can't add types: `spec.types` can't change, so new types need a new EventPublisher, which goes through the same checks. It can change `serviceAccounts`, but the ingress ignores the declaration until the controller has accepted the new version. ServiceAccounts in shared namespaces are always refused.

**Can a provider reserve a type name that another provider will need later?**
Yes. The first declaration wins. Providers should name types under their own domain, such as `io.example.…`. A dispute is for the platform operator to resolve.

**Can someone learn about other providers from the ingress' answers?**
Very little. An unknown publisher, a wrong ServiceAccount and a refused namespace all give the same 403. The answer for a type does say that it belongs to another provider.

**Can a subscriber get another subscription's events?**
Only if both point at the same sink. Each Subscription has its own Trigger, and the sink host must be allowlisted.

**Are events encrypted?**
- From outside, the Gateway terminates TLS.
- Delivery to sinks must use https, unless the operator allows http.
- Inside the cluster, from a sender to the ingress and between Knative's parts, traffic is plain HTTP. It is protected by NetworkPolicies, not by encryption. A cluster that needs encryption there needs a CNI or mesh that provides it.

**Where are events stored, and for how long?**
In NATS JetStream, for at most a day (and at most 512 MiB). Eventing doesn't encrypt them at rest. Only Knative's channel can reach NATS.

**What personal data do events carry?**
User ids (the email by default), emails, and first and last names from Keycloak where it has access. That is why sinks need the allowlist and https.

**What happens if a provider's token is stolen?**
The thief can send events as that provider, within its declaration, until the token expires. Projected tokens are short-lived and rotated by the kubelet. Deleting the ServiceAccount or the pod ends the token's validity at the next TokenReview, which happens at most a minute later because of the cache.

**Can someone flood the ingress?**
Bad tokens are thrown out before any call to the API server, so they can't slow down valid senders the way they did before. There is no per-client or per-provider rate limit yet (F6).

**What if the ingress hasn't loaded kcp's state yet, or kcp is unreachable?**
Provider events get 503 until the state has loaded, so senders retry and nothing is accepted on half-loaded data. A watch that stalls later keeps the last state it saw until it recovers.

**Does eventing weaken the rest of the platform?**
It adds no rights to other components and changes nothing in them. Its own kcp connection to the core export can do more than eventing uses (see the [architecture](architecture.md#known-gaps)). Its ClusterRoleBinding lets the ingress create TokenReviews, and nothing else.

## Type claims

Each event type a provider declared has an `EventTypeClaim` in eventing's workspace, named after the type. Only eventing's workspace binds the export with claims, so providers can't see or change them. Platform admins with access to that workspace can.

```
$ kubectl get eventtypeclaims
NAME                              OWNER              OWNER ACTIVE   CONFLICTS   AGE
io.example.sample.ping.v1alpha1   2abc9x7k1mq4z8re   true           1           12d
io.other.thing.v1                                    false          2           3d
io.third.thing.v1                 7pq3m0r9x2kd5tna   false          0           40d
```

- **OWNER** is the logical cluster of the provider workspace that owns the type. Empty means nobody owns it: two provider workspaces declared the type before either had a claim, or an operator took it away.
- **OWNER ACTIVE** is whether that workspace is still a provider's. A claim whose owner is not only blocks the type, for example after the owner's workspace was deleted and made anew with another id.
- **CONFLICTS** counts the EventPublishers in other provider workspaces that declare the type and are refused with `TypeConflict`. `-o wide` lists them as `workspace/eventPublisher`, `-o yaml` shows since when.

The controller rewrites the status every 30 seconds. It creates a claim when a type is first declared: for the provider workspace that declared it if no other one declares it, and without an owner if one does. It never changes an owner and never deletes a claim. That is up to an operator:

- **Assign or hand over** a type by setting the owner to a workspace's logical cluster: `kubectl patch eventtypeclaim <type> --type=merge -p '{"spec":{"owner":"<cluster>"}}'`.
- **Take it away** by setting the owner to `""`. Nobody may send the type until it is assigned again.
- **Forget** a type by deleting its claim. The next declaration claims it anew by the same rule, so this only makes sense once no EventPublisher declares the type any more, or only one.

Within a minute the EventPublishers show the new state; the ingress follows within seconds.

OWNER and CONFLICTS show logical clusters, since that is all eventing sees of a provider workspace. To see which workspace that is, list the workspaces in `root:providers`:

```
$ kubectl get workspaces -o custom-columns=NAME:.metadata.name,CLUSTER:.spec.cluster
NAME                                   CLUSTER
sample-provider-qy1v5rqq173iunm1       2abc9x7k1mq4z8re
```

## What is still open

The security test of 2026-12-04 found eight gaps, F1 to F8. Eventing closed what it can by itself. The rest needs Platform Mesh. Issue drafts PM-1 to PM-4 are written and will be filed there.

| Gap | Risk | Why it is open | Closes with |
| --- | --- | --- | --- |
| **F1** A pod in `platform-mesh-system` with the ingress' labels can post to the broker directly | Anyone who can create pods there can skip every check | The NetworkPolicy can only select by namespace and labels. Eventing has to live in `platform-mesh-system`, because the operator looks up the PlatformMesh in the ManagedProvider's namespace | PM-2 (a namespace per provider). Since milestone 6 B, such a pod can't sign its events, so the guard drops them before any sink; it can still fill the stream |
| **F2** Flux installs provider charts as cluster-admin | A provider's chart can mint a genuine token for any ServiceAccount, eventing's adapters included | Eventing can't tell a genuine token minted this way from a real one | PM-1 |
| **F4 (rest)** `platform-mesh-system` is not denied | Another chart there could create a ServiceAccount with a name a provider declared | Every provider runs there today, so denying it would stop them all | PM-2 and PM-3 (record each provider's runtime namespace) |
| **F5 (rest)** The Gateway listener takes routes from every namespace | Other services' hosts below `*.services.<domain>` can be taken over | Eventing guards only its own host | PM-4 |
| **F6 (rest)** No per-client rate limit | Many valid-looking requests still cost CPU. The ingress limits events per org and per provider, but not requests that fail the checks | Behind the Gateway every external client has the same IP | — |
| **F7 (rest)** NATS has no authentication | Only the NetworkPolicy protects it | Turning it on means changing Knative's own dispatcher pods | — |

Not tested live yet:

- type ownership and denied namespaces with a second real provider (unit tests only);
- whether kcp enforces the immutability rule on `spec.types`;
- whether a provider can write its own EventPublisher's status. The ingress repeats the provider, type, owner and namespace checks itself, so these checks don't depend on the status.
