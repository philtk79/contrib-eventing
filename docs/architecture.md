# Architecture

This page explains the parts of the eventing module and how an event travels through them. The reasons behind the choices are in the [decision records](adr/).

## TL;DR

Eventing tells other systems when something changes in the platform, so they don't have to poll for it.

- **Sources.** An adapter watches a system of record and turns each change into an event. Today that is who is a member of which account and who joined or left an org (OpenFGA changelog), and who logged in (Keycloak event store). After a membership change it also sends the full member list of the account, with names from Keycloak where it has access, so a consumer can catch up even if it missed events.
- **Events.** Every event has the same shape: a type, an id, the org it belongs to, and the data (CloudEvents over HTTP, see the [contract](contract.md)).
- **Ingress.** All events enter through one front door. It checks who is sending before it accepts anything (Kubernetes token review, behind the platform's Gateway).
- **Broker.** The broker stores each event before it says "accepted", so a restart loses nothing (Knative Eventing with a NATS JetStream channel). It keeps events for a day.
- **Subscriptions.** A platform admin declares which event types go to which URL, optionally limited to some orgs (a kcp API). A controller turns each one into a delivery rule in the broker (a Knative Trigger).
- **Delivery.** The broker sends every event to each matching subscriber with an HTTP POST, through the delivery guard, which checks the event's org and signature a second time. If the subscriber fails, it retries with growing pauses, then hands the event to a dead letter address if one is set.
- **Guarantees.** An event arrives at least once and in no particular order. Subscribers should ignore duplicates by event id.
- **Safety.** Subscribers can only be on hosts the platform operator allows, for all orgs or for some. Their replies are dropped. Network rules keep anyone from skipping the front door (Kubernetes NetworkPolicies). The whole chain is in [security](security.md).
- **Optional.** Eventing is a separate module. It changes nothing in the rest of the platform, which works the same without it.

## The parts

```mermaid
flowchart LR
  subgraph PM[Platform Mesh]
    fga[(OpenFGA)]
    kc[(Keycloak)]
    info["AccountInfo<br/>in every account workspace"]
  end
  subgraph Admin["root:providers:eventing-&lt;id&gt;"]
    sub[Subscription]
  end
  subgraph Module[Eventing module]
    adapter[OpenFGA adapter]
    kcadapter[Keycloak adapter]
    ing[Ingress]
    ctrl[Subscription controller]
    guard[Delivery guard]
  end
  subgraph Knative[Knative Eventing]
    bi[Broker ingress]
    ch[("Channel<br/>NATS JetStream")]
    filter["Broker filter<br/>one Trigger per Subscription"]
  end
  fga -- changelog and members --> adapter
  info -. "watched through core.platform-mesh.io" .-> adapter
  kc -- "login events, names" --> kcadapter
  kc -. "names and logins, optional" .-> adapter
  kcadapter -- events --> ing
  adapter -- events --> ing
  ing -- checked sender --> bi
  bi -- stored --> ch
  ch -- per Trigger, with retries --> filter
  filter --> guard
  guard -- "signature, org, type checked" --> sink[Subscriber endpoint]
  guard -. after the last retry .-> dls[Dead letter sink]
  sub -. watched by .-> ctrl
  sub -. watched by .-> guard
  ctrl -. Trigger .-> filter
```

Only the solid arrows carry events, and NetworkPolicies let each part of
Knative be reached only from the part before it (see
[how it plugs in](#how-it-plugs-in)).

| Part | What it does | Who builds it |
| --- | --- | --- |
| OpenFGA adapter | Reads the OpenFGA changelog and turns membership changes into events, plus a snapshot of the members of each changed account and an event when a user joins or leaves the org. With Keycloak access it also sends the snapshots of a user's accounts after their first login. If it can reach Keycloak (`view-users`), the snapshot has emails and first and last names; with the `email` claim the emails are always there | us |
| Keycloak adapter | Reads the login events stored by each org realm and turns them into `user.loggedin` events. Its Keycloak client only has `view-events` and `view-users` | us |
| Ingress | Checks who is sending, limits events per org and provider, signs the labels, then hands the event to the broker. Reachable through the platform's Gateway | us |
| Subscription API | A kcp resource for platform admins in the eventing workspace: event types, optional orgs, target URL, retry settings | us |
| Subscription controller | Checks the sink against the operator's allowlist, turns each Subscription into a Knative Trigger and reports status back | us |
| Delivery guard | Gets every delivery from Knative, checks the event against the Subscription it reads itself, and only then sends it to the sink | us |
| Delivery | Fan-out, filtering by type, retries, dead letters | Knative Eventing, with NATS JetStream as the broker's channel |

## An event, step by step

Example: Alice is made a member of account `team-a` in org `acme`.

```mermaid
sequenceDiagram
  autonumber
  participant P as Portal / iam-service
  participant F as OpenFGA
  participant A as OpenFGA adapter
  participant I as Ingress
  participant K as Knative and JetStream
  participant S as Subscriber
  P->>F: write role tuple
  loop every few seconds
    A->>F: read the changelog of acme
  end
  A->>I: membership.granted
  I->>I: check the sender
  I->>K: forward
  K-->>I: accepted once stored
  I-->>A: accepted
  A->>F: read the members of team-a
  A->>I: account.members snapshot
  I->>K: forward
  K->>S: POST, once per matching Subscription
  alt 2xx
    S-->>K: done
  else 5xx, 408, 429 or timeout
    K->>S: retry with backoff
    K->>K: after the last retry, to the dead letter sink
  end
```

1. Someone adds Alice in the portal, and iam-service writes a role tuple to OpenFGA. Nothing in that path knows about eventing.
2. The OpenFGA adapter polls the changelog of the `acme` store, sees the new tuple, and builds a `membership.granted` event ([contract](contract.md)). The path `root:orgs:acme:team-a` comes from the AccountInfo it watches.
3. The adapter posts the event to the ingress. The ingress checks the adapter's identity and forwards the event to the broker, which accepts it once the channel has stored it in NATS JetStream. Then the adapter reads the members of `team-a` and sends a snapshot the same way. Only after every event of a changelog page was accepted does the adapter move on, so nothing is skipped.
4. A Subscription asked for membership events (of all orgs, or of `acme`). Its Trigger matches, and Knative sends the event to the subscriber's URL.
5. If the subscriber does not answer with success, Knative retries with backoff. After the last attempt the event goes to a dead letter sink, if one is set.

If Alice had no role in `acme` before, the adapter also sends `user.created`
with the grant; when her last role goes, `user.deleted` follows the revoke. It
reads her roles in the org's store after the end of the changelog and goes back
through the new changes, so a change read again after a restart gives the same
answer. For that it holds the unread changelog in memory, which after a long
downtime can be large. If the roles can't be read, or the changelog keeps
moving while they are read, nothing of that org goes out and the next poll
tries the same changes again. If a change doesn't fit her current roles, the
adapter logs a warning. This stands in until the `User` resource of ADR 018 exists.

### A login

The Keycloak adapter works the same way, with Keycloak's event store instead of a changelog. Example: Alice logs in to the portal of org `acme`.

1. Keycloak stores a `LOGIN` event in the realm `acme`. The install switches the store on for logins only, and the events are kept for seven days.
2. The Keycloak adapter polls the stored events of every org realm (not `master` or `welcome`). Each realm has a cursor, the time of the last event it published, kept in a ConfigMap. Keycloak includes events at exactly that time, so the cursor also keeps the ids of the events at that time it has already sent.
3. For each new event it reads the user from Keycloak, uncached, for the id the platform's user claim has (the email by default, the Keycloak id with `sub`) and the email and names. It builds a `user.loggedin` event ([contract](contract.md)) and posts it to the ingress. If the read fails, the page waits for the next poll. The cursor only moves after every event of a page was accepted.
4. From the ingress on, the event travels like any other.

The OpenFGA adapter reads the same logins with its own cursor, kept with its
changelog token. For each login it asks Keycloak whether the user has an
earlier stored login. If not, it reads the user's roles from OpenFGA and sends
a members snapshot of each of their accounts. Someone invited by email is in
OpenFGA from the invite on, but has names only after they logged in, which
OpenFGA doesn't see. Each poll reads the changelogs of all orgs first and the
logins after, all orgs together within 30 seconds, so a slow or unreachable
Keycloak only delays the logins. Logins it doesn't get to wait for the next
poll.

## Tenancy

Subscriptions are for platform admins. They live in eventing's provider workspace `root:providers:eventing-<id>`, which the platform-mesh-operator creates for the `ManagedProvider` and which binds its own export. The export has no `APIExportPolicy`, so orgs cannot bind it.

One broker carries the events of all orgs. Every event names its org in `pmorg`, and a Subscription can be limited to some orgs. Two independent checks keep orgs apart, so a leak takes two mistakes:

```mermaid
flowchart LR
  ing["Ingress<br/>labels checked, signed"] --> br[Broker] --> tr["Trigger filter<br/>first check"] --> g["Delivery guard<br/>second check"] --> sink[Sink]
```

1. The ingress checks `pmorg` and `pmaccount` against kcp, then signs `id`, `type`, `source`, `pmorg` and `pmaccount` (HMAC-SHA256, extension `pmsig`) with a key only it and the guard have.
2. The Trigger's filter matches the Subscription's types, orgs and sources.
3. The guard checks the signature, then the org, type and source against the Subscription, which it watches in kcp with its own read-only identity, never through the Trigger. It checks the sink against the allowlist for the event's org, takes `pmsig` off and sends the event on. What fails is dropped and counted (`eventing_guard_dropped_total{reason}`); the guard answers 202, so Knative doesn't retry it.

NetworkPolicies let only Knative's broker filter and channel dispatcher (for dead letters) reach the guard, and let them reach no sink themselves. The ingress limits events per org and per provider, so one busy org can't push other orgs' events out of the shared stream. Details: [security](security.md#how-orgs-are-kept-apart).

Org-level and account-level subscriptions are on the [roadmap](roadmap.md).

### Providers publishing

Providers publish through the same ingress, at `/providers/<cluster>/<name>`, where `<cluster>` is the provider's workspace and `<name>` an `EventPublisher` in it. The adapters keep posting to `/`, and each side is refused at the other's path.

```mermaid
flowchart LR
  subgraph Prov["provider workspace"]
    ep[EventPublisher]
    exp[APIExport]
  end
  subgraph Org["org workspace"]
    bind["APIBinding of the provider's export"]
    ai[AccountInfo]
  end
  subgraph Eventing["eventing workspace"]
    pexp["providers.eventing.platform-mesh.io"]
    grant["ClusterRoleBinding per provider workspace"]
  end
  prov[Provider] -- "token, event" --> ing[Ingress]
  ep -. declaration .-> ing
  bind -. "read through core.platform-mesh.io" .-> ing
  ai -. same .-> ing
  ep -. status.url .-> ctrl[Publisher controller]
  ctrl -. grants bind .-> grant
  ing -- "checked, source set" --> br[Broker]
```

- The `EventPublisher` API is in its own export, `providers.eventing.platform-mesh.io`, so that provider workspaces can bind it without being able to create Subscriptions. The publisher controller, in the subscription controller's process, gives exactly the provider workspaces the right to bind it, and sets the `EventPublisher` status. A provider workspace is one with a binding to `providers.platform-mesh.io` from the workspace that also exports `core.platform-mesh.io`.
- The ingress accepts an event if the sender's ServiceAccount is in the declaration, the type is declared and not `io.platform-mesh.*`, and `pmorg` is an org that bound the provider's APIExport (the org's `AccountInfo` says which workspace is an org). It sets `source` itself. Until its watches have loaded it answers 503.
- Nothing about the data is checked. See [the contract](contract.md#provider-events).

Details and the reasons: [ADR 0002](adr/0002-provider-publishing.md).

## How it plugs in

The module does not change Platform Mesh components. It is installed through a `ManagedProvider` in `platform-mesh-system`: the platform-mesh-operator creates its workspace, hands it a kubeconfig for it and installs the chart with Flux into the same namespace. It needs:

- an APIExport for the Subscription API, bound in its own workspace. An init container of the controller applies both with the provider kubeconfig. The controller watches Subscriptions with the same kubeconfig, which is admin in eventing's own workspace and nowhere else. The ingress doesn't get it: the controller gives it a ServiceAccount of its own that may only read the providers export, with a token it renews (see docs/security.md);
- read access to the OpenFGA changelog and tuples;
- a watch on `AccountInfo` in all workspaces through the `core.platform-mesh.io` export, for account paths: a provider connection like the one iam-service gets. Paths of deleted accounts stay in memory, so the last events about them still carry the path. A change of an account the adapter doesn't know waits up to a minute after the change for its `AccountInfo`; older changes of unknown accounts are of accounts deleted meanwhile and go out without a path. If a shard's `AccountInfo`s don't load within five minutes, the adapter stops waiting for them;
- Knative Eventing and its NATS JetStream channel in the cluster, used by eventing only. Knative's broker ingress, the channel and the broker filter accept any event from inside the cluster, which is why our own ingress sits in front of them: NetworkPolicies let only our ingress reach the broker ingress, only the broker ingress reach the channel, and only the channel reach the broker filter. NATS has no auth, so a NetworkPolicy lets only the channel's controller and dispatcher connect to it. These parts are shared by every broker in the cluster. Our ingress runs in `platform-mesh-system`, which it shares with the platform, so any pod there with the ingress' labels can reach the broker ingress too;
- optionally, for logins and names, read access to Keycloak: a client in the `master` realm with `view-events` and `view-users` on the org realms, and the event store of those realms switched on for logins. Platform Mesh doesn't provide them, the operator sets them up (see the README); locally `hack/steps/45-keycloak-reader.sh` does it, see the known gaps;
- an HTTPRoute on the platform's Gateway, so publishers outside the cluster can reach the ingress.

If eventing is not installed, Platform Mesh works exactly as before.

## Delivery guarantees

- At least once: a subscriber can get the same event more than once and should ignore duplicates by event `id`.
- No ordering across events. In particular a role change arrives as two events (revoked and granted) in any order.
- The broker's channel stores an event in NATS JetStream before the broker accepts it. Every Trigger reads the stream on its own, so a subscriber that keeps failing only delays itself, and a restart of the channel dispatcher or of NATS loses nothing.
- The stream keeps events for a day and at most 512 MiB. The local setup runs a single NATS server; production wants a NATS cluster.
- A Trigger gets the events published after it was created, not the ones before. Knative recreates a Trigger's channel subscription when its delivery settings change, and events published in that moment are missed by that Trigger.

## Known gaps

These are open work:

- **Keycloak access is set up by hand.** Platform Mesh doesn't create the reader client or switch on the event store, so logins and names need both per org realm, and an org created later needs them too. Locally `hack/steps/45-keycloak-reader.sh` does it as the Keycloak admin for the org realms that exist at install time. It records what it changed in the ConfigMap `eventing-keycloak-reader-stopgap`, and `hack/uninstall.sh` reverts exactly that, deleting the reader client only if the step created it.
- **Logins can be lost.** The event store keeps events for seven days (configurable at install). If the Keycloak adapter is down for longer, the logins in between are never published. Without Keycloak access, there are no login events and no names.

- A Subscription deleted while the JetStream channel's controller or dispatcher is down leaves its consumer behind in NATS. It holds no events, since the stream drops old events by age and size anyway; `nats consumer rm` removes it.
- The allowlist checks the sink's URL. The guard doesn't follow redirects, but a sink can still forward events itself: the allowlist decides who gets events first-hand.
- The adapter's connection to the `core.platform-mesh.io` export can do anything the export allows, writes to accounts, workspaces and stores included, though it only reads `AccountInfo`s. The platform-mesh-operator gives every provider connection all verbs on every resource of its exports and has no read-only option; iam-service's connection is the same.
- Replies are dropped. The guard passes the sink's status back to Knative, and for a failure the first KiB of its body, never the body of a 2xx and so never a reply event, and the NetworkPolicies in front of the broker ingress would block one anyway.
- The ingress is reachable at `eventing.services.<domain>` through the `terminate-services` listener of the platform Gateway. In the kind setup the platform certificate covers `*.<domain>` but not `*.services.<domain>`, so that host gets Traefik's default certificate.
