# Publishing events from a provider

A provider can send its own events through the eventing ingress. Platform admins subscribe to them like to any other event, with a `Subscription`. This guide is for provider developers. The design and the reasons are in [ADR 0002](adr/0002-provider-publishing.md).

## What the platform checks and what it doesn't

For every event a provider sends, the ingress guarantees:

| What | How |
| --- | --- |
| Who sent it | The ServiceAccount token is checked with a TokenReview, and the ServiceAccount must be listed in the provider's `EventPublisher` |
| The type | It is one the provider declared, and never starts with `io.platform-mesh.` or a look-alike of it |
| The org | `pmorg` names an org that bound the provider's APIExport. Without that binding the event is refused |
| The source | The ingress sets `source` to `platform-mesh.io/providers/<cluster>/<apiExport>`. What the provider sends as `source` is replaced |

The platform does **not** look at the data. A provider that puts one org's data into an event labelled with another org has a bug of its own, and subscribers of that org get it. Write the data of an event from the org it is labelled with, and nothing else.

An event can be for one account of an org: set `pmaccount` to the account's `accountId`, the value the membership events carry. The ingress then needs either a binding of your APIExport by the org, which covers all its accounts, or one by that account itself. A binding in another account of the org does not count. Without `pmaccount` an event needs the org's own binding.

## What you need

- A provider workspace. `ManagedProvider` creates it, and it binds `providers.platform-mesh.io`, which is what makes it a provider workspace for eventing. A workspace of another kind can't publish.
- An APIExport in that workspace. It is the thing orgs bind when they use your provider, and the thing that says which orgs your events may be for. It does not have to have resources.
- A ServiceAccount in the cluster your provider runs in, and a token for it with the audience `contrib-eventing`. `ManagedProvider` deploys into the platform's runtime cluster; providers in another runtime cluster can't publish yet.

## Steps

### 1. Bind the providers export

Eventing has a second export, `providers.eventing.platform-mesh.io`, which has the `EventPublisher` API and nothing else. You bind it in your provider workspace. Eventing lets every provider workspace do that, by itself, automatically after the workspace exists. Nobody else can: an org workspace is refused.

```yaml
apiVersion: apis.kcp.io/v1alpha2
kind: APIBinding
metadata:
  name: providers.eventing.platform-mesh.io
spec:
  reference:
    export:
      path: root:providers:eventing-<id>   # the workspace of the ManagedProvider "eventing"
      name: providers.eventing.platform-mesh.io
```

Until the right is granted, kcp answers "no permission to bind". Retry; the sample provider does.

### 2. Declare what you publish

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
```

- `serviceAccounts` are the accounts that may send in your name. Naming someone else's account only lets them send as you.
- `types` must not start with `io.platform-mesh.`, nor with anything that reads the same when case, dots and dashes are ignored (`io.platform-mesh-iam.…`, `io.platformmesh.…`). Name your types under your own domain, as in the example.
- A type belongs to the provider that declared it first. The platform records that in a claim, and the type stays yours: you can replace or delete and recreate your EventPublishers, and nobody else gets the type in the meantime. A declaration of the type in another workspace gets `TypeConflict`, and the ingress refuses that type from it. If two providers declare a new type at the same time, neither gets it until a platform operator decides. Only a platform operator can hand a type over or take it away. `types` can't be changed after creation: for new types, create another EventPublisher.
- Types are lowercase names of dot-separated parts, like `io.example.thing.created.v1`: letters, digits and `-`, at most 253 characters.
- `serviceAccounts` should be in a namespace of your own. ServiceAccounts in namespaces shared with the platform (`kube-system`, `default`, `knative-eventing`, `nats-io`, `flux-system` and the like, configurable) get `ServiceAccountNotAllowed`, because anyone who can create a ServiceAccount there could take the name. **Known gap:** `ManagedProvider` installs every provider into `platform-mesh-system` today, so that namespace is not denied by default, and there another provider's chart could create a ServiceAccount with a name you declared. Platform Mesh has to let providers run in namespaces of their own before eventing can close this.
- You can have several EventPublishers, for example one per component.

Eventing sets the status:

```yaml
status:
  url: http://eventing-ingress.platform-mesh-system.svc.cluster.local/providers/2r8h73m65zf513hz/publisher
  conditions:
    - type: Ready
      status: "True"
      reason: Accepted
```

| Reason | Meaning |
| --- | --- |
| `Accepted` | The ingress accepts events at `status.url` |
| `ReservedType` | A type starts with `io.platform-mesh.` or a look-alike; `status.url` is empty |
| `TypeConflict` | Another provider owns one of the types, or it has no owner because another provider declared it too; `status.url` is empty. Ask a platform operator if it should be yours |
| `ServiceAccountNotAllowed` | A ServiceAccount is in a shared namespace; `status.url` is empty |
| `NotAProvider` | The workspace is not (any more) a provider workspace; `status.url` is empty |

Post only to `status.url`, and read it regularly. It changes if the ingress's address changes, and it is empty while the declaration isn't accepted. After you change `spec`, the controller has to look at the change before events pass: until `status.observedGeneration` has caught up, the ingress refuses the declaration.

### 3. Send events

A CloudEvent in binary mode, as the adapters send theirs, with the ServiceAccount token as bearer token:

```sh
curl -X POST "$STATUS_URL" \
  -H "Authorization: Bearer $(cat /var/run/secrets/contrib-eventing/token)" \
  -H "Ce-Specversion: 1.0" \
  -H "Ce-Id: $(uuidgen)" \
  -H "Ce-Type: io.example.sample.ping.v1alpha1" \
  -H "Ce-Source: ignored" \
  -H "Ce-Pmorg: eventing-demo" \
  -H "Content-Type: application/json" \
  -d '{"message": "hello"}'
```

Project the token with the audience `contrib-eventing`, so the kubelet rotates it:

```yaml
volumes:
  - name: token
    projected:
      sources:
        - serviceAccountToken:
            audience: contrib-eventing
            expirationSeconds: 3600
            path: token
```

Read the file on every request. `internal/publish` in this repository does, and is the code the sample provider uses.

`id`, `type`, `source` and `specversion` are required by CloudEvents; `pmorg` by eventing. A provider sends one event per org that should get it.

| Answer | Meaning |
| --- | --- |
| 202 | Accepted. Delivery is at least once, like for every event |
| 400 | The event doesn't parse, `pmorg` is missing, or `pmaccount` is empty |
| 401 | No token, or the token is not valid for the audience `contrib-eventing` |
| 403 | The sender is not listed in this declaration, the declaration is not Ready, the type is not declared, is reserved, belongs to another provider or has no owner, or neither the org nor the account bound your APIExport, or the account is unknown or not in `pmorg` |
| 413 | The body is over 1 MiB, the most the broker's NATS takes per event. Don't retry |
| 503 | The ingress has not loaded its state yet, or not yet seen the claim of a type you just declared. Try again |
| 5xx | Try again, with a delay |

A 403 for the org changes as soon as the org binds or unbinds your APIExport: in a test that took well under a second.

### 4. Orgs and accounts that use your provider bind your APIExport

An org, or one of its accounts, gets your events by binding your APIExport, as it does to use your API. Eventing reads these bindings through the `core.platform-mesh.io` export. An org or account that has not bound it is refused, even if your provider names it in `pmorg`.

## The sample provider

`test/sample-provider` and `internal/sampleprovider` are a complete provider that does exactly the steps above, and is what `test/provider-e2e.sh` runs against. It is a binary and an image of its own, the Dockerfile's `sample-provider` target, and not part of a release: its `/emit` endpoint publishes as the provider for anyone who can reach it. Install it with:

```sh
SAMPLE_PROVIDER=1 ./hack/install.sh
```

That creates a `ManagedProvider` named `sample-provider` and so a provider workspace for it. The provider's own process then creates its APIExport `sample.provider.example.io`, binds the providers export and declares `io.example.sample.ping.v1alpha1`. The install step binds the export in the demo org.

Ask it to send an event for an org:

```sh
kubectl -n platform-mesh-system port-forward svc/sample-provider 8080:80 &
curl -X POST 'http://localhost:8080/emit?org=eventing-demo'
curl -X POST 'http://localhost:8080/emit?org=eventing-demo&account=<accountId>'
```

`type=` and `source=` change what it sends, to see the ingress refuse a type it hasn't declared or ignore a `source`. A `Subscription` for the type with the sink from `config/samples/event-display.yaml` shows the event arrive with `pmorg` and the `source` the ingress set.

## Limits

- Only providers that run in the platform's runtime cluster can publish. A provider elsewhere needs another way to authenticate, which the design leaves room for.
- An APIBinding in a provider workspace can't be deleted right now: pm-openfga-operator adds the finalizer `core.platform-mesh.io/apibinding-finalizer` and doesn't remove it in a workspace without AccountInfo. `hack/uninstall.sh` and the e2e remove it from their own bindings.
