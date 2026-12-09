# Troubleshooting

A problem → cause → fix guide for the most common krop-controller symptoms, with
concrete `kubectl` checks. This complements the summary table in
[operations.md](../operations.md#troubleshooting) — start there for the quick
reference, come here for the step-by-step diagnosis.

> Uses the placeholders `${PROVIDER_WORKSPACE}` / `${CONSUMER_WORKSPACE}` from
> [getting-started.md](../getting-started.md).

---

## Consumer child never appears

**Symptom.** An instance exists, but its consumer-target child (e.g. a ConfigMap)
never materializes in the consumer workspace.

**Cause A — the claim was not accepted.** Consumer-target writes go through the
APIExport virtual workspace and are authorized only by an **accepted**
permissionClaim on the consumer's `APIBinding`. A `Rejected` or absent claim →
the write is silently denied.

```sh
# The binding reaches Bound even with a rejected claim — check the claim STATE, not just phase:
kubectl --context ${CONSUMER_WORKSPACE} get apibinding <name> \
  -o jsonpath='phase={.status.phase}{"\n"}{range .spec.permissionClaims[*]}{.resource}={.state}{"\n"}{end}'
# want: phase=Bound  and  configmaps=Accepted
```

Fix: set the claim to `state: Accepted` (compare
[`test/fixtures/apibinding-kubernetescluster.yaml`](../../test/fixtures/apibinding-kubernetescluster.yaml)
against the negative `...-noclaim.yaml`).

**Cause B — a foreign consumer-target type's identity is unresolved.** If the
consumer child is a *foreign* (non-core) type, its group's `identityHash` must
resolve, which requires that type's export to be **bound in the provider
workspace**. If it isn't, the blueprint won't even publish (see
[blueprint stuck not-Ready](#blueprint-stuck-not-ready), reason
`ClaimIdentityUnresolved`).

---

## Consumer child pends indefinitely (stays Progressing)

**Symptom.** The instance sits at `Ready=False`/`Progressing`; a consumer child
that reads `${someNode.status.*}` never appears.

**Cause.** A cross-target CEL dependency is unmet — the provider child's
`status.*` the consumer child reads was never populated. krop applies the provider
child but does **not** fill its status; a downstream fulfiller must.

```sh
# Find the (renamed) provider child and inspect its status:
kubectl --context ${PROVIDER_WORKSPACE} -n default get agentrequests \
  -o jsonpath='{range .items[*]}{.metadata.name}  status.token={.status.token}{"\n"}{end}'
```

Fix: have the downstream controller/operator set that status (in a demo, patch it
by hand — see [cross-target dependencies](cross-target-dependencies.md)). This is
expected behavior, not a bug: the child materializes as soon as the status appears.

---

## APIExport endpoint slice empty

**Symptom.** The `APIExportEndpointSlice` has no virtual-workspace URL, and
instances aren't being served.

**Cause.** No consumer has bound the export yet. The instance-serving path engages
a logical cluster only **once at least one consumer is bound** — the slice's URL is
empty until then.

```sh
kubectl --context ${PROVIDER_WORKSPACE} get apiexportendpointslice
```

Fix: **bind first.** Create a consumer `APIBinding` (accepting the claims); the URL
populates and the manager engages.

---

## Blueprint stuck not-Ready

**Symptom.** `kubectl get rgd <name>` shows `Ready=False`. Always read the message:

```sh
kubectl --context ${PROVIDER_WORKSPACE} get rgd <name> \
  -o jsonpath='{.status.conditions[?(@.type=="Ready")].reason}: {.status.conditions[?(@.type=="Ready")].message}{"\n"}'
```

| Reason | Cause | Fix |
| --- | --- | --- |
| `BuildFailed` | a provider-target child CRD is **not served in the provider workspace** (kro type-checks the graph's CEL against served CRDs), or a CEL/schema error | Apply the child CRD into the provider workspace **before** the blueprint (e.g. `crd-agentrequests...yaml`), then let the resync retry. |
| `ClaimIdentityUnresolved` | a *foreign* consumer-target type's export is not **bound in the provider workspace**, so its `identityHash` can't resolve | Bind that type's export in the provider workspace; the next resync republishes. |
| `PublishFailed` | provider-workspace RBAC / `apis.kcp.io` access is missing or `${SA_IDENTITY}` mismatches | Confirm `config/kcp/rbac/provider-rbac.yaml` is applied in the provider workspace and its `${SA_IDENTITY}` equals the kubeconfig `username` + pod SA. |
| `HashFailed` | the spec could not be hashed | Read the message; usually an internal/spec issue — re-check the RGD spec. |

---

## Instance stuck in DELETING

**Symptom.** A deleted instance stays with `status.state: DELETING` and
`Ready=False` reason `Deleting`, message `deleting resources, ref <uid>`.

**Cause.** krop deletes children wave by wave and keeps the instance until every
child is gone ([ADR 0015](../decisions/0015-ordered-instance-deletion.md)). One of
its children has been deleted but is held by its own finalizer (a cloud resource
still deprovisioning, or a controller that is down), so its wave never finishes and
lower waves wait. The consumer's message names no node; the `ref` is the instance
UID to look up.

The held child can be in any target: the consumer workspace, the provider
workspace, or the host cluster (`${HOST_CLUSTER}` below, only when the blueprint
routes children there). Look in each:

```sh
# The instance UID is the ref in the message, or:
kubectl --context ${CONSUMER_WORKSPACE} get <kind> <name> -o jsonpath='{.metadata.uid}'
# List its children in each target, for each child kind of the blueprint; the one
# with a DELETING timestamp and finalizers holds the wave. (At debug level the
# controller's "deletion wave" line for that UID names the nodes.) Keep the columns in
# quotes: the shell would otherwise strip the backslashes that escape the dots
# in the annotation keys, and NODE and WAVE would show <none>.
COLS='custom-columns=NAME:.metadata.name,NODE:.metadata.annotations.krop\.opendefense\.cloud/node-id,WAVE:.metadata.annotations.krop\.opendefense\.cloud/delete-wave,FINALIZERS:.metadata.finalizers,DELETING:.metadata.deletionTimestamp'
for ctx in ${CONSUMER_WORKSPACE} ${PROVIDER_WORKSPACE} ${HOST_CLUSTER}; do
  kubectl --context "$ctx" get <child-kind> -A \
    -l krop.opendefense.cloud/instance-uid=<uid> -o "$COLS"
done
```

Fix / checks:
- Look at the child's finalizers and its controller's logs or conditions; the
  deletion continues by itself once the child is gone.
- Reason `DeletionFailed` instead: the `Delete` (or list) was refused. For a provider
  or host child the message gives the API reason and `ref <instance UID>`; the
  controller log line with that UID has the raw error.
- Consumer children vanished all at once, out of order: the instance was deleted with
  foreground propagation, which lets kcp's garbage collector bypass krop's order for
  consumer children ([operations.md](../operations.md#1-instance-delete-gc-the-common-path)).

---

## Provider children left after an instance is gone

**Symptom.** An instance no longer exists, but its provider-target or host-target
children linger.

**Cause & recovery.** Owner references can't cross workspaces, so these children
are deleted by the instance's finalizer. kcp waits for that finalizer on delete,
unbind and workspace deletion; children stay behind only if the finalizer was
removed by hand while krop was down. The **Sweeper** reclaims them via the
per-instance **liveness record**: once the record is older than
`--orphan-sweep-stale-after` (5m), it asks kcp about the instance and sweeps on
proof that it is gone (two passes, then wave by wave). If the blueprint was
deleted it waits until the record is `--orphan-sweep-unproven-after` (168h) old.
If kcp's virtual workspace does not answer (outage, 403, 5xx) it keeps everything
until it does; delete such children by hand if you are sure the instance is gone.
On sharded kcp, a shard that does not serve the cluster answers 403 too, so these
orphans are always kept.

```sh
# Inspect liveness records and their freshness:
kubectl --context ${PROVIDER_WORKSPACE} -n default get configmaps \
  -l krop.opendefense.cloud/liveness=true \
  -o jsonpath='{range .items[*]}{.metadata.name}  lastReconciled={.data.lastReconciled}{"\n"}{end}'
```

Fix / checks:
- Run with `--zap-log-level=debug`: each kept record logs `keeping stale liveness
  record` with its `verdict` and `reason` (e.g. `the APIExport … and its endpoint
  slice are gone`, `the APIExport … exists but has no endpoint slice`,
  `endpoint …: 403 …`, a connection error).
- `kept stale liveness records` at the default level counts them once per pass.
- Wait out `--orphan-sweep-stale-after` (5m) plus the startup grace period.
- **Verify the controller isn't crashlooping** — every restart resets the startup
  grace, deferring the first sweep. `kubectl -n <ns> get pods -l app.kubernetes.io/name=krop-controller`.
- Details + tuning invariant:
  [operations.md](../operations.md#garbage-collection--the-orphan-sweep).

---

## Controller pod can't reach kcp

**Symptom.** The pod won't start, or logs `kubeconfig must be workspace-scoped`, or
does nothing after an instance is created.

**Cause A — kubeconfig not workspace-scoped.** The mounted kubeconfig's server URL
must contain `/clusters/<provider-path>`. The binary's `ValidateKubeconfig`
rejects anything else.

```sh
kubectl -n <ns> get secret krop-kubeconfig -o jsonpath='{.data.kubeconfig}' \
  | base64 -d | grep -E 'server:'
# the server URL must contain /clusters/<provider-workspace-path>
```

Fix: re-mint via the kcp-operator `Kubeconfig` CR and **re-pin** the server URL to
the provider workspace path (see [deploying in production](deploying-in-production.md)).

**Cause B — instance created but nothing happens.** The provider can't serve
through the virtual workspace because the `apis.kcp.io/apiexports/content` grant in
`provider-rbac.yaml` is missing/mis-scoped → the endpoint watcher fails discovery
with `access denied` (invisible when testing as admin). Confirm the fixture is
applied unmodified and `${SA_IDENTITY}` matches. See
[permissions.md](../permissions.md#c-kcp-provider-workspace--the-controllers-real-work).

---

## Duplicate work / churn with multiple replicas

**Symptom.** `replicaCount > 1` and you see duplicated reconciles or status churn.

**Cause.** Leader election is off, so multiple managers are active.

**Fix.** Set `controller.leaderElect=true` (required for any `replicaCount > 1`).
See [deploying in production §4](deploying-in-production.md#4-install-with-ha-and-metrics).

---

For internals behind any of these, see [architecture.md](../architecture.md) and
the [decision records](../decisions/).
