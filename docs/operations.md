# Operations

For operators running krop-controller in production. Covers RBAC & identity,
configuration/flags, observability, garbage collection & the orphan sweep,
upgrades, and troubleshooting.

New here? Do [getting-started.md](getting-started.md) first, and read
[permissions.md](permissions.md) for the full authorization model (this page
summarizes and links it rather than duplicating it).

---

## RBAC & identity

krop does **almost nothing** against the cluster it is deployed on. It runs a kcp
multicluster-runtime manager and authorizes against **kcp** through a mounted,
workspace-scoped kubeconfig. The full model — the three-tier posture, how identity
is minted, the permissionClaims spine, and a checklist — is
[permissions.md](permissions.md). The essentials an operator must get right:

- **Hosting cluster: ServiceAccount only.** The chart renders **no**
  ClusterRole/Role in the hosting cluster (`helm template` → ServiceAccount +
  Deployment + CRD). The pod's SA exists only to mount the kubeconfig Secret. If
  you see the chart grant host-cluster RBAC, something is wrong.
- **The workspace-scoped kubeconfig is the identity.** The mounted kubeconfig's
  client cert authenticates as `system:serviceaccount:<ns>:<sa>` (written
  `${SA_IDENTITY}`). It must be **pinned to the provider workspace path** — the
  binary's `ValidateKubeconfig` rejects a non-workspace-scoped kubeconfig. Mint it
  with a kcp-operator `Kubeconfig` CR using `rootShardRef` and listing
  `system:authenticated` (see
  [permissions.md](permissions.md#minting-the-kubeconfig-identity)).
- **Two kcp RBAC fixtures.** Apply `config/kcp/rbac/root-rbac.yaml` into the
  **root** workspace (read-only: enter child workspaces, resolve paths) and
  `config/kcp/rbac/provider-rbac.yaml` into the **provider** workspace (the
  controller's real work). `${SA_IDENTITY}` in both must equal the `Kubeconfig`
  CR's `username` and the pod SA.
- **The deployment-specific provider-child rule you MUST extend.**
  `provider-rbac.yaml` ships an *example* rule
  (`fulfil.krop.opendefense.cloud/agentrequests`) that matches krop's example
  blueprint. The GVKs *your* blueprints write to the provider workspace are known
  only to you — replace/extend that rule with your **exact** provider-target GVKs.
  **Never** use `*`/`*`; that re-creates the broad grant this model removes. Keep
  the `configmaps` rule — the controller writes per-instance liveness records
  there for the orphan sweep.
- **Consumer workspaces get zero standing RBAC.** Consumer-target writes are
  authorized only by the consumer's **accepted** permissionClaims through the
  APIExport virtual workspace.

---

## Configuration & flags

The binary (`cmd/controller/main.go`) accepts:

| Flag | Default | Purpose |
| --- | --- | --- |
| `--health-probe-bind-address` | `:8081` | healthz/readyz endpoint; also derives the container/probe port |
| `--metrics-bind-address` | `:8080` | the **provider** manager's metrics endpoint; `0` disables |
| `--leader-elect` | `false` | single active manager; creates a `coordination.k8s.io` Lease in the provider workspace |
| `--leader-election-namespace` | `$POD_NAMESPACE` → `default` | namespace of the leader-election Lease (in the provider workspace) |
| `--zap-log-level`, `--zap-devel`, `--zap-encoder`, … | production JSON | zap logging (controller-runtime) |
| `--zap-stacktrace-level` | `panic` | level from which lines carry a Go stack trace; `error` restores controller-runtime's default |
| `--orphan-sweep-enabled` | `true` | run the orphan sweeper; liveness records are written either way |
| `--orphan-sweep-stale-after` | `5m` | how long a liveness record may go unrefreshed before the sweeper asks kcp about its instance; also the startup grace period. At least `1m` (twice the 30s requeue) |
| `--orphan-sweep-interval` | `1m` | how often stale records are evaluated (a started sweep advances every 5s) |
| `--orphan-sweep-unproven-after` | `168h` | sweep the instances of a deleted blueprint (kcp no longer serves them, so nothing proves them gone) once their record is this old, counted from its last refresh. An outage never deletes, except a record without the instance fields (written before ADR 0016), which cannot be probed: it is swept at this age if the provider workspace still answers. `0` never sweeps without proof. `0` or at least `--orphan-sweep-stale-after` |

The kubeconfig is **not** a flag: the binary calls `ctrl.GetConfigOrDie()`, which
honors `KUBECONFIG` (set by the chart to `/etc/kcp/<key>` when a kubeconfig Secret
is configured) and otherwise falls back to in-cluster/default config — which is
**not** workspace-scoped and fails `ValidateKubeconfig`.

### Chart values that render them

`charts/krop-controller/values.yaml`:

| Value | Renders / effect |
| --- | --- |
| `controller.healthProbeBindAddress` | `--health-probe-bind-address` + the container/probe port |
| `controller.metricsBindAddress` | `--metrics-bind-address` (`"0"` disables) |
| `controller.leaderElect` | adds `--leader-elect` when true |
| `controller.orphanSweep.enabled` / `.staleAfter` / `.interval` / `.unprovenAfter` | `--orphan-sweep-enabled` / `-stale-after` / `-interval` / `-unproven-after` (defaults `true`, `5m`, `1m`, `168h`) |
| `controller.extraArgs` | appended verbatim (use for `--zap-log-level`, `--zap-devel`, `--leader-election-namespace`, …) |
| `kcp.kubeconfigSecret.name` / `.key` | mounts the Secret at `/etc/kcp` and sets `KUBECONFIG=/etc/kcp/<key>`; **no mount** when name is empty |
| `image.repository` / `.tag` / `.pullPolicy` | container image (`ghcr.io/opendefensecloud/krop-controller`; tag defaults to `appVersion`) |
| `serviceAccount.create` / `.name` | the pod SA whose identity `${SA_IDENTITY}` must match |
| `replicaCount` | pod replicas — set `>1` **only** with `controller.leaderElect=true` |

Metrics are served **only** by the single provider manager. The per-blueprint
instance managers keep metrics disabled (`BindAddress: "0"`) so that N published
blueprints do not all fight for `:8080`.

### High availability

Run HA by setting `replicaCount > 1` **together with**
`controller.leaderElect=true`, so exactly one manager is active at a time:

```sh
helm upgrade krop charts/krop-controller \
  --set replicaCount=2 --set controller.leaderElect=true \
  --set kcp.kubeconfigSecret.name=krop-kubeconfig
```

Leader election creates a Lease in the provider workspace in
`--leader-election-namespace` (default: the pod namespace via `POD_NAMESPACE`,
injected by the chart from the downward API). `replicaCount > 1` **without**
leader election runs multiple active managers and is unsupported.

---

## Observability

- **Metrics.** The provider manager exposes controller-runtime metrics on
  `controller.metricsBindAddress` (`:8080`). The chart does **not** create a
  Service/ServiceMonitor — wire your own scrape target (e.g. a Service +
  ServiceMonitor) at that port.
- **Health / readiness.** `livenessProbe` → `GET /healthz`, `readinessProbe` →
  `GET /readyz`, both on the health port derived from
  `controller.healthProbeBindAddress` (`:8081` → port `8081`). Both are
  `healthz.Ping` checks.
- **Logs.** Structured zap; production JSON by default. Tune with `--zap-log-level`
  / `--zap-devel` via `controller.extraArgs`. The entrypoint logs the effective
  `version`, bind addresses, leader-election settings, the orphan sweep settings
  (`orphanSweepEnabled`, `orphanSweepStaleAfter`, `orphanSweepInterval`,
  `orphanSweepUnprovenAfter`), and the derived provider `workspace` on startup. Levels and fields follow
  [ADR 0013](decisions/0013-leveled-structured-logging.md):

  | `--zap-log-level` | Shows | Typical lines |
  | --- | --- | --- |
  | `info` (default) | errors, rare lifecycle, deletions krop decides on | reconcile errors; `published APIExport`, `deleted APIExport` (or `deleted APIResourceSchemas` when the export was already gone); `starting` / `stopping instance manager`; `pruned children`, `deleted children` (one line per instance pass and target, also for the orphan sweep); `sweeping orphaned instance` (with `basis` and `reason`), `orphan sweep finished`, `dropping superseded liveness record`, `kept stale liveness records` (with `count`, once per sweep pass) |
  | `debug` (= V(1)) | why each instance pass ended | `pass ended` with `outcome` (`Complete`, `NotReady`, `Pending`, `ExternalNotFound`, `Failed`), `node`, `reason`; `APIExport unchanged`; `keeping stale liveness record` with `verdict`, `reason` and `age`; `orphan sweep wave` |
  | `2` (= V(2)) | what each pass did | `node applied` / `node read` / `node skipped` per node; `liveness record fresh` |

  Fields are the same in every component:

  | Field | Meaning |
  | --- | --- |
  | `blueprint` | blueprint (RGD) name, e.g. `bucket` |
  | `export` | APIExport name, e.g. `buckets.storage.api.opendefense.cloud` |
  | `kind`, `cluster`, `namespace`, `name`, `instanceUID` | the instance: its kind, consumer logical cluster, namespace, name and UID |
  | `node`, `target`, `gvk`, `child`, `childNamespace`, `children` | the blueprint resource id, its target (`consumer` / `provider` / `host`), the child's `group/version/Kind` and its final (qualified) name; on deletion lines `children` lists each deleted child as `<group/version/Kind> <namespace>/<name>` |
  | `outcome`, `reason`, `ready` | how a pass or node ended, and kro's or the API server's message |
  | `dependency`, `readyReason` | for a `Pending` pass, the not-ready dependency it waits for; the reason code of the not-ready object's `Ready` condition (e.g. Config Connector's `UpdateFailed` or `DependencyNotReady`). The condition's message is never logged: `kubectl get` the child to read it |

  Below level `2`, controller-runtime samples the production log: after the first
  100 lines with the same message in a second, only every 100th is kept. Deletions
  are therefore logged as one line per instance pass and target, which keeps them
  under that limit unless more than 100 instances are deleted within one second.
  At `debug`, `pass ended` is sampled too: when more than 100 passes end within one
  second (e.g. right after a restart with many instances), most of their lines are
  dropped, so a missing line does not mean the instance was not reconciled. Level
  `2` turns sampling off and shows every line.

  Error lines carry no stack trace unless `--zap-stacktrace-level=error` is set.
  krop sets this default itself, so `--zap-devel` no longer adds stack traces to
  warnings either; pass `--zap-stacktrace-level=warn` with it for that.

  krop never logs object content itself: only names, kinds, messages and the reason
  code of a not-ready `Ready` condition. Error messages from kro or the API server
  are logged as they are and may quote field values
  ([ADR 0013](decisions/0013-leveled-structured-logging.md)).

  `kubectl logs` shows the same JSON. In Loki, adjust the stream selector to your log
  shipper's labels. Shippers usually add `namespace` and `cluster` as **stream labels** (the
  krop pod's own namespace and cluster), and a plain `| json` then renames the
  instance's fields to `namespace_extracted` / `cluster_extracted`. Extract the
  fields you filter on explicitly under names of their own:

  ```logql
  # Everything about one ordered Bucket
  {app_kubernetes_io_name="krop-controller"}
    | json inst_kind="kind", inst_ns="namespace", inst_name="name"
    | inst_kind="Bucket" | inst_ns="team-a" | inst_name="logs"

  # Every pass of the bucket blueprint that is waiting on a dependency (needs debug or 2)
  {app_kubernetes_io_name="krop-controller"}
    | json blueprint="blueprint", outcome="outcome", node="node", reason="reason"
    | blueprint="bucket" | outcome="Pending"

  # Passes waiting on a dependency that is failing, not just still being created
  {app_kubernetes_io_name="krop-controller"}
    | json outcome="outcome", dependency="dependency", readyReason="readyReason"
    | outcome="Pending" | readyReason="UpdateFailed"
  ```
- **Status conditions** — the primary operational signal:

  | Object | Condition | Meaning |
  | --- | --- | --- |
  | Blueprint (RGD) `.status` | `Ready=True` reason `Published` | published; `.status.exportedAPI` names the APIExport, `.status.identityHash`/`.observedSpecHash` recorded |
  | Blueprint `.status` | `Ready=False` reason `BuildFailed` / `PublishFailed` / `ClaimIdentityUnresolved` / `HashFailed` | publish failed; read `.message` |
  | Instance `.status` | `Ready` | `True` when every included child passed readiness. When `False`, the reason says what the consumer does about it: `InProgress` (wait), `ReferenceNotFound`, `ReferenceFailed`, `ApplyFailed`, `EvaluationFailed`, `RoutingFailed` |
  | Instance `.status` | `Progressing` | `True` while still converging; the message is only the share of ready nodes, e.g. `33%` |
  | Instance `.status.state` | — | `ACTIVE` (ready), `IN_PROGRESS`, or `ERROR` when a retry will not help (the STATE column); `DELETING` from the moment the instance is deleted until it is gone. A blueprint that maps `status.state` in its `schema.status` sets it instead, with its own values and meaning; read `Ready` for health then |
  | Instance `.status` (deleting) | `Ready=False` reason `Deleting` / `DeletionFailed` | `Deleting`: krop waits on the instance's children to go, message `deleting resources, ref <instance UID>`. `DeletionFailed`: deleting or listing a child was refused; same message rules as below, but deletion messages never name a node ([ADR 0015](decisions/0015-ordered-instance-deletion.md)) |

  krop writes this status on every pass, including failed ones. The `Ready` message
  passes the consumer's own errors through; for anything from the provider workspace
  or the host it names the node, the class of failure and `ref <instance UID>`
  instead ([ADR 0014](decisions/0014-consumer-safe-instance-status.md)). Instances
  also carry the blueprint's `schema.status.*` CEL projections (e.g. `configMapName`,
  `agentToken`) alongside these conditions.

---

## Garbage collection & the orphan sweep

krop reclaims children through **two** mechanisms
([architecture.md](architecture.md#43-garbage-collection),
[decisions/0007-cross-workspace-gc-strategy.md](decisions/0007-cross-workspace-gc-strategy.md)).

### 1. Instance-delete GC (the common path)

Each instance carries a **finalizer**. On delete, the reconciler deletes the
instance's labeled children in the consumer workspace (via the vw), the provider
workspace and, when configured, the host cluster, in **reverse dependency order**:
every child carries the `krop.opendefense.cloud/delete-wave` annotation, and each
pass deletes only the highest remaining wave across all targets, then requeues
after 5s. The finalizer is removed only once no child is left anywhere. While
deleting, the instance shows `status.state: DELETING` and `Ready=False` reason
`Deleting` with `ref <instance UID>`, but no node names
([ADR 0015](decisions/0015-ordered-instance-deletion.md)). Children are found by an
**instance-UID label** (owner references cannot cross workspaces).

**After upgrading.** Children applied by a krop version without ordered deletion
have no `delete-wave` annotation until their next apply (within about 30s for a
live instance). Until then they count as wave 0: they are deleted after every
child with a positive wave, together with any child stamped wave 0, so reverse
order among them is not guaranteed. An instance
deleted right after the upgrade can therefore lose a dependent and its dependency
in the same pass.

Deletion passes refresh the liveness record (below) when they start and at least
once a minute while deleting, so the Sweeper never takes over a deletion that is
still in progress. A child stuck behind its own finalizer
keeps the instance in `DELETING` indefinitely; see
[troubleshooting](guides/troubleshooting.md#instance-stuck-in-deleting).

**Foreground cascade.** Consumer children carry an ownerReference to the instance.
A consumer that deletes with `propagationPolicy: Foreground`
(`kubectl delete --cascade=foreground`, or a GitOps tool set that way) has kcp's
garbage collector delete all consumer children at once, regardless of krop's
finalizer; provider and host children still go in waves. Use the default
(background) propagation to keep the order.

### 2. The orphan sweep

kcp waits for the finalizer when an instance is deleted, also when the consumer
deletes its APIBinding or its workspace. An instance's children orphan only when
someone removes its finalizer by hand while krop is not running. The `Sweeper`
(`internal/controller/sweeper.go`, run on the provider manager) reclaims those,
and only those
([ADR 0016](decisions/0016-proof-based-orphan-sweep.md); the sequence diagrams are
in [architecture.md](architecture.md#43-garbage-collection)):

- On every pass of an existing instance (also a pending or failed one), the
  reconciler rewrites the instance's **liveness record**: a `ConfigMap`
  `krop-live-<hash>` in the record namespace (`default`) of the provider workspace,
  labeled `krop.opendefense.cloud/liveness=true`. It carries `lastReconciled`, the
  instance's API version, name and namespace, and the provider and host child kinds.
- Every `--orphan-sweep-interval` the Sweeper asks kcp about each instance whose
  record is older than `--orphan-sweep-stale-after`. It reads the instance through
  every endpoint of the export's `APIExportEndpointSlice`, uncached. It sweeps only
  when every endpoint answers `404 NotFound` for that instance while a well-formed
  list of its resource has neither the instance nor its name, and this holds on
  two passes in a row. A `403` from any endpoint, a `5xx`, a timeout, a connection
  error or a missing endpoint slice is never proof. A probe ends after a minute.
- A sweep deletes the provider and host children in reverse delete waves, like the
  finalizer, then the record. Once its first wave is deleted, the record carries
  `sweepStartedAt` and `sweepBasis` (`proof` or `unproven`), and the sweep finishes
  even across restarts. If the reconciler writes the record meanwhile, the sweep
  stops.
- Without proof, only the instances of a **deleted blueprint** are swept (the
  provider workspace answers, but neither the APIExport nor an endpoint slice
  exists; the log reason is `the APIExport … and its endpoint slice are gone`),
  once their record is older than `--orphan-sweep-unproven-after` (`168h`). kcp no
  longer serves them, so nothing can be proven. The time counts from the record's
  last refresh, so the provider has at most a week to restore the blueprint, less
  if the instance had already been failing; raise the value or set `0` to keep
  them until an operator decides. An APIExport without an endpoint slice is never
  swept.
- The Sweeper acts on nothing during `--orphan-sweep-stale-after` after it starts
  and after a failed record List, so every live instance can rewrite its record
  first.

**What an outage does.** While kcp or the virtual workspace is unreachable, the
Sweeper keeps every record and logs `kept stale liveness records` once per pass;
`--zap-log-level=debug` shows the verdict and reason per record. Nothing is swept,
however long the outage lasts; a full kcp outage does not even evaluate the records,
because they cannot be listed.

**After upgrading** from a version without ADR 0016, records lack the instance
fields until each live instance's next pass (within about 30s). A record that is
never rewritten cannot be probed and is swept by the 168h fallback, even while
the virtual workspace is down, as long as the provider workspace answers (a full
kcp outage stops the record List, so nothing is evaluated). This is the one case
an outage does not protect; `--orphan-sweep-unproven-after=0` disables it.

---

## Upgrades & blueprint changes

- **Chart / image upgrade.** `helm upgrade krop charts/krop-controller --set
  image.tag=<new>` (re-pass your existing `--set`s). With HA + leader election the
  rollout keeps a single active manager; on restart the controller re-discovers
  every published export's endpoint slice and resumes serving (and defers the
  orphan sweep by the startup grace period).
- **Live blueprint spec edit.** The Registrar detects the new spec hash and
  **restarts** that blueprint's per-export instance manager to serve the new
  compiled graph (`Stop`+`Ensure`); an unchanged 5m resync restarts nothing. This
  is single-version serving — an incompatible schema change re-serves existing
  instances under the new graph (see
  [blueprints.md](blueprints.md#schema-evolution-live-blueprint-edits) and the
  [known limitations](architecture.md#7-known-limitations--future-work)). For
  breaking changes, publish under a new `version`/`kind`.
- **Blueprint deletion.** The blueprint's finalizer cascade-unpublishes the API:
  it deletes the `APIExport` + `APIResourceSchema` and stops the instance manager.
  **Bound consumers lose the type** — treat blueprint deletion as an API
  withdrawal and coordinate with consumers first. The instances' provider and host
  children stay until their liveness record is `--orphan-sweep-unproven-after`
  (168h) old, counted from its last refresh, and are then swept; re-applying the
  blueprint within that time keeps them and resumes serving.

---

## Troubleshooting

| Symptom | Likely cause | What to check / do |
| --- | --- | --- |
| Consumer child never appears | claim not accepted | Consumer's APIBinding must set the derived claim to `state: Accepted` (not `Rejected`/absent). Compare `test/fixtures/apibinding-kubernetescluster.yaml` vs `...-noclaim.yaml`. |
| Consumer child never appears (foreign type) | foreign identity unresolved | The foreign consumer-target type's export must be **bound in the provider workspace** so its `identityHash` resolves. Otherwise publish fails `ClaimIdentityUnresolved`. |
| Consumer child **pends** indefinitely | cross-target CEL dependency unmet | The child reads a provider child's `status.*` that is not set. Set/await that status (downstream fulfilment). Instance stays `Progressing`. |
| Consumer reports `<node>: the provider could not apply …`, `cannot read …`, `cannot evaluate …` or `has not configured …`, each with `ref <uid>` | a provider- or host-side failure, hidden from the consumer | Search the controller log for the UID: the reconcile error names `instance <uid>` and carries the raw error. At V(1)/V(2) every line of the instance also carries `instanceUID`. |
| Consumer reports `<node>: not ready (<reason>), ref <uid>` | a provider or host child exists but is not ready; no error | Nothing is logged at the default level, and the child's `Ready` message is never logged. At `--zap-log-level=2`, the `node applied` line with `instanceUID=<uid>`, `node=<node>` and `ready=false` names the child's `target`, `gvk`, `child` and `childNamespace`. Read its condition in that target (provider workspace or host cluster): `kubectl get <kind>.<group> <child> -n <childNamespace> -o jsonpath='{.status.conditions[?(@.type=="Ready")]}'`. Without V(2), list the instance's children of that kind: `kubectl get <kind>.<group> -A -l krop.opendefense.cloud/instance-uid=<uid>`. |
| APIExport endpoint slice empty | no consumer bound yet | Expected before the first bind — **bind first**. The instance-serving path engages a logical cluster only once bound. |
| Blueprint stuck `Ready=False` `BuildFailed` | graph build failed | A provider-target child CRD is not **served in the provider workspace**, or a CEL/schema error. kro type-checks CEL against served CRDs — apply the child CRD first. Read `.status.conditions[Ready].message`. |
| Blueprint stuck `Ready=False` `ClaimIdentityUnresolved` | foreign export not bound | Bind the foreign consumer-target type's export in the provider workspace; the resync republishes. |
| Blueprint stuck `Ready=False` `PublishFailed` | provider-workspace RBAC / apis.kcp.io access | Confirm `provider-rbac.yaml` is applied in the provider workspace and `${SA_IDENTITY}` matches. |
| Instance created but **nothing** happens | provider can't serve through the vw | The `apiexports/content` grant in `provider-rbac.yaml` is missing/mis-scoped → the endpoint watcher fails discovery with `access denied` (invisible to admin-context testing). See [permissions.md](permissions.md). |
| Provider or host children left after an instance is gone | sweeper/liveness | Check the liveness record ConfigMaps (`-l krop.opendefense.cloud/liveness=true` in the record namespace) and their `lastReconciled`; at `--zap-log-level=debug`, `keeping stale liveness record` names the verdict and reason. The Sweeper reclaims on proof, or after `--orphan-sweep-unproven-after` (168h) without. Verify the controller isn't crashlooping (which resets the startup grace). |
| Pod won't start: "kubeconfig must be workspace-scoped" | kubeconfig not pinned to a workspace | The mounted kubeconfig's server URL must contain `/clusters/<provider-path>`. Re-mint via the `Kubeconfig` CR and re-pin. |
| `replicaCount>1` but duplicate work / churn | leader election off | Set `controller.leaderElect=true`. |

For deeper internals behind any of these, see
[architecture.md](architecture.md) and the ADRs in [decisions/](decisions/).
