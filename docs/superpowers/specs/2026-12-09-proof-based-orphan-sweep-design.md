# Proof-based orphan sweep

Issue: #53 (and the proposal in its first comment).

## Intent

The orphan sweeper (ADR 0007, point 4) deletes an instance's provider and host
children once its liveness record is older than 5 minutes. A record goes stale
whenever the instance reconciler stops refreshing it, which happens for many reasons
besides an orphaned instance: kcp unreachable, only the APIExport virtual workspace
unreachable, a reconcile that keeps failing, a deleted blueprint. With Config
Connector on the host, a swept child is a real cloud resource (VM, network, DNS
zone), and krop recreates it empty on the next pass.

**An outage, a partial outage, or any other loss of reachability between krop and
kcp must not delete provider or host resources.** The sweeper may delete only when
it has positive proof that the instance is gone, with one deliberate exception: a
long, configurable fallback (default 7 days) for records that can never be proven,
so that providers have time to react to a deleted blueprint.

## Findings that shaped the design

A throwaway spike ran the real dynamic path (registrar, supervisor, per-export
manager, reconciler) against real kcp 0.32.5, 0.33.7 and 0.34.0 and observed six
scenarios. All three versions behaved identically.

| Scenario | What kcp does | Orphan? |
|---|---|---|
| S1 consumer deletes the APIBinding (unbind) | kcp deletes all bound instances first and waits for their finalizers (`BindingResourceDeleteSuccess=False`, `SomeFinalizersRemain`); the virtual workspace keeps serving the cluster meanwhile. krop's ordered deletion cleans up within ~2 s, then the binding goes. | No |
| S2 krop down, instance deleted, finalizer stripped by hand | Instance gone, provider child and liveness record stay. The virtual workspace answers `404 NotFound` for the instance. | **Yes** |
| S3 consumer workspace deleted | kcp deletes the workspace content and waits for finalizers; krop cleans up within ~10 s. | No |
| S4 provider deletes the blueprint (registrar deletes the APIExport) | Instances still exist in the consumers (binding `APIExportValid=False`), the virtual workspace answers `500`. Children and record stay. | No: the instances are alive but unserved |
| S5 consumer binds without accepting the permission claims | The instance is served (200), reconciled, its record stays fresh. Claims only govern access to the consumer's other resources. | No |
| S6 the deleted blueprint is restored (after S4) | For about one second the virtual workspace answers `404` for the still-existing instance **and** for the list of the resource, while the binding reports `APIExportValid=False:MissingIdentityHash`. Then 200, and the record is refreshed within ~3 s. | No, but a 404 that is not proof |

Virtual workspace answers seen (direct GET of an instance through
`<endpoint>/clusters/<cluster>/apis/...`):

| Situation | Answer |
|---|---|
| bound cluster, instance exists | 200 |
| bound cluster, instance missing | 404, `Status` with `reason: NotFound`, `details.name/group/kind` set |
| unbound or unknown cluster | 403 `Forbidden` (indistinguishable from a real permission problem) |
| wrong export path | 500 |
| endpoint unreachable | connection error |

Consequences:

- ADR 0007's premise is wrong: an unbind does not stop the finalizer from running;
  kcp waits for it. Unbind and workspace deletion go through ordered deletion
  (ADR 0015). The existing "mid-life unbind" envtest passes because of the
  finalizer, not the sweeper.
- The only real orphan (S2) is provable: the instance's own cluster answers
  `404 NotFound`, while the same endpoint still lists the resource (200) without the
  instance.
- A `404` alone is not proof: right after a restore (S6) it is returned for an
  instance that exists. The list of the resource fails at the same time, and the
  window is short.
- Today's sweeper wrongly deletes the children of S4's still-existing instances after
  5 minutes, and likewise after any outage that keeps records stale.

## Goals

- Default behaviour: a stale record is swept only with proof that its instance is
  gone. Outages, partial outages, permission problems, a deleted export, a failing
  reconcile: none of them is proof.
- A configurable fallback sweeps records kcp no longer serves (S4: the export has
  no endpoint slice) and records that cannot be probed, once they are old enough,
  **default 168h (7 days)**, so S4 leftovers are reclaimed eventually and providers
  get a week to restore a deleted blueprint. Any other unproven answer never
  deletes. `0` disables the fallback.
- #53: the sweeper can be disabled and tuned by flags and chart values; the state is
  logged at startup; the docs list everything.
- The comment's hardening: re-read a record before sweeping it, restart the grace
  period after a failed List, keep a failing-but-existing instance's record fresh.
- The sweep deletes in the same reverse-wave order as instance deletion (ADR 0015),
  because an unordered sweep can leave nodes undeletable (a network swept before the
  subnetwork that uses it).

## Non-goals

- Tracking applied kinds across blueprint changes (the inventory-gap follow-up).
- Changing ordered deletion (ADR 0015) or prune.
- Proving S4 or reacting to it otherwise than through the fallback.

## Anti-goals

- Any deletion triggered by "could not reach / could not tell". The fallback is the
  only time-based deletion left, it is configurable and documented as such.
- Treating 403 as proof. It looks the same for an unbound cluster and for broken
  credentials, which would sweep every instance at once.
- Using the controller's informer cache as evidence. A cache keeps serving its last
  state during an outage and has no notion of "current".

## Approaches considered

1. **Ask kcp directly per stale record (chosen).** Read the instance through the
   export's virtual workspace, uncached; only a definite "gone" answer is proof.
   Costs a request per stale record per pass and the instance name in the record.
2. **Use the controller's own view** (the multicluster provider no longer engages
   the cluster). No extra requests, but indirect evidence, defined by
   multicluster-provider internals, and indistinguishable from "not engaged yet"
   after a restart.
3. **Harden the time-based sweep only** (the comment's list without proof). Still
   age-based, so a long enough outage still deletes. Its pieces are kept as extra
   layers on top of 1.

Within 1, a **wildcard list** (`/clusters/*/...`, look for the UID) was considered
and rejected: on a sharded kcp an endpoint missing from the endpoint slice would make
that shard's instances look deleted. A per-instance read is answered with
`404 NotFound` only by the shard that serves the cluster, so a missing endpoint
yields no proof instead of false proof.

## Design

### Liveness record

- The record gains `instanceAPIVersion`, `instanceName` and `instanceNamespace`
  (empty for cluster-scoped instances) in `data`. Both the apply path and the
  deletion path write them (they share `writeLivenessRecord`). With the API version
  in the record, the sweeper does not depend on the in-process registry: a blueprint
  whose publish keeps failing while its APIExport still exists can still be probed.
- Records written by older versions lack them. A live instance's record is rewritten
  on its next pass. A record that never gets them cannot be proven and falls to the
  fallback.

### Proof

For a stale record (age > `StaleAfter`), each pass asks every endpoint of the
export's `APIExportEndpointSlice` two things, uncached:

- **get**: the instance by name in its consumer cluster,
  `<endpoint>/clusters/<cluster>/apis/<group>/<version>[/namespaces/<ns>]/<resource>/<name>`;
- **list**: the instance resource in the same cluster (metadata only is enough),
  as a control that this endpoint serves the resource right now.

Per endpoint the answers combine to:

- **alive**: get returned 200 with the recorded UID.
- **superseded**: get returned 200 with another UID (an instance recreated under the
  same name).
- **gone here**: get returned `404` with a `Status` whose `reason` is `NotFound` and
  whose `details.name` matches the instance, **and** list returned a well-formed
  200 list (a `…List` kind with `items`) with neither the recorded UID nor another
  object of that name (that is superseded).
- **not here**: get returned 403. A shard that does not serve the cluster answers
  it, but so does the serving shard with broken authorization; it vetoes proof
  (amended after review).
- **unclear**: anything else, including list failing while get says 404 (the S6
  restore window), connection errors, timeouts, 5xx, a 404 without a matching
  `Status`.

The pass verdict for the record:

- **alive** if any endpoint says alive. Keep.
- **superseded** if any endpoint says superseded and none says alive. Delete the
  **record only**; the children are named by instance name and the new instance
  takes them over on its next apply, so none of them is deleted. (Children of a node
  the new blueprint no longer has leak; that is the inventory-gap follow-up.)
- **gone** if every endpoint says gone here (amended after review: a 403 or an
  unclear answer from any endpoint vetoes).
- **unserved** when the provider workspace answers, the export has no endpoint
  slice, and a Get of the APIExport returns NotFound (S4). An APIExport without a
  slice is unproven. The provider client must be uncached, or a cold cache would
  look the same. Every slice of the export (default and partitions) is probed.
- A probe ends after one minute; a list that repeats its continue token, exceeds
  1000 pages, or has a page over 16 MiB is unclear.
- **unproven** otherwise, and also when the slice has no endpoints or the record
  lacks `instanceAPIVersion` or `instanceName`.

A record is swept as proven only if its verdict was **gone on two consecutive
passes** for the same `lastReconciled` (kept in memory by the sweeper; a restart
starts over). This filters transient windows shorter than the sweep interval, such
as S6.

How the sweeper builds the request:

- The record's `blueprint` label is the export name, `<plural>.<group>`
  (`registrar.go:182`); group and plural come from it, the version from
  `instanceAPIVersion`.
- Endpoints come from the export's `APIExportEndpointSlice`
  (`internal/kcp.FindEndpointSlice`, then `.status.endpoints[].url`), read fresh per
  pass. A deleted export (S4) has no slice, so its records are unproven.
- Requests use the provider rest config (krop's kcp credentials) with the host set
  to the endpoint URL plus `/clusters/<consumer-cluster>`, with a short timeout
  (builder's call, ~10 s).
- The sweeper gets this through an injected interface (for example
  `InstanceProber` with `Probe(ctx, record) (Verdict, reason string)`), so unit tests
  can fake it and `main.go` wires the real one.

### Sweep pass

1. Grace: no sweep until `StaleAfter` has passed since start (unchanged) **or since
   the last failed record List** (new). After kcp comes back, live instances get a
   full window to refresh before anything is evaluated.
2. List records (unchanged). On error: restart the grace, return.
3. For each record older than `StaleAfter`:
   - Probe. **gone** on this and the previous pass: sweep. **gone** for the first
     time: keep and remember. **superseded**: delete the record only. **alive**: keep
     (log at V(1)). **unserved**, or a record without the instance fields: sweep
     only if the record is older than `UnprovenAfter` and `UnprovenAfter > 0`, else
     keep. Any other **unproven**: keep.
   - Before sweeping, re-read the record by name. If it is gone, or its
     `lastReconciled` changed, skip it this pass.
   - Sweeping is ordered; see "Ordered sweep".
4. Logging (ADR 0013): every sweep is an Info line with the record, `instanceUID`,
   cluster, export, age and the basis, `proof=gone` or `proof=unproven` with the
   reason that made it unproven. Kept stale records log at V(1) with their reason, so
   a long S4 does not log at Info every minute; one Info line per pass summarises
   counts when any stale record was kept (builder's call on exact wording).

Note that a full kcp outage cannot reach the fallback: the records live in the
provider workspace, so the List fails and nothing is evaluated. The fallback can only
fire when the provider workspace answers and says the export is gone (S4), or for a
record that cannot be probed. A broken virtual workspace route or broken permissions
stay unproven and never reach it. (Narrowed after the final review; first drafted
to cover every unproven answer.)

### Ordered sweep

The sweep deletes in reverse waves like instance deletion (ADR 0015), using the
`krop.opendefense.cloud/delete-wave` annotation every child carries from its last
apply (`internal/engine/engine.go`). The sweeper needs no graph.

- One pass of a sweep: list the provider and host children of the recorded kinds by
  `instance-uid` (with deletion's served-version fallback via discovery, and skipping
  liveness records), take the highest wave, issue `Delete` for its children that are
  not already deleting, and stop. The next pass continues once that wave is gone.
  Children without the annotation are wave 0, as in ADR 0015. The record is deleted
  only when no child is left.
- Shared code: the wave grouping, the listing and `deleteWave` move out of
  `deletion.go` into one helper used by both `reconcileDeletion` and the sweeper.
  Deletion feeds it the current graph's kinds, the sweeper the record's
  `providerChildGVKs` / `hostChildGVKs`. Deletion's consumer target and status writing
  stay in the reconciler.
- Committed sweeps: when the first wave is deleted, the sweeper writes `sweepStartedAt`
  and `sweepBasis` (`proof` or `unproven`) into the record. A record with
  `sweepStartedAt` continues on later passes without probing again, so an unclear
  answer cannot leave a sweep half done. If the reconciler writes the record again,
  the instance is alive after all (for example a blueprint restored after the
  fallback started): its write replaces `data` without the sweep fields and with a
  newer `lastReconciled`, and the sweeper stops that sweep.
- Pace: records with a sweep in progress advance every 5 s (deletion's requeue), not
  once per `SweepInterval`. Evaluating new stale records stays at `SweepInterval`.
- A rejected `Delete` (for example a cloud API refusing while the resource is still
  in use) keeps the record and retries the same wave on the next tick; lower waves
  are never deleted early. The failure is logged at Info with the record and child.
- Consumer children are not the sweeper's: once the instance is gone, kcp's garbage
  collector removes them through their owner reference.

### Reconciler

- When the engine returns an error and the instance exists and is not deleting, the
  reconciler still refreshes the liveness record before returning the error. A
  failing instance is a live one; without this, an instance failing for 7 days would
  be swept by the fallback.
- A failed refresh in that path is logged and does not replace the engine error.

### Flags and chart

| Flag | Default | Chart value |
|---|---|---|
| `--orphan-sweep-enabled` | `true` | `controller.orphanSweep.enabled` |
| `--orphan-sweep-stale-after` | `5m` | `controller.orphanSweep.staleAfter` |
| `--orphan-sweep-interval` | `1m` | `controller.orphanSweep.interval` |
| `--orphan-sweep-unproven-after` | `168h` | `controller.orphanSweep.unprovenAfter` |

- Disabled: the sweeper runnable is not added. Records are still written (cheap, and
  re-enabling works immediately).
- Validation at startup, failing fast: `staleAfter` at least twice `requeueInterval`
  (30 s), `interval > 0`, `unprovenAfter` either `0` or at least `staleAfter`.
- One Info line at startup with the state and all four values, also when disabled.
- The chart renders the flags only when values are set, or always with the defaults
  in `values.yaml` (builder's call, consistent with how the chart renders other
  flags).

### Docs

- **ADR 0016**: the spike findings, the decision, what it supersedes in ADR 0007
  (point 4 and its premise), the 7-day fallback as a deliberate trade-off.
- ADR 0007: status line pointing at 0016. ADR index updated.
- `docs/operations.md`: the four flags and chart values; what is and is not swept;
  S4 recovery (restore the blueprint within `unprovenAfter`, or raise it, or set it
  to `0`); how to find kept stale records in the logs.
- `docs/architecture.md`: the sweeper description where it says "timing-based".
- Code comments in `sweeper.go` that state the unbind premise are corrected.

## Tests

Unit (fake clients, fake prober, injected clock):

- gone → children and record deleted; alive → kept; unserved or no instance fields
  → kept below `UnprovenAfter`, swept above it; `UnprovenAfter=0` → never swept
  unproven; any other unproven → kept at any age.
- Prober verdicts from HTTP answers (table test against an `httptest` server):
  200 same UID → alive; 200 other UID → superseded; 404 `NotFound` `Status` matching
  with list 200 without the UID → gone; 404 matching with list 404 (S6) → unproven;
  404 without `Status` or with another name → unproven; 403 only → unproven;
  403 + gone → unproven; gone + connection error → unproven; 500 → unproven; no
  slice and no export → unserved; no slice but the export exists → unproven; no
  endpoints → unproven; a 200 that is no list → unproven; the name with another UID
  in the list → superseded; record without `instanceAPIVersion` or `instanceName` →
  unproven.
- gone on one pass only → kept; gone on two consecutive passes → swept; gone, then
  the record refreshed → the count starts over.
- superseded → record deleted, children kept.
- Ordered sweep: highest wave deleted first; lower waves untouched while a higher
  wave still has children (including children already deleting); a child without the
  annotation counts as wave 0; record deleted only when nothing is left; a rejected
  `Delete` keeps the record and retries; a committed sweep continues without probing.
- Instance deletion still passes its ADR 0015 tests after the shared-helper refactor.
- Re-read: record refreshed between List and sweep → skipped.
- Grace restarts after a failed List.
- Reconciler: engine error on an existing instance still refreshes the record; the
  error is still returned.
- Flags: validation errors; disabled → no runnable added (or a startup-wiring test,
  builder's call).

envtest against real kcp (registrar suite):

- **S2**: krop stopped, instance deleted, finalizer stripped → swept with
  `proof=gone` after `StaleAfter` (short in the test), in wave order (a blueprint
  with at least two provider waves).
- **S4**: blueprint deleted → kept past `StaleAfter`; swept only after
  `UnprovenAfter` (short in the test).
- **S6**: the blueprint restored after S4 → nothing swept, the record is refreshed.
- **Unreachable virtual workspace** (prober pointed at a dead endpoint) → kept.
- The existing "mid-life unbind" test is rewritten to state what it proves: the
  finalizer cleans up, with the sweeper not running.

Chart: `helm template --set controller.orphanSweep.enabled=false` renders the flag
(the #53 criterion), likewise for the durations.

## Left to the builder

Names of types and functions, the prober's HTTP client details (timeout, reuse),
exact log wording, whether the chart always renders the flags, the shape of the
startup-wiring test.
