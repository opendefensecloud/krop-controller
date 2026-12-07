# Ordered Instance Deletion Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Delete an instance's children wave by wave in reverse dependency order across all targets, hold the finalizer until every child is gone, and show the consumer `DELETING` progress and deletion failures.

**Architecture:** The engine stamps each applied child with its node ID and kro's apply-order wave (annotations). The reconciler's deletion branch moves to a new `internal/controller/deletion.go`: it lists all labeled children in every target, deletes only the highest remaining wave, writes a deletion status, refreshes the liveness record and requeues quickly; the finalizer goes only when nothing is left.

**Tech Stack:** Go, controller-runtime (+ fake client / interceptor for unit tests), kcp envtest (Ginkgo/Gomega), kro v0.9.4 (`runtime.Runtime.ApplyOrder`).

**Spec:** `docs/superpowers/specs/2026-12-04-ordered-instance-deletion-design.md`

## Global Constraints

- Annotation keys: `krop.opendefense.cloud/node-id`, `krop.opendefense.cloud/delete-wave` (decimal int; `0` when `ApplyOrder` has no entry).
- Missing, non-numeric or non-positive wave → wave `0`, deleted after every positive wave.
- `status.state` during deletion: `DELETING` (unless the blueprint maps `status.state` itself).
- `Ready` reasons: `Deleting` (message `waiting on <a>, <b>` sorted distinct node IDs, or `waiting on remaining resources`), `DeletionFailed`.
- `DeletionFailed` text: consumer target → `<node>: <API error text>`; provider/host → `<node>: the provider could not delete the resource (<StatusReason>), ref <uid>`. List failures: consumer → `cannot list resources: <API error text>`; provider/host → `the provider could not list its resources (<StatusReason>), ref <uid>`. A child without `node-id` is named `a resource`.
- `Progressing` is not touched during deletion; other status fields keep their value.
- A failed list in any target → delete nothing in any target this pass.
- `meta.IsNoMatchError` (or `NotFound`) on a list → the target's discovery decides: served in another version → list through it; served in none → that GVK counts as empty (added after review).
- Deletion passes with children left refresh the liveness record and requeue after `5s`.
- Messages go through the existing `truncate`. No AI attribution; Conventional Commits; user commits via `gitcs` (never commit autonomously).

## Review Focus

1. A higher-wave child held by its own finalizer (terminating, not gone) must still block lower waves — tested in Task 3 (`TestDeletion_TerminatingChildHoldsWave`).
2. A list error in the provider target while consumer children exist must delete nothing — Task 3 (`TestDeletion_ListFailureDeletesNothing`).
3. A provider-side delete error must not leak the child object name or raw text — Task 3 (`TestDeletion_ProviderDeleteFailureIsClassified`).
4. Children created before the change (no annotations) still get deleted, last — Task 2 (`TestHighestWave_*`) and Task 3 (`TestDeletion_UnannotatedChildrenLast`).
5. A blueprint mapping `status.state` must keep its own value while deleting — Task 3 (`TestDeletion_BlueprintOwnedStateKept`).

---

### Task 1: Stamp node ID and delete wave on applied children

**Files:**
- Modify: `internal/engine/labels.go` (constants)
- Modify: `internal/engine/engine.go` (node loop, before `applier.Apply`)
- Test: `internal/engine/engine_test.go`, `internal/engine/collection_test.go`

**Interfaces:**
- Produces: `engine.AnnotationNodeID = "krop.opendefense.cloud/node-id"`, `engine.AnnotationDeleteWave = "krop.opendefense.cloud/delete-wave"`.

- [ ] **Step 1: Write failing tests**
  - `TestReconcile_StampsNodeIDAndWave` (engine_test.go): reconcile `sampleRGD`; every applied consumer/provider object has `AnnotationNodeID` equal to its node (`config` / `providerRecord`) and `AnnotationDeleteWave` equal to `strconv.Itoa(rt.ApplyOrder(id))`.
  - `TestReconcile_DependentGetsHigherWave` (engine_test.go): an RGD where node `b` reads `${a.metadata.name}`; wave(b) > wave(a).
  - `TestReconcile_CollectionItemsShareNodeAndWave` (collection_test.go): every item of the `addrs` collection has the same node ID `addrs` and the same wave.
- [ ] **Step 2:** `go test ./internal/engine/ -run 'Stamps|HigherWave|ShareNodeAndWave'` → FAIL (annotation missing).
- [ ] **Step 3:** In `Engine.Reconcile`, for each desired object of a template node, apply a deep copy carrying both annotations (preserving existing ones). Add `func stampDeletionMeta(obj *unstructured.Unstructured, nodeID string, wave int) *unstructured.Unstructured` in `engine.go`; wave from `rt.ApplyOrder(nodeID)`, `0` when not found. External nodes untouched.
- [ ] **Step 4:** `go test ./internal/engine/...` → PASS.
- [ ] **Step 5:** Stage; propose `gitcs 'feat(engine): stamp node id and delete wave on applied children'`.

### Task 2: Deletion inventory and wave selection

**Files:**
- Create: `internal/controller/deletion.go`
- Test: `internal/controller/deletion_test.go`

**Interfaces:**
- Produces:
  - `type ownedChild struct { target kropengine.Target; gvk schema.GroupVersionKind; obj *unstructured.Unstructured; node string; wave int }`
  - `func waveOf(obj *unstructured.Unstructured) int`
  - `func highestWave(children []ownedChild) (wave int, inWave []ownedChild)`
  - `func (r *Reconciler) listOwnedChildren(ctx context.Context, clients map[kropengine.Target]client.Client, instanceUID string) ([]ownedChild, *listFailure)` where `type listFailure struct { target kropengine.Target; err error }`; nil on success. NoMatch → skipped GVK.
  - `func (r *Reconciler) targetClients(consumer client.Client) map[kropengine.Target]client.Client` (consumer, provider, host when set) — reused by Task 3.

- [ ] **Step 1: Write failing tests**
  - `TestWaveOf`: table — `"3"`→3, missing→0, `"x"`→0, `"-1"`→0, `"0"`→0.
  - `TestHighestWave_PicksHighestAcrossTargets`: consumer wave 1, provider wave 2, host wave 2 → returns 2 and the two wave-2 children.
  - `TestHighestWave_UnannotatedLast`: one wave-1 child and one unannotated → returns 1 with only the annotated one; with only unannotated → returns 0 with them.
  - `TestListOwnedChildren_NoMatchSkipped`: interceptor `List` returns `&meta.NoKindMatchError{}` for one GVK → no failure, other GVK's children listed.
  - `TestListOwnedChildren_ListErrorReportsTarget`: provider `List` returns Forbidden → `listFailure{target: provider}`.
- [ ] **Step 2:** `go test ./internal/controller/ -run 'WaveOf|HighestWave|ListOwnedChildren'` → FAIL (undefined).
- [ ] **Step 3:** Implement in `deletion.go`. Listing uses `childGVKs(target)` and the `instance-uid` label as `deleteChildren` does; `node` from `AnnotationNodeID`.
- [ ] **Step 4:** Tests PASS.
- [ ] **Step 5:** Stage; folded into Task 3's commit (no caller yet).

### Task 3: Ordered deletion pass, status and requeue

**Files:**
- Modify: `internal/controller/deletion.go` (pass + status)
- Modify: `internal/controller/reconciler.go` (deletion branch calls `reconcileDeletion`; remove `deleteChildren`)
- Modify: `internal/controller/status.go` (reasons, `stateDeleting`)
- Modify: `internal/engine/engine.go` (`Result.RequeueAfter time.Duration`)
- Modify: `cmd/controller/main.go` (honor `RequeueAfter`)
- Test: `internal/controller/deletion_test.go`; replace `TestDeleteChildren_*` in `reconciler_test.go` with equivalents on the new pass (log line `deleted children` per target kept).

**Interfaces:**
- Consumes: Task 2 functions; `writeLivenessRecord`, `deleteLivenessRecord`, `readConditions`, `writeConditions`, `blueprintDeclaresState`, `truncate`, `statusReason`.
- Produces: `func (r *Reconciler) reconcileDeletion(ctx context.Context, consumerClient client.Client, clusterName string, inst *unstructured.Unstructured) (kropengine.Result, error)`; consts `reasonDeleting = "Deleting"`, `reasonDeletionFailed = "DeletionFailed"`, `stateDeleting = "DELETING"`, `deletionRequeue = 5 * time.Second`; `kropengine.Result.RequeueAfter`.

- [ ] **Step 1: Write failing tests** (fake clients; a child held by a finalizer gets a deletionTimestamp on Delete and stays):
  - `TestDeletion_DeletesHighestWaveOnly`: consumer child wave 2, provider child wave 1 → after one pass consumer child gone, provider child untouched, finalizer still on instance, `Result.RequeueAfter == 5s`, Ready=False `Deleting` message `waiting on <consumerNode>`, `status.state == DELETING`.
  - `TestDeletion_TerminatingChildHoldsWave`: wave-2 child has finalizer `test/hold` → two passes: wave-1 child never deleted; message names the wave-2 node.
  - `TestDeletion_RemovesFinalizerWhenEmpty`: no children → finalizer removed, liveness record deleted, no status write needed.
  - `TestDeletion_RefreshesLiveness`: children left → liveness record exists with `lastReconciled` set after the pass.
  - `TestDeletion_ConsumerDeleteFailureVerbatim`: consumer Delete returns Forbidden → no error returned, `RequeueAfter == 5s`; Ready `DeletionFailed`, message `<node>: <forbidden text>`; state `DELETING`.
  - `TestDeletion_ProviderDeleteFailureIsClassified`: provider Delete returns Forbidden → message exactly `<node>: the provider could not delete the resource (Forbidden), ref uid-1`; message does not contain the provider child's name.
  - `TestDeletion_SiblingsDeletedDespiteOneFailure`: two children in the wave, one Delete fails → the other is deleted.
  - `TestDeletion_ListFailureDeletesNothing`: provider List Forbidden, consumer child present → consumer child untouched; `DeletionFailed` `the provider could not list its resources (Forbidden), ref uid-1`.
  - `TestDeletion_UnannotatedChildrenLast`: annotated wave-1 + unannotated → first pass deletes only the annotated one; message `waiting on <node>`; second pass deletes the unannotated, message `waiting on remaining resources` only while it remains (held by finalizer).
  - `TestDeletion_BlueprintOwnedStateKept`: graph whose instance status template declares `state` → `status.state` unchanged, conditions still updated.
- [ ] **Step 2:** `go test ./internal/controller/ -run Deletion` → FAIL.
- [ ] **Step 3:** Implement `reconcileDeletion`: list → (list failure → status `DeletionFailed`, log `deletion pass failed` at the default level, refresh liveness, return `Result{RequeueAfter: deletionRequeue}` with a nil error) → empty → delete liveness record, remove finalizer (Update), return → else delete non-terminating children of highest wave in a stable order (target, gvk, namespace, name), continue past failures, keep first error; log `deleted children` per target (existing `deletedChildren` helper); a delete failure → status `DeletionFailed`, logged and liveness refreshed as for a list failure; otherwise write status `Deleting` and refresh the liveness record (a failed refresh is logged); always return `Result{RequeueAfter: deletionRequeue}` with a nil error. (Changed after the final review: returning errors put a failing deletion under controller-runtime backoff, which outgrows the sweeper's 5m stale window. See ADR 0015.)
- [ ] **Step 4:** `main.go`: `if res.RequeueAfter > 0 { return ctrl.Result{RequeueAfter: res.RequeueAfter}, nil }` before the existing `res.Requeue` branch. Deletion passes never return an error, so the 5s requeue always applies.
- [ ] **Step 5:** `go test ./internal/... ./cmd/...` → PASS; `make lint` → clean.
- [ ] **Step 6:** Stage; propose `gitcs 'feat(controller): delete instance children in reverse waves and report progress'`.

### Task 4: kcp envtest scenario

**Files:**
- Modify/Create: a spec in `internal/controller/` next to `dualtarget_test.go`, reusing its setup helpers.

- [ ] **Step 1:** Add an `It` that applies a two-node blueprint where the consumer node depends on the provider node, waits for both children, puts a `test/hold` finalizer on the consumer child, deletes the instance, and asserts with `Eventually`/`Consistently`: provider child still exists, instance `status.state == DELETING` and Ready reason `Deleting` naming the consumer node; then removes the hold and asserts both children and the instance disappear.
- [ ] **Step 2:** `make test` → PASS (needs `TEST_KCP_ASSETS`, set by the Makefile).
- [ ] **Step 3:** Stage; propose `gitcs 'test(controller): cover ordered deletion end to end on kcp'`.

### Task 5: ADR and docs

**Files:**
- Create: `docs/decisions/0015-ordered-instance-deletion.md`
- Modify: `docs/decisions/0007-cross-workspace-gc-strategy.md`, `docs/decisions/0014-consumer-safe-instance-status.md`, `docs/decisions/README.md` (index, if it lists ADRs), `docs/architecture.md`, `docs/operations.md`, `docs/guides/troubleshooting.md`

- [ ] **Step 1:** ADR 0015 (Status/Context/Decision/Consequences in the existing ADR style): waves via annotations, global waves, finalizer held, `DELETING`/`Deleting`/`DeletionFailed`, list-failure and NoMatch rules, liveness refresh, 5s requeue, foreground-cascade limitation, stuck child stays `Deleting` (option B deferred), prune/sweeper unordered.
- [ ] **Step 2:** One-line pointers in 0007 and 0014; status table and troubleshooting entries (stuck `DELETING`: find the named node's child by `instance-uid` label, check its finalizers; foreground cascade note).
- [ ] **Step 3:** `make lint` (license headers / formatting) → clean.
- [ ] **Step 4:** Stage; propose `gitcs 'docs: record ADR 0015 on ordered instance deletion'`.

### Task 6: Build and deploy to kind-gcp-provider (manual validation)

- [ ] Build `docker build -t ghcr.io/opendefensecloud/krop-controller:dev-ordered-deletion-<shortsha> .`, `kind load docker-image ... --name gcp-provider`.
- [ ] Suspend the Flux HelmRelease `krop-system/krop` (so it does not revert), then `kubectl --context kind-gcp-provider -n krop-system set image deploy/krop-controller manager=<image>`; wait for rollout; check logs.
- [ ] Every kubectl/helm/flux call names `--context kind-gcp-provider` explicitly (the default context is a production cluster).
