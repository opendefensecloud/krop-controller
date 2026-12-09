# Proof-based orphan sweep Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The orphan sweeper deletes provider and host children only when kcp proves the instance gone (or after a 7-day unproven fallback), in reverse delete waves, and is configurable by flags and chart values (#53).

**Architecture:** Instance deletion's list/wave/delete code moves into a shared helper used by both the reconciler and the sweeper. A new prober asks every endpoint of the export's virtual workspace about the instance (get + list, uncached) and returns a verdict. The sweeper decides per stale record (alive, superseded, gone twice, unproven past the fallback), marks a started sweep on the record and advances it wave by wave every 5 s.

**Tech Stack:** Go 1.27, controller-runtime 0.24, multicluster-runtime, kcp sdk 0.33, `testing` + fake client for `internal/controller` unit tests (the package's existing style), Ginkgo/Gomega + real kcp envtest for `internal/registrar`, Helm.

**Spec:** `docs/superpowers/specs/2026-12-09-proof-based-orphan-sweep-design.md`, decision record `docs/decisions/0016-proof-based-orphan-sweep.md`.

## Global Constraints

- Defaults: `--orphan-sweep-enabled=true`, `--orphan-sweep-stale-after=5m`, `--orphan-sweep-interval=1m`, `--orphan-sweep-unproven-after=168h`; chart values `controller.orphanSweep.{enabled,staleAfter,interval,unprovenAfter}`.
- Validation: `staleAfter >= 2 * requeueInterval` (30 s, so >= 1m); `interval > 0`; `unprovenAfter == 0 || unprovenAfter >= staleAfter`.
- 403, connection errors, timeouts, 5xx, a 404 without a matching `Status`, a missing export/slice/endpoint and a record without `instanceAPIVersion`/`instanceName` are never proof.
- Proven sweep needs verdict `gone` on two consecutive passes for the same `lastReconciled`.
- Committed sweeps advance every 5 s (`deletionRequeue`); evaluation of new stale records every `interval`.
- Record `data` keys: `lastReconciled`, `providerChildGVKs`, `hostChildGVKs`, `instanceAPIVersion`, `instanceName`, `instanceNamespace`, `sweepStartedAt`, `sweepBasis` (`proof` | `unproven`).
- Every kubectl/helm/flux command names `--context kind-gcp-provider` or `--context kind-platform-mesh`; the default context is production.
- Commits: Conventional Commits, no AI attribution, staged by the agent, committed by the user with `gitcs '<msg>'`. Minimal diffs.
- Logging per ADR 0013: sweeps and deletions krop decides at Info; kept stale records at V(1); one Info summary per pass when stale records were kept.

## Review Focus

1. Sweeper restarted in the middle of a committed sweep → continues from `sweepStartedAt` without probing (Task 4 test `TestSweep_CommittedSweepSurvivesRestart`).
2. Record written by an older version (no instance fields) → unproven, kept until the fallback (Task 3 test case `record without instance fields`, Task 4 test `TestSweep_UnprovenKeptUntilFallback`).
3. Cluster-scoped instance (`instanceNamespace` empty) → URLs without `/namespaces/` (Task 3 test case `cluster-scoped instance`).
4. The per-cluster list paginates (`metadata.continue`) → all pages read before deciding (Task 3 test case `paginated list`).
5. The reconciler rewrites a record during a committed sweep (instance alive after all) → the sweep stops (Task 4 test `TestSweep_ReconcilerWriteStopsCommittedSweep`).

---

## File Structure

| File | Responsibility |
|---|---|
| `internal/controller/childwaves.go` (new) | Shared: `ownedChild`, `childLister` (list by `instance-uid` over given kinds with served-version fallback), `highestWave`, `deleteWave`. Moved out of `deletion.go`. |
| `internal/controller/deletion.go` | Instance deletion pass only: builds a `childLister` from the graph, status messages, finalizer. |
| `internal/controller/liveness.go` (new) | Liveness record format: data keys, `livenessRecord` + `parseLivenessRecord`, `writeLivenessRecord`, `deleteLivenessRecord` (moved from `reconciler.go`). |
| `internal/controller/prober.go` (new) | `ProbeTarget`, `Verdict`, `ProbeResult`, `InstanceProber`, `VirtualWorkspaceProber` (HTTP), pure `classifyEndpoint` / `combineVerdicts`. |
| `internal/controller/sweeper.go` | `Sweeper`: loop, grace, pass, decisions, ordered sweep of one record. |
| `internal/controller/reconciler.go` | Refresh liveness on engine error. |
| `cmd/controller/sweep_config.go` (new) | `sweepConfig`, flag registration, validation, startup log fields. |
| `cmd/controller/main.go` | Wire config, prober, sweeper. |
| `charts/krop-controller/{values.yaml,templates/deployment.yaml}` | Values and flags. `.github/workflows/helm-lint.yaml`: render check. |
| `test/fixtures/blueprint-sweepwaves-rgd.yaml`, `test/fixtures/apibinding-sweepwaves.yaml` (new) | Two provider waves for the envtest. |
| `internal/registrar/orphan_sweep_e2e_test.go` | Rewritten envtest against real kcp. |
| `docs/architecture.md`, `docs/operations.md` | Sequence diagrams, flags, behaviour. |

---

### Task 1: Shared ordered-deletion helper

**Files:**
- Create: `internal/controller/childwaves.go`, `internal/controller/childwaves_test.go`
- Modify: `internal/controller/deletion.go` (move `ownedChild`, `listFailure`, `waveOf`, `highestWave`, `deletionTargets`, `listChildKind`, `listKind`, `servedVersion`, generic part of `deleteWave`)

**Interfaces:**
- Produces:
  ```go
  type childLister struct {
      clients   map[kropengine.Target]client.Client
      discovery func(ctx context.Context, target kropengine.Target) (discovery.DiscoveryInterface, error) // nil func or nil result: unserved kind counts as empty
      skip      func(target kropengine.Target, gvk schema.GroupVersionKind, obj *unstructured.Unstructured) bool // e.g. the liveness record
  }
  func (l childLister) list(ctx context.Context, kinds map[kropengine.Target][]schema.GroupVersionKind, instanceUID string) ([]ownedChild, *listFailure)
  func highestWave(children []ownedChild) (int, []ownedChild)            // unchanged
  type childDeleteError struct{ child ownedChild; err error }
  // deleteWave deletes the wave's children not already terminating; NotFound counts as deleted;
  // beat runs after each Delete; logs "deleted children" per target; returns the first failure or nil.
  func deleteWave(ctx context.Context, clients map[kropengine.Target]client.Client, inWave []ownedChild, beat func()) *childDeleteError
  ```
- `Reconciler` gains `func (r *Reconciler) childLister(consumer client.Client, clusterName, instanceUID string) childLister` and `func (r *Reconciler) graphKinds() map[kropengine.Target][]schema.GroupVersionKind`.

- [ ] **Step 1: Write failing tests** in `childwaves_test.go` (fake clients):
  - `TestChildLister_ListsKindsPerTargetBySelector`: two targets, a labeled and an unlabeled child → only the labeled one, with `wave` from the annotation.
  - `TestChildLister_SkipsWhatSkipSays`: `skip` returning true for one object → not listed.
  - `TestChildLister_UnservedKindWithoutDiscoveryIsEmpty`: List returns NoMatch, `discovery` nil → no children, no failure.
  - `TestDeleteWave_SkipsTerminatingAndReturnsFirstFailure`: one terminating child (not deleted), one whose Delete fails (returned), one deleted.
- [ ] **Step 2: Run** `go test ./internal/controller/ -run 'TestChildLister|TestDeleteWave' -count=1` → FAIL (undefined: childLister).
- [ ] **Step 3: Implement** by moving the code; `reconcileDeletion` uses `r.childLister(...).list(ctx, r.graphKinds(), uid)` and `deleteWave(ctx, r.targetClients(consumer), inWave, beat)`, then `r.deleteFailureMessage(f.child, f.err, uid)` for the status. `r.isLivenessRecord` becomes the reconciler's `skip`. No behaviour change.
- [ ] **Step 4: Run** `go test ./internal/controller/ -count=1` → PASS, including every existing `TestDeletion_*` / `TestListOwnedChildren_*` (rename those helpers' call sites only as needed).
- [ ] **Step 5: Stage** `internal/controller/childwaves*.go internal/controller/deletion*.go`; message `refactor(controller): share ordered child deletion between deletion and sweep`.

### Task 2: Liveness record fields and refresh on failing reconciles

**Files:**
- Create: `internal/controller/liveness.go`, `internal/controller/liveness_test.go`
- Modify: `internal/controller/reconciler.go` (move `writeLivenessRecord`, `deleteLivenessRecord`; error path), `internal/controller/deletion.go` (`refreshLiveness` signature)

**Interfaces:**
- Produces:
  ```go
  const (dataLastReconciled = "lastReconciled"; dataProviderChildGVKs = "providerChildGVKs"; dataHostChildGVKs = "hostChildGVKs"
         dataInstanceAPIVersion = "instanceAPIVersion"; dataInstanceName = "instanceName"; dataInstanceNamespace = "instanceNamespace"
         dataSweepStartedAt = "sweepStartedAt"; dataSweepBasis = "sweepBasis")
  type sweepBasis string // sweepBasisProof = "proof", sweepBasisUnproven = "unproven"
  type livenessRecord struct {
      obj            *unstructured.Unstructured
      name, instanceUID, cluster, export string // export = blueprint label
      lastReconciled time.Time
      target         ProbeTarget // Task 3 type; zero APIVersion/Name when missing
      kinds          map[kropengine.Target][]schema.GroupVersionKind // provider, host; bad tokens skipped
      sweepStartedAt time.Time   // zero when no sweep started
      sweepBasis     sweepBasis
  }
  func parseLivenessRecord(obj *unstructured.Unstructured) (livenessRecord, error) // error only for a missing/unparseable lastReconciled
  func (r *Reconciler) writeLivenessRecord(ctx context.Context, clusterName string, inst *unstructured.Unstructured) error
  ```
  `ProbeTarget` is defined in Task 3; to keep tasks independent, Task 2 defines it in `prober.go` with only the struct (Task 3 adds the rest).
  ```go
  type ProbeTarget struct { Export, Cluster, APIVersion, Namespace, Name, UID string }
  ```

- [ ] **Step 1: Write failing tests:**
  - `TestWriteLivenessRecord_StoresInstanceIdentity`: after a write, data has `instanceAPIVersion: krop.opendefense.cloud/v1alpha1`, `instanceName`, `instanceNamespace`.
  - `TestWriteLivenessRecord_DropsSweepFields`: existing record with `sweepStartedAt`/`sweepBasis` → after a write both keys are absent and `lastReconciled` is newer.
  - `TestParseLivenessRecord_OldRecordHasEmptyTarget`: record without instance fields parses; `target.APIVersion == ""`.
  - `TestReconcile_EngineErrorStillRefreshesLiveness` (in `reconciler_test.go`): an engine error (e.g. the existing failing-apply fixture used by `TestReconcile_FailedStage`) → Reconcile returns the error and the record's `lastReconciled` is set.
- [ ] **Step 2: Run** `go test ./internal/controller/ -run 'Liveness|EngineErrorStillRefreshes' -count=1` → FAIL.
- [ ] **Step 3: Implement.** `writeLivenessRecord` writes the full `data` map (so sweep fields vanish). The error path in `Reconcile` calls `writeLivenessRecord` after `writeStatus`; a failed write is logged (`log.Error(err, "refreshing liveness record after a failed pass")`) and the engine error is returned unchanged. Deletion's `refreshLiveness(ctx, clusterName, inst)`.
- [ ] **Step 4: Run** `go test ./internal/controller/ -count=1` → PASS.
- [ ] **Step 5: Stage** `internal/controller/liveness*.go internal/controller/prober.go internal/controller/reconciler*.go internal/controller/deletion.go`; message `feat(controller): record instance identity in the liveness record and refresh it on failed passes`.

### Task 3: Virtual workspace prober

**Files:**
- Modify: `internal/controller/prober.go`
- Create: `internal/controller/prober_test.go`

**Interfaces:**
- Produces:
  ```go
  type Verdict string
  const (VerdictAlive Verdict = "alive"; VerdictSuperseded Verdict = "superseded"; VerdictGone Verdict = "gone"; VerdictUnproven Verdict = "unproven")
  type ProbeResult struct { Verdict Verdict; Reason string } // Reason: short, for logs ("no endpoint slice", "endpoint https://…: 500", …)
  type InstanceProber interface { Probe(ctx context.Context, t ProbeTarget) ProbeResult }
  type VirtualWorkspaceProber struct {
      ProviderClient client.Client // reads APIExportEndpointSlices
      Config         *rest.Config  // krop's kcp credentials; host replaced per endpoint
      Timeout        time.Duration // per request; default 10s
  }
  func (p *VirtualWorkspaceProber) Probe(ctx context.Context, t ProbeTarget) ProbeResult
  type endpointVerdict int // epAlive, epSuperseded, epGone, epNotHere, epUnclear
  func classifyEndpoint(get, list httpAnswer, t ProbeTarget) (endpointVerdict, string)
  func combineVerdicts(per []endpointVerdict, reasons []string) ProbeResult
  ```
  Resource and group from `t.Export` (`<plural>.<group>`), version from `t.APIVersion`. Get: `<url>/clusters/<cluster>/apis/<group>/<version>[/namespaces/<ns>]/<plural>/<name>`. List: the same without `/<name>`, `?limit=500`, following `metadata.continue`.

- [ ] **Step 1: Write failing tests.** `TestClassifyEndpoint` (table) and `TestCombineVerdicts` (table) with exactly the spec's cases; `TestVirtualWorkspaceProber` against `httptest` servers serving an `APIExportEndpointSlice` via the fake provider client:
  - 200 same UID → `alive`; 200 other UID → `superseded`;
  - get 404 `Status{Reason: NotFound, Details.Name: <name>}` + list 200 without UID → `gone`;
  - get 404 matching + list 404 → `unproven` (S6 window);
  - 404 plain text / 404 `Status` for another name → `unproven`;
  - 403 only → `unproven`; endpoint A 403 + endpoint B gone → `unproven` (amended after review);
  - endpoint A gone + endpoint B connection refused (closed `httptest` server) → `unproven`;
  - 500 → `unproven`; no slice and no APIExport → `unserved`; no slice but the APIExport exists → `unproven`; slice without endpoints → `unproven`;
  - `record without instance fields` (empty APIVersion or Name) → `unproven` without any request;
  - `cluster-scoped instance` → requested path has no `/namespaces/`;
  - `paginated list` → first page with `continue`, UID on page 2 → `alive` is not returned by list alone, but get 404 + UID on page 2 → `unproven` (list contradicts get).
- [ ] **Step 2: Run** `go test ./internal/controller/ -run 'Classify|Combine|VirtualWorkspaceProber' -count=1` → FAIL.
- [ ] **Step 3: Implement.** HTTP client from `rest.HTTPClientFor` with `Timeout`; JSON decode `metav1.Status` for 404s, a minimal `{metadata:{uid}}` struct for get and `{metadata:{continue}, items:[{metadata:{uid}}]}` for list. A list that contains the UID while get said 404 is `epUnclear`.
- [ ] **Step 4: Run** the same command → PASS; then `go test ./internal/controller/ -count=1` → PASS.
- [ ] **Step 5: Stage** `internal/controller/prober*.go`; message `feat(controller): probe the virtual workspace for proof that an instance is gone`.

### Task 4: Sweeper decisions and ordered sweep

**Files:**
- Modify: `internal/controller/sweeper.go`, `internal/controller/sweeper_test.go`

**Interfaces:**
- Consumes: Task 1 `childLister`, `highestWave`, `deleteWave`; Task 2 `livenessRecord`, `parseLivenessRecord`, data keys; Task 3 `InstanceProber`, `ProbeResult`.
- Produces (fields used by `main.go` in Task 5):
  ```go
  type Sweeper struct {
      ProviderClient, HostClient client.Client
      Discovery       map[kropengine.Target]discovery.DiscoveryInterface // served-version fallback; may be nil
      Prober          InstanceProber // required; nil means every record is unproven
      RecordNamespace string
      StaleAfter, SweepInterval, UnprovenAfter time.Duration
      Clock           func() time.Time
      // unexported: graceFrom time.Time; goneOnce map[string]string (record name → lastReconciled seen gone)
  }
  func (s *Sweeper) Start(ctx context.Context) error // evaluation tick every SweepInterval, advance tick every deletionRequeue
  func (s *Sweeper) Sweep(ctx context.Context) error  // one evaluation pass (also advances committed sweeps)
  func (s *Sweeper) advance(ctx context.Context) error // committed sweeps only
  type decision struct { action action; basis sweepBasis; reason string } // action: keep | sweep | dropRecord
  func (s *Sweeper) decide(ctx context.Context, rec livenessRecord, now time.Time) decision
  func (s *Sweeper) sweepRecord(ctx context.Context, rec livenessRecord, basis sweepBasis) error // one wave per call
  ```

- [ ] **Step 1: Write failing tests** (fake clients, fake prober returning scripted results, fake clock). Existing tests are updated to set a prober returning `gone` and to call `Sweep` twice where they expect a sweep.
  - `TestSweep_GoneTwiceSweeps`: gone on pass 1 → child kept; pass 2 → wave deleted.
  - `TestSweep_GoneThenRefreshedStartsOver`: gone, record's `lastReconciled` changes, gone → kept.
  - `TestSweep_AliveKept`, `TestSweep_SupersededDropsRecordKeepsChildren`.
  - `TestSweep_UnprovenKeptUntilFallback`: unproven at age 6m → kept; age 169h → sweep with basis `unproven`; `UnprovenAfter=0` at 1000h → kept.
  - `TestSweep_OrderedByWave`: children in waves 2 and 1 (one wave-1 child without annotation counts as 0) → first call deletes wave 2 only; wave-2 child held by a finalizer (terminating) → wave 1 untouched; after it is gone, wave 1 deleted; record deleted only when nothing is left.
  - `TestSweep_MarksCommittedSweep`: after the first wave, record data has `sweepStartedAt` and `sweepBasis: proof`.
  - `TestSweep_CommittedSweepSurvivesRestart`: a new `Sweeper` (empty memory, prober returning `unproven`) continues a record with `sweepStartedAt`.
  - `TestSweep_ReconcilerWriteStopsCommittedSweep`: committed record whose `lastReconciled` is newer than `sweepStartedAt` (or sweep fields gone) → no further deletes.
  - `TestSweep_RereadSkipsRefreshedRecord`: the record changes between List and sweep (fake client interceptor on Get) → skipped.
  - `TestSweep_FailedListRestartsGrace`: List error at t, sweep attempt at t+StaleAfter-1s → no probe; at t+StaleAfter → probes.
  - `TestSweep_RejectedDeleteRetriesSameWave`: Delete of the wave-2 child fails → record kept, wave 1 untouched, next call retries wave 2.
  - `TestSweep_SkipsLivenessRecordAsChild`: a provider ConfigMap kind recorded in `providerChildGVKs` → the record itself is not deleted as a child before the end.
- [ ] **Step 2: Run** `go test ./internal/controller/ -run 'TestSweep' -count=1` → FAIL.
- [ ] **Step 3: Implement.**
  - Pass: grace check against `graceFrom` (set in `Start`, reset on List failure); list records; parse (skip unparseable with a log line); records with `sweepStartedAt` go to `sweepRecord` (unless the reconciler wrote since: `lastReconciled.After(sweepStartedAt)` or fields missing → drop from memory, keep); fresh records clear `goneOnce`; stale ones get `decide`.
  - `decide`: probe; `alive` → keep; `superseded` → dropRecord; `gone` → keep and remember on first sight, sweep(proof) on the second for the same `lastReconciled`; `unserved`, or a record without the instance fields → sweep(unproven) if `UnprovenAfter > 0 && age > UnprovenAfter`, else keep; any other `unproven` → keep at any age (amended after review).
  - Before acting: re-read the record by name; skip when gone or `lastReconciled` changed.
  - `sweepRecord`: list children via `childLister{clients: provider(+host), discovery: s.Discovery, skip: record identity}` over `rec.kinds`; none left → delete record; else `highestWave` + `deleteWave`; on the first wave write `sweepStartedAt`/`sweepBasis` (Update). Log `sweeping orphaned instance` at Info with `record`, `instanceUID`, `cluster`, `export`, `age`, `basis`, `reason`, `wave`.
  - Kept stale records: V(1) line with reason; one Info `kept stale liveness records` with `count` per pass when > 0.
- [ ] **Step 4: Run** `go test ./internal/controller/ -count=1` → PASS.
- [ ] **Step 5: Stage** `internal/controller/sweeper*.go`; message `feat(controller): sweep orphans only on proof, in reverse waves, with an unproven fallback`.

### Task 5: Flags, wiring, chart

**Files:**
- Create: `cmd/controller/sweep_config.go`, `cmd/controller/sweep_config_test.go`
- Modify: `cmd/controller/main.go:65-79,~500`, `charts/krop-controller/values.yaml`, `charts/krop-controller/templates/deployment.yaml`, `.github/workflows/helm-lint.yaml`

**Interfaces:**
- Consumes: Task 4 `Sweeper` fields, Task 3 `VirtualWorkspaceProber`.
- Produces:
  ```go
  type sweepConfig struct { Enabled bool; StaleAfter, Interval, UnprovenAfter time.Duration }
  func registerSweepFlags(fs *flag.FlagSet) *sweepConfig
  func (c sweepConfig) validate(requeue time.Duration) error
  func (c sweepConfig) logFields() []any // "orphanSweepEnabled", "orphanSweepStaleAfter", "orphanSweepInterval", "orphanSweepUnprovenAfter"
  ```

- [ ] **Step 1: Write failing tests** `TestSweepConfig_Defaults` (5m/1m/168h/true after parsing no args), `TestSweepConfig_Validate` (table: stale 59s → error; interval 0 → error; unproven 1m with stale 5m → error; unproven 0 → ok; defaults → ok).
- [ ] **Step 2: Run** `go test ./cmd/controller/ -run SweepConfig -count=1` → FAIL.
- [ ] **Step 3: Implement**; in `main.go` remove `orphanStaleAfter`/`orphanSweepInterval`, validate after `flag.Parse()` (return the error), log `"orphan sweeper"` with `logFields()` at startup, add the sweeper only when enabled, with `Prober: &kropctrl.VirtualWorkspaceProber{ProviderClient: providerClient, Config: cfg}` and `Discovery: childDiscovery` (provider, host). Chart: values block with the four defaults and `# --` comments; template renders `--orphan-sweep-enabled={{ .Values.controller.orphanSweep.enabled }}` and the three durations always. helm-lint workflow: a step asserting `helm template test charts/krop-controller --set controller.orphanSweep.enabled=false` contains `--orphan-sweep-enabled=false`, and the default render contains `--orphan-sweep-unproven-after=168h`.
- [ ] **Step 4: Run** `go test ./cmd/controller/ -count=1` → PASS; `make build` → ok; `helm template test charts/krop-controller --set controller.orphanSweep.enabled=false | grep -- '--orphan-sweep-enabled=false'` → match; `helm lint charts/krop-controller` → 0 failures.
- [ ] **Step 5: Stage** `cmd/controller/ charts/krop-controller/ .github/workflows/helm-lint.yaml`; message `feat: configure the orphan sweeper by flags and chart values`.

### Task 6: Envtest against real kcp

**Files:**
- Create: `test/fixtures/blueprint-sweepwaves-rgd.yaml`, `test/fixtures/apibinding-sweepwaves.yaml`
- Modify: `internal/registrar/orphan_sweep_e2e_test.go` (rewrite), `internal/registrar/dynamic_harness_test.go` (helpers: `stopInstanceManager`, `startInstanceManager`, `newSweeper(staleAfter, interval, unprovenAfter)` building a real `VirtualWorkspaceProber`)

**Interfaces:**
- Consumes: Task 3 `VirtualWorkspaceProber`, Task 4 `Sweeper`.
- Fixture: blueprint `sweepwaves`, kind `SweepWaves`, export `sweepwavess.krop.opendefense.cloud` (kro pluralises by appending `s`; confirm from the generated APIResourceSchema and adjust), two provider nodes: `base` (AgentRequest `${schema.spec.region}-base`) and `dependent` (provider ConfigMap `${schema.spec.region}-dependent` with `data.base: ${base.metadata.name}`), so `dependent` is in a higher wave.

- [ ] **Step 1: Write the envtest specs** (each `Describe` its own harness; Sweeper runs in a goroutine with `StaleAfter: 3s, SweepInterval: 1s` and the given `UnprovenAfter`):
  - `unbind is cleaned up by the finalizer, without the sweeper`: no sweeper started; unbind → `Eventually` provider children and record gone within 30 s.
  - `a stripped finalizer is swept on proof, in wave order`: manager stopped, a test finalizer `test.krop/hold` added to the `dependent` ConfigMap, instance deleted and its krop finalizer stripped; manager restarted; sweeper started (`UnprovenAfter: 0`) → `Eventually` `dependent` has a deletionTimestamp while `base` has none; `Consistently` for 3 s `base` has no deletionTimestamp; remove the hold → `Eventually` `base` and the record gone.
  - `a deleted blueprint is kept until the unproven fallback`: sweeper with `UnprovenAfter: 25s`; blueprint deleted (registrar reconcile + supervisor stop) → `Consistently` children present for 15 s (well past StaleAfter + 2 passes); `Eventually` within 40 s children and record gone, wave order not asserted here.
  - `a restored blueprint keeps everything`: sweeper with `UnprovenAfter: 0`; blueprint deleted, wait 8 s, blueprint restored and republished → `Consistently` children present for 15 s and the record's `lastReconciled` advances.
- [ ] **Step 2: Run** `make test testargs='--focus "orphan"'` on main's code paths as far as they compile → the new specs FAIL before Tasks 3–5 exist; after them:
- [ ] **Step 3: Run** `make test testargs='--focus "orphan"'` → PASS. Then for each kcp version: `TEST_KCP_ASSETS=<dir with kcp 0.32.5|0.33.7|0.34.0> bin/go/ginkgo --focus orphan ./internal/registrar` → PASS (record results in the ledger).
- [ ] **Step 4: Meaningfulness check:** temporarily make `combineVerdicts` return `VerdictGone` for everything and `highestWave` return all children → the S4/S6 and wave-order specs FAIL; revert. Record in the ledger.
- [ ] **Step 5: Stage** `test/fixtures/*sweepwaves* internal/registrar/`; message `test(registrar): prove the orphan sweep against real kcp`.

### Task 7: Docs and sequence diagrams

**Files:**
- Modify: `docs/architecture.md` (new section "Instance lifecycle and the orphan sweep" with Mermaid `sequenceDiagram`s), `docs/operations.md` (§ "Garbage collection & the orphan sweep", flags table), `internal/controller/sweeper.go` doc comments (premise corrected)

- [ ] **Step 1:** Diagrams, each with one sentence of context for a reader new to krop:
  1. *Apply pass*: consumer → kcp VW → krop reconciler → provider workspace / host (children with `instance-uid`, `delete-wave`) → liveness record write.
  2. *Deletion, including unbind and workspace deletion*: kcp sets deletionTimestamp and waits for `krop.opendefense.cloud/gc` → reconciler deletes waves → finalizer removed → kcp finishes.
  3. *Sweep pass*: sweeper lists records → stale? → prober get+list at every endpoint → verdict → keep / drop record / remember gone / commit sweep.
  4. *Committed sweep*: every 5 s highest wave → wait → next wave → record deleted.
- [ ] **Step 2:** operations.md: the four flags/values, what is and is not swept (table from the spec), the 7-day trade-off and S4 recovery, log lines to look for (`sweeping orphaned instance`, `kept stale liveness records`).
- [ ] **Step 3: Verify** `make lint` → 0 issues (addlicense, shellcheck, golangci); Mermaid renders (paste-check by eye in the GitHub preview is not possible locally; validate syntax with `npx -y @mermaid-js/mermaid-cli` only if allowed, else keep the syntax to plain `participant`/`->>`/`alt`/`loop`).
- [ ] **Step 4: Stage** `docs/architecture.md docs/operations.md internal/controller/sweeper.go`; message `docs: explain the proof-based orphan sweep with sequence diagrams`.

### Task 8: Deployed validation on kind with a real blueprint

**Files:** none committed (scratchpad scripts only).

- [ ] **Step 1:** Full suite: `make lint test build` → all green; record counts.
- [ ] **Step 2:** Build and load the image into `kind-gcp-provider`, suspend Flux for the krop HelmRelease, set the image and flags (`--orphan-sweep-stale-after=1m --orphan-sweep-interval=20s --orphan-sweep-unproven-after=10m`, `--zap-log-level=1`) as in the earlier ordered-deletion validation.
- [ ] **Step 3: Ask the user** before anything that deletes or interrupts: which real blueprint/stack to use (Config Connector, real GCP), and whether to (a) strip a finalizer while krop is scaled to 0 (S2: expect a proven, wave-ordered sweep), (b) block the virtual workspace route for longer than staleAfter (expect nothing swept, `kept stale liveness records` lines), (c) delete and restore a blueprint inside unprovenAfter (expect nothing swept).
- [ ] **Step 4:** Run the agreed scenarios with watchers on children, records and logs; summarise per scenario with evidence (log lines, object timestamps).
- [ ] **Step 5:** Clean up: restore Flux (`flux --context kind-gcp-provider -n krop-system reconcile helmrelease krop --force` after resume), remove temporary kubeconfigs.
