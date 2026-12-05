# Ordered instance deletion with consumer-visible progress

## Intent

When a consumer deletes an instance, krop today issues a `Delete` for every child in
all three targets at once, in no order, and drops its finalizer in the same pass
without waiting for the children to go away (`internal/controller/reconciler.go`,
`Reconcile` deletion branch and `deleteChildren`). It writes no status while
deleting, so the consumer keeps seeing the last apply pass's status until the
object vanishes, and a failing `Delete` only shows up as a controller retry in the
logs.

We want three things:

1. **The consumer sees the instance as deleting until every node is gone.** The
   finalizer stays until no labeled child is left in any target.
2. **A failed node deletion is visible on the instance**, not only in the logs.
3. **Nodes are deleted in reverse dependency order**: dependents before the things
   they depend on, the reverse of the order they were applied in.

Upstream kro (v0.9.4, `pkg/controller/instance/deletion.go`) already does this for a
single cluster. krop adopts kro's algorithm, not its code: kro discovers what to
delete through its ApplySet inventory (parent annotations on the instance, one
dynamic client, `applyset.ListOrphans`), while krop's children span the consumer
workspace, the provider workspace and the host cluster, each with its own client,
and are found by the `instance-uid` label (ADR 0007).

## Goals

- Children are deleted wave by wave in reverse topological order, across all three
  targets together.
- The instance keeps the krop finalizer until no child with its `instance-uid`
  label exists in any target.
- During deletion the instance status says it is deleting; a rejected `Delete` is
  reported with a consumer-safe message. No node names (changed after review, see
  "What the consumer sees").

## Non-goals (possible follow-ups, each its own PR)

- Reverse-wave order for **prune** (children of a node removed from the blueprint,
  a shrunk `forEach`, an `includeWhen` turned false). Prune stays unordered.
- Reverse-wave order for the **orphan sweeper** (`internal/controller/sweeper.go`).
  The wave annotation below makes this possible later without a graph.
- **Escalating a stuck deletion** to a failure after a grace period ("option B").
  A child stuck behind its own finalizer is reported as "still deleting" for as long
  as it takes.
- Forcing progress past a stuck node.

## Anti-goals

- Leaking provider or host details to the consumer. Messages follow ADR 0014.
- Deleting a lower wave while a higher wave still has objects (even terminating
  ones). Ordering is the point.
- Making deletion depend on evaluating the blueprint's CEL. Like kro, the deletion
  path reads only what is on the children.

## Constraints

- kro v0.9.4 already computes the waves: `graph.Graph.ApplyOrders` (node ID → one-based
  reverse topological layer; nodes in one layer can be deleted together; the highest
  number is deleted first), exposed per pass as `runtime.Runtime.ApplyOrder(nodeID)`.
  krop builds this graph today but does not use the field.
- `Applier.Apply(ctx, obj)` does not receive the node ID; the engine loop
  (`internal/engine/engine.go`, `Engine.Reconcile`) is where node ID and runtime are
  both known.
- ADR 0014: node IDs may appear in `Ready` messages; errors from the provider
  workspace or the host become fixed text with the node, the API status reason and
  `ref <instance UID>`; consumer-workspace errors pass through verbatim. Reasons and
  `state` values are an API.
- Consumer children carry an ownerReference to the instance (ADR 0007 backstop). With
  the finalizer held until they are gone, the backstop changes nothing on the
  normal (background) path. **Known limitation, accepted and documented, not
  fixed:** a consumer that deletes with `propagationPolicy: Foreground`
  (`kubectl delete --cascade=foreground`, or a GitOps tool set that way) makes kcp's
  garbage collector delete all consumer children at once, regardless of the krop
  finalizer. Provider and host children still go in waves. The ownerReference
  backstop stays as is.
- Status writes on a terminating object are allowed by the API server.

## Approaches considered

1. **Stamp node ID and wave on each child at apply time (chosen).** Each applied child
   gets `krop.opendefense.cloud/node-id` and `krop.opendefense.cloud/delete-wave`
   annotations. Deletion reads the order from the children, so it stays right when
   the blueprint changed after the children were applied; the sweeper can reuse it
   without a graph. (Which kinds to list still comes from the current graph, as in
   prune and the sweeper today.) Costs a metadata change on every child (lands on the next re-apply).
2. **Stamp only the node ID, look the wave up in the current graph at delete time.**
   One annotation fewer, but wrong order after a blueprint change and no wave for
   children of a removed node; the sweeper has no graph.
3. **Stamp nothing; order by GVK** (highest wave of any node with that GVK). No apply
   change, but two nodes of the same kind in different waves delete in the wrong
   order, and the status cannot name the waiting node.

Approach 1 was picked: approach 3 cannot tell which node a child belongs to, and
approach 2 gets the order wrong whenever a blueprint changes while instances exist.
It also matches kro, whose behavior is a known quantity.

## Design

### At apply time

- The engine annotates every desired object of a template node, before handing it
  to the applier:
  - `krop.opendefense.cloud/node-id: <node ID>`
  - `krop.opendefense.cloud/delete-wave: <rt.ApplyOrder(nodeID)>` (decimal). If
    `ApplyOrder` reports no order, the annotation is `0`.
- Annotations, not labels: krop never selects children by node, and label values are
  limited to 63 characters.
- Every object of a `forEach` (collection) node gets the same node ID and wave.
- External-ref nodes are read, never applied, so they get nothing and are never
  deleted (unchanged).

### Deletion pass

On an instance with a deletion timestamp and the krop finalizer:

1. List every child with the instance's `instance-uid` label in each configured
   target (consumer, provider, and host when a host client is set), over the target's
   child GVKs from the compiled graph (as `deleteChildren` does today).
   - If any list fails, the pass deletes **nothing** in any target (waves are
     global, so a partial inventory could pick the wrong wave) and reports
     `DeletionFailed` with the same classification as a rejected `Delete`.
   - *Design call:* when a List fails because the target no longer serves the GVK
     (`meta.IsNoMatchError`, or `NotFound` on the List while the REST mapper still
     caches the kind), the target's discovery decides: a kind served in another
     version is listed through that version (its objects are still stored); a kind
     served in no version counts as empty, so a removed CRD or binding cannot hold
     the finalizer forever. Every target has discovery, the consumer's logical
     cluster included. This is a change from today. (Changed after review:
     counting every unserved GVK as empty skipped children still stored under
     another version; the consumer's ownerReference reclaims its children, but not
     in order.)
   - The liveness record (it carries the `instance-uid` label too) is left out by
     its name, and krop drops the liveness label from every child it applies.
     (Changed after review: a label on a child can come from its template.)
2. Read each child's wave from `delete-wave`. A missing, non-numeric or
   non-positive value counts as wave **0**, which is deleted after every positive
   wave is gone (children created before this change, until they are re-applied).
3. Take the **highest wave across all targets**. A consumer child can depend on a
   provider child, so waves are global, not per target.
4. `Delete` every child in that wave that is not already terminating.
   `NotFound` counts as deleted.
5. Children of that wave still present (including terminating ones) keep the wave
   current: the next pass does not move to a lower wave until the wave is empty.
6. When a pass lists no child in any target: delete the liveness record, remove the
   finalizer. That is the only path that removes the finalizer.
7. Every pass that still has children writes status (below), **refreshes the
   liveness record** (when it starts, and at least once a minute while it deletes
   a wave; changed after review), and requeues.
   - *Design call:* the orphan sweeper (`orphanStaleAfter` = 5m) deletes provider
     and host children with no order once a record goes stale. Deletion can now
     legitimately take longer than that (slow deprovisioning, a stuck child), so
     without the refresh the sweeper would take over a live deletion and break the
     ordering.
   - Consequence: a stuck deletion keeps its provider and host children for as long
     as it is stuck. A consumer that unbinds the export in the middle of a deletion
     still falls back to the unordered sweep, as today.

### What the consumer sees

- `status.state: DELETING` (kro's vocabulary) on every deletion pass, including one
  where a `Delete` failed: the instance is still being deleted. A blueprint that maps
  `status.state` itself keeps its value, as on apply passes (ADR 0014).
- **Waiting on a wave:** `Ready=False`, reason **`Deleting`**, message
  `deleting resources, ref <instance UID>`. (Changed after review: the first version
  named the current wave's nodes, `waiting on <nodeA>, <nodeB>`, which shows the
  blueprint's dependency layers that ADR 0014 keeps out of `Progressing`.)
- **A rejected `Delete`:** `Ready=False`, reason **`DeletionFailed`**. Message per
  ADR 0014, without the node: verbatim for an error from the consumer workspace;
  for the provider workspace or the host, fixed text with the API status reason and
  `ref <instance UID>`. The raw error is logged at the default level with the
  instance UID; the pass is not returned as an error but retried after the
  deletion requeue, and refreshes the liveness record. (Changed after the final
  review: controller-runtime's backoff would outgrow the sweeper's 5m stale window
  and hand a persistently failing deletion to the unordered sweep.)
- **A child stuck terminating** (its own finalizer never clears): stays under
  `Deleting`, indefinitely.
- The `Progressing` condition is not updated during deletion.
- The blueprint's other status fields keep their last value: no graph is evaluated
  while deleting (kro does the same).
- The finalizer-removal pass does not write status: the object is about to disappear.

### Requeue

The apply path's ~30s requeue (`requeueInterval`, `cmd/controller/main.go`) is too
slow between waves: a three-wave blueprint would take over a minute and a half for
children that vanish in seconds. *Builder's call (proposed):* a separate, shorter
requeue for deletion passes (around 5s), signaled from the reconciler's result.

## Documentation

- **ADR 0015** `docs/decisions/0015-ordered-instance-deletion.md`: context, decision
  and consequences of the above. ADR 0007 and ADR 0014 get a one-line pointer to it
  (0007: the finalizer now waits for the children; 0014: the new `DELETING` state and
  `Deleting` / `DeletionFailed` reasons).
- `docs/architecture.md`, `docs/operations.md` (status table), and
  `docs/guides/troubleshooting.md` (an instance stuck in `DELETING`: find the named
  node's child by the `instance-uid` label and look at its finalizers).
- The foreground-cascade limitation (see Constraints) goes into ADR 0015's
  consequences, `docs/operations.md` and the troubleshooting guide.
- ADR 0007 also gets the consequence that deletion passes refresh the liveness
  record, so the sweeper no longer reclaims a deletion that is still in progress.

## Testing

envtest (Ginkgo/Gomega), alongside the existing `internal/controller` suites:

- children carry `node-id` and `delete-wave` after an apply pass, collections
  included;
- deletion of a two- or three-wave blueprint deletes the highest wave first and does
  not touch a lower wave while a higher-wave child still exists (hold one with a test
  finalizer);
- the finalizer stays until every target is empty, then goes;
- the status while waiting: `DELETING`, `Deleting`, the held node named;
- a rejected `Delete` (e.g. a provider child the provider client may not delete, or
  an injected client error) gives `DeletionFailed` with a classified message and the
  ref; the node ID is named, but no child object name or raw error text from the
  provider workspace or the host appears;
- a failed list in one target deletes nothing in any target and reports
  `DeletionFailed`; a kind served in no version counts as empty, one still
  served in another version is listed through it;
- the liveness record's `lastReconciled` advances on deletion passes;
- a child without the annotations is deleted in wave 0, after the others;
- unit tests for wave selection (highest wave, fallback to 0, garbage values).

## Left to the builder

- Where the stamping lives in the engine (a helper in the node loop is the obvious
  spot) and the annotation constants (next to the GC labels in
  `internal/engine/labels.go`).
- The requeue mechanism and interval for deletion passes.
- How deletion status reuses the condition and classification helpers in
  `internal/controller/status.go`.
- Log lines for deletion follow ADR 0013 (one line per wave at V(1) is enough).
