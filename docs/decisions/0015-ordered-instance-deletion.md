# 15. Ordered instance deletion: reverse waves, finalizer held until empty, `DELETING` status

## Status

Accepted. Refines the finalizer path of [ADR 0007](0007-cross-workspace-gc-strategy.md)
and adds deletion reasons and a state to [ADR 0014](0014-consumer-safe-instance-status.md).

## Context

Before this decision, deleting an instance deleted every child in every target at
once, in no order, and dropped krop's finalizer in the same pass without waiting for
the children to go. No status was written while deleting, so the consumer saw the
last apply pass's status until the instance vanished, and a failing `Delete` only
showed up as a controller retry in the logs.

That breaks blueprints whose children depend on each other: a dependent (a
`ComputeInstance` using a `ComputeAddress`, a consumer `ConfigMap` built from a
provider `AgentRequest`) can lose what it depends on before it is gone itself. And
the consumer cannot tell "still deleting" from "done" or "stuck".

Upstream kro (v0.9.4, `pkg/controller/instance/deletion.go`) solves this for one
cluster: it stamps every child with its apply-order wave, deletes the highest wave
first, waits until that wave is gone, and keeps the finalizer until nothing is left.
It finds children through its ApplySet inventory and one dynamic client. krop's
children span the consumer workspace, the provider workspace and the host cluster,
each with its own client, and are found by the `instance-uid` label, so krop adopts
kro's algorithm, not its code.

## Decision

- **Stamp at apply time.** The engine annotates every applied child with
  `krop.opendefense.cloud/node-id` (the blueprint resource ID) and
  `krop.opendefense.cloud/delete-wave` (kro's `graph.ApplyOrders` wave for the node;
  dependents get higher waves). Annotations, not labels: krop never selects by node,
  and label values are capped at 63 characters. Deletion reads each child's wave
  from the child, so the order holds after a blueprint change and without
  evaluating CEL. Which kinds to list still comes from the current graph (see
  Consequences).
- **Delete wave by wave, across all targets.** Each deletion pass lists the
  instance's children in every target, takes the **highest wave across all
  targets** (a consumer child can depend on a provider child), deletes the children
  of that wave that are not already terminating, and requeues after 5s. A lower wave
  starts only once every object of the higher wave is gone, terminating ones
  included. A child without a wave (applied before this decision) is wave 0, deleted
  last.
- **The finalizer stays until no child is left in any target.** Only then does krop
  delete the liveness record and remove the finalizer.
- **Status while deleting.** `status.state` is `DELETING` (kro's vocabulary) on
  every deletion pass, failed ones included; a blueprint that maps `status.state`
  keeps its own value. The `Ready` condition is `False` with:
  - reason `Deleting`, message `deleting resources, ref <instance UID>`;
  - reason `DeletionFailed` when a `Delete` or a list is refused: verbatim for the
    consumer's own workspace, otherwise the API status reason and
    `ref <instance UID>` (ADR 0014).
  `Progressing` and the blueprint's status fields keep their last value
  (`Progressing` normally `100%`); `DELETING` is the signal.
- **No node names while deleting.** ADR 0014 keeps how the provider built the
  offering out of `Progressing`; naming each wave's nodes would show the
  blueprint's dependency layers in order. The ref leads the provider to the
  instance's children, whose annotations carry the node and wave, and to the
  deletion log lines, which name the nodes.
- **A failed list deletes nothing.** Without every target's children the highest
  wave is unknown. When a List fails because the target no longer serves the kind
  in that version (NoMatch, or NotFound while the REST mapper still caches it),
  the target's discovery decides: a kind served in another version is listed
  through that version, since its objects are still stored; a kind served in no
  version counts as empty, so a removed CRD or binding cannot hold the finalizer
  forever. This holds in every target, the consumer's logical cluster included:
  its children's ownerReference guarantees they go eventually, not in order.
- **A failed pass is logged, not returned.** The raw error goes to the controller
  log at the default level with the instance UID (the status's `ref`), and the pass
  is retried after 5s. Returning it would put the instance under controller-runtime's
  exponential backoff, which outgrows the sweeper's 5-minute stale window and would
  hand a persistently failing deletion to the unordered sweep.
- **Deletion passes refresh the liveness record**, so the orphan sweeper (ADR 0007)
  does not take over a deletion that is still in progress and delete without order:
  when a pass starts, and at least once a minute while it deletes a wave, so a wave
  of many slow Deletes cannot outlast the sweeper's 5-minute stale window.
  The liveness record itself carries the `instance-uid` label too; it is left out
  of the children by its name, not by a label. krop drops the liveness label from
  every child it applies, so a template (possibly filled from consumer input)
  cannot hide a child from deletion or make the sweeper take it for a record.
- **A stuck child stays `Deleting`.** A child held by its own finalizer keeps the
  instance in `Deleting` for as long as it takes. There is no time-based
  escalation to a failure and no forcing past it.

Considered and not taken: reusing kro's ApplySet code (one cluster, one client,
inventory on the instance); stamping only the node ID and looking the wave up in
the current graph (wrong order after a blueprint change, no wave for a removed
node, no graph in the sweeper); ordering by kind (wrong for two nodes of the same
kind in different waves, and no node to look for in the log); naming the current
wave's nodes, or one node as creation does, in the `Ready` message (shows how the
offering is built); escalating a stuck deletion to a failure after a grace period,
or skipping the stuck node (possible follow-ups).

## Consequences

- Dependents are deleted before what they depend on, in the consumer workspace, the
  provider workspace and the host cluster alike.
- The consumer sees `DELETING` until the instance is gone, but not which part is
  still going; `kubectl wait --for=delete` and portal views can rely on it.
  `Deleting`, `DeletionFailed` and `DELETING` are part of the status API (ADR 0014).
- A child that never finishes deleting keeps the instance, and every lower wave,
  in place indefinitely, and keeps its provider and host children out of the
  sweeper's reach. The provider finds it from the ref: the `instance-uid` label,
  then the child still present with a deletion timestamp.
- Creation still names the node a pass stopped at in its `Ready` message (ADR 0014);
  deletion is stricter.
- Every child gets two annotations on its next apply after the upgrade; until then
  the old children are wave 0 and deleted together, last.
- **Foreground cascade bypasses the order for consumer children.** Consumer
  children keep their ownerReference to the instance (ADR 0007 backstop). A consumer
  that deletes with `propagationPolicy: Foreground` (`kubectl delete
  --cascade=foreground`, or a GitOps tool set that way) makes kcp's garbage collector
  delete all consumer children at once, regardless of krop's finalizer. Provider and
  host children still go in waves. Accepted and documented, not fixed.
- Prune and the orphan sweeper still delete without order; the wave annotation lets
  them adopt it later without a graph.
- **Kinds come from the current graph.** Deletion, prune and the sweeper list only
  the child kinds of the blueprint as it is now. If a blueprint change removes the
  last node of a kind, existing children of that kind are found by none of them.
  This predates this decision. kro avoids it by recording the applied kinds in its
  ApplySet inventory; krop could record them the same way (possible follow-up).
- A consumer that unbinds the export in the middle of a deletion still falls back to
  the unordered sweep, as before.
