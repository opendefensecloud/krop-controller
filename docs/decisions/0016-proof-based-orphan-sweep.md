# 16. Proof-based orphan sweep, with a 7-day unproven fallback

## Status

Accepted. Supersedes point 4 of [ADR 0007](0007-cross-workspace-gc-strategy.md)
(the time-based liveness sweep) and the premise it was built on.

## Context

ADR 0007 added a liveness record per instance and a Sweeper that deletes an
instance's provider and host children once the record is older than 5 minutes. Its
premise: when a consumer unbinds the APIExport, the virtual workspace stops serving
that cluster, so krop's finalizer can never run and the children are orphaned.

A record goes stale whenever the reconciler stops refreshing it, which also happens
when kcp or only the virtual workspace is unreachable, when a reconcile keeps
failing, or when the provider deletes the blueprint. With Config Connector on the
host, a swept child is a real cloud resource, recreated empty on the next pass
(#53).

We ran the real dynamic path against kcp 0.32.5, 0.33.7 and 0.34.0. All three
behave the same:

- **Unbind** (APIBinding deleted): kcp deletes every bound instance first and waits
  for the finalizers (`BindingResourceDeleteSuccess=False`, `SomeFinalizersRemain`)
  while the virtual workspace keeps serving the cluster. krop's ordered deletion
  (ADR 0015) cleans up, then the binding goes. Nothing is orphaned.
- **Consumer workspace deleted**: kcp deletes the content and waits for finalizers
  the same way. Nothing is orphaned.
- **Instance deleted while krop is down, finalizer stripped by hand**: the children
  and the record stay. This is the only real orphan. The virtual workspace answers
  `404 NotFound` for the instance.
- **Blueprint deleted by the provider** (the registrar deletes the APIExport): the
  instances still exist in the consumer workspaces, unserved; the virtual workspace
  answers `500`. The time-based sweep deleted their children after 5 minutes.

- **Consumer without accepted permission claims**: the instance is served and
  reconciled normally.
- **Deleted blueprint restored**: for about a second the virtual workspace answers
  `404` for the still-existing instance and for the list of its resource, while the
  binding reports `MissingIdentityHash`; then it serves the instance again.

The virtual workspace answers `403` both for an unbound cluster and for a cluster it
does not know, which is also what broken credentials would look like. A `404` alone
is not proof either, as the restore shows.

Upstream kro (v0.9.4) has no sweeper. It runs in one cluster, deletes children only
through its finalizer, and leaks them if the finalizer is stripped.

## Decision

1. **The sweeper deletes only with proof that the instance is gone.** For a record
   older than `StaleAfter` (default 5 minutes), it reads the instance through the
   export's virtual workspace, uncached, at every endpoint of every
   `APIExportEndpointSlice` of the export in the provider workspace (a slice that
   references a same-named export in another workspace does not count). Proof is a `404` whose `Status` reason is
   `NotFound` for that instance at every endpoint, while each endpoint returns a
   well-formed list of the resource without the instance and without another object
   of its name, and all of this holds on two consecutive passes. Connection errors,
   timeouts, `5xx`, a `403` from any endpoint, a deleted export and a missing
   endpoint slice are never proof. (Amended after review: at first a `403` counted
   as "this shard does not serve the cluster" and did not block another endpoint's
   proof; but the serving shard answers `403` too when krop's authorization breaks.)
   An instance recreated under the same name (another UID), also if it shows up in
   the list, only removes the old record; its children are taken over by name and
   never deleted. A probe ends after one minute.
2. **Records kcp no longer serves are swept only after `UnprovenAfter`, default
   168h (7 days).** This is the one remaining time-based deletion. It applies only
   when the provider workspace answers and neither the APIExport nor an endpoint
   slice exists (the blueprint was deleted), and to records that cannot be probed
   because they lack the instance fields. An APIExport without an endpoint slice is
   unproven: kcp can run an export without its default slice. The age is the
   record's, counted from its last refresh. It gives a provider a week to restore a deleted blueprint
   before its consumers' provider and host resources go. Any other unproven answer
   (connection errors, timeouts, `5xx`, `403`, an empty slice) never deletes,
   however long it lasts. `0` disables the fallback. (Narrowed after the final
   review: as first written, every unproven record reached the fallback, so a
   week-long virtual-workspace outage would have swept everything.)
3. The liveness record also stores the instance API version, name and namespace,
   which the proof needs, so the sweeper does not depend on the process's registry
   of published blueprints.
4. Extra layers: a record is read again right before it is swept; a failed record
   List restarts the startup grace period; a reconcile that fails on an existing
   instance still refreshes the record.
5. **The sweep deletes in reverse waves**, like instance deletion (ADR 0015): it
   reads the `delete-wave` annotation of the children, deletes the highest wave, and
   only moves on once that wave is gone. Both share one helper. A sweep that has
   started is recorded on the liveness record and finishes without being proven
   again.
6. The sweeper can be disabled and tuned: `--orphan-sweep-enabled`,
   `--orphan-sweep-stale-after`, `--orphan-sweep-interval`,
   `--orphan-sweep-unproven-after`, with matching chart values.

## Consequences

- An outage of any length, a partial outage of the virtual workspace, broken
  permissions or a failing reconcile never sweeps anything. A full kcp outage does
  not even evaluate the records, because they live in the provider workspace and
  cannot be listed.
- After a provider deletes a blueprint, its consumers' provider and host children are
  deleted once their records are 7 days old unless the blueprint comes back first,
  or the operator raises or disables `UnprovenAfter`. A record that was not
  refreshed for a while before the deletion leaves less than 7 days.
- On sharded kcp, where shards that do not serve a cluster answer `403`, a stripped
  finalizer's orphans are never proven and stay until an operator deletes them.
- A record without the instance fields, from a krop version before this decision,
  is swept after 7 days because it cannot be probed, also during a virtual-workspace
  outage as long as the provider workspace answers (a full kcp outage keeps it, since
  the records cannot be listed). `UnprovenAfter: 0` keeps it.
- An orphan whose virtual workspace stays broken is kept until the workspace answers
  again; an operator can delete its children by hand.
- A stripped finalizer is still reclaimed after `StaleAfter`, now on proof and in
  dependency order, so blueprints whose nodes block each other's deletion are
  reclaimed completely.
- Unbind and workspace deletion rely on the finalizer path, as kcp waits for it.
  The envtest that claimed to prove the sweep on unbind is rewritten to prove the
  finalizer path.
- Records written by older versions lack the instance fields. Live instances rewrite
  theirs on the next pass; a record that never does falls to the 7-day fallback.
- Each stale record costs one request per endpoint per sweep pass.
