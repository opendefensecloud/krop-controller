# Architecture decision records

Short, numbered records of the significant design decisions behind
krop-controller. Each states Context / Decision / Consequences / Status and is
grounded in the code on `main`.

| # | Decision |
| --- | --- |
| [0001](0001-embed-kro-as-a-library.md) | Embed kro as a library, not as a controller |
| [0002](0002-per-resource-target-annotation.md) | Route children by a per-resource annotation on a kro-identical RGD _(superseded by 0011)_ |
| [0003](0003-crdtoapiresourceschema-publication.md) | Publish the generated instance CRD as an APIResourceSchema via the kcp SDK |
| [0004](0004-auto-derived-permission-claims.md) | Auto-derive permissionClaims from consumer-target node GVRs |
| [0005](0005-supervisor-of-per-export-managers.md) | One multicluster manager per APIExport, owned by a Supervisor |
| [0006](0006-compiled-graph-cache.md) | Cache compiled graphs instead of adopting kro's GraphRevision |
| [0007](0007-cross-workspace-gc-strategy.md) | Cross-workspace GC via labels + finalizer + ownerRef backstop + liveness sweep _(point 4 superseded by 0016)_ |
| [0008](0008-least-privilege-service-account.md) | Least-privilege: no host-cluster ClusterRole; authorize via kcp RBAC + claims |
| [0009](0009-change-detected-manager-restart.md) | Change-detected manager restart for live spec edits (over multi-version serving) |
| [0010](0010-envtest-in-process-manager-bind-first.md) | envtest e2e drives an in-process manager against the vw with bind-first ordering |
| [0011](0011-external-refs-and-host-target.md) | External refs + a `host` write target, routed by a per-resource `target` field |
| [0012](0012-consumer-workspace-info-in-cel.md) | Surface the consumer's logical-cluster name to blueprint CEL via a runtime-only instance annotation |
| [0013](0013-leveled-structured-logging.md) | Leveled, structured logging: quiet default, V(1) pass outcome, V(2) per node, fixed field contract |
| [0014](0014-consumer-safe-instance-status.md) | Consumer-safe instance status: classified errors with a ref, percentage progress, `ERROR` only when a retry will not help |
| [0015](0015-ordered-instance-deletion.md) | Ordered instance deletion: reverse waves across targets, finalizer held until empty, `DELETING` status |
| [0016](0016-proof-based-orphan-sweep.md) | Proof-based orphan sweep: delete only when the instance is proven gone, 7-day unproven fallback |
</content>
