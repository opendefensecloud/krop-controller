// Copyright BWI GmbH and krop-controller contributors
// SPDX-License-Identifier: Apache-2.0

package engine

// GC-tracking label keys stamped on every materialized child so instance
// deletion can enumerate + delete them across workspaces (idea.md §11).
// Provider-target children live in a different workspace than the instance, so
// owner references cannot reach them — labels are the cross-workspace handle.
const (
	LabelInstanceUID     = "krop.opendefense.cloud/instance-uid"
	LabelConsumerCluster = "krop.opendefense.cloud/consumer-cluster"
	LabelBlueprint       = "krop.opendefense.cloud/blueprint"

	// LabelLiveness marks a provider-workspace liveness record (a ConfigMap the
	// reconciler refreshes on every complete pass) so the orphan sweeper can list
	// only those records. See idea.md §11 (orphan risk on mid-life unbind).
	LabelLiveness = "krop.opendefense.cloud/liveness"

	// Finalizer on the instance drives cross-workspace child cleanup on delete.
	Finalizer = "krop.opendefense.cloud/gc"
)

// Annotations stamped on every applied child so instance deletion can delete
// children in reverse dependency order and name the ones it waits on, from the
// children alone (ADR 0015). Annotations rather than labels: krop never selects
// children by node, and label values are limited to 63 characters.
const (
	// AnnotationNodeID is the blueprint resource ID the child was built from.
	AnnotationNodeID = "krop.opendefense.cloud/node-id"
	// AnnotationDeleteWave is kro's apply-order wave of that node, in decimal:
	// the highest wave is deleted first, 0 (or missing) last.
	AnnotationDeleteWave = "krop.opendefense.cloud/delete-wave"
)

// GCLabels returns the GC-tracking label set for one instance.
func GCLabels(instanceUID, consumerCluster, blueprint string) map[string]string {
	return map[string]string{
		LabelInstanceUID:     instanceUID,
		LabelConsumerCluster: consumerCluster,
		LabelBlueprint:       blueprint,
	}
}
