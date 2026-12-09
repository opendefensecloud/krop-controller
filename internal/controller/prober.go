// Copyright BWI GmbH and krop-controller contributors
// SPDX-License-Identifier: Apache-2.0

package controller

// ProbeTarget identifies an instance for the sweeper's proof (ADR 0016): the
// export that serves it, the consumer's logical cluster, and the instance.
type ProbeTarget struct {
	// Export is the APIExport name, "<plural>.<group>".
	Export string
	// Cluster is the consumer's logical cluster.
	Cluster string
	// APIVersion is the instance's "<group>/<version>".
	APIVersion string
	// Namespace is "" for a cluster-scoped instance.
	Namespace string
	Name      string
	UID       string
}
