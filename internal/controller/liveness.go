// Copyright BWI GmbH and krop-controller contributors
// SPDX-License-Identifier: Apache-2.0

package controller

// The liveness record: one ConfigMap per instance in the provider workspace,
// written by the reconciler on every pass and read by the orphan sweeper
// (ADR 0007, ADR 0016). It tells the sweeper, without access to the consumer,
// when the instance was last reconciled, which instance to ask kcp about, and
// which provider and host kinds its children have.

import (
	"context"
	"fmt"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kropengine "go.opendefense.cloud/krop-controller/internal/engine"
)

// Data keys of the liveness record.
const (
	dataLastReconciled    = "lastReconciled"
	dataProviderChildGVKs = "providerChildGVKs"
	dataHostChildGVKs     = "hostChildGVKs"
	// The instance's identity, for the sweeper's proof (ADR 0016). Records
	// written before ADR 0016 lack them.
	dataInstanceAPIVersion = "instanceAPIVersion"
	dataInstanceName       = "instanceName"
	dataInstanceNamespace  = "instanceNamespace"
	// Set by the sweeper when it deletes the first wave: the sweep is committed
	// and finishes without being proven again. A reconciler write drops both.
	dataSweepStartedAt = "sweepStartedAt"
	dataSweepBasis     = "sweepBasis"
)

// sweepBasis is why the sweeper started deleting an instance's children.
type sweepBasis string

const (
	// sweepBasisProof: kcp proved the instance gone.
	sweepBasisProof sweepBasis = "proof"
	// sweepBasisUnproven: the record outlived UnprovenAfter without proof.
	sweepBasisUnproven sweepBasis = "unproven"
)

// livenessRecord is a parsed liveness record.
type livenessRecord struct {
	obj            *unstructured.Unstructured
	lastReconciled time.Time
	// target identifies the instance; APIVersion and Name are empty for a
	// record written before ADR 0016.
	target ProbeTarget
	// kinds are the provider and host child kinds; malformed tokens are skipped.
	kinds map[kropengine.Target][]schema.GroupVersionKind
	// sweepStartedAt is zero while no sweep has started.
	sweepStartedAt time.Time
	sweepBasis     sweepBasis
}

// parseLivenessRecord parses a record. Only a missing or unparseable
// lastReconciled is an error: without it nothing about the record is safe.
func parseLivenessRecord(obj *unstructured.Unstructured) (livenessRecord, error) {
	data, _, _ := unstructured.NestedStringMap(obj.Object, "data")
	last, err := time.Parse(time.RFC3339, data[dataLastReconciled])
	if err != nil {
		return livenessRecord{}, fmt.Errorf("record %s: lastReconciled %q: %w", obj.GetName(), data[dataLastReconciled], err)
	}
	labels := obj.GetLabels()
	rec := livenessRecord{
		obj:            obj,
		lastReconciled: last,
		target: ProbeTarget{
			Export:     labels[kropengine.LabelBlueprint],
			Cluster:    labels[kropengine.LabelConsumerCluster],
			APIVersion: data[dataInstanceAPIVersion],
			Namespace:  data[dataInstanceNamespace],
			Name:       data[dataInstanceName],
			UID:        labels[kropengine.LabelInstanceUID],
		},
		kinds: map[kropengine.Target][]schema.GroupVersionKind{
			kropengine.TargetProvider: parseGVKTokens(data[dataProviderChildGVKs]),
			kropengine.TargetHost:     parseGVKTokens(data[dataHostChildGVKs]),
		},
		sweepBasis: sweepBasis(data[dataSweepBasis]),
	}
	if started, err := time.Parse(time.RFC3339, data[dataSweepStartedAt]); err == nil {
		rec.sweepStartedAt = started
	}

	return rec, nil
}

// writeLivenessRecord upserts the instance's liveness record. It replaces the
// whole data map, so a write also drops a sweep the sweeper had started: the
// instance is alive after all.
func (r *Reconciler) writeLivenessRecord(ctx context.Context, clusterName string, inst *unstructured.Unstructured) error {
	instanceUID := string(inst.GetUID())
	labels := map[string]string{
		kropengine.LabelInstanceUID:     instanceUID,
		kropengine.LabelConsumerCluster: clusterName,
		kropengine.LabelBlueprint:       r.BlueprintName,
		kropengine.LabelLiveness:        "true",
	}
	data := map[string]string{
		dataLastReconciled:    time.Now().UTC().Format(time.RFC3339),
		dataProviderChildGVKs: r.childGVKString(kropengine.TargetProvider),
		// Host children live in a separate cluster; record their GVKs so the
		// sweeper can reclaim them via the host client. Empty ("") when the host
		// target is disabled/unused — harmless (no tokens to sweep).
		dataHostChildGVKs:      r.childGVKString(kropengine.TargetHost),
		dataInstanceAPIVersion: inst.GetAPIVersion(),
		dataInstanceName:       inst.GetName(),
		dataInstanceNamespace:  inst.GetNamespace(),
	}

	key := client.ObjectKey{Namespace: r.recordNamespace(), Name: kropengine.LivenessRecordName(clusterName, instanceUID)}
	existing := &unstructured.Unstructured{}
	existing.SetGroupVersionKind(configMapGVK)
	err := r.ProviderClient.Get(ctx, key, existing)
	if apierrors.IsNotFound(err) {
		cm := &unstructured.Unstructured{}
		cm.SetGroupVersionKind(configMapGVK)
		cm.SetNamespace(key.Namespace)
		cm.SetName(key.Name)
		cm.SetLabels(labels)
		if serr := unstructured.SetNestedStringMap(cm.Object, data, "data"); serr != nil {
			return fmt.Errorf("building liveness record: %w", serr)
		}
		if cerr := r.ProviderClient.Create(ctx, cm); cerr != nil {
			return fmt.Errorf("creating liveness record %s: %w", key.Name, cerr)
		}

		return nil
	}
	if err != nil {
		return fmt.Errorf("getting liveness record %s: %w", key.Name, err)
	}

	existing.SetLabels(labels)
	if serr := unstructured.SetNestedStringMap(existing.Object, data, "data"); serr != nil {
		return fmt.Errorf("updating liveness record: %w", serr)
	}
	if uerr := r.ProviderClient.Update(ctx, existing); uerr != nil {
		return fmt.Errorf("updating liveness record %s: %w", key.Name, uerr)
	}

	return nil
}

// deleteLivenessRecord removes the per-instance liveness ConfigMap. A missing
// record is not an error.
func (r *Reconciler) deleteLivenessRecord(ctx context.Context, clusterName, instanceUID string) error {
	cm := &unstructured.Unstructured{}
	cm.SetGroupVersionKind(configMapGVK)
	cm.SetNamespace(r.recordNamespace())
	cm.SetName(kropengine.LivenessRecordName(clusterName, instanceUID))
	if err := r.ProviderClient.Delete(ctx, cm); client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("deleting liveness record %s: %w", cm.GetName(), err)
	}

	return nil
}

// childGVKString serializes a target's child GVKs as a comma-joined list of
// "group/version/Kind" tokens, so the sweeper knows what to delete for an
// orphaned instance without re-deriving the graph. The core group serializes
// with an empty first segment (e.g. "/v1/ConfigMap"). A target with no children
// (e.g. host when disabled) yields "".
func (r *Reconciler) childGVKString(target kropengine.Target) string {
	gvks := r.childGVKs(target)
	tokens := make([]string, 0, len(gvks))
	for _, gvk := range gvks {
		tokens = append(tokens, gvk.Group+"/"+gvk.Version+"/"+gvk.Kind)
	}

	return strings.Join(tokens, ",")
}

// parseGVKTokens parses a comma-joined childGVKString, skipping malformed
// tokens.
func parseGVKTokens(s string) []schema.GroupVersionKind {
	var out []schema.GroupVersionKind
	for token := range strings.SplitSeq(s, ",") {
		if gvk, err := parseGVKToken(strings.TrimSpace(token)); err == nil {
			out = append(out, gvk)
		}
	}

	return out
}

// parseGVKToken parses a "group/version/Kind" token (empty group for core).
func parseGVKToken(token string) (schema.GroupVersionKind, error) {
	parts := strings.SplitN(token, "/", 3)
	if len(parts) != 3 || parts[1] == "" || parts[2] == "" {
		return schema.GroupVersionKind{}, fmt.Errorf("malformed GVK token %q", token)
	}

	return schema.GroupVersionKind{Group: parts[0], Version: parts[1], Kind: parts[2]}, nil
}
