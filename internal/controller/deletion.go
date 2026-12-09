// Copyright BWI GmbH and krop-controller contributors
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"slices"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	kropengine "go.opendefense.cloud/krop-controller/internal/engine"
)

// deletionRequeue is how soon a deletion pass that left children looks again:
// a wave usually disappears within seconds, and the apply path's interval would
// add half a minute per wave.
const deletionRequeue = 5 * time.Second

// livenessBeat is how often a deletion pass refreshes the liveness record while
// it deletes a wave. A pass refreshes it when it starts; a wave of many slow
// Deletes would otherwise outlast the sweeper's stale window (orphanStaleAfter,
// 5m) before the pass ends, and the sweeper would delete without order.
const livenessBeat = time.Minute

// targetClients returns the client of every configured target: consumer,
// provider, and host when a host client is set.
func (r *Reconciler) targetClients(consumer client.Client) map[kropengine.Target]client.Client {
	clients := map[kropengine.Target]client.Client{
		kropengine.TargetConsumer: consumer,
		kropengine.TargetProvider: r.ProviderClient,
	}
	if r.HostClient != nil {
		clients[kropengine.TargetHost] = r.HostClient
	}

	return clients
}

// isLivenessRecord reports whether a provider-target object is the instance's
// liveness record. The record carries the instance-uid label too, but it is
// krop's bookkeeping, deleted with the finalizer, not a child. It is matched by
// identity, not by label: a label on a child can come from its template.
func (r *Reconciler) isLivenessRecord(target kropengine.Target, gvk schema.GroupVersionKind, obj *unstructured.Unstructured, clusterName, instanceUID string) bool {
	return target == kropengine.TargetProvider && gvk.Group == configMapGVK.Group && gvk.Kind == configMapGVK.Kind &&
		obj.GetNamespace() == r.recordNamespace() && obj.GetName() == kropengine.LivenessRecordName(clusterName, instanceUID)
}

// listOwnedChildren lists the instance's children in every target, over each
// target's child GVKs from the graph, skipping its liveness record. A failed
// list is returned with its target, and the caller must delete nothing.
func (r *Reconciler) listOwnedChildren(ctx context.Context, clients map[kropengine.Target]client.Client, clusterName, instanceUID string) ([]ownedChild, *listFailure) {
	l := childLister{
		clients: clients,
		discovery: func(ctx context.Context, target kropengine.Target) (discovery.DiscoveryInterface, error) {
			return r.discoveryFor(ctx, target, clusterName)
		},
		skip: func(target kropengine.Target, gvk schema.GroupVersionKind, obj *unstructured.Unstructured) bool {
			return r.isLivenessRecord(target, gvk, obj, clusterName, instanceUID)
		},
	}

	return l.list(ctx, r.graphKinds(), instanceUID)
}

// graphKinds returns the child GVKs of every target from the graph.
func (r *Reconciler) graphKinds() map[kropengine.Target][]schema.GroupVersionKind {
	kinds := map[kropengine.Target][]schema.GroupVersionKind{}
	for _, target := range deletionTargets {
		kinds[target] = r.childGVKs(target)
	}

	return kinds
}

// discoveryFor returns the target's discovery: the consumer's logical cluster
// through ConsumerDiscovery, the provider and host from Discovery. A target
// without discovery (only in tests) counts an unserved kind as empty.
func (r *Reconciler) discoveryFor(ctx context.Context, target kropengine.Target, clusterName string) (discovery.DiscoveryInterface, error) {
	if target == kropengine.TargetConsumer {
		if r.ConsumerDiscovery == nil {
			return nil, nil
		}

		return r.ConsumerDiscovery(ctx, clusterName)
	}

	return r.Discovery[target], nil
}

// reconcileDeletion runs one deletion pass for an instance that carries the
// krop finalizer (ADR 0015). It deletes only the highest remaining wave, across
// all targets, and removes the finalizer only once no child is left in any
// target. Every pass that leaves children reports on the instance's Ready
// condition and status.state, refreshes the liveness record (so the orphan
// sweeper does not take a live deletion over) and asks for a quick requeue.
//
// A failed pass is logged, not returned: controller-runtime's backoff would
// outgrow the sweeper's stale window, and the sweeper would then delete the
// remaining children without order. The log line carries the instance UID, the
// ref the consumer's status names.
func (r *Reconciler) reconcileDeletion(ctx context.Context, consumerClient client.Client, clusterName string, inst *unstructured.Unstructured) (kropengine.Result, error) {
	instanceUID := string(inst.GetUID())
	children, failure := r.listOwnedChildren(ctx, r.targetClients(consumerClient), clusterName, instanceUID)
	if failure != nil {
		r.writeDeletionStatus(ctx, consumerClient, inst, reasonDeletionFailed, r.listFailureMessage(failure, instanceUID))
		r.deletionFailed(ctx, clusterName, instanceUID, failure.err)

		return kropengine.Result{RequeueAfter: deletionRequeue}, nil
	}

	if len(children) == 0 {
		// A normally-deleted instance must leave no liveness record behind, else
		// the sweeper would eventually re-run child GC against an already GC'd
		// instance (harmless, but noisy) or race the finalizer.
		if err := r.deleteLivenessRecord(ctx, clusterName, instanceUID); err != nil {
			return kropengine.Result{}, err
		}
		inst.SetFinalizers(removeString(inst.GetFinalizers(), kropengine.Finalizer))

		return kropengine.Result{}, consumerClient.Update(ctx, inst)
	}

	r.refreshLiveness(ctx, clusterName, instanceUID)
	last := r.now()
	beat := func() {
		if r.now().Sub(last) >= livenessBeat {
			r.refreshLiveness(ctx, clusterName, instanceUID)
			last = r.now()
		}
	}
	wave, inWave := highestWave(children)
	deleteErr := r.deleteWave(ctx, consumerClient, inWave, instanceUID, beat)
	log.FromContext(ctx).V(1).Info("deletion wave", "wave", wave, "nodes", waitingNodes(inWave))

	if deleteErr != nil {
		r.writeDeletionStatus(ctx, consumerClient, inst, reasonDeletionFailed, deleteErr.message)
		r.deletionFailed(ctx, clusterName, instanceUID, deleteErr.err)

		return kropengine.Result{RequeueAfter: deletionRequeue}, nil
	}
	r.writeDeletionStatus(ctx, consumerClient, inst, reasonDeleting, deletingMessage(instanceUID))

	return kropengine.Result{RequeueAfter: deletionRequeue}, nil
}

// deletionFailed logs a failed deletion pass at the default level, with the raw
// error the consumer's status only refers to, and keeps the liveness record
// fresh: the deletion is still live.
func (r *Reconciler) deletionFailed(ctx context.Context, clusterName, instanceUID string, err error) {
	log.FromContext(ctx).Error(err, "deletion pass failed")
	r.refreshLiveness(ctx, clusterName, instanceUID)
}

// now is the reconciler's clock; tests set clock.
func (r *Reconciler) now() time.Time {
	if r.clock != nil {
		return r.clock()
	}

	return time.Now()
}

// refreshLiveness writes the liveness record on a deletion pass. A failed write
// is logged and the pass goes on: the next pass, 5s later, writes again.
func (r *Reconciler) refreshLiveness(ctx context.Context, clusterName, instanceUID string) {
	if err := r.writeLivenessRecord(ctx, clusterName, instanceUID); err != nil {
		log.FromContext(ctx).Error(err, "refreshing liveness record during deletion")
	}
}

// deleteFailure is the first Delete that failed in a wave: the error and the
// consumer-safe message describing it.
type deleteFailure struct {
	err     error
	message string
}

// deleteWave deletes the wave (see the package-level deleteWave) and describes
// its first failure for the consumer.
func (r *Reconciler) deleteWave(ctx context.Context, consumerClient client.Client, inWave []ownedChild, instanceUID string, beat func()) *deleteFailure {
	f := deleteWave(ctx, r.targetClients(consumerClient), inWave, beat)
	if f == nil {
		return nil
	}

	return &deleteFailure{
		err:     fmt.Errorf("deleting %s %s: %w", f.child.gvk.Kind, f.child.obj.GetName(), f.err),
		message: r.deleteFailureMessage(f.child, f.err, instanceUID),
	}
}

// deleteFailureMessage describes a failed Delete for the consumer: the API
// error as is for a consumer child (ADR 0014), the class of failure and the
// ref for a provider or host child. Deletion messages name no node (ADR 0015):
// the ref leads the provider to the child.
func (r *Reconciler) deleteFailureMessage(c ownedChild, err error, instanceUID string) string {
	if c.target == kropengine.TargetConsumer {
		return err.Error()
	}

	return "the provider could not delete a resource" + statusReason(err) + ", ref " + instanceUID
}

// listFailureMessage describes a failed child list for the consumer, as
// deleteFailureMessage does a failed Delete.
func (r *Reconciler) listFailureMessage(f *listFailure, instanceUID string) string {
	if f.target == kropengine.TargetConsumer {
		return "cannot list resources: " + cause(f.err)
	}

	return "the provider could not list its resources" + statusReason(f.err) + ", ref " + instanceUID
}

// waitingNodes returns the distinct, sorted node IDs of the wave's children,
// for the log only; children applied before ADR 0015 have none.
func waitingNodes(inWave []ownedChild) []string {
	var nodes []string
	for _, c := range inWave {
		if c.node != "" && !slices.Contains(nodes, c.node) {
			nodes = append(nodes, c.node)
		}
	}
	slices.Sort(nodes)

	return nodes
}

// deletingMessage is the Ready message while krop waits on a wave. It names no
// node: the nodes of each wave would show how the provider built the offering
// (ADR 0015). The ref finds the instance's children and the deletion log lines.
func deletingMessage(instanceUID string) string {
	return "deleting resources, ref " + instanceUID
}

// writeDeletionStatus sets the Ready condition and status.state of a deleting
// instance. No graph is evaluated while deleting, so the blueprint's status
// fields and the Progressing condition keep their last value; a blueprint that
// maps status.state keeps its own (ADR 0014). A failed write is not an error:
// the next pass writes again.
func (r *Reconciler) writeDeletionStatus(ctx context.Context, consumerClient client.Client, inst *unstructured.Unstructured, reason, message string) {
	conditions := readConditions(inst)
	meta.SetStatusCondition(&conditions, metav1.Condition{
		Type:               conditionReady,
		Status:             metav1.ConditionFalse,
		Reason:             reason,
		Message:            truncate(message),
		ObservedGeneration: inst.GetGeneration(),
	})
	_ = writeConditions(inst, conditions)
	if !r.blueprintDeclaresState() {
		_ = unstructured.SetNestedField(inst.Object, stateDeleting, "status", "state")
	}
	_ = consumerClient.Status().Update(ctx, inst)
}
