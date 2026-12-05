// Copyright BWI GmbH and krop-controller contributors
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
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

// ownedChild is one child of an instance found during deletion, with the node
// and delete wave stamped on it at apply time (ADR 0015).
type ownedChild struct {
	target kropengine.Target
	gvk    schema.GroupVersionKind
	obj    *unstructured.Unstructured
	// node is the blueprint resource ID, "" for a child applied before ADR 0015.
	node string
	wave int
}

// listFailure is a child list that failed in one target.
type listFailure struct {
	target kropengine.Target
	err    error
}

// waveOf returns a child's delete wave. A missing, non-numeric or non-positive
// value is wave 0, which is deleted after every positive wave.
func waveOf(obj *unstructured.Unstructured) int {
	wave, err := strconv.Atoi(obj.GetAnnotations()[kropengine.AnnotationDeleteWave])
	if err != nil || wave < 0 {
		return 0
	}

	return wave
}

// highestWave returns the highest wave among children and the children in it,
// in their input order. Waves span all targets: a consumer child can depend on
// a provider child.
func highestWave(children []ownedChild) (int, []ownedChild) {
	highest := 0
	var in []ownedChild
	for _, c := range children {
		if c.wave > highest {
			highest = c.wave
			in = in[:0]
		}
		if c.wave == highest {
			in = append(in, c)
		}
	}

	return highest, in
}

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

// deletionTargets is the order targets are listed and deleted in, so a pass is
// deterministic.
var deletionTargets = []kropengine.Target{kropengine.TargetConsumer, kropengine.TargetProvider, kropengine.TargetHost}

// listOwnedChildren lists the instance's children (by the instance-uid label)
// in every target, over each target's child GVKs from the graph (listChildKind
// handles a kind the target no longer serves). Any other list error stops the
// listing and is returned with its target: without every target's children the
// highest wave is unknown, so the caller must delete nothing.
func (r *Reconciler) listOwnedChildren(ctx context.Context, clients map[kropengine.Target]client.Client, clusterName, instanceUID string) ([]ownedChild, *listFailure) {
	sel := client.MatchingLabels{kropengine.LabelInstanceUID: instanceUID}
	var out []ownedChild
	for _, target := range deletionTargets {
		cl, ok := clients[target]
		if !ok {
			continue
		}
		for _, gvk := range r.childGVKs(target) {
			items, listed, err := r.listChildKind(ctx, cl, target, gvk, sel, clusterName)
			if err != nil {
				return nil, &listFailure{target: target, err: fmt.Errorf("listing %s children: %w", gvk.Kind, err)}
			}
			for i := range items {
				obj := &items[i]
				if r.isLivenessRecord(target, listed, obj, clusterName, instanceUID) {
					continue
				}
				out = append(out, ownedChild{
					target: target,
					gvk:    listed,
					obj:    obj,
					node:   obj.GetAnnotations()[kropengine.AnnotationNodeID],
					wave:   waveOf(obj),
				})
			}
		}
	}

	return out, nil
}

// listChildKind lists one child kind and returns the GVK it was listed
// through. A kind the target no longer serves in gvk's version fails the List
// with NoMatch, or with NotFound while the REST mapper still caches it (a List
// never returns NotFound for an empty result). The target's discovery then
// decides: a kind served in another version still has its objects, so they are
// listed through that version; a kind served in no version has none left. A
// target without discovery (only in tests) counts an unserved kind as empty.
func (r *Reconciler) listChildKind(ctx context.Context, cl client.Client, target kropengine.Target, gvk schema.GroupVersionKind, sel client.ListOption, clusterName string) ([]unstructured.Unstructured, schema.GroupVersionKind, error) {
	items, err := listKind(ctx, cl, gvk, sel)
	if err == nil || (!meta.IsNoMatchError(err) && !apierrors.IsNotFound(err)) {
		return items, gvk, err
	}
	d, derr := r.discoveryFor(ctx, target, clusterName)
	if derr != nil {
		return nil, gvk, fmt.Errorf("discovery client: %w", derr)
	}
	if d == nil {
		return nil, gvk, nil
	}
	version, derr := servedVersion(d, gvk.GroupKind())
	switch {
	case derr != nil:
		return nil, gvk, fmt.Errorf("discovering served versions: %w", derr)
	case version == "":
		return nil, gvk, nil
	case version == gvk.Version:
		// Discovery serves the version the List was refused for: the two
		// disagree while a CRD changes. Fail the pass; the next one retries.
		return nil, gvk, err
	}
	served := schema.GroupVersionKind{Group: gvk.Group, Version: version, Kind: gvk.Kind}
	items, err = listKind(ctx, cl, served, sel)

	return items, served, err
}

// discoveryFor returns the target's discovery: the consumer's logical cluster
// through ConsumerDiscovery, the provider and host from Discovery.
func (r *Reconciler) discoveryFor(ctx context.Context, target kropengine.Target, clusterName string) (discovery.DiscoveryInterface, error) {
	if target == kropengine.TargetConsumer {
		if r.ConsumerDiscovery == nil {
			return nil, nil
		}

		return r.ConsumerDiscovery(ctx, clusterName)
	}

	return r.Discovery[target], nil
}

func listKind(ctx context.Context, cl client.Client, gvk schema.GroupVersionKind, sel client.ListOption) ([]unstructured.Unstructured, error) {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(gvk)
	if err := cl.List(ctx, list, sel); err != nil {
		return nil, err
	}

	return list.Items, nil
}

// servedVersion returns a version discovery serves gk in, the group's
// preferred version first, or "" when no version serves it.
func servedVersion(d discovery.DiscoveryInterface, gk schema.GroupKind) (string, error) {
	groups, err := d.ServerGroups()
	if err != nil {
		return "", err
	}
	for _, g := range groups.Groups {
		if g.Name != gk.Group {
			continue
		}
		for _, v := range append([]metav1.GroupVersionForDiscovery{g.PreferredVersion}, g.Versions...) {
			if v.GroupVersion == "" {
				continue
			}
			resources, err := d.ServerResourcesForGroupVersion(v.GroupVersion)
			if apierrors.IsNotFound(err) {
				continue
			}
			if err != nil {
				return "", err
			}
			for _, res := range resources.APIResources {
				if res.Kind == gk.Kind && !strings.Contains(res.Name, "/") {
					return v.Version, nil
				}
			}
		}
	}

	return "", nil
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

// deleteWave deletes every child of the wave that is not already terminating.
// A failing Delete does not stop its siblings; the first failure is returned.
// beat runs after every Delete, to keep the liveness record fresh.
// NotFound counts as deleted. Deletions krop started are logged per target.
func (r *Reconciler) deleteWave(ctx context.Context, consumerClient client.Client, inWave []ownedChild, instanceUID string, beat func()) *deleteFailure {
	clients := r.targetClients(consumerClient)
	deleted := map[kropengine.Target]*deletedChildren{}
	var first *deleteFailure
	for _, c := range inWave {
		if c.obj.GetDeletionTimestamp() != nil {
			continue
		}
		err := clients[c.target].Delete(ctx, c.obj)
		beat()
		if client.IgnoreNotFound(err) != nil {
			if first == nil {
				first = &deleteFailure{err: fmt.Errorf("deleting %s %s: %w", c.gvk.Kind, c.obj.GetName(), err),
					message: r.deleteFailureMessage(c, err, instanceUID)}
			}

			continue
		}
		if deleted[c.target] == nil {
			deleted[c.target] = &deletedChildren{}
		}
		deleted[c.target].add(kropengine.GVKString(c.gvk), c.obj, err)
	}
	for _, target := range deletionTargets {
		if d := deleted[target]; d != nil {
			d.log(ctx, "deleted children", target)
		}
	}

	return first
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
