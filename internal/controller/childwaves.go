// Copyright BWI GmbH and krop-controller contributors
// SPDX-License-Identifier: Apache-2.0

package controller

// Ordered deletion of an instance's children (ADR 0015), shared by the
// instance's deletion pass and the orphan sweeper (ADR 0016): list the
// children by their instance-uid label, pick the highest delete wave, delete
// it, and move on only once it is gone.

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kropengine "go.opendefense.cloud/krop-controller/internal/engine"
)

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

// deletionTargets is the order targets are listed and deleted in, so a pass is
// deterministic.
var deletionTargets = []kropengine.Target{kropengine.TargetConsumer, kropengine.TargetProvider, kropengine.TargetHost}

// childLister lists an instance's children in the targets it has a client for.
type childLister struct {
	clients map[kropengine.Target]client.Client
	// discovery returns a target's discovery, used when a kind is no longer
	// served in the listed version. Nil, or a nil result, counts such a kind
	// as empty (only in tests).
	discovery func(ctx context.Context, target kropengine.Target) (discovery.DiscoveryInterface, error)
	// skip drops an object that carries the instance-uid label but is not a
	// child, such as the liveness record. Nil skips nothing.
	skip func(target kropengine.Target, gvk schema.GroupVersionKind, obj *unstructured.Unstructured) bool
}

// list lists the instance's children (by the instance-uid label) over the
// given kinds per target. Any list error other than an unserved kind stops the
// listing and is returned with its target: without every target's children
// the highest wave is unknown, so the caller must delete nothing.
func (l childLister) list(ctx context.Context, kinds map[kropengine.Target][]schema.GroupVersionKind, instanceUID string) ([]ownedChild, *listFailure) {
	sel := client.MatchingLabels{kropengine.LabelInstanceUID: instanceUID}
	var out []ownedChild
	for _, target := range deletionTargets {
		cl, ok := l.clients[target]
		if !ok {
			continue
		}
		for _, gvk := range kinds[target] {
			items, listed, err := l.listChildKind(ctx, cl, target, gvk, sel)
			if err != nil {
				return nil, &listFailure{target: target, err: fmt.Errorf("listing %s children: %w", gvk.Kind, err)}
			}
			for i := range items {
				obj := &items[i]
				if l.skip != nil && l.skip(target, listed, obj) {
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
// listed through that version; a kind served in no version has none left.
func (l childLister) listChildKind(ctx context.Context, cl client.Client, target kropengine.Target, gvk schema.GroupVersionKind, sel client.ListOption) ([]unstructured.Unstructured, schema.GroupVersionKind, error) {
	items, err := listKind(ctx, cl, gvk, sel)
	if err == nil || (!meta.IsNoMatchError(err) && !apierrors.IsNotFound(err)) {
		return items, gvk, err
	}
	if l.discovery == nil {
		return nil, gvk, nil
	}
	d, derr := l.discovery(ctx, target)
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

// childDeleteError is the first Delete that failed in a wave.
type childDeleteError struct {
	child ownedChild
	err   error
}

// deleteWave deletes every child of the wave that is not already terminating.
// Each Delete requires the UID and resourceVersion the child was listed with: a
// child that changed since (relabelled for a new instance, or replaced under the
// same name) is left to the next pass, which lists it again; that is no failure.
// A failing Delete does not stop its siblings; the first failure is returned.
// beat runs after every Delete (the deletion pass keeps its liveness record
// fresh with it). NotFound counts as deleted. Deletions krop started are
// logged per target.
func deleteWave(ctx context.Context, clients map[kropengine.Target]client.Client, inWave []ownedChild, beat func()) *childDeleteError {
	deleted := map[kropengine.Target]*deletedChildren{}
	var first *childDeleteError
	for _, c := range inWave {
		if c.obj.GetDeletionTimestamp() != nil {
			continue
		}
		err := clients[c.target].Delete(ctx, c.obj, listedAs(c.obj))
		beat()
		if apierrors.IsConflict(err) {
			continue
		}
		if client.IgnoreNotFound(err) != nil {
			if first == nil {
				first = &childDeleteError{child: c, err: err}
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

// listedAs is the Delete precondition that the object is still the one listed:
// same UID and resourceVersion (only those that are set).
func listedAs(obj *unstructured.Unstructured) client.Preconditions {
	var p client.Preconditions
	if uid := obj.GetUID(); uid != "" {
		p.UID = &uid
	}
	if rv := obj.GetResourceVersion(); rv != "" {
		p.ResourceVersion = &rv
	}

	return p
}
