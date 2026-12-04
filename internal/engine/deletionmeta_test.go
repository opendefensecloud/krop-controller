// Copyright BWI GmbH and krop-controller contributors
// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"strconv"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// waveAnnotation returns an applied object's delete wave, failing on a missing
// or non-numeric value.
func waveAnnotation(t *testing.T, o *unstructured.Unstructured) int {
	t.Helper()
	raw, ok := o.GetAnnotations()[AnnotationDeleteWave]
	if !ok {
		t.Fatalf("%s %s: no %s annotation: %v", o.GetKind(), o.GetName(), AnnotationDeleteWave, o.GetAnnotations())
	}
	w, err := strconv.Atoi(raw)
	if err != nil {
		t.Fatalf("%s %s: %s = %q is not a number", o.GetKind(), o.GetName(), AnnotationDeleteWave, raw)
	}

	return w
}

// Every applied child carries the node it came from and that node's apply-order
// wave, so deletion can order children and name them without the graph.
func TestReconcile_StampsNodeIDAndWave(t *testing.T) {
	rt := newRuntime(t, newInstance())
	consumer, provider := &fakeApplier{}, &fakeApplier{}

	if _, err := New().Reconcile(context.Background(), rt,
		map[Target]Applier{TargetConsumer: consumer, TargetProvider: provider}, nil, sampleRouting()); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	for node, applier := range map[string]*fakeApplier{"config": consumer, "providerRecord": provider} {
		if len(applier.applied) != 1 {
			t.Fatalf("%s: want 1 applied object, got %d", node, len(applier.applied))
		}
		got := applier.applied[0]
		if id := got.GetAnnotations()[AnnotationNodeID]; id != node {
			t.Fatalf("%s: %s = %q", node, AnnotationNodeID, id)
		}
		want, ok := rt.ApplyOrder(node)
		if !ok {
			t.Fatalf("%s: runtime has no apply order", node)
		}
		if w := waveAnnotation(t, got); w != want {
			t.Fatalf("%s: wave = %d, want %d", node, w, want)
		}
	}
}

// A dependent is deleted before what it depends on, so it carries the higher
// wave: the VPC reads the addrs collection.
func TestReconcile_DependentGetsHigherWave(t *testing.T) {
	_, _, ssa, _ := reconcileCollection(t, "a")
	vpc := waveAnnotation(t, appliedVPC(t, ssa))
	for _, o := range ssa.applied {
		if o.GetKind() == "ConfigMap" && waveAnnotation(t, o) >= vpc {
			t.Fatalf("addr wave %d must be below the dependent VPC's wave %d", waveAnnotation(t, o), vpc)
		}
	}
}

// Every item of a forEach collection belongs to the same node and wave.
func TestReconcile_CollectionItemsShareNodeAndWave(t *testing.T) {
	_, _, ssa, _ := reconcileCollection(t, "a", "b", "c")
	waves := map[int]bool{}
	items := 0
	for _, o := range ssa.applied {
		if o.GetKind() != "ConfigMap" {
			continue
		}
		items++
		if id := o.GetAnnotations()[AnnotationNodeID]; id != "addrs" {
			t.Fatalf("item %s: %s = %q, want addrs", o.GetName(), AnnotationNodeID, id)
		}
		waves[waveAnnotation(t, o)] = true
	}
	if items != 3 || len(waves) != 1 {
		t.Fatalf("want 3 items sharing one wave, got %d items, waves %v", items, waves)
	}
}

// Stamping keeps the template's own annotations and does not modify the
// runtime's desired object.
func TestStampDeletionMeta_KeepsAnnotationsAndCopies(t *testing.T) {
	in := obj(map[string]string{"keep": "me"})
	out := stampDeletionMeta(in, "node", 3)
	if out.GetAnnotations()["keep"] != "me" || out.GetAnnotations()[AnnotationNodeID] != "node" ||
		out.GetAnnotations()[AnnotationDeleteWave] != "3" {
		t.Fatalf("annotations = %v", out.GetAnnotations())
	}
	if _, ok := in.GetAnnotations()[AnnotationNodeID]; ok {
		t.Fatal("stampDeletionMeta modified its input")
	}
}
