// Copyright BWI GmbH and krop-controller contributors
// SPDX-License-Identifier: Apache-2.0

// internal/engine/apply_test.go
package engine

import (
	"context"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// fakeApplier records applied objects and echoes them back as "observed",
// optionally injecting extra status fields to simulate a controller populating
// the object after apply. It is the test double for the engine loop tests.
type fakeApplier struct {
	applied []*unstructured.Unstructured
	// mutate, if set, is called on a deep copy of the applied object to produce
	// the observed object (e.g. to set a status field a readyWhen depends on).
	mutate func(*unstructured.Unstructured)
}

// obj builds a minimal ConfigMap unstructured for applier tests.
func obj(annos map[string]string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"name": "x"},
	}}
	if annos != nil {
		u.SetAnnotations(annos)
	}

	return u
}

func (f *fakeApplier) Apply(_ context.Context, o *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	f.applied = append(f.applied, o.DeepCopy())
	observed := o.DeepCopy()
	if f.mutate != nil {
		f.mutate(observed)
	}

	return observed, nil
}

func TestFakeApplier_SatisfiesInterface(t *testing.T) {
	var _ Applier = &fakeApplier{}
	obs, err := (&fakeApplier{}).Apply(context.Background(), obj(nil))
	if err != nil || obs == nil {
		t.Fatalf("apply returned %v,%v", obs, err)
	}
}

func TestSSAApplier_AppliesAndReadsBack(t *testing.T) {
	cl := fake.NewClientBuilder().Build()
	a := NewSSAApplier(cl)

	cm := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"name": "cfg", "namespace": "default"},
		"data":     map[string]any{"region": "eu"},
	}}

	observed, err := a.Apply(context.Background(), cm)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	region, _, _ := unstructured.NestedString(observed.Object, "data", "region")
	if region != "eu" {
		t.Fatalf("read-back data.region = %q, want eu", region)
	}
}

func TestQualifyingApplier_RenamesBeforeDelegating(t *testing.T) {
	inner := &fakeApplier{}
	q := NewQualifyingApplier(inner, func(orig string) string { return "pfx-" + orig })

	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"name": "record", "namespace": "default"},
	}}
	if _, err := q.Apply(context.Background(), obj); err != nil {
		t.Fatalf("apply: %v", err)
	}
	if len(inner.applied) != 1 {
		t.Fatalf("inner not called once: %d", len(inner.applied))
	}
	if got := inner.applied[0].GetName(); got != "pfx-record" {
		t.Fatalf("inner received name %q, want pfx-record", got)
	}
	// original object must not be mutated
	if obj.GetName() != "record" {
		t.Fatalf("caller's object was mutated: name=%q", obj.GetName())
	}
}

func TestLabelingApplier_MergesLabels_NoMutateCaller(t *testing.T) {
	inner := &fakeApplier{}
	a := NewLabelingApplier(inner, map[string]string{"k": "v"})
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"name": "x", "labels": map[string]any{"keep": "me"}},
	}}
	if _, err := a.Apply(context.Background(), obj); err != nil {
		t.Fatalf("apply: %v", err)
	}
	got := inner.applied[0].GetLabels()
	if got["k"] != "v" || got["keep"] != "me" {
		t.Fatalf("labels not merged: %v", got)
	}
	if _, ok := obj.GetLabels()["k"]; ok {
		t.Fatal("caller object mutated")
	}
}

// The liveness label marks krop's own record; a child never carries it, even
// when its template (possibly filled from consumer input) sets it.
func TestLabelingApplier_DropsLivenessLabel(t *testing.T) {
	inner := &fakeApplier{}
	a := NewLabelingApplier(inner, map[string]string{LabelInstanceUID: "uid-1"})
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"name": "x", "labels": map[string]any{LabelLiveness: "true", "keep": "me"}},
	}}
	if _, err := a.Apply(context.Background(), obj); err != nil {
		t.Fatalf("apply: %v", err)
	}
	got := inner.applied[0].GetLabels()
	if _, ok := got[LabelLiveness]; ok || got["keep"] != "me" || got[LabelInstanceUID] != "uid-1" {
		t.Fatalf("labels = %v, want the liveness label dropped and the rest kept", got)
	}
}

func TestRecordingApplier_RecordsFinalIdentity(t *testing.T) {
	// Chain: Qualifying(Recording(fake)) — the recorder is innermost, so it must
	// observe the RENAMED name that Qualifying set before delegating.
	inner := &fakeApplier{}
	var sink []ChildID
	rec := NewRecordingApplier(inner, &sink)
	q := NewQualifyingApplier(rec, func(orig string) string { return "pfx-" + orig })

	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"name": "record", "namespace": "ns1"},
	}}
	if _, err := q.Apply(context.Background(), obj); err != nil {
		t.Fatalf("apply: %v", err)
	}
	if len(sink) != 1 {
		t.Fatalf("recorded %d ChildIDs, want 1", len(sink))
	}
	got := sink[0]
	want := ChildID{
		GVK:       schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"},
		Namespace: "ns1",
		Name:      "pfx-record", // recorded the RENAMED name, not "record"
	}
	if got != want {
		t.Fatalf("recorded ChildID = %+v, want %+v", got, want)
	}
	// The recorder must still delegate to inner.
	if len(inner.applied) != 1 || inner.applied[0].GetName() != "pfx-record" {
		t.Fatalf("inner not called with renamed object: %+v", inner.applied)
	}
}

func TestRecordingApplier_RecordsServerObservedIdentity(t *testing.T) {
	inner := &fakeApplier{mutate: func(o *unstructured.Unstructured) {
		o.SetNamespace("default") // server-side namespace defaulting
	}}
	var sink []ChildID
	rec := NewRecordingApplier(inner, &sink)

	desired := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"name": "cfg"}, // no namespace set
	}}
	observed, err := rec.Apply(context.Background(), desired)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if len(sink) != 1 {
		t.Fatalf("recorded %d ChildIDs, want 1", len(sink))
	}
	// keep-set entry must match what pruneChildren's List returns: the server object.
	want := ChildID{
		GVK:       observed.GroupVersionKind(),
		Namespace: observed.GetNamespace(),
		Name:      observed.GetName(),
	}
	if sink[0] != want {
		t.Fatalf("recorded ChildID = %+v, want server-observed %+v; "+
			"prune keep-set built from desired identity will not match the listed child",
			sink[0], want)
	}
}

func TestOwnerRefApplier_StampsInstanceOwner(t *testing.T) {
	inner := &fakeApplier{}
	owner := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "krop.opendefense.cloud/v1alpha1", "kind": "KubernetesCluster",
		"metadata": map[string]any{"name": "demo", "uid": "uid-9"},
	}}
	a := NewOwnerRefApplier(inner, owner)
	child := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"name": "x"},
	}}
	if _, err := a.Apply(context.Background(), child); err != nil {
		t.Fatalf("apply: %v", err)
	}
	refs := inner.applied[0].GetOwnerReferences()
	if len(refs) != 1 || refs[0].UID != "uid-9" || refs[0].Kind != "KubernetesCluster" || refs[0].Name != "demo" {
		t.Fatalf("owner ref wrong: %+v", refs)
	}
	if len(child.GetOwnerReferences()) != 0 {
		t.Fatal("caller object mutated")
	}
}
