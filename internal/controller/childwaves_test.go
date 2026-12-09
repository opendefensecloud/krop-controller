// Copyright BWI GmbH and krop-controller contributors
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	kropengine "go.opendefense.cloud/krop-controller/internal/engine"
)

func TestChildLister_ListsKindsPerTargetBySelector(t *testing.T) {
	unlabeled := mkChild(cmGVK, "other", "x", 1)
	unlabeled.SetLabels(nil)
	provider := fake.NewClientBuilder().WithObjects(mkChild(cmGVK, "p", "config", 2), unlabeled).Build()
	host := fake.NewClientBuilder().WithObjects(mkChild(secretGVK, "h", "secret", 1)).Build()
	l := childLister{clients: map[kropengine.Target]client.Client{kropengine.TargetProvider: provider, kropengine.TargetHost: host}}

	children, failure := l.list(context.Background(), map[kropengine.Target][]schema.GroupVersionKind{
		kropengine.TargetProvider: {cmGVK},
		kropengine.TargetHost:     {secretGVK},
	}, "uid-1")
	if failure != nil {
		t.Fatalf("list: unexpected failure %+v", failure)
	}
	if len(children) != 2 {
		t.Fatalf("children = %+v, want the two labeled children", children)
	}
	if c := children[0]; c.target != kropengine.TargetProvider || c.obj.GetName() != "p" || c.wave != 2 || c.node != "config" {
		t.Errorf("children[0] = %+v, want provider child p in wave 2", c)
	}
	if c := children[1]; c.target != kropengine.TargetHost || c.obj.GetName() != "h" || c.wave != 1 {
		t.Errorf("children[1] = %+v, want host child h in wave 1", c)
	}
}

func TestChildLister_SkipsWhatSkipSays(t *testing.T) {
	provider := fake.NewClientBuilder().WithObjects(mkChild(cmGVK, "keep", "a", 1), mkChild(cmGVK, "record", "", 0)).Build()
	l := childLister{
		clients: map[kropengine.Target]client.Client{kropengine.TargetProvider: provider},
		skip: func(_ kropengine.Target, _ schema.GroupVersionKind, obj *unstructured.Unstructured) bool {
			return obj.GetName() == "record"
		},
	}

	children, failure := l.list(context.Background(), map[kropengine.Target][]schema.GroupVersionKind{kropengine.TargetProvider: {cmGVK}}, "uid-1")
	if failure != nil || len(children) != 1 || children[0].obj.GetName() != "keep" {
		t.Fatalf("children = %+v, failure = %+v, want only keep", children, failure)
	}
}

func TestChildLister_UnservedKindWithoutDiscoveryIsEmpty(t *testing.T) {
	provider := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return &meta.NoKindMatchError{GroupKind: secretGVK.GroupKind(), SearchedVersions: []string{"v1"}}
		},
	}).Build()
	l := childLister{clients: map[kropengine.Target]client.Client{kropengine.TargetProvider: provider}}

	children, failure := l.list(context.Background(), map[kropengine.Target][]schema.GroupVersionKind{kropengine.TargetProvider: {secretGVK}}, "uid-1")
	if failure != nil || len(children) != 0 {
		t.Fatalf("children = %+v, failure = %+v, want none and no failure", children, failure)
	}
}

func TestDeleteWave_SkipsTerminatingAndReturnsFirstFailure(t *testing.T) {
	terminating := mkChild(cmGVK, "terminating", "a", 1, "test/hold")
	now := metav1.Now()
	terminating.SetDeletionTimestamp(&now)
	var deleted []string
	provider := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Delete: func(_ context.Context, _ client.WithWatch, obj client.Object, _ ...client.DeleteOption) error {
			deleted = append(deleted, obj.GetName())
			if obj.GetName() == "fails" {
				return errors.New("boom")
			}

			return nil
		},
	}).Build()
	inWave := []ownedChild{
		{target: kropengine.TargetProvider, gvk: cmGVK, obj: terminating, wave: 1},
		{target: kropengine.TargetProvider, gvk: cmGVK, obj: mkChild(cmGVK, "fails", "b", 1), wave: 1},
		{target: kropengine.TargetProvider, gvk: cmGVK, obj: mkChild(cmGVK, "ok", "c", 1), wave: 1},
	}
	beats := 0

	failure := deleteWave(context.Background(), map[kropengine.Target]client.Client{kropengine.TargetProvider: provider}, inWave, func() { beats++ })
	if failure == nil || failure.child.obj.GetName() != "fails" || failure.err.Error() != "boom" {
		t.Fatalf("failure = %+v, want the Delete of fails", failure)
	}
	if len(deleted) != 2 || deleted[0] != "fails" || deleted[1] != "ok" {
		t.Errorf("deleted = %v, want [fails ok]: the terminating child is not deleted again", deleted)
	}
	if beats != 2 {
		t.Errorf("beats = %d, want one per Delete", beats)
	}
}

// A child that changed after it was listed (relabelled for a new instance, or
// replaced under the same name) is not deleted from the stale listing: the
// next pass lists it again. That is no failure (final review, CodeRabbit).
func TestDeleteWave_SkipsChildChangedSinceListed(t *testing.T) {
	ctx := context.Background()
	provider := fake.NewClientBuilder().WithObjects(mkChild(cmGVK, "child", "a", 1)).Build()
	listed := &unstructured.Unstructured{}
	listed.SetGroupVersionKind(cmGVK)
	if err := provider.Get(ctx, client.ObjectKey{Namespace: "default", Name: "child"}, listed); err != nil {
		t.Fatal(err)
	}
	current := listed.DeepCopy()
	current.SetLabels(map[string]string{kropengine.LabelInstanceUID: "uid-new"})
	if err := provider.Update(ctx, current); err != nil {
		t.Fatal(err)
	}

	failure := deleteWave(ctx, map[kropengine.Target]client.Client{kropengine.TargetProvider: provider},
		[]ownedChild{{target: kropengine.TargetProvider, gvk: cmGVK, obj: listed, wave: 1}}, func() {})

	if failure != nil {
		t.Fatalf("failure = %v, want none for a changed child", failure.err)
	}
	if !exists(t, provider, cmGVK, "child") {
		t.Fatal("deleted a child that changed after it was listed")
	}
}
