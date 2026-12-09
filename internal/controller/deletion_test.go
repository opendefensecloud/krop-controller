// Copyright BWI GmbH and krop-controller contributors
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	krograph "github.com/kubernetes-sigs/kro/pkg/graph"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	fakediscovery "k8s.io/client-go/discovery/fake"
	clienttesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/log"

	kropengine "go.opendefense.cloud/krop-controller/internal/engine"
	"go.opendefense.cloud/krop-controller/internal/testlog"
)

var (
	cmGVK     = schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"}
	secretGVK = schema.GroupVersionKind{Version: "v1", Kind: "Secret"}
)

// mkChild builds an instance-labeled child of gvk, stamped with node and wave
// unless node is "" (a child created before ADR 0015).
func mkChild(gvk schema.GroupVersionKind, name, node string, wave int, finalizers ...string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(gvk)
	u.SetName(name)
	u.SetNamespace("default")
	u.SetLabels(map[string]string{kropengine.LabelInstanceUID: "uid-1"})
	if node != "" {
		u.SetAnnotations(map[string]string{
			kropengine.AnnotationNodeID:     node,
			kropengine.AnnotationDeleteWave: strconv.Itoa(wave),
		})
	}
	u.SetFinalizers(finalizers)

	return u
}

// graphOf builds a graph with one template node per id, of the given GVK.
func graphOf(nodes map[string]schema.GroupVersionKind) *krograph.Graph {
	g := &krograph.Graph{Nodes: map[string]*krograph.Node{}}
	for id, gvk := range nodes {
		tmpl := &unstructured.Unstructured{}
		tmpl.SetGroupVersionKind(gvk)
		g.Nodes[id] = &krograph.Node{Template: tmpl, Meta: krograph.NodeMeta{ID: id}}
	}

	return g
}

func child(target kropengine.Target, node string, wave int) ownedChild {
	return ownedChild{target: target, node: node, wave: wave, obj: mkChild(cmGVK, node, node, wave)}
}

func TestWaveOf(t *testing.T) {
	for _, tc := range []struct {
		annotations map[string]string
		want        int
	}{
		{map[string]string{kropengine.AnnotationDeleteWave: "3"}, 3},
		{nil, 0},
		{map[string]string{kropengine.AnnotationDeleteWave: "x"}, 0},
		{map[string]string{kropengine.AnnotationDeleteWave: "-1"}, 0},
		{map[string]string{kropengine.AnnotationDeleteWave: "0"}, 0},
	} {
		u := &unstructured.Unstructured{}
		u.SetAnnotations(tc.annotations)
		if got := waveOf(u); got != tc.want {
			t.Errorf("waveOf(%v) = %d, want %d", tc.annotations, got, tc.want)
		}
	}
}

// Waves are global: a consumer child can depend on a provider child.
func TestHighestWave_PicksHighestAcrossTargets(t *testing.T) {
	wave, in := highestWave([]ownedChild{
		child(kropengine.TargetConsumer, "a", 1),
		child(kropengine.TargetProvider, "b", 2),
		child(kropengine.TargetHost, "c", 2),
	})
	if wave != 2 || len(in) != 2 || in[0].node != "b" || in[1].node != "c" {
		t.Fatalf("highestWave = %d %+v, want wave 2 with b and c", wave, in)
	}
}

// Children without a wave (created before ADR 0015) go after every positive wave.
func TestHighestWave_UnannotatedLast(t *testing.T) {
	old := ownedChild{target: kropengine.TargetConsumer, obj: mkChild(cmGVK, "old", "", 0)}
	if wave, in := highestWave([]ownedChild{old, child(kropengine.TargetConsumer, "a", 1)}); wave != 1 || len(in) != 1 || in[0].node != "a" {
		t.Fatalf("highestWave = %d %+v, want wave 1 with only a", wave, in)
	}
	if wave, in := highestWave([]ownedChild{old}); wave != 0 || len(in) != 1 {
		t.Fatalf("highestWave = %d %+v, want wave 0 with the unannotated child", wave, in)
	}
}

// A kind the target no longer serves has no objects left: it must not hold the
// finalizer forever.
func TestListOwnedChildren_NoMatchSkipped(t *testing.T) {
	consumer := fake.NewClientBuilder().WithObjects(mkChild(cmGVK, "cm", "config", 1)).
		WithInterceptorFuncs(interceptor.Funcs{
			List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if list.GetObjectKind().GroupVersionKind().Kind == "SecretList" {
					return &meta.NoKindMatchError{GroupKind: secretGVK.GroupKind(), SearchedVersions: []string{"v1"}}
				}

				return c.List(ctx, list, opts...)
			},
		}).Build()
	r := &Reconciler{
		Graph:          graphOf(map[string]schema.GroupVersionKind{"config": cmGVK, "secret": secretGVK}),
		ProviderClient: fake.NewClientBuilder().Build(),
	}

	children, failure := r.listOwnedChildren(context.Background(), r.targetClients(consumer), "cluster1", "uid-1")
	if failure != nil {
		t.Fatalf("listOwnedChildren: unexpected failure %+v", failure)
	}
	if len(children) != 1 || children[0].node != "config" || children[0].wave != 1 || children[0].target != kropengine.TargetConsumer {
		t.Fatalf("children = %+v, want the config child", children)
	}
}

func TestListOwnedChildren_ListErrorReportsTarget(t *testing.T) {
	provider := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, "", nil)
		},
	}).Build()
	r := &Reconciler{
		Graph:          graphOf(map[string]schema.GroupVersionKind{"record": cmGVK}),
		ProviderClient: provider,
		Routing:        map[string]kropengine.Target{"record": kropengine.TargetProvider},
	}

	_, failure := r.listOwnedChildren(context.Background(), r.targetClients(fake.NewClientBuilder().Build()), "cluster1", "uid-1")
	if failure == nil || failure.target != kropengine.TargetProvider || !apierrors.IsForbidden(failure.err) {
		t.Fatalf("failure = %+v, want a Forbidden failure in the provider target", failure)
	}
}

// deletionFixture is a deleting instance "demo" (uid-1) whose blueprint has a
// consumer node "app" and a provider node "record", both ConfigMaps.
type deletionFixture struct {
	t                  *testing.T
	consumer, provider client.Client
	r                  *Reconciler
}

func newDeletionFixture(t *testing.T, consumerObjs, providerObjs []client.Object, consumerFuncs, providerFuncs interceptor.Funcs) *deletionFixture {
	t.Helper()
	inst := mkInstance("demo", true, kropengine.Finalizer)
	consumer := fake.NewClientBuilder().WithObjects(append(consumerObjs, inst)...).WithStatusSubresource(inst).
		WithInterceptorFuncs(consumerFuncs).Build()
	provider := fake.NewClientBuilder().WithObjects(providerObjs...).WithInterceptorFuncs(providerFuncs).Build()

	return &deletionFixture{t: t, consumer: consumer, provider: provider, r: &Reconciler{
		Graph:          graphOf(map[string]schema.GroupVersionKind{"app": cmGVK, "record": cmGVK}),
		ProviderClient: provider,
		InstanceGVK:    testGVK,
		BlueprintName:  "bp",
		Routing:        map[string]kropengine.Target{"app": kropengine.TargetConsumer, "record": kropengine.TargetProvider},
	}}
}

func (f *deletionFixture) reconcile() (kropengine.Result, error) {
	f.t.Helper()

	return f.r.Reconcile(context.Background(), f.consumer, "cluster1", client.ObjectKey{Namespace: "default", Name: "demo"})
}

// instance returns the instance, or nil once it is gone.
func (f *deletionFixture) instance() *unstructured.Unstructured {
	f.t.Helper()
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(testGVK)
	err := f.consumer.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: "demo"}, u)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		f.t.Fatalf("get instance: %v", err)
	}

	return u
}

// ready returns the instance's Ready condition reason and message.
func (f *deletionFixture) ready() (string, string) {
	f.t.Helper()
	c := meta.FindStatusCondition(readConditions(f.instance()), conditionReady)
	if c == nil {
		f.t.Fatal("instance has no Ready condition")
	}
	if c.Status != metav1.ConditionFalse {
		f.t.Fatalf("Ready status = %s, want False", c.Status)
	}

	return c.Reason, c.Message
}

func (f *deletionFixture) state() string {
	f.t.Helper()
	s, _, _ := unstructured.NestedString(f.instance().Object, "status", "state")

	return s
}

// deletingMsg is the Ready message of every deletion pass that waits: no node
// names, only the ref (ADR 0015).
const deletingMsg = "deleting resources, ref uid-1"

var forbidden = apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, "x", errors.New("denied by policy"))

// failDeleteOf fails the Delete of the named object with err.
func failDeleteOf(name string, err error) interceptor.Funcs {
	return interceptor.Funcs{Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
		if obj.GetName() == name {
			return err
		}

		return c.Delete(ctx, obj, opts...)
	}}
}

func TestDeletion_DeletesHighestWaveOnly(t *testing.T) {
	f := newDeletionFixture(t,
		[]client.Object{mkChild(cmGVK, "app", "app", 2)},
		[]client.Object{mkChild(cmGVK, "record", "record", 1)},
		interceptor.Funcs{}, interceptor.Funcs{})

	res, err := f.reconcile()
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if exists(t, f.consumer, cmGVK, "app") || !exists(t, f.provider, cmGVK, "record") {
		t.Fatal("want the wave-2 consumer child deleted and the wave-1 provider child kept")
	}
	if !controllerHasFinalizer(f.instance(), kropengine.Finalizer) {
		t.Fatal("finalizer removed while a child is left")
	}
	if res.RequeueAfter != deletionRequeue {
		t.Fatalf("RequeueAfter = %v, want %v", res.RequeueAfter, deletionRequeue)
	}
	if reason, msg := f.ready(); reason != reasonDeleting || msg != deletingMsg {
		t.Fatalf("Ready = %s %q, want Deleting %q", reason, msg, deletingMsg)
	}
	if f.state() != stateDeleting {
		t.Fatalf("status.state = %q, want DELETING", f.state())
	}
}

// A child held by its own finalizer is not gone: its wave stays current and
// the lower waves wait.
func TestDeletion_TerminatingChildHoldsWave(t *testing.T) {
	f := newDeletionFixture(t,
		[]client.Object{mkChild(cmGVK, "app", "app", 2, "test/hold")},
		[]client.Object{mkChild(cmGVK, "record", "record", 1)},
		interceptor.Funcs{}, interceptor.Funcs{})

	for range 2 {
		if _, err := f.reconcile(); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
	}
	if !exists(t, f.provider, cmGVK, "record") {
		t.Fatal("wave-1 child deleted while a wave-2 child is still terminating")
	}
	if reason, msg := f.ready(); reason != reasonDeleting || msg != deletingMsg {
		t.Fatalf("Ready = %s %q, want Deleting %q", reason, msg, deletingMsg)
	}
}

func TestDeletion_RemovesFinalizerWhenEmpty(t *testing.T) {
	f := newDeletionFixture(t, nil, nil, interceptor.Funcs{}, interceptor.Funcs{})
	if err := f.r.writeLivenessRecord(context.Background(), "cluster1", mkInstance("demo", false)); err != nil {
		t.Fatalf("seed liveness record: %v", err)
	}

	if _, err := f.reconcile(); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	// The fake deletes a terminating object once its last finalizer is gone.
	if f.instance() != nil {
		t.Fatal("instance still present: finalizer not removed")
	}
	cm := &unstructured.Unstructured{}
	cm.SetGroupVersionKind(configMapGVK)
	if err := f.provider.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: kropengine.LivenessRecordName("cluster1", "uid-1")}, cm); !apierrors.IsNotFound(err) {
		t.Fatalf("liveness record: want NotFound, got %v", err)
	}
}

// A deletion still in progress keeps its liveness record fresh, so the orphan
// sweeper does not take it over and delete without order.
func TestDeletion_RefreshesLiveness(t *testing.T) {
	f := newDeletionFixture(t, []client.Object{mkChild(cmGVK, "app", "app", 1, "test/hold")}, nil,
		interceptor.Funcs{}, interceptor.Funcs{})

	if _, err := f.reconcile(); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	cm := &unstructured.Unstructured{}
	cm.SetGroupVersionKind(configMapGVK)
	if err := f.provider.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: kropengine.LivenessRecordName("cluster1", "uid-1")}, cm); err != nil {
		t.Fatalf("liveness record: %v", err)
	}
	if ts, _, _ := unstructured.NestedString(cm.Object, "data", "lastReconciled"); ts == "" {
		t.Fatal("liveness record has no lastReconciled")
	}
}

// An error from the consumer's own workspace is shown as is.
func TestDeletion_ConsumerDeleteFailureVerbatim(t *testing.T) {
	f := newDeletionFixture(t, []client.Object{mkChild(cmGVK, "app", "app", 1)}, nil,
		failDeleteOf("app", forbidden), interceptor.Funcs{})

	if _, err := f.reconcile(); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if reason, msg := f.ready(); reason != reasonDeletionFailed || msg != forbidden.Error() {
		t.Fatalf("Ready = %s %q, want DeletionFailed %q", reason, msg, forbidden.Error())
	}
	if f.state() != stateDeleting {
		t.Fatalf("status.state = %q, want DELETING", f.state())
	}
}

// An error from the provider workspace shows the class of failure and the ref
// only: no node, no child object name, no raw text (ADR 0014, ADR 0015).
func TestDeletion_ProviderDeleteFailureIsClassified(t *testing.T) {
	const childName = "cluster1-demo-record"
	f := newDeletionFixture(t, nil, []client.Object{mkChild(cmGVK, childName, "record", 1)},
		interceptor.Funcs{}, failDeleteOf(childName, forbidden))

	if _, err := f.reconcile(); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	reason, msg := f.ready()
	if want := "the provider could not delete a resource (Forbidden), ref uid-1"; reason != reasonDeletionFailed || msg != want {
		t.Fatalf("Ready = %s %q, want DeletionFailed %q", reason, msg, want)
	}
}

// One failing child does not stop its siblings in the same wave.
func TestDeletion_SiblingsDeletedDespiteOneFailure(t *testing.T) {
	f := newDeletionFixture(t,
		[]client.Object{mkChild(cmGVK, "app-a", "app", 1), mkChild(cmGVK, "app-b", "app", 1)}, nil,
		failDeleteOf("app-a", forbidden), interceptor.Funcs{})

	if _, err := f.reconcile(); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if !exists(t, f.consumer, cmGVK, "app-a") || exists(t, f.consumer, cmGVK, "app-b") {
		t.Fatal("want app-b deleted although app-a failed")
	}
}

// Without every target's children the highest wave is unknown: delete nothing.
func TestDeletion_ListFailureDeletesNothing(t *testing.T) {
	f := newDeletionFixture(t, []client.Object{mkChild(cmGVK, "app", "app", 2)}, nil,
		interceptor.Funcs{}, interceptor.Funcs{List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return forbidden
		}})

	if _, err := f.reconcile(); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if !exists(t, f.consumer, cmGVK, "app") {
		t.Fatal("consumer child deleted although the provider list failed")
	}
	reason, msg := f.ready()
	if want := "the provider could not list its resources (Forbidden), ref uid-1"; reason != reasonDeletionFailed || msg != want {
		t.Fatalf("Ready = %s %q, want DeletionFailed %q", reason, msg, want)
	}
}

// Children applied before ADR 0015 have no wave: they go last.
func TestDeletion_UnannotatedChildrenLast(t *testing.T) {
	f := newDeletionFixture(t,
		[]client.Object{mkChild(cmGVK, "app", "app", 1), mkChild(cmGVK, "old", "", 0, "test/hold")}, nil,
		interceptor.Funcs{}, interceptor.Funcs{})

	if _, err := f.reconcile(); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if exists(t, f.consumer, cmGVK, "app") || !exists(t, f.consumer, cmGVK, "old") {
		t.Fatal("want the annotated child deleted first and the unannotated one kept")
	}
	if _, msg := f.ready(); msg != deletingMsg {
		t.Fatalf("Ready message = %q, want %q", msg, deletingMsg)
	}

	if _, err := f.reconcile(); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if _, msg := f.ready(); msg != deletingMsg {
		t.Fatalf("Ready message = %q, want %q", msg, deletingMsg)
	}
}

// A blueprint that maps status.state keeps its value while deleting; the Ready
// condition still reports the deletion.
func TestDeletion_BlueprintOwnedStateKept(t *testing.T) {
	f := newDeletionFixture(t, []client.Object{mkChild(cmGVK, "app", "app", 1, "test/hold")}, nil,
		interceptor.Funcs{}, interceptor.Funcs{})
	tmpl := &unstructured.Unstructured{Object: map[string]any{"status": map[string]any{"state": "${app.data.state}"}}}
	f.r.Graph.Instance = &krograph.Node{Template: tmpl}
	inst := f.instance()
	_ = unstructured.SetNestedField(inst.Object, "mine", "status", "state")
	if err := f.consumer.Status().Update(context.Background(), inst); err != nil {
		t.Fatalf("seed state: %v", err)
	}

	if _, err := f.reconcile(); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if f.state() != "mine" {
		t.Fatalf("status.state = %q, want the blueprint's mine", f.state())
	}
	if reason, _ := f.ready(); reason != reasonDeleting {
		t.Fatalf("Ready reason = %s, want Deleting", reason)
	}
}

// The children a pass deleted are logged once per target, also when another
// Delete in the wave failed: they are gone, and the retry will not list them.
func TestDeletion_LogsDeletions(t *testing.T) {
	f := newDeletionFixture(t,
		[]client.Object{mkChild(cmGVK, "app-a", "app", 1), mkChild(cmGVK, "app-b", "app", 1)}, nil,
		failDeleteOf("app-a", forbidden), interceptor.Funcs{})

	lg, sink := testlog.New(0)
	if _, err := f.r.Reconcile(log.IntoContext(context.Background(), lg), f.consumer, "cluster1",
		client.ObjectKey{Namespace: "default", Name: "demo"}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	deleted := sink.Find("deleted children")
	if len(deleted) != 1 || deleted[0].Level != 0 || deleted[0].Values["target"] != "consumer" ||
		!slices.Equal(childrenOf(deleted[0]), []string{"/v1/ConfigMap default/app-b"}) {
		t.Fatalf("want one deleted children line listing app-b, got: %s", sink.Raw())
	}
}

// The liveness record carries the instance-uid label too, and a blueprint with
// a provider ConfigMap lists ConfigMaps in the provider workspace: the record
// is krop's bookkeeping, not a child, and must not keep the deletion going.
func TestListOwnedChildren_SkipsLivenessRecord(t *testing.T) {
	r := &Reconciler{
		Graph:          graphOf(map[string]schema.GroupVersionKind{"record": cmGVK}),
		ProviderClient: fake.NewClientBuilder().Build(),
		Routing:        map[string]kropengine.Target{"record": kropengine.TargetProvider},
	}
	if err := r.writeLivenessRecord(context.Background(), "cluster1", mkInstance("demo", false)); err != nil {
		t.Fatalf("seed liveness record: %v", err)
	}

	children, failure := r.listOwnedChildren(context.Background(), r.targetClients(fake.NewClientBuilder().Build()), "cluster1", "uid-1")
	if failure != nil || len(children) != 0 {
		t.Fatalf("children = %+v, failure = %+v; want none", children, failure)
	}
}

// A failed pass is not returned as an error: controller-runtime's backoff would
// outgrow the orphan sweeper's stale window, and the sweeper would then delete
// the remaining children without order. The raw error is logged instead (the
// status ref leads there), the liveness record refreshed, and the pass retried
// after the deletion requeue.
func TestDeletion_FailedPassRetriesWithoutBackoff(t *testing.T) {
	f := newDeletionFixture(t, []client.Object{mkChild(cmGVK, "app", "app", 1)}, nil,
		failDeleteOf("app", forbidden), interceptor.Funcs{})

	lg, sink := testlog.New(0)
	res, err := f.r.Reconcile(log.IntoContext(context.Background(), lg), f.consumer, "cluster1",
		client.ObjectKey{Namespace: "default", Name: "demo"})
	if err != nil {
		t.Fatalf("reconcile error = %v, want nil (logged, not returned)", err)
	}
	if res.RequeueAfter != deletionRequeue {
		t.Fatalf("RequeueAfter = %v, want %v", res.RequeueAfter, deletionRequeue)
	}
	failed := sink.Find("deletion pass failed")
	if len(failed) != 1 || failed[0].Level != 0 || !strings.Contains(failed[0].Err, "denied by policy") || failed[0].Values["instanceUID"] != "uid-1" {
		t.Fatalf("want one default-level deletion pass failed line with the raw error, got: %s", sink.Raw())
	}
	assertLivenessRefreshed(t, f)
}

// A failed list refreshes the liveness record too: the deletion is still live.
func TestDeletion_ListFailureRefreshesLiveness(t *testing.T) {
	f := newDeletionFixture(t, []client.Object{mkChild(cmGVK, "app", "app", 1)}, nil,
		interceptor.Funcs{List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return forbidden
		}}, interceptor.Funcs{})

	res, err := f.reconcile()
	if err != nil || res.RequeueAfter != deletionRequeue {
		t.Fatalf("reconcile = %+v, %v; want RequeueAfter %v and no error", res, err, deletionRequeue)
	}
	if reason, msg := f.ready(); reason != reasonDeletionFailed || !strings.HasPrefix(msg, "cannot list resources: ") {
		t.Fatalf("Ready = %s %q, want DeletionFailed \"cannot list resources: ...\"", reason, msg)
	}
	assertLivenessRefreshed(t, f)
}

func assertLivenessRefreshed(t *testing.T, f *deletionFixture) {
	t.Helper()
	cm := &unstructured.Unstructured{}
	cm.SetGroupVersionKind(configMapGVK)
	if err := f.provider.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: kropengine.LivenessRecordName("cluster1", "uid-1")}, cm); err != nil {
		t.Fatalf("liveness record not refreshed: %v", err)
	}
}

// A removed CRD or binding surfaces as NotFound on List while the REST mapper
// still caches the kind (NoMatch only after a restart): it has no objects left.
func TestListOwnedChildren_NotFoundSkipped(t *testing.T) {
	provider := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return apierrors.NewNotFound(schema.GroupResource{Resource: "configmaps"}, "")
		},
	}).Build()
	r := &Reconciler{
		Graph:          graphOf(map[string]schema.GroupVersionKind{"record": cmGVK}),
		ProviderClient: provider,
		Routing:        map[string]kropengine.Target{"record": kropengine.TargetProvider},
	}

	children, failure := r.listOwnedChildren(context.Background(), r.targetClients(fake.NewClientBuilder().Build()), "cluster1", "uid-1")
	if failure != nil || len(children) != 0 {
		t.Fatalf("children = %+v, failure = %+v; want none", children, failure)
	}
}

var (
	widgetV1alpha1 = schema.GroupVersionKind{Group: "example.com", Version: "v1alpha1", Kind: "Widget"}
	widgetV1       = schema.GroupVersionKind{Group: "example.com", Version: "v1", Kind: "Widget"}
)

// unservedVersionClient is a client that no longer serves Widgets
// in v1alpha1 (NotFound, as through a REST mapper that still caches it) but
// still holds them, readable through v1.
func unservedVersionClient(items ...unstructured.Unstructured) client.Client {
	return fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		List: func(_ context.Context, _ client.WithWatch, list client.ObjectList, _ ...client.ListOption) error {
			ul := list.(*unstructured.UnstructuredList)
			if ul.GroupVersionKind().Version != widgetV1.Version {
				return apierrors.NewNotFound(schema.GroupResource{Group: "example.com", Resource: "widgets"}, "")
			}
			ul.Items = items

			return nil
		},
	}).Build()
}

// widgetDiscovery reports Widgets served in the given versions.
func widgetDiscovery(versions ...string) *fakediscovery.FakeDiscovery {
	d := &fakediscovery.FakeDiscovery{Fake: &clienttesting.Fake{}}
	for _, v := range versions {
		d.Resources = append(d.Resources, &metav1.APIResourceList{
			GroupVersion: "example.com/" + v,
			APIResources: []metav1.APIResource{{Name: "widgets", Kind: "Widget", Namespaced: true}},
		})
	}

	return d
}

// widgetReconciler routes one v1alpha1 Widget node to the provider.
func widgetReconciler(provider client.Client, d discovery.DiscoveryInterface) *Reconciler {
	return &Reconciler{
		Graph:          graphOf(map[string]schema.GroupVersionKind{"widget": widgetV1alpha1}),
		ProviderClient: provider,
		Routing:        map[string]kropengine.Target{"widget": kropengine.TargetProvider},
		Discovery:      map[kropengine.Target]discovery.DiscoveryInterface{kropengine.TargetProvider: d},
	}
}

// A kind still served in another version keeps its objects: they are listed
// through the served version, not taken as gone.
func TestListOwnedChildren_UnservedVersionListsServedOne(t *testing.T) {
	r := widgetReconciler(unservedVersionClient(*mkChild(widgetV1, "w", "widget", 1)), widgetDiscovery("v1"))

	children, failure := r.listOwnedChildren(context.Background(), r.targetClients(fake.NewClientBuilder().Build()), "cluster1", "uid-1")
	if failure != nil {
		t.Fatalf("failure = %v, want none", failure.err)
	}
	if len(children) != 1 || children[0].gvk != widgetV1 || children[0].node != "widget" {
		t.Fatalf("children = %+v, want the widget listed through v1", children)
	}
}

// A kind served in no version is gone, and so are its objects.
func TestListOwnedChildren_KindGoneSkipped(t *testing.T) {
	r := widgetReconciler(unservedVersionClient(*mkChild(widgetV1, "w", "widget", 1)), widgetDiscovery())

	children, failure := r.listOwnedChildren(context.Background(), r.targetClients(fake.NewClientBuilder().Build()), "cluster1", "uid-1")
	if failure != nil || len(children) != 0 {
		t.Fatalf("children = %+v, failure = %+v; want none", children, failure)
	}
}

// Without discovery krop cannot tell a gone kind from an unserved version, so
// the pass fails rather than risk skipping live children.
func TestListOwnedChildren_DiscoveryErrorFails(t *testing.T) {
	d := widgetDiscovery("v1")
	d.PrependReactor("get", "group", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, forbidden
	})
	r := widgetReconciler(unservedVersionClient(), d)

	_, failure := r.listOwnedChildren(context.Background(), r.targetClients(fake.NewClientBuilder().Build()), "cluster1", "uid-1")
	if failure == nil || failure.target != kropengine.TargetProvider || !apierrors.IsForbidden(failure.err) {
		t.Fatalf("failure = %+v, want a provider failure carrying the discovery error", failure)
	}
}

// Discovery says the version is served, yet the List was NotFound: the two
// disagree (a CRD update in flight), so the pass fails and retries.
func TestListOwnedChildren_ServedVersionNotFoundFails(t *testing.T) {
	r := widgetReconciler(unservedVersionClient(), widgetDiscovery("v1alpha1"))

	_, failure := r.listOwnedChildren(context.Background(), r.targetClients(fake.NewClientBuilder().Build()), "cluster1", "uid-1")
	if failure == nil || failure.target != kropengine.TargetProvider || !apierrors.IsNotFound(failure.err) {
		t.Fatalf("failure = %+v, want a provider failure carrying the NotFound", failure)
	}
}

// Only krop's own record is skipped, by its identity: a child whose template
// carries the liveness label is still the instance's child (a label from the
// template, possibly filled from consumer input, must not hide it).
func TestListOwnedChildren_ChildWithLivenessLabelListed(t *testing.T) {
	child := mkChild(cmGVK, "cluster1-demo-record", "record", 1)
	child.SetLabels(map[string]string{kropengine.LabelInstanceUID: "uid-1", kropengine.LabelLiveness: "false"})
	r := &Reconciler{
		Graph:          graphOf(map[string]schema.GroupVersionKind{"record": cmGVK}),
		ProviderClient: fake.NewClientBuilder().WithObjects(child).Build(),
		Routing:        map[string]kropengine.Target{"record": kropengine.TargetProvider},
	}
	if err := r.writeLivenessRecord(context.Background(), "cluster1", mkInstance("demo", false)); err != nil {
		t.Fatalf("seed liveness record: %v", err)
	}

	children, failure := r.listOwnedChildren(context.Background(), r.targetClients(fake.NewClientBuilder().Build()), "cluster1", "uid-1")
	if failure != nil {
		t.Fatalf("failure = %v, want none", failure.err)
	}
	if len(children) != 1 || children[0].obj.GetName() != "cluster1-demo-record" {
		t.Fatalf("children = %+v, want only the labelled child, not the record", children)
	}
}

// A consumer kind still served in another version keeps its objects too: the
// consumer's discovery lists them through it, so a higher-wave consumer child
// is not skipped and its provider dependency not deleted under it.
func TestListOwnedChildren_ConsumerUnservedVersionListsServedOne(t *testing.T) {
	var asked string
	r := &Reconciler{
		Graph:          graphOf(map[string]schema.GroupVersionKind{"widget": widgetV1alpha1}),
		ProviderClient: fake.NewClientBuilder().Build(),
		ConsumerDiscovery: func(_ context.Context, clusterName string) (discovery.DiscoveryInterface, error) {
			asked = clusterName

			return widgetDiscovery("v1"), nil
		},
	}
	consumer := unservedVersionClient(*mkChild(widgetV1, "w", "widget", 2))

	children, failure := r.listOwnedChildren(context.Background(), r.targetClients(consumer), "cluster1", "uid-1")
	if failure != nil {
		t.Fatalf("failure = %v, want none", failure.err)
	}
	if asked != "cluster1" {
		t.Fatalf("consumer discovery asked for cluster %q, want cluster1", asked)
	}
	if len(children) != 1 || children[0].target != kropengine.TargetConsumer || children[0].gvk != widgetV1 {
		t.Fatalf("children = %+v, want the consumer widget listed through v1", children)
	}
}

// Without the consumer's discovery the gap cannot be told from a gone kind, so
// the pass fails rather than skip a consumer child.
func TestListOwnedChildren_ConsumerDiscoveryErrorFails(t *testing.T) {
	r := &Reconciler{
		Graph:          graphOf(map[string]schema.GroupVersionKind{"widget": widgetV1alpha1}),
		ProviderClient: fake.NewClientBuilder().Build(),
		ConsumerDiscovery: func(context.Context, string) (discovery.DiscoveryInterface, error) {
			return nil, forbidden
		},
	}

	_, failure := r.listOwnedChildren(context.Background(), r.targetClients(unservedVersionClient()), "cluster1", "uid-1")
	if failure == nil || failure.target != kropengine.TargetConsumer || !apierrors.IsForbidden(failure.err) {
		t.Fatalf("failure = %+v, want a consumer failure carrying the discovery error", failure)
	}
}

// A long wave keeps the liveness record fresh while it deletes, not only at the
// end of the pass: the sweeper must not take a slow deletion over.
func TestDeletion_RefreshesLivenessDuringLongWave(t *testing.T) {
	now := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	var events []string
	record := kropengine.LivenessRecordName("cluster1", "uid-1")
	trackLiveness := func(obj client.Object) {
		if obj.GetName() == record {
			events = append(events, "liveness")
		}
	}
	f := newDeletionFixture(t,
		[]client.Object{mkChild(cmGVK, "app-a", "app", 1), mkChild(cmGVK, "app-b", "app", 1), mkChild(cmGVK, "app-c", "app", 1)}, nil,
		interceptor.Funcs{Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			events = append(events, "delete "+obj.GetName())
			now = now.Add(40 * time.Second) // a slow Delete

			return c.Delete(ctx, obj, opts...)
		}},
		interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				trackLiveness(obj)

				return c.Create(ctx, obj, opts...)
			},
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				trackLiveness(obj)

				return c.Update(ctx, obj, opts...)
			},
		})
	f.r.clock = func() time.Time { return now }

	if _, err := f.reconcile(); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	first, last := slices.Index(events, "delete app-a"), slices.Index(events, "delete app-c")
	if len(events) == 0 || events[0] != "liveness" || first < 0 || last < 0 ||
		!slices.Contains(events[first+1:last], "liveness") {
		t.Fatalf("events = %v, want a refresh before the first Delete and one between the first and last", events)
	}
}
