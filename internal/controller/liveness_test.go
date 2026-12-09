// Copyright BWI GmbH and krop-controller contributors
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	kropengine "go.opendefense.cloud/krop-controller/internal/engine"
)

// recordData reads the data of the liveness record of instance uid-1.
func recordData(t *testing.T, provider client.Client, clusterName string) map[string]string {
	t.Helper()
	rec := &unstructured.Unstructured{}
	rec.SetGroupVersionKind(configMapGVK)
	key := client.ObjectKey{Namespace: "default", Name: kropengine.LivenessRecordName(clusterName, "uid-1")}
	if err := provider.Get(context.Background(), key, rec); err != nil {
		t.Fatalf("getting liveness record: %v", err)
	}
	data, _, _ := unstructured.NestedStringMap(rec.Object, "data")

	return data
}

func TestWriteLivenessRecord_StoresInstanceIdentity(t *testing.T) {
	provider := fake.NewClientBuilder().Build()
	r := &Reconciler{Graph: graphWithConfigMapNode(), ProviderClient: provider, InstanceGVK: testGVK, BlueprintName: "bp"}

	if err := r.writeLivenessRecord(context.Background(), "cluster1", mkInstance("demo", false)); err != nil {
		t.Fatalf("writeLivenessRecord: %v", err)
	}

	data := recordData(t, provider, "cluster1")
	if data[dataInstanceAPIVersion] != "krop.opendefense.cloud/v1alpha1" || data[dataInstanceName] != "demo" || data[dataInstanceNamespace] != "default" {
		t.Fatalf("data = %v, want the instance's apiVersion, name and namespace", data)
	}
}

func TestWriteLivenessRecord_DropsSweepFields(t *testing.T) {
	old := mkRecord(kropengine.LivenessRecordName("cluster1", "uid-1"), "uid-1", "2020-01-01T00:00:00Z")
	data, _, _ := unstructured.NestedStringMap(old.Object, "data")
	data[dataSweepStartedAt] = "2020-01-01T00:10:00Z"
	data[dataSweepBasis] = string(sweepBasisUnproven)
	_ = unstructured.SetNestedStringMap(old.Object, data, "data")
	provider := fake.NewClientBuilder().WithObjects(old).Build()
	r := &Reconciler{Graph: graphWithConfigMapNode(), ProviderClient: provider, InstanceGVK: testGVK, BlueprintName: "bp"}

	if err := r.writeLivenessRecord(context.Background(), "cluster1", mkInstance("demo", false)); err != nil {
		t.Fatalf("writeLivenessRecord: %v", err)
	}

	got := recordData(t, provider, "cluster1")
	if _, ok := got[dataSweepStartedAt]; ok {
		t.Errorf("sweepStartedAt kept: %v", got)
	}
	if _, ok := got[dataSweepBasis]; ok {
		t.Errorf("sweepBasis kept: %v", got)
	}
	if got[dataLastReconciled] == "2020-01-01T00:00:00Z" {
		t.Errorf("lastReconciled not refreshed: %v", got)
	}
}

func TestParseLivenessRecord_ReadsAllFields(t *testing.T) {
	rec := mkRecordWithHost("rec", "uid-1", "2026-12-09T10:00:00Z")
	labels := rec.GetLabels()
	labels[kropengine.LabelConsumerCluster] = "cluster1"
	labels[kropengine.LabelBlueprint] = "kubernetesclusters.krop.opendefense.cloud"
	rec.SetLabels(labels)
	data, _, _ := unstructured.NestedStringMap(rec.Object, "data")
	data[dataInstanceAPIVersion] = "krop.opendefense.cloud/v1alpha1"
	data[dataInstanceName] = "demo"
	data[dataInstanceNamespace] = "default"
	data[dataSweepStartedAt] = "2026-12-09T10:10:00Z"
	data[dataSweepBasis] = "proof"
	_ = unstructured.SetNestedStringMap(rec.Object, data, "data")

	got, err := parseLivenessRecord(rec)
	if err != nil {
		t.Fatalf("parseLivenessRecord: %v", err)
	}
	want := ProbeTarget{
		Export: "kubernetesclusters.krop.opendefense.cloud", Cluster: "cluster1",
		APIVersion: "krop.opendefense.cloud/v1alpha1", Namespace: "default", Name: "demo", UID: "uid-1",
	}
	if got.target != want {
		t.Errorf("target = %+v, want %+v", got.target, want)
	}
	if !got.lastReconciled.Equal(time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)) {
		t.Errorf("lastReconciled = %v", got.lastReconciled)
	}
	if !got.sweepStartedAt.Equal(time.Date(2026, 12, 9, 10, 10, 0, 0, time.UTC)) || got.sweepBasis != sweepBasisProof {
		t.Errorf("sweep = %v %q, want the recorded start and proof", got.sweepStartedAt, got.sweepBasis)
	}
	if p := got.kinds[kropengine.TargetProvider]; len(p) != 1 || p[0] != agentRequestGVK {
		t.Errorf("provider kinds = %v", p)
	}
	if h := got.kinds[kropengine.TargetHost]; len(h) != 1 || h[0] != (schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"}) {
		t.Errorf("host kinds = %v", h)
	}
}

func TestParseLivenessRecord_OldRecordHasEmptyTarget(t *testing.T) {
	got, err := parseLivenessRecord(mkRecord("rec", "uid-1", "2026-12-09T10:00:00Z"))
	if err != nil {
		t.Fatalf("parseLivenessRecord: %v", err)
	}
	if got.target.APIVersion != "" || got.target.Name != "" || got.target.UID != "uid-1" {
		t.Fatalf("target = %+v, want no instance identity but the UID", got.target)
	}
	if !got.sweepStartedAt.IsZero() {
		t.Errorf("sweepStartedAt = %v, want zero", got.sweepStartedAt)
	}
}

func TestParseLivenessRecord_UnparseableLastReconciled(t *testing.T) {
	if _, err := parseLivenessRecord(mkRecord("rec", "uid-1", "yesterday")); err == nil {
		t.Fatal("want an error for an unparseable lastReconciled")
	}
}

// A pass that fails on an existing instance still refreshes the record: the
// instance is alive, and the sweeper must not take a failing reconcile for an
// orphan (ADR 0016).
func TestReconcile_EngineErrorStillRefreshesLiveness(t *testing.T) {
	inst := mkInstance("demo", false, kropengine.Finalizer)
	_ = unstructured.SetNestedField(inst.Object, "eu", "spec", "region")
	consumer := fake.NewClientBuilder().WithObjects(inst).WithStatusSubresource(inst).Build()
	provider := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
			return errors.New("provider apply refused")
		},
		Apply: func(context.Context, client.WithWatch, runtime.ApplyConfiguration, ...client.ApplyOption) error {
			return errors.New("provider apply refused")
		},
	}).Build()
	r := &Reconciler{
		Graph:          buildConditionsGraph(t),
		ProviderClient: provider,
		InstanceGVK:    testGVK,
		BlueprintName:  "bp",
		Routing:        map[string]kropengine.Target{"config": kropengine.TargetConsumer, "providerRecord": kropengine.TargetProvider},
	}

	_, err := r.Reconcile(context.Background(), consumer, "cluster1", client.ObjectKey{Namespace: "default", Name: "demo"})
	if err == nil {
		t.Fatal("want the engine error returned")
	}
	if data := recordData(t, provider, "cluster1"); data[dataLastReconciled] == "" || data[dataInstanceName] != "demo" {
		t.Fatalf("record data = %v, want a fresh record for the failing instance", data)
	}
}

// Prune lists a provider ConfigMap child kind by the instance-uid label, which
// the liveness record carries too: the record must survive, or the sweeper
// loses track of the instance (found by the orphan sweep envtest).
func TestPruneChildren_KeepsLivenessRecord(t *testing.T) {
	provider := fake.NewClientBuilder().WithObjects(mkChild(cmGVK, "stale-child", "config", 1)).Build()
	r := &Reconciler{
		Graph:          graphOf(map[string]schema.GroupVersionKind{"config": cmGVK}),
		ProviderClient: provider,
		Routing:        map[string]kropengine.Target{"config": kropengine.TargetProvider},
		BlueprintName:  "bp",
	}
	if err := r.writeLivenessRecord(context.Background(), "cluster1", mkInstance("demo", false)); err != nil {
		t.Fatal(err)
	}

	if err := r.pruneChildren(context.Background(), fake.NewClientBuilder().Build(), "cluster1", "uid-1", nil); err != nil {
		t.Fatalf("pruneChildren: %v", err)
	}

	if exists(t, provider, cmGVK, "stale-child") {
		t.Error("the stale child was not pruned")
	}
	if !exists(t, provider, cmGVK, kropengine.LivenessRecordName("cluster1", "uid-1")) {
		t.Error("prune deleted the liveness record")
	}
}
