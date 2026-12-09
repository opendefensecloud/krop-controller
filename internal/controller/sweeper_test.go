// Copyright BWI GmbH and krop-controller contributors
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/log"

	kropengine "go.opendefense.cloud/krop-controller/internal/engine"
	"go.opendefense.cloud/krop-controller/internal/testlog"
)

const agentRequestGVKToken = "fulfil.krop.opendefense.cloud/v1alpha1/AgentRequest"

var agentRequestGVK = schema.GroupVersionKind{
	Group: "fulfil.krop.opendefense.cloud", Version: "v1alpha1", Kind: "AgentRequest",
}

// mkRecord builds a liveness-record ConfigMap recording an AgentRequest child.
func mkRecord(name, uid, lastReconciled string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(configMapGVK)
	u.SetNamespace("default")
	u.SetName(name)
	u.SetLabels(map[string]string{
		kropengine.LabelLiveness:    "true",
		kropengine.LabelInstanceUID: uid,
	})
	_ = unstructured.SetNestedStringMap(u.Object, map[string]string{
		"lastReconciled":    lastReconciled,
		"providerChildGVKs": agentRequestGVKToken,
	}, "data")

	return u
}

// mkAgentRequest builds a labeled provider-target child (an AgentRequest).
func mkAgentRequest(name, uid string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(agentRequestGVK)
	u.SetNamespace("default")
	u.SetName(name)
	u.SetLabels(map[string]string{kropengine.LabelInstanceUID: uid})

	return u
}

const hostDeploymentGVKToken = "apps/v1/Deployment"

var hostDeploymentGVK = schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"}

// mkRecordWithHost builds a liveness record recording both a provider-target
// AgentRequest and a host-target Deployment.
func mkRecordWithHost(name, uid, lastReconciled string) *unstructured.Unstructured {
	u := mkRecord(name, uid, lastReconciled)
	data, _, _ := unstructured.NestedStringMap(u.Object, "data")
	data["hostChildGVKs"] = hostDeploymentGVKToken
	_ = unstructured.SetNestedStringMap(u.Object, data, "data")

	return u
}

// mkHostDeployment builds a labeled host-target child (a Deployment).
func mkHostDeployment(name, uid string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(hostDeploymentGVK)
	u.SetNamespace("default")
	u.SetName(name)
	u.SetLabels(map[string]string{kropengine.LabelInstanceUID: uid})

	return u
}

// exists reports whether the named object of the given GVK is present.
func exists(t *testing.T, cl client.Client, gvk schema.GroupVersionKind, name string) bool {
	t.Helper()
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(gvk)
	err := cl.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: name}, u)

	return err == nil
}

const testExport = "kubernetesclusters.krop.opendefense.cloud"

var sweepNow = time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)

// mkSweepRecord builds a liveness record as this version writes it, for the
// instance uid in cluster c1, last reconciled age before sweepNow.
func mkSweepRecord(uid string, age time.Duration) *unstructured.Unstructured {
	u := mkRecord(kropengine.LivenessRecordName("c1", uid), uid, sweepNow.Add(-age).Format(time.RFC3339))
	labels := u.GetLabels()
	labels[kropengine.LabelConsumerCluster] = "c1"
	labels[kropengine.LabelBlueprint] = testExport
	u.SetLabels(labels)
	setData(u, map[string]string{
		dataInstanceAPIVersion: "krop.opendefense.cloud/v1alpha1",
		dataInstanceName:       "inst-" + uid,
		dataInstanceNamespace:  "default",
	})

	return u
}

// setData merges kv into the object's data.
func setData(u *unstructured.Unstructured, kv map[string]string) {
	data, _, _ := unstructured.NestedStringMap(u.Object, "data")
	if data == nil {
		data = map[string]string{}
	}
	maps.Copy(data, kv)
	_ = unstructured.SetNestedStringMap(u.Object, data, "data")
}

// committed marks a record as a sweep the sweeper started at sweepNow.
func committed(u *unstructured.Unstructured, basis sweepBasis) *unstructured.Unstructured {
	setData(u, map[string]string{dataSweepStartedAt: sweepNow.Format(time.RFC3339), dataSweepBasis: string(basis)})

	return u
}

// inWave stamps a child with a node and delete wave, as the engine does.
func inWave(u *unstructured.Unstructured, wave int, finalizers ...string) *unstructured.Unstructured {
	u.SetAnnotations(map[string]string{
		kropengine.AnnotationNodeID:     u.GetName(),
		kropengine.AnnotationDeleteWave: strconv.Itoa(wave),
	})
	u.SetFinalizers(finalizers)

	return u
}

// fakeProber answers every probe with verdict and counts the calls.
type fakeProber struct {
	verdict Verdict
	calls   int
}

func (p *fakeProber) Probe(context.Context, ProbeTarget) ProbeResult {
	p.calls++

	return ProbeResult{Verdict: p.verdict, Reason: "test"}
}

// newSweeper returns a sweeper past its startup grace, on a clock read from now.
func newSweeper(provider client.Client, p InstanceProber, now *time.Time) *Sweeper {
	return &Sweeper{
		ProviderClient: provider,
		Prober:         p,
		StaleAfter:     5 * time.Minute,
		UnprovenAfter:  168 * time.Hour,
		Clock:          func() time.Time { return *now },
		graceFrom:      sweepNow.Add(-time.Hour),
	}
}

func mustSweep(t *testing.T, ctx context.Context, s *Sweeper) {
	t.Helper()
	if err := s.Sweep(ctx); err != nil {
		t.Fatalf("Sweep: %v", err)
	}
}

func mustAdvance(t *testing.T, ctx context.Context, s *Sweeper) {
	t.Helper()
	if err := s.advance(ctx); err != nil {
		t.Fatalf("advance: %v", err)
	}
}

// terminating reports whether the named AgentRequest exists with a deletion
// timestamp.
func terminating(t *testing.T, cl client.Client, name string) bool {
	t.Helper()
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(agentRequestGVK)
	if err := cl.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: name}, u); err != nil {
		return false
	}

	return u.GetDeletionTimestamp() != nil
}

func release(t *testing.T, cl client.Client, name string) {
	t.Helper()
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(agentRequestGVK)
	if err := cl.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: name}, u); err != nil {
		t.Fatalf("get %s: %v", name, err)
	}
	u.SetFinalizers(nil)
	if err := cl.Update(context.Background(), u); err != nil {
		t.Fatalf("releasing %s: %v", name, err)
	}
}

// recordOf returns the data of uid-1's record.
func recordOf(t *testing.T, cl client.Client) map[string]string {
	t.Helper()

	return recordData(t, cl, "c1")
}

// recordExists reports whether uid-1's record exists.
func recordExists(t *testing.T, cl client.Client) bool {
	t.Helper()

	return exists(t, cl, configMapGVK, kropengine.LivenessRecordName("c1", "uid-1"))
}

func TestSweep_GoneTwiceSweeps(t *testing.T) {
	now := sweepNow
	cl := fake.NewClientBuilder().WithObjects(mkSweepRecord("uid-1", 10*time.Minute), mkAgentRequest("child-1", "uid-1")).Build()
	s := newSweeper(cl, &fakeProber{verdict: VerdictGone}, &now)
	lg, sink := testlog.New(1)
	ctx := log.IntoContext(context.Background(), lg)

	mustSweep(t, ctx, s)
	if !exists(t, cl, agentRequestGVK, "child-1") {
		t.Fatal("swept on the first gone verdict; proof needs two passes")
	}

	mustSweep(t, ctx, s)
	if exists(t, cl, agentRequestGVK, "child-1") {
		t.Fatal("child not swept on the second gone verdict")
	}
	lines := sink.Find("sweeping orphaned instance")
	if len(lines) != 1 {
		t.Fatalf("want one sweeping line, got: %s", sink.Raw())
	}
	if v := lines[0].Values; lines[0].Level != 0 || v["basis"] != "proof" || v["instanceUID"] != "uid-1" ||
		v["record"] != kropengine.LivenessRecordName("c1", "uid-1") || v["cluster"] != "c1" || v["export"] != testExport {
		t.Fatalf("sweeping line wrong: level=%d %+v", lines[0].Level, v)
	}
	deleted := sink.Find("deleted children")
	if len(deleted) != 1 || deleted[0].Values["instanceUID"] != "uid-1" ||
		!slices.Equal(childrenOf(deleted[0]), []string{agentRequestGVKToken + " default/child-1"}) {
		t.Fatalf("deleted children line wrong: %s", sink.Raw())
	}

	mustAdvance(t, ctx, s)
	if recordExists(t, cl) {
		t.Fatal("record not deleted once no child was left")
	}
	if len(sink.Find("orphan sweep finished")) != 1 {
		t.Fatalf("want an orphan sweep finished line: %s", sink.Raw())
	}
}

func TestSweep_GoneThenRefreshedStartsOver(t *testing.T) {
	now := sweepNow
	cl := fake.NewClientBuilder().WithObjects(mkSweepRecord("uid-1", 10*time.Minute), mkAgentRequest("child-1", "uid-1")).Build()
	s := newSweeper(cl, &fakeProber{verdict: VerdictGone}, &now)

	mustSweep(t, context.Background(), s)
	// The reconciler wrote the record between the passes (still stale by now).
	rec := &unstructured.Unstructured{}
	rec.SetGroupVersionKind(configMapGVK)
	if err := cl.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: kropengine.LivenessRecordName("c1", "uid-1")}, rec); err != nil {
		t.Fatal(err)
	}
	setData(rec, map[string]string{dataLastReconciled: sweepNow.Add(-9 * time.Minute).Format(time.RFC3339)})
	if err := cl.Update(context.Background(), rec); err != nil {
		t.Fatal(err)
	}
	mustSweep(t, context.Background(), s)

	if !exists(t, cl, agentRequestGVK, "child-1") {
		t.Fatal("swept although the two gone verdicts were for different lastReconciled values")
	}
}

func TestSweep_AliveKept(t *testing.T) {
	now := sweepNow
	cl := fake.NewClientBuilder().WithObjects(mkSweepRecord("uid-1", 10*time.Minute), mkAgentRequest("child-1", "uid-1")).Build()
	s := newSweeper(cl, &fakeProber{verdict: VerdictAlive}, &now)
	lg, sink := testlog.New(1)
	ctx := log.IntoContext(context.Background(), lg)

	for range 3 {
		mustSweep(t, ctx, s)
	}

	if !exists(t, cl, agentRequestGVK, "child-1") || !recordExists(t, cl) {
		t.Fatal("an alive instance lost its child or record")
	}
	kept := sink.Find("kept stale liveness records")
	if len(kept) != 3 || kept[0].Level != 0 || kept[0].Values["count"] != float64(1) {
		t.Fatalf("want one default-level summary per pass: %s", sink.Raw())
	}
	if k := sink.Find("keeping stale liveness record"); len(k) == 0 || k[0].Level != 1 || k[0].Values["verdict"] != "alive" {
		t.Fatalf("want a V(1) line per kept record with its verdict: %s", sink.Raw())
	}
}

func TestSweep_SupersededDropsRecordKeepsChildren(t *testing.T) {
	now := sweepNow
	cl := fake.NewClientBuilder().WithObjects(mkSweepRecord("uid-1", 10*time.Minute), mkAgentRequest("child-1", "uid-1")).Build()
	s := newSweeper(cl, &fakeProber{verdict: VerdictSuperseded}, &now)

	mustSweep(t, context.Background(), s)

	if recordExists(t, cl) {
		t.Error("superseded record kept")
	}
	if !exists(t, cl, agentRequestGVK, "child-1") {
		t.Error("child deleted for a superseded instance")
	}
}

// The unproven fallback sweeps only what kcp no longer serves (the blueprint
// was deleted) and records that cannot be probed (written before ADR 0016). An
// outage, a 403 or a 5xx stays unproven and is never swept, however long it
// lasts.
func TestSweep_FallbackOnlyWhenUnservedOrUnidentified(t *testing.T) {
	for _, tc := range []struct {
		name          string
		verdict       Verdict
		noIdentity    bool
		age           time.Duration
		unprovenAfter time.Duration
		wantSwept     bool
	}{
		{"unserved, stale but young", VerdictUnserved, false, 6 * time.Minute, 168 * time.Hour, false},
		{"unserved, past the fallback", VerdictUnserved, false, 169 * time.Hour, 168 * time.Hour, true},
		{"unserved, fallback disabled", VerdictUnserved, false, 1000 * time.Hour, 0, false},
		{"outage, past the fallback", VerdictUnproven, false, 1000 * time.Hour, 168 * time.Hour, false},
		{"no identity, past the fallback", VerdictUnproven, true, 169 * time.Hour, 168 * time.Hour, true},
		{"no identity, fallback disabled", VerdictUnproven, true, 1000 * time.Hour, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := sweepNow
			rec := mkSweepRecord("uid-1", tc.age)
			if tc.noIdentity {
				unstructured.RemoveNestedField(rec.Object, "data", dataInstanceAPIVersion)
				unstructured.RemoveNestedField(rec.Object, "data", dataInstanceName)
			}
			cl := fake.NewClientBuilder().WithObjects(rec, mkAgentRequest("child-1", "uid-1")).Build()
			s := newSweeper(cl, &fakeProber{verdict: tc.verdict}, &now)
			s.UnprovenAfter = tc.unprovenAfter

			mustSweep(t, context.Background(), s)

			if swept := !exists(t, cl, agentRequestGVK, "child-1"); swept != tc.wantSwept {
				t.Fatalf("swept = %v, want %v", swept, tc.wantSwept)
			}
			if tc.wantSwept && recordOf(t, cl)[dataSweepBasis] != string(sweepBasisUnproven) {
				t.Fatalf("record = %v, want basis unproven", recordOf(t, cl))
			}
		})
	}
}

func TestSweep_NoProberProvesNothing(t *testing.T) {
	now := sweepNow
	cl := fake.NewClientBuilder().WithObjects(mkSweepRecord("uid-1", 10*time.Minute), mkAgentRequest("child-1", "uid-1")).Build()
	s := newSweeper(cl, nil, &now)

	mustSweep(t, context.Background(), s)
	mustSweep(t, context.Background(), s)

	if !exists(t, cl, agentRequestGVK, "child-1") {
		t.Fatal("swept without a prober")
	}
}

func TestSweep_OrderedByWave(t *testing.T) {
	now := sweepNow
	cl := fake.NewClientBuilder().WithObjects(
		mkSweepRecord("uid-1", 10*time.Minute),
		inWave(mkAgentRequest("w2", "uid-1"), 2, "test/hold"),
		inWave(mkAgentRequest("w1", "uid-1"), 1),
		mkAgentRequest("w0", "uid-1"), // applied before ADR 0015: wave 0
	).Build()
	s := newSweeper(cl, &fakeProber{verdict: VerdictGone}, &now)
	ctx := context.Background()

	mustSweep(t, ctx, s)
	mustSweep(t, ctx, s)
	if !terminating(t, cl, "w2") || terminating(t, cl, "w1") || terminating(t, cl, "w0") {
		t.Fatal("the first wave must be the highest only")
	}

	mustAdvance(t, ctx, s)
	if !exists(t, cl, agentRequestGVK, "w1") || terminating(t, cl, "w1") {
		t.Fatal("wave 1 deleted while wave 2 is still terminating")
	}

	release(t, cl, "w2")
	mustAdvance(t, ctx, s)
	if exists(t, cl, agentRequestGVK, "w1") || !exists(t, cl, agentRequestGVK, "w0") {
		t.Fatal("want wave 1 deleted and wave 0 kept")
	}

	mustAdvance(t, ctx, s)
	if exists(t, cl, agentRequestGVK, "w0") || !recordExists(t, cl) {
		t.Fatal("want wave 0 deleted and the record kept until a pass finds nothing")
	}

	mustAdvance(t, ctx, s)
	if recordExists(t, cl) {
		t.Fatal("record not deleted after the last wave")
	}
}

func TestSweep_MarksCommittedSweep(t *testing.T) {
	now := sweepNow
	cl := fake.NewClientBuilder().WithObjects(
		mkSweepRecord("uid-1", 10*time.Minute),
		inWave(mkAgentRequest("w1", "uid-1"), 1, "test/hold"),
	).Build()
	s := newSweeper(cl, &fakeProber{verdict: VerdictGone}, &now)

	mustSweep(t, context.Background(), s)
	if _, ok := recordOf(t, cl)[dataSweepStartedAt]; ok {
		t.Fatal("marked before any wave was deleted")
	}
	mustSweep(t, context.Background(), s)

	data := recordOf(t, cl)
	if data[dataSweepStartedAt] != sweepNow.Format(time.RFC3339) || data[dataSweepBasis] != string(sweepBasisProof) {
		t.Fatalf("record data = %v, want the sweep start and basis proof", data)
	}
}

func TestSweep_CommittedSweepSurvivesRestart(t *testing.T) {
	now := sweepNow
	cl := fake.NewClientBuilder().WithObjects(
		committed(mkSweepRecord("uid-1", 10*time.Minute), sweepBasisProof),
		mkAgentRequest("child-1", "uid-1"),
	).Build()
	p := &fakeProber{verdict: VerdictUnproven}
	// A fresh process: no memory of earlier passes, inside its startup grace.
	s := newSweeper(cl, p, &now)
	s.graceFrom = time.Time{}

	mustSweep(t, context.Background(), s) // anchors the grace period at now
	mustAdvance(t, context.Background(), s)
	if !exists(t, cl, agentRequestGVK, "child-1") {
		t.Fatal("continued a committed sweep inside the startup grace")
	}

	now = now.Add(5 * time.Minute)
	mustAdvance(t, context.Background(), s)

	if exists(t, cl, agentRequestGVK, "child-1") {
		t.Fatal("committed sweep not continued after a restart")
	}
	if p.calls != 0 {
		t.Fatalf("prober called %d times for a committed sweep", p.calls)
	}
}

func TestSweep_ReconcilerWriteStopsCommittedSweep(t *testing.T) {
	now := sweepNow
	cl := fake.NewClientBuilder().WithObjects(
		committed(mkSweepRecord("uid-1", 10*time.Minute), sweepBasisUnproven),
		inWave(mkAgentRequest("w1", "uid-1"), 1),
		mkAgentRequest("w0", "uid-1"),
	).Build()
	s := newSweeper(cl, &fakeProber{verdict: VerdictAlive}, &now)

	mustAdvance(t, context.Background(), s)
	if exists(t, cl, agentRequestGVK, "w1") {
		t.Fatal("committed sweep did not delete its next wave")
	}
	// The instance turns out alive: the reconciler rewrites the record.
	r := &Reconciler{Graph: graphOf(map[string]schema.GroupVersionKind{"agent": agentRequestGVK}), ProviderClient: cl, BlueprintName: testExport,
		Routing: map[string]kropengine.Target{"agent": kropengine.TargetProvider}}
	inst := mkInstance("inst-uid-1", false)
	if err := r.writeLivenessRecord(context.Background(), "c1", inst); err != nil {
		t.Fatal(err)
	}
	mustAdvance(t, context.Background(), s)
	mustSweep(t, context.Background(), s)

	if !exists(t, cl, agentRequestGVK, "w0") || !recordExists(t, cl) {
		t.Fatal("sweep continued after the reconciler wrote the record")
	}
}

func TestSweep_RereadSkipsRefreshedRecord(t *testing.T) {
	now := sweepNow
	name := kropengine.LivenessRecordName("c1", "uid-1")
	cl := fake.NewClientBuilder().WithObjects(mkSweepRecord("uid-1", 10*time.Minute), mkAgentRequest("child-1", "uid-1")).
		WithInterceptorFuncs(interceptor.Funcs{
			// The reconciler refreshes the record between the List and the sweep.
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if err := c.Get(ctx, key, obj, opts...); err != nil {
					return err
				}
				if u, ok := obj.(*unstructured.Unstructured); ok && key.Name == name {
					setData(u, map[string]string{dataLastReconciled: sweepNow.Format(time.RFC3339)})
				}

				return nil
			},
		}).Build()
	s := newSweeper(cl, &fakeProber{verdict: VerdictGone}, &now)

	mustSweep(t, context.Background(), s)
	mustSweep(t, context.Background(), s)

	if !exists(t, cl, agentRequestGVK, "child-1") {
		t.Fatal("swept a record that was refreshed after the List")
	}
}

func TestSweep_FailedListRestartsGrace(t *testing.T) {
	now := sweepNow
	failList := true
	cl := fake.NewClientBuilder().WithObjects(mkSweepRecord("uid-1", 10*time.Minute), mkAgentRequest("child-1", "uid-1")).
		WithInterceptorFuncs(interceptor.Funcs{
			List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if failList {
					return errors.New("kcp unreachable")
				}

				return c.List(ctx, list, opts...)
			},
		}).Build()
	p := &fakeProber{verdict: VerdictGone}
	s := newSweeper(cl, p, &now)

	if err := s.Sweep(context.Background()); err == nil {
		t.Fatal("want the List error returned")
	}
	failList = false
	now = sweepNow.Add(5*time.Minute - time.Second)
	mustSweep(t, context.Background(), s)
	if p.calls != 0 {
		t.Fatal("probed within the grace period that a failed List restarts")
	}
	now = sweepNow.Add(5 * time.Minute)
	mustSweep(t, context.Background(), s)
	if p.calls != 1 {
		t.Fatalf("prober calls = %d, want 1 once the grace period is over", p.calls)
	}
}

func TestSweep_StartupGracePeriod(t *testing.T) {
	now := sweepNow
	cl := fake.NewClientBuilder().WithObjects(mkSweepRecord("uid-1", 10*time.Minute), mkAgentRequest("child-1", "uid-1")).Build()
	p := &fakeProber{verdict: VerdictGone}
	s := newSweeper(cl, p, &now)
	s.graceFrom = sweepNow

	mustSweep(t, context.Background(), s)
	if p.calls != 0 {
		t.Fatal("probed inside the startup grace period")
	}
	now = sweepNow.Add(6 * time.Minute)
	mustSweep(t, context.Background(), s)
	if p.calls != 1 {
		t.Fatalf("prober calls = %d, want 1 after the grace period", p.calls)
	}
}

func TestSweep_RejectedDeleteRetriesSameWave(t *testing.T) {
	now := sweepNow
	rejected := false
	cl := fake.NewClientBuilder().WithObjects(
		mkSweepRecord("uid-1", 10*time.Minute),
		inWave(mkAgentRequest("w2", "uid-1"), 2),
		inWave(mkAgentRequest("w1", "uid-1"), 1),
	).WithInterceptorFuncs(interceptor.Funcs{
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if obj.GetName() == "w2" && !rejected {
				rejected = true

				return errors.New("admission webhook denied the request")
			}

			return c.Delete(ctx, obj, opts...)
		},
	}).Build()
	s := newSweeper(cl, &fakeProber{verdict: VerdictGone}, &now)
	lg, sink := testlog.New(0)
	ctx := log.IntoContext(context.Background(), lg)

	mustSweep(t, ctx, s)
	mustSweep(t, ctx, s)
	if !exists(t, cl, agentRequestGVK, "w2") || !exists(t, cl, agentRequestGVK, "w1") || !recordExists(t, cl) {
		t.Fatal("a rejected Delete must keep its wave, the lower waves and the record")
	}
	if f := sink.Find("orphan sweep could not delete a child"); len(f) != 1 || f[0].Level != 0 {
		t.Fatalf("want one default-level delete failure line: %s", sink.Raw())
	}

	mustAdvance(t, ctx, s)
	if exists(t, cl, agentRequestGVK, "w2") || !exists(t, cl, agentRequestGVK, "w1") {
		t.Fatal("want the same wave retried, and only that wave")
	}
	mustAdvance(t, ctx, s)
	if exists(t, cl, agentRequestGVK, "w1") {
		t.Fatal("wave 1 not deleted after wave 2")
	}
}

func TestSweep_SkipsLivenessRecordAsChild(t *testing.T) {
	now := sweepNow
	rec := mkSweepRecord("uid-1", 10*time.Minute)
	setData(rec, map[string]string{dataProviderChildGVKs: agentRequestGVKToken + ",/v1/ConfigMap"})
	cl := fake.NewClientBuilder().WithObjects(rec, inWave(mkAgentRequest("held", "uid-1"), 0, "test/hold")).Build()
	s := newSweeper(cl, &fakeProber{verdict: VerdictGone}, &now)

	mustSweep(t, context.Background(), s)
	mustSweep(t, context.Background(), s)
	mustAdvance(t, context.Background(), s)

	if !terminating(t, cl, "held") || !recordExists(t, cl) {
		t.Fatal("the record was deleted as a child of its own instance")
	}
}

func TestSweep_SweepsHostChildren(t *testing.T) {
	now := sweepNow
	rec := mkSweepRecord("uid-1", 10*time.Minute)
	setData(rec, map[string]string{dataHostChildGVKs: hostDeploymentGVKToken})
	provider := fake.NewClientBuilder().WithObjects(rec, mkAgentRequest("child-1", "uid-1")).Build()
	host := fake.NewClientBuilder().WithObjects(mkHostDeployment("host-child-1", "uid-1")).Build()
	s := newSweeper(provider, &fakeProber{verdict: VerdictGone}, &now)
	s.HostClient = host

	mustSweep(t, context.Background(), s)
	mustSweep(t, context.Background(), s)

	if exists(t, provider, agentRequestGVK, "child-1") || exists(t, host, hostDeploymentGVK, "host-child-1") {
		t.Fatal("want the provider and the host child swept in the same wave")
	}
}

func TestSweep_NilHostClientSkipsHostSweep(t *testing.T) {
	now := sweepNow
	rec := mkSweepRecord("uid-1", 10*time.Minute)
	setData(rec, map[string]string{dataHostChildGVKs: hostDeploymentGVKToken})
	provider := fake.NewClientBuilder().WithObjects(rec, mkAgentRequest("child-1", "uid-1")).Build()
	s := newSweeper(provider, &fakeProber{verdict: VerdictGone}, &now)

	mustSweep(t, context.Background(), s)
	mustSweep(t, context.Background(), s)
	mustAdvance(t, context.Background(), s)

	if exists(t, provider, agentRequestGVK, "child-1") || recordExists(t, provider) {
		t.Fatal("want the provider child and the record swept without a host client")
	}
}

func TestSweep_SkipsUnparseable(t *testing.T) {
	now := sweepNow
	cl := fake.NewClientBuilder().WithObjects(
		mkRecord("krop-live-garbage", "uid-3", "not-a-timestamp"), mkAgentRequest("child-3", "uid-3"),
		mkRecord("krop-live-empty", "uid-4", ""),
	).Build()
	s := newSweeper(cl, &fakeProber{verdict: VerdictGone}, &now)
	lg, sink := testlog.New(0)

	mustSweep(t, log.IntoContext(context.Background(), lg), s)
	mustSweep(t, log.IntoContext(context.Background(), lg), s)

	if n := len(sink.Find("skipping unparseable liveness record")); n != 4 {
		t.Fatalf("want 2 default-level unparseable lines per pass, got %d: %s", n, sink.Raw())
	}
	if !exists(t, cl, configMapGVK, "krop-live-garbage") || !exists(t, cl, agentRequestGVK, "child-3") || !exists(t, cl, configMapGVK, "krop-live-empty") {
		t.Fatal("an unparseable record or its child was deleted")
	}
}

func TestSweep_FreshRecordUntouched(t *testing.T) {
	now := sweepNow
	cl := fake.NewClientBuilder().WithObjects(mkSweepRecord("uid-2", time.Minute), mkAgentRequest("child-2", "uid-2")).Build()
	p := &fakeProber{verdict: VerdictGone}
	s := newSweeper(cl, p, &now)
	lg, sink := testlog.New(2)

	mustSweep(t, log.IntoContext(context.Background(), lg), s)

	if p.calls != 0 || !exists(t, cl, agentRequestGVK, "child-2") {
		t.Fatal("a fresh record was probed or swept")
	}
	if f := sink.Find("liveness record fresh"); len(f) != 1 || f[0].Level != 2 {
		t.Fatalf("want one V(2) fresh line: %s", sink.Raw())
	}
}

// Stopping the manager cancels a pass in flight; that is not a failure worth an
// error line.
func TestSweep_StopLogsNoError(t *testing.T) {
	listing := make(chan struct{}, 1)
	cl := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		List: func(ctx context.Context, _ client.WithWatch, _ client.ObjectList, _ ...client.ListOption) error {
			select {
			case listing <- struct{}{}:
			default:
			}
			<-ctx.Done()

			return ctx.Err()
		},
	}).Build()
	s := &Sweeper{ProviderClient: cl, StaleAfter: time.Minute, SweepInterval: 10 * time.Millisecond}
	lg, sink := testlog.New(0)
	ctx, cancel := context.WithCancel(log.IntoContext(context.Background(), lg))
	done := make(chan error)
	go func() { done <- s.Start(ctx) }()

	<-listing
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Start: %v", err)
	}
	if strings.Contains(sink.Raw(), `"error"`) {
		t.Fatalf("stopping logged an error: %s", sink.Raw())
	}
}

// The reconciler can rewrite a committed record while a pass lists the
// children; that pass must not delete another wave (final review).
func TestSweep_CommittedSweepRechecksRecordBeforeDeleting(t *testing.T) {
	now := sweepNow
	rewritten := false
	cl := fake.NewClientBuilder().WithObjects(
		committed(mkSweepRecord("uid-1", 10*time.Minute), sweepBasisProof),
		inWave(mkAgentRequest("w1", "uid-1"), 1),
	).WithInterceptorFuncs(interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if err := c.List(ctx, list, opts...); err != nil {
				return err
			}
			// The instance is alive after all: the reconciler writes the record
			// right after the sweeper listed the children.
			if strings.TrimSuffix(list.GetObjectKind().GroupVersionKind().Kind, "List") == "AgentRequest" && !rewritten {
				rewritten = true
				r := &Reconciler{Graph: graphOf(map[string]schema.GroupVersionKind{"agent": agentRequestGVK}), ProviderClient: c,
					BlueprintName: testExport, Routing: map[string]kropengine.Target{"agent": kropengine.TargetProvider}}
				if err := r.writeLivenessRecord(ctx, "c1", mkInstance("inst-uid-1", false)); err != nil {
					t.Fatal(err)
				}
			}

			return nil
		},
	}).Build()
	s := newSweeper(cl, &fakeProber{verdict: VerdictAlive}, &now)

	mustAdvance(t, context.Background(), s)

	if !rewritten {
		t.Fatal("test setup: the record was not rewritten")
	}
	if !exists(t, cl, agentRequestGVK, "w1") {
		t.Fatal("deleted a wave after the reconciler rewrote the record")
	}
}
