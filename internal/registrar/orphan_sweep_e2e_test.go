// Copyright BWI GmbH and krop-controller contributors
// SPDX-License-Identifier: Apache-2.0

package registrar_test

// Orphan sweep against real kcp (ADR 0016), with the waveapp blueprint: two
// provider children in two delete waves (`dependent` before `base`).
//
//   - Unbind: kcp deletes the instance and waits for krop's finalizer, which
//     deletes the children. No sweeper is involved.
//   - Finalizer stripped while krop is down (the only real orphan): kept while
//     the virtual workspace is unreachable; once it answers, swept on proof,
//     in wave order, and the liveness record last.
//   - Blueprint deleted: kcp cannot prove anything, so nothing is swept until
//     the unproven fallback.
//   - Blueprint deleted and restored: nothing is swept, and the instance is
//     reconciled again.

import (
	"context"
	"errors"
	"net"
	"time"

	"github.com/go-logr/logr/funcr"
	"github.com/kcp-dev/logicalcluster/v3"
	"github.com/kcp-dev/multicluster-provider/envtest"
	apisv1alpha2 "github.com/kcp-dev/sdk/apis/apis/v1alpha2"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	kropctrl "go.opendefense.cloud/krop-controller/internal/controller"
	kropengine "go.opendefense.cloud/krop-controller/internal/engine"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const (
	waveAppBlueprintPath = "../../test/fixtures/blueprint-waveapp-rgd.yaml"
	waveAppBindingPath   = "../../test/fixtures/apibinding-waveapp.yaml"
	// testHold is a finalizer the test puts on a child to keep its wave open.
	testHold = "test.krop.opendefense.cloud/hold"
)

var (
	agentGVK     = schema.GroupVersionKind{Group: "fulfil.krop.opendefense.cloud", Version: "v1alpha1", Kind: "AgentRequest"}
	configMapGVK = schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"}
	waveAppGVK   = schema.GroupVersionKind{Group: "krop.opendefense.cloud", Version: "v1alpha1", Kind: "WaveApp"}
)

func waveAppHarnessOptions() harnessOptions {
	return harnessOptions{
		blueprintFile: waveAppBlueprintPath,
		blueprintObj:  "waveapp",
		exportName:    "waveapps.krop.opendefense.cloud",
		instanceGVK:   waveAppGVK,
		instanceList:  schema.GroupVersionKind{Group: waveAppGVK.Group, Version: waveAppGVK.Version, Kind: "WaveAppList"},
		bindingFile:   waveAppBindingPath,
		bindingName:   "waveapps",
	}
}

// waveApp is one WaveApp instance and the names of what krop made for it.
type waveApp struct {
	path      logicalcluster.Path
	name      string
	uid       string
	base      string // AgentRequest, the lower wave
	dependent string // ConfigMap, the higher wave
	record    string
}

// sweepTest bundles a harness with the helpers the specs share.
type sweepTest struct {
	ctx context.Context
	h   *dynamicHarness
}

// createWaveApp creates an instance in the consumer and waits until both
// provider children and the liveness record exist.
func (t *sweepTest) createWaveApp(path logicalcluster.Path, cluster, name string) *waveApp {
	GinkgoHelper()
	inst := &unstructured.Unstructured{}
	inst.SetGroupVersionKind(waveAppGVK)
	inst.SetNamespace("default")
	inst.SetName(name)
	Expect(unstructured.SetNestedField(inst.Object, "eu", "spec", "region")).To(Succeed())
	Expect(t.h.cli.Cluster(path).Create(t.ctx, inst)).To(Succeed())
	app := &waveApp{
		path:      path,
		name:      name,
		uid:       t.h.getInstanceUID(t.ctx, path, name),
		base:      kropengine.ProviderChildName(cluster, name, "eu-base"),
		dependent: kropengine.ProviderChildName(cluster, name, "eu-dependent"),
	}
	app.record = kropengine.LivenessRecordName(cluster, app.uid)
	envtest.Eventually(GinkgoT(), func() (bool, string) {
		switch {
		case !t.exists(agentGVK, app.base):
			return false, "base not created"
		case !t.exists(configMapGVK, app.dependent):
			return false, "dependent not created"
		case !t.exists(configMapGVK, app.record):
			return false, "liveness record not written"
		}

		return true, ""
	}, wait.ForeverTestTimeout, 200*time.Millisecond, "instance never materialized")

	return app
}

// get returns a provider-workspace object, or nil when it does not exist.
func (t *sweepTest) get(gvk schema.GroupVersionKind, name string) *unstructured.Unstructured {
	GinkgoHelper()
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(gvk)
	err := t.h.providerClient.Get(t.ctx, client.ObjectKey{Namespace: "default", Name: name}, u)
	if apierrors.IsNotFound(err) {
		return nil
	}
	Expect(err).NotTo(HaveOccurred())

	return u
}

func (t *sweepTest) exists(gvk schema.GroupVersionKind, name string) bool {
	GinkgoHelper()

	return t.get(gvk, name) != nil
}

// untouched reports whether the object exists and is not being deleted.
func (t *sweepTest) untouched(gvk schema.GroupVersionKind, name string) bool {
	GinkgoHelper()
	u := t.get(gvk, name)

	return u != nil && u.GetDeletionTimestamp() == nil
}

func (t *sweepTest) terminating(gvk schema.GroupVersionKind, name string) bool {
	GinkgoHelper()
	u := t.get(gvk, name)

	return u != nil && u.GetDeletionTimestamp() != nil
}

// allUntouched reports whether the app's children and record all exist and
// none is being deleted.
func (t *sweepTest) allUntouched(app *waveApp) bool {
	GinkgoHelper()

	return t.untouched(agentGVK, app.base) && t.untouched(configMapGVK, app.dependent) && t.untouched(configMapGVK, app.record)
}

func (t *sweepTest) lastReconciled(app *waveApp) string {
	GinkgoHelper()
	rec := t.get(configMapGVK, app.record)
	Expect(rec).NotTo(BeNil(), "liveness record missing")
	last, _, _ := unstructured.NestedString(rec.Object, "data", "lastReconciled")

	return last
}

// setFinalizers replaces a provider child's finalizers.
func (t *sweepTest) setFinalizers(gvk schema.GroupVersionKind, name string, finalizers ...string) {
	GinkgoHelper()
	u := t.get(gvk, name)
	Expect(u).NotTo(BeNil())
	u.SetFinalizers(finalizers)
	Expect(t.h.providerClient.Update(t.ctx, u)).To(Succeed())
}

// deleteWithoutKrop deletes the instance while krop is not running and strips
// krop's finalizer by hand, then starts krop again: the one way to orphan
// children.
func (t *sweepTest) deleteWithoutKrop(app *waveApp) {
	GinkgoHelper()
	export := t.h.opts.exportName
	t.h.sup.Stop(export)
	Eventually(func() bool { return t.h.sup.Running(export) }).Should(BeFalse())
	inst := &unstructured.Unstructured{}
	inst.SetGroupVersionKind(waveAppGVK)
	Expect(t.h.cli.Cluster(app.path).Get(t.ctx, client.ObjectKey{Namespace: "default", Name: app.name}, inst)).To(Succeed())
	Expect(t.h.cli.Cluster(app.path).Delete(t.ctx, inst)).To(Succeed())
	Expect(t.h.cli.Cluster(app.path).Patch(t.ctx, inst,
		client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`)))).To(Succeed())
	Eventually(func() bool {
		err := t.h.cli.Cluster(app.path).Get(t.ctx, client.ObjectKey{Namespace: "default", Name: app.name}, inst)

		return apierrors.IsNotFound(err)
	}, 10*time.Second).Should(BeTrue(), "instance not gone after its finalizer was stripped")
	t.h.sup.Ensure(t.h.rootCtx, export)
}

// deleteBlueprint deletes the blueprint; the registrar deletes its APIExport,
// and krop stops serving it (as cmd/controller's OnDeleted does).
func (t *sweepTest) deleteBlueprint() {
	GinkgoHelper()
	t.h.reg.OnDeleted = func(export string) { t.h.sup.Stop(export) }
	bp := &unstructured.Unstructured{}
	bp.SetGroupVersionKind(schema.GroupVersionKind{Group: "krop.opendefense.cloud", Version: "v1alpha1", Kind: "ResourceGraphDefinition"})
	Expect(t.h.providerClient.Get(t.ctx, client.ObjectKey{Name: t.h.opts.blueprintObj}, bp)).To(Succeed())
	Expect(t.h.providerClient.Delete(t.ctx, bp)).To(Succeed())
	_, err := t.h.reg.Reconcile(t.ctx, reconcile.Request{Name: t.h.opts.blueprintObj})
	Expect(err).NotTo(HaveOccurred())
	Expect(t.h.sup.Running(t.h.opts.exportName)).To(BeFalse())
}

// startSweeper runs a Sweeper with test timings until the spec ends, and
// returns a func that stops it. A nil cfg probes with the harness's config; a
// zero interval is one second.
func (t *sweepTest) startSweeper(unprovenAfter, interval time.Duration, cfg *rest.Config) (stop func()) {
	GinkgoHelper()
	if cfg == nil {
		cfg = t.h.cfg
	}
	if interval == 0 {
		interval = time.Second
	}
	s := &kropctrl.Sweeper{
		ProviderClient:  t.h.providerClient,
		Prober:          &kropctrl.VirtualWorkspaceProber{ProviderClient: t.h.providerClient, Config: cfg},
		RecordNamespace: "default",
		StaleAfter:      3 * time.Second, // the harness requeues a live instance every second
		SweepInterval:   interval,
		UnprovenAfter:   unprovenAfter,
	}
	// V(1) shows every kept record's verdict and reason when a spec fails.
	logger := funcr.New(func(prefix, args string) { GinkgoWriter.Println(prefix, args) }, funcr.Options{Verbosity: 1})
	ctx, cancel := context.WithCancel(log.IntoContext(t.ctx, logger))
	done := make(chan struct{})
	go func() {
		defer GinkgoRecover()
		defer close(done)
		Expect(s.Start(ctx)).To(Succeed())
	}()
	stop = func() { cancel(); <-done }
	DeferCleanup(stop)

	return stop
}

var _ = Describe("Orphan sweep against kcp", func() {
	var t *sweepTest

	BeforeEach(func() {
		t = &sweepTest{ctx: context.Background()}
		t.h = startDynamicHarness(t.ctx, waveAppHarnessOptions())
		DeferCleanup(func() { t.h.cancel() })
	})

	It("leaves an unbind to krop's finalizer, which deletes everything without the sweeper", func() {
		app := t.createWaveApp(t.h.consumerPath, t.h.consumerWS.Spec.Cluster, "unbound")

		t.h.unbindConsumer(t.ctx, t.h.consumerPath)

		envtest.Eventually(GinkgoT(), func() (bool, string) {
			switch {
			case t.exists(configMapGVK, app.dependent), t.exists(agentGVK, app.base):
				return false, "children still exist"
			case t.exists(configMapGVK, app.record):
				return false, "liveness record still exists"
			}
			binding := &apisv1alpha2.APIBinding{}
			if err := t.h.cli.Cluster(t.h.consumerPath).Get(t.ctx, client.ObjectKey{Name: "waveapps"}, binding); !apierrors.IsNotFound(err) {
				return false, "binding still exists"
			}

			return true, ""
		}, 30*time.Second, 200*time.Millisecond, "unbind did not clean up through the finalizer")
	})

	It("keeps an orphan while kcp is unreachable, then sweeps it on proof in wave order", func() {
		orphan := t.createWaveApp(t.h.consumerPath, t.h.consumerWS.Spec.Cluster, "orphan")
		livePath, liveWS := t.h.bindConsumer(t.ctx)
		live := t.createWaveApp(livePath, liveWS.Spec.Cluster, "live")
		t.setFinalizers(configMapGVK, orphan.dependent, testHold)

		t.deleteWithoutKrop(orphan)

		By("an unreachable virtual workspace proves nothing, and the unproven fallback does not apply to it")
		unreachable := rest.CopyConfig(t.h.cfg)
		unreachable.Dial = func(context.Context, string, string) (net.Conn, error) {
			return nil, errors.New("virtual workspace unreachable")
		}
		stop := t.startSweeper(time.Second, 0, unreachable)
		Consistently(func() bool { return t.allUntouched(orphan) }, 10*time.Second, 250*time.Millisecond).
			Should(BeTrue(), "swept although kcp could not be asked")
		stop()

		By("a reachable virtual workspace proves the instance gone: the highest wave goes first")
		t.startSweeper(0, 0, nil)
		Eventually(func() bool { return t.terminating(configMapGVK, orphan.dependent) }, 20*time.Second, 250*time.Millisecond).
			Should(BeTrue(), "the dependent wave was never deleted")
		Consistently(func() bool {
			return t.untouched(agentGVK, orphan.base) && t.untouched(configMapGVK, orphan.record)
		}, 5*time.Second, 250*time.Millisecond).Should(BeTrue(), "the base wave or the record went while the dependent wave was still deleting")

		By("once the dependent wave is gone, the base wave and then the record go")
		t.setFinalizers(configMapGVK, orphan.dependent)
		Eventually(func() bool {
			return !t.exists(configMapGVK, orphan.dependent) && !t.exists(agentGVK, orphan.base) && !t.exists(configMapGVK, orphan.record)
		}, 20*time.Second, 250*time.Millisecond).Should(BeTrue(), "the sweep did not finish")

		Expect(t.allUntouched(live)).To(BeTrue(), "a live instance in another consumer lost something")
	})

	It("keeps a deleted blueprint's children until the unproven fallback", func() {
		app := t.createWaveApp(t.h.consumerPath, t.h.consumerWS.Spec.Cluster, "unserved")

		t.deleteBlueprint()
		t.startSweeper(25*time.Second, 0, nil)

		Consistently(func() bool { return t.allUntouched(app) }, 15*time.Second, 250*time.Millisecond).
			Should(BeTrue(), "swept a deleted blueprint's instance before the fallback")
		Eventually(func() bool {
			return !t.exists(configMapGVK, app.dependent) && !t.exists(agentGVK, app.base) && !t.exists(configMapGVK, app.record)
		}, 40*time.Second, 250*time.Millisecond).Should(BeTrue(), "the fallback never swept")
	})

	It("keeps everything when a deleted blueprint is restored", func() {
		app := t.createWaveApp(t.h.consumerPath, t.h.consumerWS.Spec.Cluster, "restored")
		// Passes 200ms apart, so the sweeper probes all through the restore:
		// first there is no endpoint slice (unproven), then kcp serves the
		// instance again (alive) until krop has rewritten its record.
		t.startSweeper(0, 200*time.Millisecond, nil)

		t.deleteBlueprint()
		time.Sleep(8 * time.Second) // the record goes stale and is probed while the export is gone
		before := t.lastReconciled(app)
		applyFile(t.ctx, t.h.cli, t.h.providerPath, t.h.opts.blueprintFile)
		_, err := t.h.reg.Reconcile(t.ctx, reconcile.Request{Name: t.h.opts.blueprintObj})
		Expect(err).NotTo(HaveOccurred())

		Consistently(func() bool { return t.allUntouched(app) }, 15*time.Second, 250*time.Millisecond).
			Should(BeTrue(), "swept an instance whose blueprint came back")
		Expect(t.lastReconciled(app)).NotTo(Equal(before), "the instance was not reconciled again after the restore")
	})
})
