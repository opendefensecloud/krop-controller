// Copyright BWI GmbH and krop-controller contributors
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	kropengine "go.opendefense.cloud/krop-controller/internal/engine"
)

// Sweeper reclaims the provider and host children of instances that are gone
// without their finalizer having run (ADR 0016).
//
// Normally an instance's children are deleted by its finalizer, in reverse
// delete waves (ADR 0015); kcp waits for that finalizer on unbind and on
// workspace deletion too. Children orphan only when the finalizer is removed
// by hand while krop is not running. Provider and host children cannot carry
// an owner reference to a consumer instance, so the Sweeper finds them through
// the instance's liveness record: a ConfigMap in the provider workspace that
// the reconciler rewrites on every pass (see liveness.go).
//
// A record that has not been rewritten for StaleAfter only means "krop has not
// reconciled this instance lately". That is also what a kcp outage, a broken
// virtual workspace, a failing reconcile or a deleted blueprint look like, so
// staleness alone never deletes anything. For each stale record the Sweeper
// asks kcp (Prober) about the instance:
//
//   - alive: keep.
//   - superseded (same name, new UID): delete the record only; the children
//     are named after the instance and now belong to the new one.
//   - gone: sweep, once two consecutive passes say so for the same
//     lastReconciled.
//   - unserved (the blueprint was deleted), or a record without the instance
//     fields: keep, until the record is older than UnprovenAfter (0 never).
//   - unproven otherwise (an outage, 403, 5xx): keep, at any age.
//
// A sweep deletes the highest wave of children first and moves on only once
// it is gone, like the finalizer does. When the first wave is deleted the
// record is marked (sweepStartedAt, sweepBasis), so the sweep finishes without
// being proven again, also after a restart. Committed sweeps advance every
// deletionRequeue; a reconciler write drops the mark and stops the sweep.
//
// Guards against acting on stale information: no pass acts within StaleAfter
// of the process start or of a failed record List (every live instance gets a
// full StaleAfter to rewrite its record), and a record is read again right
// before it is acted on.
type Sweeper struct {
	// ProviderClient reads the liveness records and deletes provider children.
	ProviderClient client.Client
	// HostClient deletes host children; nil when the host target is disabled.
	HostClient client.Client
	// Discovery per target (provider, host) lets a sweep list a child kind the
	// target serves only in another version by now. May be nil.
	Discovery map[kropengine.Target]discovery.DiscoveryInterface
	// Prober asks kcp whether an instance still exists. Nil proves nothing:
	// every stale record is unproven.
	Prober InstanceProber
	// RecordNamespace holds the liveness records. Defaults to "default".
	RecordNamespace string
	// StaleAfter is how old a record must be before its instance is probed,
	// and the startup grace period. It must comfortably exceed the reconciler's
	// requeue interval.
	StaleAfter time.Duration
	// SweepInterval is how often stale records are evaluated.
	SweepInterval time.Duration
	// UnprovenAfter is how old an unserved record, or one without the instance
	// fields, must be before it is swept without proof; 0 never sweeps without
	// proof. Other unproven records are never swept.
	UnprovenAfter time.Duration
	// Clock is injectable for tests; defaults to time.Now.
	Clock func() time.Time

	// graceFrom anchors the grace period: set on start and on a failed List.
	graceFrom time.Time
	// goneOnce remembers, per record name, the lastReconciled for which one
	// pass already found the instance gone. Only the Start goroutine uses it.
	goneOnce map[string]time.Time
}

// action is what a pass does with a stale record.
type action int

const (
	actionKeep action = iota
	actionSweep
	actionDropRecord
)

// decision is the outcome of evaluating one stale record.
type decision struct {
	action  action
	verdict Verdict
	basis   sweepBasis
	reason  string
}

func (s *Sweeper) now() time.Time {
	if s.Clock != nil {
		return s.Clock()
	}

	return time.Now()
}

func (s *Sweeper) recordNamespace() string {
	if s.RecordNamespace != "" {
		return s.RecordNamespace
	}

	return defaultRecordNamespace
}

// Start evaluates stale records every SweepInterval and advances committed
// sweeps every deletionRequeue, until ctx is cancelled. It is a
// controller-runtime Runnable. A failed pass is logged, not returned.
func (s *Sweeper) Start(ctx context.Context) error {
	l := log.FromContext(ctx).WithName("orphan-sweeper")
	ctx = log.IntoContext(ctx, l)
	interval := s.SweepInterval
	if interval <= 0 {
		interval = time.Minute
	}
	s.graceFrom = s.now()
	evaluate := time.NewTicker(interval)
	defer evaluate.Stop()
	advance := time.NewTicker(deletionRequeue)
	defer advance.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-evaluate.C:
			if err := s.Sweep(ctx); err != nil && ctx.Err() == nil {
				l.Error(err, "sweep pass failed")
			}
		case <-advance.C:
			if err := s.advance(ctx); err != nil && ctx.Err() == nil {
				l.Error(err, "advancing orphan sweeps failed")
			}
		}
	}
}

// Sweep runs one evaluation pass: it advances committed sweeps and decides on
// every stale record.
func (s *Sweeper) Sweep(ctx context.Context) error {
	return s.pass(ctx, true)
}

// advance advances committed sweeps only.
func (s *Sweeper) advance(ctx context.Context) error {
	return s.pass(ctx, false)
}

func (s *Sweeper) pass(ctx context.Context, evaluate bool) error {
	l := log.FromContext(ctx)
	now := s.now()
	if s.graceFrom.IsZero() {
		s.graceFrom = now
	}
	records, err := s.listRecords(ctx)
	if err != nil {
		// Records we could not read may have missed refreshes meanwhile: give
		// every instance a full StaleAfter again before acting.
		s.graceFrom = now

		return err
	}
	if now.Sub(s.graceFrom) < s.StaleAfter {
		l.V(1).Info("orphan sweeper in grace period", "until", s.graceFrom.Add(s.StaleAfter))

		return nil
	}

	kept := 0
	seen := map[string]bool{}
	for i := range records {
		rec, err := parseLivenessRecord(&records[i])
		if err != nil {
			if evaluate {
				l.Info("skipping unparseable liveness record", "record", records[i].GetName(), "error", err.Error())
			}

			continue
		}
		seen[rec.obj.GetName()] = true
		rl := l.WithValues("record", rec.obj.GetName(), "instanceUID", rec.target.UID, "cluster", rec.target.Cluster, "export", rec.target.Export)
		rctx := log.IntoContext(ctx, rl)
		switch {
		case !rec.sweepStartedAt.IsZero():
			s.sweepWave(rctx, rec)
		case !evaluate:
		case now.Sub(rec.lastReconciled) <= s.StaleAfter:
			delete(s.goneOnce, rec.obj.GetName())
			rl.V(2).Info("liveness record fresh", "lastReconciled", rec.lastReconciled)
		default:
			if s.act(rctx, rec, s.decide(ctx, rec, now), now) == actionKeep {
				kept++
			}
		}
	}
	if !evaluate {
		return nil
	}
	for name := range s.goneOnce {
		if !seen[name] {
			delete(s.goneOnce, name)
		}
	}
	if kept > 0 {
		l.Info("kept stale liveness records", "count", kept)
	}

	return nil
}

func (s *Sweeper) listRecords(ctx context.Context) ([]unstructured.Unstructured, error) {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(configMapGVK.GroupVersion().WithKind("ConfigMapList"))
	if err := s.ProviderClient.List(ctx, list, client.InNamespace(s.recordNamespace()),
		client.MatchingLabels{kropengine.LabelLiveness: "true"}); err != nil {
		return nil, fmt.Errorf("listing liveness records: %w", err)
	}

	return list.Items, nil
}

// decide asks kcp about a stale record's instance and decides what to do.
func (s *Sweeper) decide(ctx context.Context, rec livenessRecord, now time.Time) decision {
	res := ProbeResult{Verdict: VerdictUnproven, Reason: "no prober configured"}
	if s.Prober != nil {
		res = s.Prober.Probe(ctx, rec.target)
	}
	name := rec.obj.GetName()
	d := decision{verdict: res.Verdict, reason: res.Reason}
	switch res.Verdict {
	case VerdictAlive:
		delete(s.goneOnce, name)
	case VerdictSuperseded:
		delete(s.goneOnce, name)
		d.action = actionDropRecord
	case VerdictGone:
		if seen, ok := s.goneOnce[name]; ok && seen.Equal(rec.lastReconciled) {
			d.action, d.basis = actionSweep, sweepBasisProof
		} else {
			if s.goneOnce == nil {
				s.goneOnce = map[string]time.Time{}
			}
			s.goneOnce[name] = rec.lastReconciled
			d.reason += "; confirming on the next pass"
		}
	default:
		delete(s.goneOnce, name)
		// The fallback acts only where kcp no longer serves the API (the
		// blueprint was deleted) or the record cannot be probed. An outage, a 403
		// or a 5xx never deletes, however long it lasts.
		fallback := res.Verdict == VerdictUnserved || !rec.target.identified()
		if fallback && s.UnprovenAfter > 0 && now.Sub(rec.lastReconciled) > s.UnprovenAfter {
			d.action, d.basis = actionSweep, sweepBasisUnproven
		}
	}

	return d
}

// act carries out a decision and returns the action taken.
func (s *Sweeper) act(ctx context.Context, rec livenessRecord, d decision, now time.Time) action {
	l := log.FromContext(ctx)
	if d.action == actionKeep {
		l.V(1).Info("keeping stale liveness record", "verdict", string(d.verdict), "reason", d.reason, "age", now.Sub(rec.lastReconciled).Round(time.Second).String())

		return actionKeep
	}
	current, ok := s.reread(ctx, rec)
	if !ok {
		l.V(1).Info("liveness record changed before the sweep; re-evaluating next pass")
		delete(s.goneOnce, rec.obj.GetName())

		return actionKeep
	}
	if d.action == actionDropRecord {
		l.Info("dropping superseded liveness record", "reason", d.reason)
		s.deleteRecord(ctx, current)

		return actionDropRecord
	}
	l.Info("sweeping orphaned instance", "basis", string(d.basis), "reason", d.reason, "age", now.Sub(rec.lastReconciled).Round(time.Second).String())
	current.sweepBasis = d.basis
	s.sweepWave(ctx, current)

	return actionSweep
}

// reread reads the record again and reports whether it is unchanged since rec
// was listed: still there, same lastReconciled, still not committed.
func (s *Sweeper) reread(ctx context.Context, rec livenessRecord) (livenessRecord, bool) {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(configMapGVK)
	if err := s.ProviderClient.Get(ctx, client.ObjectKeyFromObject(rec.obj), obj); err != nil {
		return livenessRecord{}, false
	}
	current, err := parseLivenessRecord(obj)
	if err != nil || !current.lastReconciled.Equal(rec.lastReconciled) || !current.sweepStartedAt.IsZero() {
		return livenessRecord{}, false
	}

	return current, true
}

// sweepWave advances one sweep by one step: it deletes the highest wave of
// the instance's remaining children, or the record once none is left. A sweep
// that has not started yet is marked on the record first; if that write fails
// (the reconciler wrote the record meanwhile), nothing is deleted.
func (s *Sweeper) sweepWave(ctx context.Context, rec livenessRecord) {
	l := log.FromContext(ctx)
	children, failure := s.lister(rec).list(ctx, rec.kinds, rec.target.UID)
	if failure != nil {
		l.Info("orphan sweep could not list children", "target", string(failure.target), "error", failure.err.Error())

		return
	}
	if len(children) == 0 {
		if s.deleteRecord(ctx, rec) {
			l.Info("orphan sweep finished")
		}

		return
	}
	if rec.sweepStartedAt.IsZero() {
		if err := s.markStarted(ctx, rec); err != nil {
			l.Info("orphan sweep not started: could not mark the liveness record", "error", err.Error())

			return
		}
	} else if !s.unchanged(ctx, rec) {
		// The reconciler wrote the record while the children were listed: the
		// instance is alive after all. (markStarted checks this for a new sweep.)
		l.Info("orphan sweep stopped: the liveness record changed")

		return
	}
	wave, inWave := highestWave(children)
	l.V(1).Info("orphan sweep wave", "wave", wave, "nodes", waitingNodes(inWave))
	if f := deleteWave(ctx, s.clients(), inWave, func() {}); f != nil {
		l.Info("orphan sweep could not delete a child", "target", string(f.child.target),
			"child", kropengine.GVKString(f.child.gvk)+" "+f.child.obj.GetName(), "error", f.err.Error())
	}
}

// unchanged reports whether the record still has the resourceVersion it was
// listed with. An error counts as changed, so nothing is deleted.
func (s *Sweeper) unchanged(ctx context.Context, rec livenessRecord) bool {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(configMapGVK)
	if err := s.ProviderClient.Get(ctx, client.ObjectKeyFromObject(rec.obj), obj); err != nil {
		return false
	}

	return obj.GetResourceVersion() == rec.obj.GetResourceVersion()
}

// markStarted records on the liveness record that its sweep has started. The
// Update carries the listed resourceVersion, so it fails if the reconciler
// wrote the record since.
func (s *Sweeper) markStarted(ctx context.Context, rec livenessRecord) error {
	obj := rec.obj.DeepCopy()
	data, _, _ := unstructured.NestedStringMap(obj.Object, "data")
	data[dataSweepStartedAt] = s.now().UTC().Format(time.RFC3339)
	data[dataSweepBasis] = string(rec.sweepBasis)
	if err := unstructured.SetNestedStringMap(obj.Object, data, "data"); err != nil {
		return err
	}

	return s.ProviderClient.Update(ctx, obj)
}

// deleteRecord deletes the record if it is unchanged since it was read.
func (s *Sweeper) deleteRecord(ctx context.Context, rec livenessRecord) bool {
	rv := rec.obj.GetResourceVersion()
	err := s.ProviderClient.Delete(ctx, rec.obj, client.Preconditions{ResourceVersion: &rv})
	if client.IgnoreNotFound(err) != nil {
		log.FromContext(ctx).Info("could not delete liveness record", "error", err.Error())

		return false
	}
	delete(s.goneOnce, rec.obj.GetName())

	return true
}

// clients returns the targets a sweep deletes in: provider, and host when set.
// Consumer children are left to kcp's garbage collection.
func (s *Sweeper) clients() map[kropengine.Target]client.Client {
	clients := map[kropengine.Target]client.Client{kropengine.TargetProvider: s.ProviderClient}
	if s.HostClient != nil {
		clients[kropengine.TargetHost] = s.HostClient
	}

	return clients
}

// lister lists a record's children, skipping the record itself: it carries
// the instance-uid label too, and a ConfigMap child kind would list it.
func (s *Sweeper) lister(rec livenessRecord) childLister {
	return childLister{
		clients: s.clients(),
		discovery: func(_ context.Context, target kropengine.Target) (discovery.DiscoveryInterface, error) {
			return s.Discovery[target], nil
		},
		skip: func(target kropengine.Target, gvk schema.GroupVersionKind, obj *unstructured.Unstructured) bool {
			return target == kropengine.TargetProvider && gvk.GroupKind() == configMapGVK.GroupKind() &&
				obj.GetNamespace() == rec.obj.GetNamespace() && obj.GetName() == rec.obj.GetName()
		},
	}
}
