// Copyright BWI GmbH and krop-controller contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"flag"
	"fmt"
	"time"
)

// sweepConfig configures the orphan sweeper (ADR 0016).
type sweepConfig struct {
	// Enabled runs the sweeper. Liveness records are written either way.
	Enabled bool
	// StaleAfter is how long a record may go unrefreshed before its instance
	// is probed; also the startup grace period.
	StaleAfter time.Duration
	// Interval is how often stale records are evaluated.
	Interval time.Duration
	// UnprovenAfter is how old the record of an instance kcp no longer serves
	// (its blueprint was deleted) must be before it is swept without proof; 0
	// disables that fallback.
	UnprovenAfter time.Duration
}

// registerSweepFlags registers the orphan sweeper flags on fs.
func registerSweepFlags(fs *flag.FlagSet) *sweepConfig {
	c := &sweepConfig{}
	fs.BoolVar(&c.Enabled, "orphan-sweep-enabled", true,
		"Run the orphan sweeper, which deletes the provider and host children of instances kcp proves gone.")
	fs.DurationVar(&c.StaleAfter, "orphan-sweep-stale-after", 5*time.Minute,
		"How long an instance's liveness record may go unrefreshed before the sweeper asks kcp whether the instance still exists. Also the startup grace period. At least twice the requeue interval (1m).")
	fs.DurationVar(&c.Interval, "orphan-sweep-interval", time.Minute,
		"How often the sweeper evaluates stale liveness records.")
	fs.DurationVar(&c.UnprovenAfter, "orphan-sweep-unproven-after", 168*time.Hour,
		"Sweep an instance whose blueprint was deleted (kcp no longer serves it, so nothing proves it gone) once its record is this old. An outage never deletes. 0 never sweeps without proof.")

	return c
}

// validate checks the config against the reconciler's requeue interval, the
// longest a live instance normally goes without refreshing its record.
func (c sweepConfig) validate(requeue time.Duration) error {
	if !c.Enabled {
		return nil
	}
	var errs []error
	if c.StaleAfter < 2*requeue {
		errs = append(errs, fmt.Errorf("--orphan-sweep-stale-after=%s must be at least %s (twice the requeue interval)", c.StaleAfter, 2*requeue))
	}
	if c.Interval <= 0 {
		errs = append(errs, fmt.Errorf("--orphan-sweep-interval=%s must be positive", c.Interval))
	}
	if c.UnprovenAfter != 0 && c.UnprovenAfter < c.StaleAfter {
		errs = append(errs, fmt.Errorf("--orphan-sweep-unproven-after=%s must be 0 or at least --orphan-sweep-stale-after", c.UnprovenAfter))
	}

	return errors.Join(errs...)
}

// logFields are the startup log fields describing the config.
func (c sweepConfig) logFields() []any {
	return []any{
		"orphanSweepEnabled", c.Enabled,
		"orphanSweepStaleAfter", c.StaleAfter.String(),
		"orphanSweepInterval", c.Interval.String(),
		"orphanSweepUnprovenAfter", c.UnprovenAfter.String(),
	}
}
