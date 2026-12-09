// Copyright BWI GmbH and krop-controller contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"flag"
	"testing"
	"time"
)

func parseSweepFlags(t *testing.T, args ...string) *sweepConfig {
	t.Helper()
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	cfg := registerSweepFlags(fs)
	if err := fs.Parse(args); err != nil {
		t.Fatalf("parsing %v: %v", args, err)
	}

	return cfg
}

func TestSweepConfig_Defaults(t *testing.T) {
	got := *parseSweepFlags(t)
	want := sweepConfig{Enabled: true, StaleAfter: 5 * time.Minute, Interval: time.Minute, UnprovenAfter: 168 * time.Hour}
	if got != want {
		t.Fatalf("defaults = %+v, want %+v", got, want)
	}
	if err := got.validate(requeueInterval); err != nil {
		t.Fatalf("defaults do not validate: %v", err)
	}
}

func TestSweepConfig_Flags(t *testing.T) {
	got := *parseSweepFlags(t, "--orphan-sweep-enabled=false", "--orphan-sweep-stale-after=10m",
		"--orphan-sweep-interval=30s", "--orphan-sweep-unproven-after=0")
	want := sweepConfig{Enabled: false, StaleAfter: 10 * time.Minute, Interval: 30 * time.Second, UnprovenAfter: 0}
	if got != want {
		t.Fatalf("parsed = %+v, want %+v", got, want)
	}
}

func TestSweepConfig_Validate(t *testing.T) {
	ok := sweepConfig{Enabled: true, StaleAfter: 5 * time.Minute, Interval: time.Minute, UnprovenAfter: 168 * time.Hour}
	for _, tc := range []struct {
		name    string
		mutate  func(*sweepConfig)
		wantErr bool
	}{
		{"defaults", func(*sweepConfig) {}, false},
		{"stale-after below twice the requeue interval", func(c *sweepConfig) { c.StaleAfter = 59 * time.Second }, true},
		{"stale-after exactly twice the requeue interval", func(c *sweepConfig) { c.StaleAfter = time.Minute; c.UnprovenAfter = 0 }, false},
		{"interval zero", func(c *sweepConfig) { c.Interval = 0 }, true},
		{"unproven-after below stale-after", func(c *sweepConfig) { c.UnprovenAfter = time.Minute }, true},
		{"unproven-after negative", func(c *sweepConfig) { c.UnprovenAfter = -time.Hour }, true},
		{"unproven-after disabled", func(c *sweepConfig) { c.UnprovenAfter = 0 }, false},
		{"disabled sweeper is not validated", func(c *sweepConfig) { c.Enabled = false; c.Interval = 0 }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := ok
			tc.mutate(&c)
			if err := c.validate(30 * time.Second); (err != nil) != tc.wantErr {
				t.Fatalf("validate(%+v) = %v, wantErr %v", c, err, tc.wantErr)
			}
		})
	}
}
