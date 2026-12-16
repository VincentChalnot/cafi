package main

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestScheduleSpecs(t *testing.T) {
	loc := time.FixedZone("x", 3600)
	at := func(h, m int) time.Time { return time.Date(2026, 3, 10, h, m, 0, 0, loc) }
	nightly, err := parseSchedule("03:00")
	if err != nil {
		t.Fatal(err)
	}
	if got := nightly(at(1, 0)); !got.Equal(at(3, 0)) {
		t.Errorf("before the slot: %s", got)
	}
	if got := nightly(at(3, 0)); !got.Equal(at(3, 0).AddDate(0, 0, 1)) {
		t.Errorf("at the slot the next one is tomorrow's: %s", got)
	}
	if got := nightly(at(23, 59)); !got.Equal(at(3, 0).AddDate(0, 0, 1)) {
		t.Errorf("after the slot: %s", got)
	}
	every, err := parseSchedule("6h")
	if err != nil || !every(at(1, 0)).Equal(at(7, 0)) {
		t.Errorf("interval: %v", err)
	}
	for _, bad := range []string{"", "tomorrow", "30s", "25:00", "3"} {
		if _, err := parseSchedule(bad); err == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
}

func TestAScheduledScanSurvivesFailuresAndStopsWithItsContext(t *testing.T) {
	clock := time.Date(2026, 3, 10, 12, 0, 0, 0, time.UTC)
	now := func() time.Time { return clock }
	var waits []time.Duration
	ctx, cancel := context.WithCancel(context.Background())
	var runs int
	scan := func() error {
		runs++
		clock = clock.Add(time.Minute) // a scan takes a minute
		switch runs {
		case 1:
			return errors.New("server unreachable")
		case 4:
			cancel()
		}
		return nil
	}
	wait := func(_ context.Context, d time.Duration) bool {
		waits = append(waits, d)
		clock = clock.Add(d)
		return ctx.Err() == nil
	}
	every, _ := parseSchedule("6h")
	if err := runScheduled(ctx, every, true, 15*time.Minute, scan, now, wait); err != nil {
		t.Fatal(err)
	}
	// Run now (fails), retried after 15 minutes (the retry comes before the next
	// slot), then every 6 hours counted from the start of the previous scan; the
	// last wait is the one the cancellation interrupts.
	if runs != 4 {
		t.Fatalf("runs: %d", runs)
	}
	slot := 6*time.Hour - time.Minute
	if len(waits) != 4 || waits[0] != 15*time.Minute || waits[1] != slot || waits[2] != slot || waits[3] != slot {
		t.Errorf("waits: %v", waits)
	}
}
