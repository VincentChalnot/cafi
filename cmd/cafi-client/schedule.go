package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"
)

// A schedule says when the next scan is due, given when the last one was due or
// ended. "03:00" is every day at that local time (the nightly rescan of the
// plan); "6h" is every six hours.
type schedule func(after time.Time) time.Time

func parseSchedule(spec string) (schedule, error) {
	spec = strings.TrimSpace(spec)
	if t, err := time.Parse("15:04", spec); err == nil {
		return func(after time.Time) time.Time {
			next := time.Date(after.Year(), after.Month(), after.Day(), t.Hour(), t.Minute(), 0, 0, after.Location())
			if !next.After(after) {
				next = time.Date(after.Year(), after.Month(), after.Day()+1, t.Hour(), t.Minute(), 0, 0, after.Location())
			}
			return next
		}, nil
	}
	if d, err := time.ParseDuration(spec); err == nil {
		if d < time.Minute {
			return nil, fmt.Errorf("--schedule %q: an interval under a minute is not a rescan", spec)
		}
		return func(after time.Time) time.Time { return after.Add(d) }, nil
	}
	return nil, fmt.Errorf("--schedule %q: use a time of day (03:00, local) or an interval (6h)", spec)
}

// runScheduled scans on a schedule until ctx ends. A scan that fails (the server
// is down, a volume is not mounted) is tried again after retry, or at the next
// slot if that comes first: a rescan never stops the schedule.
func runScheduled(ctx context.Context, next schedule, runNow bool, retry time.Duration, scan func() error, now func() time.Time, wait func(context.Context, time.Duration) bool) error {
	due := next(now())
	if runNow {
		due = now()
	}
	for {
		if d := due.Sub(now()); d > 0 {
			log.Printf("Next scan at %s", due.Format("2006-01-02 15:04"))
			if !wait(ctx, d) {
				return nil
			}
		}
		if ctx.Err() != nil {
			return nil
		}
		start := now()
		err := scan()
		if errors.Is(err, errInterrupted) {
			return err // a signal stopped it: the process is going away, no retry
		}
		due = next(start)
		if err != nil {
			log.Printf("Scan failed: %v", err)
			if r := now().Add(retry); r.Before(due) {
				due = r
				log.Printf("Trying again in %s", retry)
			}
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
