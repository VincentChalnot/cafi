package db

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// Transient reports a failure that disappears when the same transaction is run
// again: a serialization failure or a detected deadlock.
func Transient(err error) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && (pg.Code == "40001" || pg.Code == "40P01")
}

// transientRetries bounds RetryTransient: a conflict that outlives them is not
// transient and the caller must report it.
const transientRetries = 5

// RetryTransient runs fn, again after a short growing pause while it fails with
// a Transient error. fn must be idempotent: all of its effects roll back with
// the failure.
func RetryTransient(ctx context.Context, fn func() error) error {
	delay := 20 * time.Millisecond
	for attempt := 1; ; attempt++ {
		err := fn()
		if err == nil || !Transient(err) || attempt >= transientRetries {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(delay):
		}
		delay *= 2
	}
}
