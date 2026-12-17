package testdb

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Barrier holds writes matching a test trigger at a precise point in the
// transaction. Wait observes the actual lock chain, not an elapsed delay.
type Barrier struct {
	t    testing.TB
	conn *pgxpool.Conn
}

// Hold installs a row trigger, for example "BEFORE INSERT ON foo FOR EACH ROW WHEN (...)".
// The advisory lock key is private to the test schema.
func Hold(t testing.TB, pool *pgxpool.Pool, trigger string) *Barrier {
	t.Helper()
	ctx := context.Background()
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	b := &Barrier{t: t, conn: conn}
	t.Cleanup(b.Release)
	if _, err := conn.Exec(ctx, `CREATE FUNCTION block_write() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
   PERFORM pg_advisory_xact_lock(current_schema()::regnamespace::int, 0);
   RETURN NEW;
 END $$`); err != nil {
		t.Fatal(err)
	}
	// Committed before the barrier closes: the trigger's DDL lock must not block the writers it is meant to hold.
	if _, err := conn.Exec(ctx, `CREATE TRIGGER hold_write `+trigger+` EXECUTE FUNCTION block_write()`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `BEGIN`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_xact_lock(current_schema()::regnamespace::int, 0)`); err != nil {
		t.Fatal(err)
	}
	return b
}

// Wait blocks until n sessions are waiting on this barrier or on one of its waiters.
func (b *Barrier) Wait(n int) {
	b.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for {
		if _, err := b.conn.Exec(ctx, `SELECT pg_stat_clear_snapshot()`); err != nil {
			b.t.Fatal(err)
		}
		var ready bool
		err := b.conn.QueryRow(ctx, `WITH RECURSIVE blocked(pid) AS (
    SELECT pg_backend_pid()
    UNION
    SELECT a.pid FROM pg_stat_activity a JOIN blocked b ON b.pid = ANY(pg_blocking_pids(a.pid))
  ) SELECT count(*) > $1 FROM blocked`, n).Scan(&ready)
		if err != nil {
			b.t.Fatalf("waiting for %d blocked writers: %v", n, err)
		}
		if ready {
			return
		}
	}
}

func (b *Barrier) Release() {
	if b.conn == nil {
		return
	}
	if _, err := b.conn.Exec(context.Background(), `ROLLBACK`); err != nil {
		b.t.Error(err)
	}
	b.conn.Release()
	b.conn = nil
}
