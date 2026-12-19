package main

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// The policy of the instance the benchmark mimics: projects and dependency
// directories are not indexed, and a few prefixes are left alone.
var benchPolicy = db.ContentPolicy{
	SkipProjects: true,
	SkipSources:  []string{"", "nas"},
	SkipPrefixes: []string{"a1/b1", "a2"},
}

type stats struct {
	n                        int
	p50, p95, max, mean, tot time.Duration
}

func summarize(ds []time.Duration) stats {
	if len(ds) == 0 {
		return stats{}
	}
	s := slices.Clone(ds)
	slices.Sort(s)
	var tot time.Duration
	for _, d := range s {
		tot += d
	}
	at := func(q float64) time.Duration { return s[min(len(s)-1, int(q*float64(len(s))))] }
	return stats{n: len(s), p50: at(0.50), p95: at(0.95), max: s[len(s)-1], mean: tot / time.Duration(len(s)), tot: tot}
}

func ms(d time.Duration) string { return fmt.Sprintf("%.1f", float64(d)/float64(time.Millisecond)) }

type op struct {
	name string
	// call claims one row; nil when nothing is claimable.
	call func(ctx context.Context, tag string) (*db.Claim, error)
	// reset puts the rows claimed under tag back where they were.
	reset string
}

func measure(ctx context.Context, d *db.DB, pool *pgxpool.Pool, o options) error {
	var nas, laptop *int
	if err := pool.QueryRow(ctx, `SELECT (SELECT id FROM sources WHERE code = 'nas'), (SELECT id FROM sources WHERE code = 'laptop')`).Scan(&nas, &laptop); err != nil || nas == nil {
		return fmt.Errorf("no benchmark data in this schema (run gen first): %v", err)
	}
	ops := []op{
		{"ClaimPull", func(ctx context.Context, tag string) (*db.Claim, error) {
			return d.ClaimPull(ctx, tag, []int{*nas}, benchPolicy, 1<<30)
		}, `status = 'pending'`},
		{"ClaimLocal", func(ctx context.Context, tag string) (*db.Claim, error) {
			return d.ClaimLocal(ctx, tag, benchPolicy)
		}, `status = 'pending'`},
		{"ClaimStaged", func(ctx context.Context, tag string) (*db.Claim, error) {
			return d.ClaimStaged(ctx, tag)
		}, `status = 'staged'`},
	}
	if o.sweep {
		if err := measureSweep(ctx, d, pool); err != nil {
			return err
		}
	}
	fmt.Printf("%-13s %6s %9s %9s %9s %9s %s\n", "operation", "n", "p50 ms", "p95 ms", "max ms", "mean ms", "claimed")
	for _, op := range ops {
		tag := "bench-" + strings.ToLower(op.name)
		var ds []time.Duration
		claimed := 0
		for range o.claims {
			t := time.Now()
			c, err := op.call(ctx, tag)
			ds = append(ds, time.Since(t))
			if err != nil {
				return fmt.Errorf("%s: %w", op.name, err)
			}
			if c != nil {
				claimed++
			}
		}
		// A poll that finds nothing is timed like the others: it is what a worker pays when the queue holds nothing for it.
		st := summarize(ds)
		fmt.Printf("%-13s %6d %9s %9s %9s %9s %d\n", op.name, st.n, ms(st.p50), ms(st.p95), ms(st.max), ms(st.mean), claimed)
		if _, err := pool.Exec(ctx, `UPDATE index_queue SET `+op.reset+`, locked_by = NULL, locked_at = NULL, claim_id = NULL WHERE locked_by = $1`, tag); err != nil {
			return err
		}
	}
	if o.explain {
		return explainClaims(ctx, pool, ops, nas)
	}
	return nil
}

func measureSweep(ctx context.Context, d *db.DB, pool *pgxpool.Pool) error {
	var times []time.Duration
	var skipped, revived int64
	for i := range 3 {
		t := time.Now()
		s, r, err := d.PolicySweep(ctx, benchPolicy)
		if err != nil {
			return err
		}
		times = append(times, time.Since(t))
		if i == 0 {
			skipped, revived = s, r
		}
	}
	fmt.Printf("PolicySweep   first pass %s ms (%d skipped, %d revived), next passes %s and %s ms\n", ms(times[0]), skipped, revived, ms(times[1]), ms(times[2]))
	return nil
}

// capture is a pgx tracer that keeps the last claim statement and its arguments.
type capture struct {
	sql  string
	args []any
}

func (c *capture) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if !strings.HasPrefix(data.SQL, "EXPLAIN") && strings.Contains(data.SQL, "FOR UPDATE") && strings.Contains(data.SQL, "SKIP LOCKED") {
		c.sql, c.args = data.SQL, data.Args
	}
	return ctx
}
func (c *capture) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// explainClaims prints the plan of one claim of each kind, run for real inside a
// transaction that is rolled back.
func explainClaims(ctx context.Context, pool *pgxpool.Pool, ops []op, nas *int) error {
	cfg := pool.Config()
	cap := &capture{}
	cfg.ConnConfig.Tracer = cap
	cfg.MaxConns = 2
	tp, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer tp.Close()
	td := db.New(tp)
	for _, op := range ops {
		o := op
		cap.sql = ""
		switch o.name {
		case "ClaimPull":
			_, _ = td.ClaimPull(ctx, "bench-explain", []int{*nas}, benchPolicy, 1<<30)
		case "ClaimLocal":
			_, _ = td.ClaimLocal(ctx, "bench-explain", benchPolicy)
		case "ClaimStaged":
			_, _ = td.ClaimStaged(ctx, "bench-explain")
		}
		if cap.sql == "" {
			fmt.Printf("\n== %s: no claim statement was issued (no source could be claimed from)\n", o.name)
			continue
		}
		tx, err := tp.Begin(ctx)
		if err != nil {
			return err
		}
		rows, err := tx.Query(ctx, "EXPLAIN (ANALYZE, BUFFERS) "+cap.sql, cap.args...)
		if err != nil {
			_ = tx.Rollback(ctx)
			return err
		}
		fmt.Printf("\n== EXPLAIN (ANALYZE, BUFFERS) %s\n", o.name)
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				return err
			}
			fmt.Println(line)
		}
		rows.Close()
		_ = tx.Rollback(ctx)
		// The real claim above left a row leased by the tracer pool: put it back.
		if _, err := pool.Exec(ctx, `UPDATE index_queue SET `+o.reset+`, locked_by = NULL, locked_at = NULL, claim_id = NULL WHERE locked_by = 'bench-explain'`); err != nil {
			return err
		}
	}
	return nil
}
