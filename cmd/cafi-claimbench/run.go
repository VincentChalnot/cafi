package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/jackc/pgx/v5/pgxpool"
)

type options struct {
	schema  string
	scale   scale
	claims  int
	explain bool
	sweep   bool
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: cafi-claimbench migrate|roundtrip|gen|measure|drop [flags]")
	}
	cmd, args := args[0], args[1:]
	var o options
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	fs.StringVar(&o.schema, "schema", "claimbench", "schema of the test database to work in (must start with claimbench)")
	o.scale.flags(fs)
	fs.IntVar(&o.claims, "claims", 100, "claims measured per operation")
	fs.BoolVar(&o.explain, "explain", false, "print EXPLAIN (ANALYZE, BUFFERS) of one claim of each kind")
	fs.BoolVar(&o.sweep, "sweep", false, "time the policy sweep first, then claim (it changes the queue: skipped rows stay skipped)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	pool, err := open(ctx, o.schema)
	if err != nil {
		return err
	}
	defer pool.Close()
	d := db.New(pool)
	switch cmd {
	case "migrate":
		t := time.Now()
		err := d.RunMigrations(ctx)
		fmt.Printf("migrations up: %.1f s\n", time.Since(t).Seconds())
		return err
	case "roundtrip":
		// The last migration down and up again on the populated schema.
		t := time.Now()
		if err := d.Down(ctx); err != nil {
			return err
		}
		fmt.Printf("last migration down: %.1f s\n", time.Since(t).Seconds())
		t = time.Now()
		err := d.RunMigrations(ctx)
		fmt.Printf("and up again: %.1f s\n", time.Since(t).Seconds())
		return err
	case "gen":
		return generate(ctx, pool, o.scale)
	case "measure":
		return measure(ctx, d, pool, o)
	case "drop":
		_, err := pool.Exec(ctx, "DROP SCHEMA IF EXISTS "+o.schema+" CASCADE")
		return err
	}
	return fmt.Errorf("unknown command %q", cmd)
}

// open connects to the dedicated test database only, in a private schema.
func open(ctx context.Context, schema string) (*pgxpool.Pool, error) {
	if !strings.HasPrefix(schema, "claimbench") {
		return nil, errors.New("the schema name must start with claimbench")
	}
	dsn := os.Getenv("DATABASE_URL")
	testDB := os.Getenv("PARADEDB_TEST_DB")
	u, err := url.Parse(dsn)
	if err != nil || dsn == "" || testDB == "" || strings.TrimPrefix(u.Path, "/") != testDB {
		return nil, errors.New("DATABASE_URL must point at the dedicated test database (PARADEDB_TEST_DB)")
	}
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	defer admin.Close()
	if _, err := admin.Exec(ctx, "CREATE EXTENSION IF NOT EXISTS pg_search"); err != nil {
		return nil, err
	}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS "+schema); err != nil {
		return nil, err
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	cfg.MaxConns = 8
	return pgxpool.NewWithConfig(ctx, cfg)
}
