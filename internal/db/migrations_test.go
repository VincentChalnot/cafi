package db

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/testdb"
)

// schemaSnapshot lists every column of every table of the current schema
// (goose's bookkeeping table excluded), in a stable order.
func schemaSnapshot(t *testing.T, d *DB) string {
	t.Helper()
	rows, err := d.Pool.Query(context.Background(),
		`SELECT table_name, column_name, data_type, is_nullable, coalesce(column_default, ''), is_identity
		   FROM information_schema.columns
		  WHERE table_schema = current_schema() AND table_name <> 'goose_db_version'
		  ORDER BY table_name, ordinal_position`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var sb strings.Builder
	for rows.Next() {
		var a, b, c, e, f, g string
		if err := rows.Scan(&a, &b, &c, &e, &f, &g); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&sb, "%s.%s %s null=%s default=%s identity=%s\n", a, b, c, e, f, g)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return sb.String()
}

func constraintSnapshot(t *testing.T, d *DB) string {
	t.Helper()
	rows, err := d.Pool.Query(context.Background(),
		`SELECT conrelid::regclass::text, conname, contype, pg_get_constraintdef(oid)
		   FROM pg_constraint
		  WHERE connamespace = current_schema()::regnamespace AND conrelid::regclass::text <> 'goose_db_version'
		  ORDER BY 1, 2`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var sb strings.Builder
	for rows.Next() {
		var a, b, c, e string
		if err := rows.Scan(&a, &b, &c, &e); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&sb, "%s %s %s %s\n", a, b, c, e)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return sb.String()
}

// Every migration must apply, roll back and apply again: up, down to
// the empty schema, up. The schema after the second "up" must equal the one
// after the first.
func TestMigrationsUpDownUp(t *testing.T) {
	ctx := context.Background()
	d := New(testdb.Pool(t))

	entries, err := migrationsFS.ReadDir(migrationsDir)
	if err != nil {
		t.Fatal(err)
	}
	n := len(entries)
	if n == 0 {
		t.Fatal("no embedded migrations")
	}

	if err := d.Up(ctx); err != nil {
		t.Fatalf("first up: %v", err)
	}
	cols1, cons1 := schemaSnapshot(t, d), constraintSnapshot(t, d)
	if !strings.Contains(cols1, "file_paths.filename") {
		t.Fatalf("schema after up lacks file_paths:\n%s", cols1)
	}

	for i := range n {
		if err := d.Down(ctx); err != nil {
			t.Fatalf("down %d/%d: %v", i+1, n, err)
		}
	}
	if left := schemaSnapshot(t, d); left != "" {
		t.Fatalf("tables left after rolling back every migration:\n%s", left)
	}

	if err := d.Up(ctx); err != nil {
		t.Fatalf("second up: %v", err)
	}
	cols2, cons2 := schemaSnapshot(t, d), constraintSnapshot(t, d)
	if cols1 != cols2 {
		t.Errorf("columns differ after up/down/up:\n--- first\n%s--- second\n%s", cols1, cols2)
	}
	if cons1 != cons2 {
		t.Errorf("constraints differ after up/down/up:\n--- first\n%s--- second\n%s", cons1, cons2)
	}
}
