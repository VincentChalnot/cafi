package db

import (
	"context"
	"reflect"
	"testing"

	"github.com/VincentChalnot/cafi/internal/testdb"
)

// A folder is claimed only when none of its direct children is still waiting (delayed or not) or being worked on: not a
// grandchild, not a sibling whose name starts like it, not a child of another source, not a child already finished.
func TestClassificationClaimWaitsForDirectChildrenOnly(t *testing.T) {
	ctx := context.Background()
	d := New(testdb.Pool(t))
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	owner, _ := d.CreateUser(ctx, "owner")
	s1, err := d.CreateSource(ctx, owner, "one", 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	s2, err := d.CreateSource(ctx, owner, "two", 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	type row struct {
		src      int
		path     string
		depth    int
		status   string
		priority int
		delayed  bool
	}
	for _, r := range []row{
		{s1, "", 0, "pending", 100, false}, // blocked by every depth-1 row below
		{s1, "a", 1, "pending", 100, false},
		{s1, "a/x", 2, "pending", 100, false},
		{s1, "a b", 1, "pending", 100, false}, // starts like "a" but is not below it
		{s1, "ab", 1, "pending", 100, false},
		{s1, "é", 1, "pending", 100, false}, // multi-byte parent
		{s1, "é/日本", 2, "processing", 100, false},
		{s1, "g", 1, "pending", 100, false},
		{s1, "g/h/i", 3, "pending", 100, false}, // g/h is not queued: a grandchild does not block g
		{s1, "k", 1, "pending", 100, false},
		{s1, "k/done", 2, "done", 100, false}, // finished children do not block
		{s1, "k/failed", 2, "failed", 100, false},
		{s1, "k/skipped", 2, "skipped", 100, false},
		{s1, "d", 1, "pending", 100, false},
		{s1, "d/later", 2, "pending", 100, true}, // a delayed child still blocks
		{s1, "urgent", 1, "pending", 10, false},  // priority goes first
		{s2, "", 0, "pending", 100, false},       // the children of the other source are not its own
	} {
		if _, err := d.Pool.Exec(ctx, `
			INSERT INTO classify_queue (source_id, path, depth, status, priority, available_after)
			VALUES ($1, $2, $3, $4, $5, CASE WHEN $6 THEN now() + interval '1 hour' ELSE now() - interval '1 minute' END)`,
			r.src, r.path, r.depth, r.status, r.priority, r.delayed); err != nil {
			t.Fatal(err)
		}
	}
	type key struct {
		src  int
		path string
	}
	// claims takes every folder that can be taken, finishing each at once, and returns them in order.
	claims := func() []key {
		t.Helper()
		var got []key
		for {
			c, err := d.ClaimClassification(ctx, "t")
			if err != nil {
				t.Fatal(err)
			}
			if c == nil {
				return got
			}
			got = append(got, key{c.SourceID, c.Path})
			if err := d.FinishClassification(ctx, c.SourceID, c.Path, "done", ""); err != nil {
				t.Fatal(err)
			}
		}
	}
	want := []key{{s1, "urgent"}, {s1, "g/h/i"}, {s1, "a/x"}, {s1, "a"}, {s1, "a b"}, {s1, "ab"}, {s1, "g"}, {s1, "k"}, {s2, ""}}
	if got := claims(); !reflect.DeepEqual(got, want) {
		t.Fatalf("claimed %v, want %v", got, want)
	}
	// "é" waits for its child being worked on, "d" for its delayed one, the root for both.
	if _, err := d.Pool.Exec(ctx, `UPDATE classify_queue SET status = 'done' WHERE source_id = $1 AND path = 'é/日本'`, s1); err != nil {
		t.Fatal(err)
	}
	if got, want := claims(), []key{{s1, "é"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("after the child is done: claimed %v, want %v", got, want)
	}
	if _, err := d.Pool.Exec(ctx, `UPDATE classify_queue SET available_after = now() - interval '1 second' WHERE source_id = $1 AND path = 'd/later'`, s1); err != nil {
		t.Fatal(err)
	}
	if got, want := claims(), []key{{s1, "d/later"}, {s1, "d"}, {s1, ""}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("once the delay is over: claimed %v, want %v", got, want)
	}
}
