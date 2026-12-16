package main

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/fixtures"
	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
)

// The client state must travel. Moving the SQLite state file to another
// machine (a container on the NAS), with the same source path and the same
// content, must make the next scan a no-op: nothing is rehashed, nothing is
// sent. The same holds after `source update-path` if the path ever changes.
// Moving a source to a place that is not there must never be read as "all
// files deleted".
func TestMigrationLock(t *testing.T) {
	root := filepath.Join(t.TempDir(), "home")
	m, err := fixtures.Generate(root, 42)
	if err != nil {
		t.Fatal(err)
	}
	const source = "home"

	// --- Machine A: first scan sends every file, as the manifest says.
	recA, addrA := startRecorder(t)
	stateA := filepath.Join(t.TempDir(), "machine-a", "cafi.db")
	useMachine(t, stateA, addrA, "token-a")
	runCLI(t, sourceAddCmd(), source, root)
	// Concurrent senders on the stream (the default parallelism).
	if err := runScan(context.Background(), scanOptions{Parallelism: 4}); err != nil {
		t.Fatalf("first scan: %v", err)
	}
	events := recA.take()
	if len(events) != len(m.Files) {
		t.Fatalf("first scan sent %d events, fixtures have %d files", len(events), len(m.Files))
	}
	for _, e := range events {
		f := m.File(e.GetPath())
		switch {
		case f == nil:
			t.Fatalf("event for unknown path %q", e.GetPath())
		case e.GetEventType() != cafiv1.EventType_EVENT_TYPE_UPSERT:
			t.Errorf("%s: event type %v", f.Path, e.GetEventType())
		case e.GetBlake3() != f.Blake3 || e.GetSize() != f.Size || e.GetMtime() != f.Mtime || e.GetMimeType() != f.MimeSniffed:
			t.Errorf("%s: event %v does not match the manifest %+v", f.Path, e, f)
		}
	}
	baseline := dumpState(t, stateA, source)
	if len(baseline) != len(m.Files) {
		t.Fatalf("state has %d rows, want %d", len(baseline), len(m.Files))
	}
	for p, row := range baseline {
		if !strings.HasSuffix(row, "|sent") {
			t.Fatalf("%s: not acknowledged in the state (%s)", p, row)
		}
	}
	// Control: the same machine rescans to nothing.
	if err := scan(false); err != nil {
		t.Fatal(err)
	}
	if ev := recA.take(); len(ev) != 0 {
		t.Fatalf("rescan on the same machine sent %d events", len(ev))
	}

	// --- Machine B: state file copied, tree rebuilt from scratch at the
	// same path (new inodes, same content, same mtimes).
	recB, addrB := startRecorder(t)
	stateB := filepath.Join(t.TempDir(), "machine-b", "cafi.db")
	copyFile(t, stateA, stateB)
	backup := filepath.Join(t.TempDir(), "backup")
	copyTree(t, root, backup)
	if err := os.RemoveAll(root); err != nil {
		t.Fatal(err)
	}
	copyTree(t, backup, root)

	// Tripwire: same size and mtime, different bytes. A client that rehashed
	// everything would notice and send an event; an incremental one cannot.
	const tripwire = "Documents/Recettes de cuisine/ratatouille.txt"
	tw := filepath.Join(root, filepath.FromSlash(tripwire))
	info, err := os.Stat(tw)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tw, make([]byte, info.Size()), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(tw, info.ModTime(), info.ModTime()); err != nil {
		t.Fatal(err)
	}

	useMachine(t, stateB, addrB, "token-b") // a new server address and token are the only changes
	if err := scan(false); err != nil {
		t.Fatalf("scan on machine B: %v", err)
	}
	if ev := recB.take(); len(ev) != 0 {
		t.Fatalf("scan after moving the state sent %d events (first: %v)", len(ev), ev[0])
	}
	if got := dumpState(t, stateB, source); !reflect.DeepEqual(got, baseline) {
		t.Fatal("the state changed although nothing did")
	}

	// --- update-path: the tree moves, the state does not.
	moved := filepath.Join(t.TempDir(), "elsewhere", "home")
	copyTree(t, root, moved)
	runCLI(t, sourceUpdatePathCmd(), source, moved)
	if err := scan(false); err != nil {
		t.Fatalf("scan after update-path: %v", err)
	}
	if ev := recB.take(); len(ev) != 0 {
		t.Fatalf("scan after update-path sent %d events (first: %v)", len(ev), ev[0])
	}
	if got := dumpState(t, stateB, source); !reflect.DeepEqual(got, baseline) {
		t.Fatal("update-path changed the state")
	}

	// A real change after the move is still seen, and only that one.
	changed := filepath.Join(moved, "Notes", "todo.txt")
	if err := os.WriteFile(changed, []byte("- tout nouveau\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	later := time.Unix(m.File("Notes/todo.txt").Mtime+3600, 0)
	if err := os.Chtimes(changed, later, later); err != nil {
		t.Fatal(err)
	}
	if err := scan(false); err != nil {
		t.Fatal(err)
	}
	ev := recB.take()
	if len(ev) != 1 || ev[0].GetPath() != "Notes/todo.txt" || ev[0].GetEventType() != cafiv1.EventType_EVENT_TYPE_UPSERT || ev[0].GetBlake3() == m.File("Notes/todo.txt").Blake3 {
		t.Fatalf("modified file: events %v", ev)
	}
	baseline = dumpState(t, stateB, source)

	// --- A source path that is not there (volume not mounted) must not be
	// taken for a mass deletion.
	notMounted := filepath.Join(t.TempDir(), "not-mounted")
	runCLI(t, sourceUpdatePathCmd(), source, notMounted)
	if err := scan(false); err == nil {
		t.Error("scan of a missing path succeeded")
	}
	if ev := recB.take(); len(ev) != 0 {
		t.Fatalf("scan of a missing path sent %d events", len(ev))
	}

	// Same for a mount point that exists but is empty.
	empty := t.TempDir()
	runCLI(t, sourceUpdatePathCmd(), source, empty)
	if err := scan(false); err == nil {
		t.Error("scan of an empty directory succeeded although files are indexed")
	}
	if ev := recB.take(); len(ev) != 0 {
		t.Fatalf("scan of an empty directory sent %d events", len(ev))
	}
	if got := dumpState(t, stateB, source); !reflect.DeepEqual(got, baseline) {
		t.Fatal("a refused scan changed the state")
	}

	// Explicit override: now they are all deletions.
	if err := scan(true); err != nil {
		t.Fatal(err)
	}
	ev = recB.take()
	if len(ev) != len(m.Files) {
		t.Fatalf("--allow-empty: %d events, want %d deletions", len(ev), len(m.Files))
	}
	for _, e := range ev {
		if e.GetEventType() != cafiv1.EventType_EVENT_TYPE_DELETED {
			t.Fatalf("--allow-empty sent %v", e)
		}
	}
	if got := dumpState(t, stateB, source); len(got) != 0 {
		t.Errorf("%d state rows left after deleting everything", len(got))
	}
}
