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

// A sub-directory that cannot be read (NFS permissions, I/O error) must not be
// mistaken for "its files were deleted"; an unreadable file must not abort
// the scan. State below stays as it was, only aggregates are logged, and as
// soon as access returns the scan resumes normally.
func TestScanUnreadableSubdirectoryAndFile(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("running as root: permission errors cannot be provoked")
	}
	root := filepath.Join(t.TempDir(), "home")
	m, err := fixtures.Generate(root, 42)
	if err != nil {
		t.Fatal(err)
	}
	rec, addr := startRecorder(t)
	state := filepath.Join(t.TempDir(), "cafi.db")
	useMachine(t, state, addr, "tok")
	runCLI(t, sourceAddCmd(), "home", root)
	if err := scan(false); err != nil {
		t.Fatal(err)
	}
	rec.take()
	baseline := dumpState(t, state, "home")

	// Lock a directory holding indexed files, and make one file unreadable
	// and modified (so it is a hashing candidate).
	locked := filepath.Join(root, "Documents", "Santé")
	below := m.Dir("Documents/Santé").FileCount
	if below == 0 {
		t.Fatal("fixture directory is empty")
	}
	touched := filepath.Join(root, "Notes", "todo.txt")
	later := time.Unix(m.File("Notes/todo.txt").Mtime+7200, 0)
	if err := os.Chtimes(touched, later, later); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(touched, 0o000); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(locked, 0o000); err != nil {
		t.Fatal(err)
	}
	restore := func() {
		_ = os.Chmod(locked, 0o755)
		_ = os.Chmod(touched, 0o644)
	}
	t.Cleanup(restore)

	var scanErr error
	out := captureOutput(t, func() { scanErr = scan(false) })
	if scanErr != nil {
		t.Fatalf("scan with unreadable paths failed: %v", scanErr)
	}
	if ev := rec.take(); len(ev) != 0 {
		t.Fatalf("scan sent %d events (first: %v); nothing is deleted or changed", len(ev), ev[0])
	}
	if got := dumpState(t, state, "home"); !reflect.DeepEqual(got, baseline) {
		t.Fatal("the state changed although files were only unreadable")
	}
	if !strings.Contains(out, "1 directories/entries (EACCES 1)") || !strings.Contains(out, "3 indexed files below them left untouched") ||
		!strings.Contains(out, "1 files (EACCES 1)") {
		t.Errorf("aggregates missing from the output:\n%s", out)
	}
	if strings.Contains(out, "Santé") || strings.Contains(out, "todo.txt") {
		t.Errorf("paths leaked into the default output:\n%s", out)
	}
	if below != 3 {
		t.Fatalf("fixture changed: %d files below Santé, test expects 3", below)
	}

	// Verbose mode (debug level) names them.
	out = captureOutput(t, func() { _ = runScan(context.Background(), scanOptions{Parallelism: 1, Verbose: true}) })
	rec.take()
	if !strings.Contains(out, "unreadable home:/Documents/Santé: EACCES") || !strings.Contains(out, "unreadable file home:/Notes/todo.txt: EACCES") {
		t.Errorf("verbose output lacks the paths:\n%s", out)
	}

	// Access returns: only the real modification is sent.
	restore()
	if err := scan(false); err != nil {
		t.Fatal(err)
	}
	ev := rec.take()
	if len(ev) != 1 || ev[0].GetPath() != "Notes/todo.txt" || ev[0].GetEventType() != cafiv1.EventType_EVENT_TYPE_UPSERT {
		t.Fatalf("after access returned: events %v", ev)
	}
}
