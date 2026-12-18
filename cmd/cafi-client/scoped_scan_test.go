package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"

	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
)

// scopeTree is a small source: two top-level directories, a nested one, a
// third that tests empty or remove, and a file at the root.
var scopeTree = []string{
	"A/a1.txt", "A/a2.txt", "A/sub/a3.txt",
	"B/b1.txt", "B/b2.txt",
	"C/c1.txt",
	"AB/ab1.txt",
	"root.txt",
}

func writeTree(t testing.TB, root string, files ...string) {
	t.Helper()
	for _, f := range files {
		writeFile(t, root, f, "content of "+f)
	}
}

func writeFile(t testing.TB, root, rel, content string) {
	t.Helper()
	p := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	// A fixed, old mtime: a later change is then always visible.
	old := time.Unix(1_600_000_000, 0)
	if err := os.Chtimes(p, old, old); err != nil {
		t.Fatal(err)
	}
}

func changeFile(t testing.TB, root, rel string) {
	t.Helper()
	p := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.WriteFile(p, []byte("changed "+rel), 0o644); err != nil {
		t.Fatal(err)
	}
	later := time.Unix(1_700_000_000, 0)
	if err := os.Chtimes(p, later, later); err != nil {
		t.Fatal(err)
	}
}

// describe renders events as sorted "UPSERT path" / "DELETED path" lines.
func describe(events []*cafiv1.FileEvent) []string {
	out := make([]string, 0, len(events))
	for _, e := range events {
		kind := "UPSERT"
		if e.GetEventType() == cafiv1.EventType_EVENT_TYPE_DELETED {
			kind = "DELETED"
		}
		out = append(out, kind+" "+e.GetPath())
	}
	sort.Strings(out)
	return out
}

type scopedEnv struct {
	t     *testing.T
	root  string
	state string
	rec   *recorder
}

func newScopedEnv(t *testing.T, files ...string) *scopedEnv {
	t.Helper()
	e := &scopedEnv{t: t, root: filepath.Join(t.TempDir(), "home"), state: filepath.Join(t.TempDir(), "cafi.db")}
	if err := os.MkdirAll(e.root, 0o755); err != nil {
		t.Fatal(err)
	}
	writeTree(t, e.root, files...)
	rec, addr := startRecorder(t)
	e.rec = rec
	useMachine(t, e.state, addr, "tok")
	runCLI(t, sourceAddCmd(), "home", e.root)
	return e
}

// scan runs a scan of the source, restricted to the prefixes if any, and
// returns the events it sent.
func (e *scopedEnv) scan(allowEmpty bool, only ...string) ([]string, error) {
	e.t.Helper()
	err := runScan(context.Background(), scanOptions{Parallelism: 1, AllowEmpty: allowEmpty, Source: "home", Only: only})
	return describe(e.rec.take()), err
}

func (e *scopedEnv) mustScan(only ...string) []string {
	e.t.Helper()
	ev, err := e.scan(false, only...)
	if err != nil {
		e.t.Fatalf("scan %v: %v", only, err)
	}
	return ev
}

// The incident: a staged scan (everything outside a directory ignored) was
// narrowed, and the client reported all the rest of the source deleted. With
// --only the rest is out of scope: nothing is sent for it, and its state does
// not move, whatever is on disk there.
func TestScopedRescanSendsNoDeletionOutsideTheScope(t *testing.T) {
	e := newScopedEnv(t, scopeTree...)
	if ev := e.mustScan(); len(ev) != len(scopeTree) {
		t.Fatalf("first scan sent %d events: %v", len(ev), ev)
	}
	baseline := dumpState(t, e.state, "home")

	// Outside the scope, anything may happen: files gone, a directory gone, a file changed.
	if err := os.RemoveAll(filepath.Join(e.root, "B")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(e.root, "root.txt")); err != nil {
		t.Fatal(err)
	}
	changeFile(t, e.root, "C/c1.txt")

	if ev := e.mustScan("A"); len(ev) != 0 {
		t.Fatalf("a scan of A sent events for what is outside it: %v", ev)
	}
	if got := dumpState(t, e.state, "home"); !reflect.DeepEqual(got, baseline) {
		t.Fatal("the state outside the scope moved")
	}

	// The same through the ignore file of the incident: everything but A ignored.
	ign := filepath.Join(t.TempDir(), "ignore.txt")
	if err := os.WriteFile(ign, []byte("/*\n!/A\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CAFI_IGNORE_FILE", ign)
	if ev := e.mustScan("A"); len(ev) != 0 {
		t.Fatalf("a scan of A under a staged ignore file sent events: %v", ev)
	}
	if got := dumpState(t, e.state, "home"); !reflect.DeepEqual(got, baseline) {
		t.Fatal("the state outside the scope moved under the staged ignore file")
	}

	// Without the scope that same ignore file is what deleted everything else:
	// the exclusions keep their meaning.
	ev, err := e.scan(true)
	if err != nil {
		t.Fatal(err)
	}
	deleted := 0
	for _, x := range ev {
		if strings.HasPrefix(x, "DELETED") {
			deleted++
		}
	}
	if deleted != len(scopeTree)-3 {
		t.Fatalf("an unscoped scan under that ignore file should report the %d files outside A deleted, got %v", len(scopeTree)-3, ev)
	}
}

// Inside the scope everything is as before: a change is sent, a deletion is
// sent and its state row removed, and a path that is newly ignored counts as
// removed. Prefixes are whole path elements and may be nested.
func TestScopedRescanStillSendsWhatChangedInsideTheScope(t *testing.T) {
	e := newScopedEnv(t, scopeTree...)
	e.mustScan()
	before := dumpState(t, e.state, "home")

	changeFile(t, e.root, "A/a1.txt")
	changeFile(t, e.root, "A/sub/a3.txt")
	changeFile(t, e.root, "AB/ab1.txt") // "A" does not cover "AB"
	if err := os.Remove(filepath.Join(e.root, "A/a2.txt")); err != nil {
		t.Fatal(err)
	}

	// The deepest scope sees only what is below it.
	if ev := e.mustScan("A/sub"); !reflect.DeepEqual(ev, []string{"UPSERT A/sub/a3.txt"}) {
		t.Fatalf("scope A/sub: %v", ev)
	}
	ev := e.mustScan("A")
	if want := []string{"DELETED A/a2.txt", "UPSERT A/a1.txt"}; !reflect.DeepEqual(ev, want) {
		t.Fatalf("scope A: %v, want %v", ev, want)
	}
	after := dumpState(t, e.state, "home")
	if _, ok := after["A/a2.txt"]; ok {
		t.Error("the state row of a deleted file inside the scope was kept")
	}
	for _, p := range []string{"B/b1.txt", "B/b2.txt", "AB/ab1.txt", "C/c1.txt", "root.txt"} {
		if after[p] != before[p] {
			t.Errorf("%s moved: %q -> %q", p, before[p], after[p])
		}
	}

	// A path the ignore file now excludes, inside the scope, is removed; outside, not.
	ign := filepath.Join(t.TempDir(), "ignore.txt")
	if err := os.WriteFile(ign, []byte("a1.txt\nb1.txt\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CAFI_IGNORE_FILE", ign)
	if ev := e.mustScan("A", "B"); !reflect.DeepEqual(ev, []string{"DELETED A/a1.txt", "DELETED B/b1.txt"}) {
		t.Fatalf("newly ignored paths inside the scope: %v", ev)
	}
	if _, ok := dumpState(t, e.state, "home")["AB/ab1.txt"]; !ok {
		t.Error("a path outside the scope lost its state")
	}

	// Several prefixes in one go, in any order, nested ones merged.
	changeFile(t, e.root, "C/c1.txt")
	changeFile(t, e.root, "root.txt")
	if ev := e.mustScan("C", "A/sub", "A"); !reflect.DeepEqual(ev, []string{"UPSERT C/c1.txt"}) {
		t.Fatalf("scope C, A: %v", ev)
	}
}

// The guards of D9 and D11 hold inside a scope, per prefix.
func TestScopedScanKeepsTheGuards(t *testing.T) {
	e := newScopedEnv(t, scopeTree...)
	e.mustScan()
	baseline := dumpState(t, e.state, "home")
	unchanged := func(what string) {
		t.Helper()
		if got := dumpState(t, e.state, "home"); !reflect.DeepEqual(got, baseline) {
			t.Fatalf("%s: the state moved", what)
		}
	}

	// An emptied sub-tree is refused, as an empty source is (D9)...
	if err := os.RemoveAll(filepath.Join(e.root, "C")); err != nil {
		t.Fatal(err)
	}
	ev, err := e.scan(false, "C")
	if err == nil || !strings.Contains(err.Error(), "left untouched") || len(ev) != 0 {
		t.Fatalf("an empty scoped sub-tree with indexed files: events %v, err %v", ev, err)
	}
	unchanged("refused empty prefix")
	// ... even next to a prefix that is fine.
	if ev, err = e.scan(false, "A", "C"); err == nil || len(ev) != 0 {
		t.Fatalf("one empty prefix among two: events %v, err %v", ev, err)
	}
	unchanged("refused empty prefix among others")
	// A prefix that is ignored as a whole is the same case.
	// --allow-empty is the way through.
	if ev, err = e.scan(true, "C"); err != nil || !reflect.DeepEqual(ev, []string{"DELETED C/c1.txt"}) {
		t.Fatalf("--allow-empty: events %v, err %v", ev, err)
	}
	if _, ok := dumpState(t, e.state, "home")["C/c1.txt"]; ok {
		t.Error("the deleted file kept its state row")
	}
	baseline = dumpState(t, e.state, "home")

	// A prefix that was never there, with nothing indexed under it, is just empty.
	if ev, err = e.scan(false, "Nope"); err != nil || len(ev) != 0 {
		t.Fatalf("a prefix with nothing in it nor in the state: %v, %v", ev, err)
	}
	// A prefix through a file is a mistake, not an empty directory.
	if ev, err = e.scan(true, "root.txt"); err == nil || len(ev) != 0 {
		t.Fatalf("a prefix that is a file: %v, %v", ev, err)
	}
	if ev, err = e.scan(true, "root.txt/x"); err == nil || len(ev) != 0 {
		t.Fatalf("a prefix below a file: %v, %v", ev, err)
	}
	unchanged("bad prefixes")

	// A source that is not there (volume not mounted) is refused whatever the scope (D9):
	// the walk of the root fails before anything is compared.
	moved := e.root + ".away"
	if err := os.Rename(e.root, moved); err != nil {
		t.Fatal(err)
	}
	if ev, err = e.scan(true, "A"); err == nil || len(ev) != 0 {
		t.Fatalf("source root missing: %v, %v", ev, err)
	}
	if err := os.Rename(moved, e.root); err != nil {
		t.Fatal(err)
	}
	unchanged("missing root")

	// A directory that cannot be listed shields what is indexed below it (D11).
	if os.Geteuid() != 0 {
		locked := filepath.Join(e.root, "A", "sub")
		if err := os.Chmod(locked, 0o000); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(locked, 0o755) })
		out := captureOutput(t, func() { ev, err = e.scan(false, "A") })
		if err != nil || len(ev) != 0 {
			t.Fatalf("an unreadable directory inside the scope: %v, %v", ev, err)
		}
		if !strings.Contains(out, "EACCES") {
			t.Errorf("the unreadable directory is not reported:\n%s", out)
		}
		// An unreadable directory that is the whole prefix: shielded, not empty.
		if ev, err = e.scan(false, "A/sub"); err != nil || len(ev) != 0 {
			t.Fatalf("an unreadable prefix: %v, %v", ev, err)
		}
		unchanged("unreadable")
	}
}

func TestScopeSelection(t *testing.T) {
	two := []sourceEntry{{Code: "one", Path: "/a"}, {Code: "two", Path: "/b"}}
	one := two[:1]
	cases := []struct {
		name    string
		all     []sourceEntry
		opts    scanOptions
		want    []string
		sources int
		err     string
	}{
		{"everything", two, scanOptions{}, nil, 2, ""},
		{"one source", two, scanOptions{Source: "two"}, nil, 1, ""},
		{"unknown source", two, scanOptions{Source: "three"}, nil, 0, "no source"},
		{"only needs a source when there are several", two, scanOptions{Only: []string{"x"}}, nil, 0, "--source"},
		{"only on the single source", one, scanOptions{Only: []string{"/x/", "x/y", "z"}}, []string{"x", "z"}, 1, ""},
		{"escape", one, scanOptions{Only: []string{"../x"}}, nil, 0, "invalid scope"},
		{"dot", one, scanOptions{Only: []string{"a/./b"}}, nil, 0, "invalid scope"},
		{"empty", one, scanOptions{Only: []string{"/"}}, nil, 0, "empty scope"},
	}
	for _, c := range cases {
		sources, only, err := selectSources(c.all, c.opts)
		if c.err != "" {
			if err == nil || !strings.Contains(err.Error(), c.err) {
				t.Errorf("%s: err %v, want %q", c.name, err, c.err)
			}
			continue
		}
		if err != nil || len(sources) != c.sources || !reflect.DeepEqual(only, c.want) {
			t.Errorf("%s: %d sources, %v, %v", c.name, len(sources), only, err)
		}
	}
}

// --reset-state with a scope clears the state of the scope and nothing else.
func TestResetStateIsScoped(t *testing.T) {
	e := newScopedEnv(t, scopeTree...)
	e.mustScan()
	before := dumpState(t, e.state, "home")

	if err := runScan(t.Context(), scanOptions{Parallelism: 1, DryRun: true, ResetState: true}); err == nil {
		t.Fatal("dry reset accepted")
	}
	if got := dumpState(t, e.state, "home"); !reflect.DeepEqual(got, before) {
		t.Fatal("dry run modified state")
	}
	if err := os.Remove(filepath.Join(e.root, "B/b1.txt")); err != nil {
		t.Fatal(err)
	}
	if err := runScan(t.Context(), scanOptions{Parallelism: 1, Only: []string{"A"}, ResetState: true}); err != nil {
		t.Fatal(err)
	}
	// Everything in A is read and sent again; nothing else is.
	if ev := describe(e.rec.take()); !reflect.DeepEqual(ev, []string{"UPSERT A/a1.txt", "UPSERT A/a2.txt", "UPSERT A/sub/a3.txt"}) {
		t.Fatalf("scoped reset: %v", ev)
	}
	if got := dumpState(t, e.state, "home"); !reflect.DeepEqual(got, before) {
		t.Errorf("the state after a scoped reset and rescan differs from before")
	}
	if got := e.mustScan(); !reflect.DeepEqual(got, []string{"DELETED B/b1.txt"}) {
		t.Fatalf("lost deletion outside scope: %v", got)
	}
}

func TestDeleteNeedsMatchingACK(t *testing.T) {
	for _, failure := range []string{"reject", "disconnect", "deficit", "wrong kind", "restored"} {
		t.Run(failure, func(t *testing.T) {
			e := newScopedEnv(t, "keep", "gone")
			e.mustScan()
			if err := os.Remove(filepath.Join(e.root, "gone")); err != nil {
				t.Fatal(err)
			}
			for _, n := range []int{0, -1} {
				if err := runScan(t.Context(), scanOptions{Parallelism: n}); err == nil || !strings.Contains(err.Error(), "parallelism") {
					t.Fatalf("parallelism %d: %v", n, err)
				}
			}
			e.rec.mu.Lock()
			e.rec.onDelete = func(s cafiv1.Indexer_SyncServer) error {
				switch failure {
				case "reject":
					return s.Send(&cafiv1.ServerMessage{Message: &cafiv1.ServerMessage_SyncError{SyncError: &cafiv1.SyncError{Message: "refused"}}})
				case "deficit":
					if _, err := s.Recv(); err != nil {
						return err
					}
					return s.Send(&cafiv1.ServerMessage{Message: &cafiv1.ServerMessage_Stop{Stop: &cafiv1.Stop{}}})
				case "wrong kind":
					return s.Send(&cafiv1.ServerMessage{Message: &cafiv1.ServerMessage_EventAck{EventAck: &cafiv1.EventAck{SourceCode: "home", Path: "gone", Blake3: b3("old")}}})
				}
				return nil
			}
			e.rec.mu.Unlock()
			if ev, err := e.scan(false); err == nil || !reflect.DeepEqual(ev, []string{"DELETED gone"}) {
				t.Fatalf("expected failed deletion: %v, %v", ev, err)
			}
			e.rec.mu.Lock()
			e.rec.onDelete = nil
			e.rec.mu.Unlock()
			want := "DELETED gone"
			if failure == "restored" {
				writeTree(t, e.root, "gone")
				want = "UPSERT gone"
			}
			if ev := e.mustScan(); !reflect.DeepEqual(ev, []string{want}) {
				t.Fatalf("retry: %v", ev)
			}
			if ev := e.mustScan(); len(ev) != 0 {
				t.Fatalf("not converged: %v", ev)
			}
		})
	}
}

func TestServerSilenceAndHeartbeats(t *testing.T) {
	old := ackIdleTimeout
	ackIdleTimeout = 150 * time.Millisecond
	defer func() { ackIdleTimeout = old }()
	for _, tc := range []string{"slow end with heartbeats", "silent end", "silent delete ACK"} {
		t.Run(tc, func(t *testing.T) {
			e := newScopedEnv(t, "keep", "gone")
			e.mustScan()
			if err := os.Remove(filepath.Join(e.root, "gone")); err != nil {
				t.Fatal(err)
			}
			e.rec.mu.Lock()
			switch tc {
			case "slow end with heartbeats":
				// Several times the patience of the client, never silent for that long.
				e.rec.onEnd = func(s cafiv1.Indexer_SyncServer) error {
					for range 10 {
						time.Sleep(50 * time.Millisecond)
						if err := s.Send(&cafiv1.ServerMessage{Message: &cafiv1.ServerMessage_Heartbeat{Heartbeat: &cafiv1.Heartbeat{}}}); err != nil {
							return err
						}
					}
					return s.Send(&cafiv1.ServerMessage{Message: &cafiv1.ServerMessage_Stop{Stop: &cafiv1.Stop{}}})
				}
			case "silent end":
				e.rec.onEnd = func(s cafiv1.Indexer_SyncServer) error { <-s.Context().Done(); return nil }
			default:
				e.rec.onDelete = func(s cafiv1.Indexer_SyncServer) error { <-s.Context().Done(); return nil }
			}
			e.rec.mu.Unlock()
			ev, err := e.scan(false)
			if !reflect.DeepEqual(ev, []string{"DELETED gone"}) {
				t.Fatalf("events: %v", ev)
			}
			if tc == "slow end with heartbeats" {
				if err != nil {
					t.Fatalf("heartbeats must keep the wait alive: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), "timeout") {
				t.Fatalf("a silent server must end the scan: %v", err)
			}
			if _, ok := dumpState(t, e.state, "home")["gone"]; tc == "silent delete ACK" && !ok {
				t.Fatal("unacknowledged deletion lost")
			}
		})
	}
}

func TestLateACKAfterInterruptedScan(t *testing.T) {
	e := newScopedEnv(t, "keep", "gone")
	e.mustScan()
	if err := os.Remove(filepath.Join(e.root, "gone")); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	release, done := make(chan struct{}), make(chan struct{})
	e.rec.mu.Lock()
	e.rec.onDelete = func(s cafiv1.Indexer_SyncServer) error {
		defer close(done)
		cancel()
		<-release
		return s.Send(&cafiv1.ServerMessage{Message: &cafiv1.ServerMessage_EventAck{EventAck: &cafiv1.EventAck{SourceCode: "home", Path: "gone"}}})
	}
	e.rec.mu.Unlock()
	old := ackDrainTimeout
	ackDrainTimeout = time.Millisecond
	defer func() { ackDrainTimeout = old }()
	err := runScan(ctx, scanOptions{Parallelism: 1})
	close(release)
	<-done
	if !errors.Is(err, errInterrupted) {
		t.Fatalf("late ACK after cancellation: %v", err)
	}
	if _, ok := dumpState(t, e.state, "home")["gone"]; !ok {
		t.Fatal("unacknowledged deletion lost")
	}
}

// A scan stopped by SIGINT/SIGTERM saves its state and what was already sent,
// sends no deletion it did not get to, and the next scan carries on.
func TestInterruptedScanSavesItsStateAndCarriesOn(t *testing.T) {
	e := newScopedEnv(t, "gone/g1.txt", "gone/g2.txt", "gone/g3.txt")
	e.mustScan()

	// 3 files are removed, and 3000 new ones appear: too many events for the
	// stream to take at once while the server stands still (see the hook below).
	if err := os.RemoveAll(filepath.Join(e.root, "gone")); err != nil {
		t.Fatal(err)
	}
	var big []string
	for i := 0; i < 3000; i++ {
		name := fmt.Sprintf("new/a-rather-long-directory-name-to-fill-the-stream-window/file-%04d.txt", i)
		big = append(big, name)
		writeFile(t, e.root, name, name)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// The server receives the second event, "gets the signal", and then stops
	// reading for a while: the client fills the flow-control window and blocks
	// in Send, so it cannot have finished by the time it is let go.
	e.rec.mu.Lock()
	e.rec.total = 0
	e.rec.mu.Unlock()
	e.rec.onEvent = func(n int) {
		if n == 2 {
			cancel()
			time.Sleep(300 * time.Millisecond)
		}
	}
	err := runScan(ctx, scanOptions{Parallelism: 1, Source: "home"})
	if !errors.Is(err, errInterrupted) {
		t.Fatalf("an interrupted scan returned %v", err)
	}
	sent := describe(e.rec.take())
	e.rec.onEvent = nil
	if len(sent) < 2 || len(sent) >= len(big)-100 {
		t.Fatalf("the interruption should land in the middle of the hashing: %d of %d files sent", len(sent), len(big))
	}
	for _, x := range sent {
		if strings.HasPrefix(x, "DELETED") {
			t.Fatalf("an interrupted scan sent a deletion: %v", sent)
		}
	}
	state := dumpState(t, e.state, "home")
	for _, x := range sent {
		row, ok := state[strings.TrimPrefix(x, "UPSERT ")]
		if !ok {
			t.Errorf("%s was sent but its state was lost", x)
		} else if !strings.HasSuffix(row, "|sent") {
			t.Errorf("%s was sent and acknowledged, but is not marked sent: %s", x, row)
		}
	}
	for _, g := range []string{"gone/g1.txt", "gone/g2.txt", "gone/g3.txt"} {
		if _, ok := state[g]; !ok {
			t.Errorf("%s lost its state row although its deletion was never sent", g)
		}
	}

	// The next scan sends what is left: the rest of the files, and the deletions.
	ev := e.mustScan()
	got := map[string]bool{}
	for _, x := range append(sent, ev...) {
		got[x] = true
	}
	for _, b := range big {
		if !got["UPSERT "+b] {
			t.Errorf("%s was never sent", b)
		}
	}
	for _, g := range []string{"gone/g1.txt", "gone/g2.txt", "gone/g3.txt"} {
		if !got["DELETED "+g] {
			t.Errorf("%s deletion was never sent", g)
		}
	}
	for _, x := range sent {
		for _, y := range ev {
			if x == y {
				t.Errorf("%s was sent twice although it was acknowledged before the interruption", x)
			}
		}
	}
}

// A signal maps to the conventional exit status, in a scheduled run too, where
// it ends the loop instead of being retried.
func TestInterruptionExitStatus(t *testing.T) {
	for sig, code := range map[os.Signal]int{os.Interrupt: 130, syscall.SIGTERM: 143} {
		err := interruptedExit(scanCmd(), fmt.Errorf("x: %w", errInterrupted), func() os.Signal { return sig })
		var exit *exitError
		if !errors.As(err, &exit) || exit.code != code {
			t.Errorf("%v: %v, want exit status %d", sig, err, code)
		}
	}
	other := errors.New("boom")
	if got := interruptedExit(scanCmd(), other, func() os.Signal { return nil }); got != other {
		t.Errorf("another error must pass through, got %v", got)
	}

	calls := 0
	every := func(after time.Time) time.Time { return after.Add(time.Hour) }
	err := runScheduled(context.Background(), every, true, time.Minute, func() error {
		calls++
		return errInterrupted
	}, time.Now, func(context.Context, time.Duration) bool { return true })
	if !errors.Is(err, errInterrupted) || calls != 1 {
		t.Errorf("a scheduled scan stopped by a signal: %d calls, err %v", calls, err)
	}
}
