package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/indexer"
	"github.com/VincentChalnot/cafi/internal/processors"
)

// pullEnv is the real client scanning a tree through a proxy that can be cut,
// and the real server pulling it into a small staging area in groups of 8 KiB.
type pullEnv struct {
	t     *testing.T
	stack *contentStack
	proxy *cutProxy
	root  string
	text  string
}

func startPullEnv(t *testing.T, stall time.Duration) *pullEnv {
	t.Helper()
	cfg, _ := referenceProcessors(t)
	cfg.Pull.StallTimeout = processors.Duration(stall)
	root := filepath.Join(t.TempDir(), "home")
	if err := os.MkdirAll(filepath.Join(root, "notes"), 0o755); err != nil {
		t.Fatal(err)
	}
	var sb strings.Builder
	for i := 0; sb.Len() < 100*envGroup; i++ {
		fmt.Fprintf(&sb, "line %06d of the big note about the garden and the seeds\n", i)
	}
	text := sb.String()
	if err := os.WriteFile(filepath.Join(root, "notes", "big.txt"), []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
	stack := startContentStack(t, db.StrategyRemote, nil, cfg, func(o *indexer.Options) {
		o.TransferGroup, o.TransferWindow = envGroup, envWindow
	})
	proxy := newCutProxy(t, stack.addr)
	useMachine(t, filepath.Join(t.TempDir(), "cafi.db"), proxy.addr(), stack.token)
	runCLI(t, sourceAddCmd(), "home", root)
	return &pullEnv{t: t, stack: stack, proxy: proxy, root: root, text: text}
}

func (e *pullEnv) scan() error {
	return runScan(context.Background(), scanOptions{Parallelism: 1})
}

func (e *pullEnv) queue(status string) int {
	var n int
	_ = e.stack.db.Pool.QueryRow(context.Background(), `SELECT count(*) FROM index_queue WHERE status = $1`, status).Scan(&n)
	return n
}

// finish extracts what was staged and checks nothing is left anywhere.
func (e *pullEnv) finish() {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	e.stack.svc.Sweep(ctx)
	if _, err := e.stack.svc.DrainLocal(ctx); err != nil {
		e.t.Fatal(err)
	}
	got := strings.TrimSpace(contentOf(e.t, e.stack.db, b3(e.text), "plaintext"))
	if got != strings.TrimSpace(e.text) {
		e.t.Fatalf("extracted %d bytes of text, the file holds %d", len(got), len(e.text))
	}
	e.empty()
}

func (e *pullEnv) empty() {
	e.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for e.stack.store.Used() != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if ents, _ := filepath.Glob(filepath.Join(e.stack.staging, "*")); len(ents) != 0 || e.stack.store.Used() != 0 || e.stack.store.Parked() != 0 {
		e.t.Fatalf("staging not empty: %v used=%d parked=%d", ents, e.stack.store.Used(), e.stack.store.Parked())
	}
}

func (e *pullEnv) groups() int { return groups(len(e.text)) }

func TestChunkedPullIntoStagingAndExtraction(t *testing.T) {
	e := startPullEnv(t, time.Minute)
	before := e.proxy.up.Load()
	if err := e.scan(); err != nil {
		t.Fatal(err)
	}
	moved := e.proxy.up.Load() - before
	if n := e.queue("staged"); n != 1 {
		t.Fatalf("%d rows staged, want the one note", n)
	}
	if moved < int64(e.groups())*envGroup || moved > int64(e.groups())*wireGroup+256<<10 {
		t.Fatalf("%d bytes crossed the link for a file of %d groups", moved, e.groups())
	}
	e.finish()
}

// The link drops in the middle of a pull: the server keeps the verified groups
// and the next session asks only for the others.
func TestChunkedPullResumesAfterAConnectionDrop(t *testing.T) {
	e := startPullEnv(t, time.Minute)
	chunkFault = func(id string, off int64, sl []byte) ([]byte, bool) {
		time.Sleep(2 * time.Millisecond)
		return sl, true
	}
	defer func() { chunkFault = nil }()

	start := e.proxy.up.Load()
	e.proxy.cutAt.Store(start + 40*wireGroup + 20<<10)
	if err := e.scan(); err == nil {
		t.Fatal("the scan of a severed link succeeded")
	}
	up1 := e.proxy.up.Load()
	deadline := time.Now().Add(10 * time.Second)
	for e.stack.store.Parked() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the groups received before the drop were not kept")
		}
		time.Sleep(10 * time.Millisecond)
	}
	held := int(e.stack.store.ParkedGroups())
	if held < 25 || held >= e.groups() {
		t.Fatalf("%d groups kept of %d", held, e.groups())
	}
	if e.queue("staged") != 0 {
		t.Fatal("a half-received file was staged")
	}
	chunkFault = nil
	if err := e.scan(); err != nil {
		t.Fatal(err)
	}
	delta := e.proxy.up.Load() - up1
	missing := e.groups() - held
	t.Logf("fault injection: pull cut after %d bytes; the server kept %d of %d groups; the next session moved %d bytes for %d missing groups (the file is %d bytes)",
		up1-start, held, e.groups(), delta, missing, len(e.text))
	if delta > int64(missing+1)*wireGroup+256<<10 || delta < int64(missing-1)*envGroup {
		t.Fatalf("the resume moved %d bytes for %d missing groups", delta, missing)
	}
	if e.stack.store.Parked() != 0 {
		t.Fatal("the partial copy outlived the transfer")
	}
	e.finish()
}

func TestChunkedPullRefetchesACorruptGroupAndRidesOutALostAnswer(t *testing.T) {
	e := startPullEnv(t, 600*time.Millisecond)
	var flipped, lost atomic.Bool
	chunkFault = func(id string, off int64, sl []byte) ([]byte, bool) {
		if off == 30*envGroup && flipped.CompareAndSwap(false, true) {
			sl = append([]byte(nil), sl...)
			sl[len(sl)-9] ^= 0x10
		}
		return sl, off != 60*envGroup || !lost.CompareAndSwap(false, true)
	}
	defer func() { chunkFault = nil }()
	before := e.proxy.up.Load()
	if err := e.scan(); err != nil {
		t.Fatal(err)
	}
	moved := e.proxy.up.Load() - before
	// One group twice (corrupt), one never sent (lost, then asked again): the file and one group.
	t.Logf("fault injection: one corrupted group and one lost answer: %d bytes for a file of %d groups (%d bytes)", moved, e.groups(), len(e.text))
	if moved < int64(e.groups()+1)*envGroup || moved > int64(e.groups()+1)*wireGroup+256<<10 {
		t.Fatalf("%d bytes moved", moved)
	}
	e.finish()
}

func TestChunkedPullOfAFileChangedAtTheSourceIsNotStaged(t *testing.T) {
	e := startPullEnv(t, time.Minute)
	var once atomic.Bool
	chunkFault = func(id string, off int64, sl []byte) ([]byte, bool) {
		if off >= 20*envGroup && once.CompareAndSwap(false, true) {
			f, err := os.OpenFile(filepath.Join(e.root, "notes", "big.txt"), os.O_WRONLY, 0)
			if err == nil {
				_, _ = f.WriteAt([]byte(strings.Repeat("X", 30*envGroup)), 50*envGroup)
				_ = f.Close()
			}
		}
		time.Sleep(time.Millisecond)
		return sl, true
	}
	defer func() { chunkFault = nil }()
	if err := e.scan(); err != nil {
		t.Fatal(err)
	}
	if e.queue("staged") != 0 {
		t.Fatal("a file modified during the transfer was staged")
	}
	var lastErr *string
	if err := e.stack.db.Pool.QueryRow(context.Background(), `SELECT last_error FROM index_queue LIMIT 1`).Scan(&lastErr); err != nil || lastErr == nil || !strings.Contains(*lastErr, "changed") {
		t.Fatalf("the queue does not say the file changed: %v %v", lastErr, err)
	}
	e.empty()
}
