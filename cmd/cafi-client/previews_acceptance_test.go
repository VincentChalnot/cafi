package main

import (
	"bytes"
	"context"
	"errors"
	"image"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/fixtures"
	"github.com/VincentChalnot/cafi/internal/indexer"
	"github.com/VincentChalnot/cafi/internal/previews"
	"github.com/VincentChalnot/cafi/internal/processors"
)

// The server never mounts a remote source: the bytes of its files only reach it through the pulls of content
// indexation. The previews of those files are therefore made then, while the bytes are in staging, and served
// afterwards for a file the server cannot read.
func TestPreviewsOfARemoteSourceAreMadeWhileTheBytesAreInStaging(t *testing.T) {
	cfg, _ := referenceProcessors(t)
	root := filepath.Join(t.TempDir(), "home")
	m, err := fixtures.Generate(root, 42)
	if err != nil {
		t.Fatal(err)
	}
	var svc *previews.Service
	artifactDir := filepath.Join(t.TempDir(), "artifacts")
	exe, _ := os.Executable()
	stack := startContentStack(t, db.StrategyRemote, nil, cfg, func(o *indexer.Options) {
		var err error
		svc, err = previews.New(o.DB.Pool, previews.Config{
			CacheDir: filepath.Join(t.TempDir(), "cache"), ArtifactDir: artifactDir, Key: []byte("0123456789abcdef0123456789abcdef"),
			Runner:      &processors.Runner{Config: cfg, WorkDir: t.TempDir(), SandboxExe: exe},
			RequestPull: o.DB.EnqueuePreview,
		})
		if err != nil {
			t.Fatal(err)
		}
		o.Previews = svc
	})
	ctx := context.Background()
	useMachine(t, filepath.Join(t.TempDir(), "cafi.db"), stack.addr, stack.token)
	ignore := filepath.Join(t.TempDir(), "ignore.txt")
	if err := os.WriteFile(ignore, []byte(strings.Join(fixtures.ExclusionPatterns(), "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CAFI_IGNORE_FILE", ignore)
	runCLI(t, sourceAddCmd(), "home", root)
	if err := runScan(ctx, scanOptions{Parallelism: 4}); err != nil {
		t.Fatal(err)
	}
	if _, err := stack.db.RebuildFolders(ctx, stack.sources[0]); err != nil {
		t.Fatal(err)
	}
	stack.svc.Sweep(ctx)
	runCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	if _, err := stack.svc.DrainLocal(runCtx); err != nil {
		t.Fatal(err)
	}

	// Staging purged, nothing half-way.
	if left, _ := os.ReadDir(stack.staging); len(left) != 0 {
		t.Errorf("staging not purged: %d entries", len(left))
	}
	counts, _ := stack.db.QueueCounts(ctx)
	for _, st := range []string{db.QueuePending, db.QueueStaging, db.QueueStaged, db.QueueProcessing, db.QueueFailed} {
		if counts[st] != 0 {
			t.Errorf("%d queue rows %s: %v", counts[st], st, counts)
		}
	}

	// The owner, who has content on everything.
	var uid int
	if err := stack.db.Pool.QueryRow(ctx, `SELECT id FROM users WHERE username = 'vincent'`).Scan(&uid); err != nil {
		t.Fatal(err)
	}
	sc, err := stack.db.LoadScope(ctx, uid, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	_, havePdf := exec.LookPath("pdftoppm")
	wanted, made := map[string]bool{}, 0
	elig := map[string]bool{}
	for _, f := range m.Files {
		if eligible(m, f) {
			elig[f.Blake3] = true
		}
	}
	for _, f := range m.Files {
		kind := previews.Thumb
		switch {
		case strings.HasPrefix(f.MimeSniffed, "image/") && f.MimeSniffed != "image/svg+xml" && f.MimeSniffed != "image/heic":
		case f.MimeSniffed == "application/pdf" && havePdf == nil:
			kind = previews.Page
		default:
			continue
		}
		if !elig[f.Blake3] {
			continue // inside a project or under Photos/: not pulled, so no preview can exist
		}
		wanted[f.Blake3] = true
		img, err := svc.Serve(ctx, sc, uid, f.Blake3, kind)
		if err != nil {
			t.Errorf("%s (%s): %v", f.Path, f.MimeSniffed, err)
			continue
		}
		cfgImg, format, derr := image.DecodeConfig(bytes.NewReader(img.Data))
		if derr != nil || format != "jpeg" || max(cfgImg.Width, cfgImg.Height) > 768 || len(img.Data) > 512<<10 {
			t.Errorf("%s: %v %s %v", f.Path, derr, format, cfgImg)
		}
		orig, err := os.ReadFile(filepath.Join(root, f.Path))
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Equal(orig, img.Data) {
			t.Errorf("%s: the original was served", f.Path)
		}
		made++
	}
	if made == 0 {
		t.Fatal("the fixtures hold no previewable file: the test proves nothing")
	}
	t.Logf("%d previews served for a source the server cannot read", made)

	// What was never pulled has no preview: the policy kept it out.
	for _, f := range m.Files {
		if !strings.HasPrefix(f.MimeSniffed, "image/") || elig[f.Blake3] {
			continue
		}
		if svc.Has(f.Blake3, f.MimeSniffed) {
			t.Errorf("%s: a preview of a file that was not pulled", f.Path)
		}
	}
	// On demand: a preview that is missing (here, lost) is asked for, and made at the next session of the client.
	var victim string
	for h := range wanted {
		victim = h
		break
	}
	mime := ""
	for _, f := range m.Files {
		if f.Blake3 == victim {
			mime = f.MimeSniffed
		}
	}
	lost, _ := filepath.Glob(filepath.Join(artifactDir, victim[:2], victim+".*"))
	if len(lost) == 0 {
		t.Fatalf("no artifact to lose for %s", victim[:8])
	}
	for _, p := range lost {
		if err := os.Remove(p); err != nil {
			t.Fatal(err)
		}
	}
	kind := previews.Thumb
	if mime == "application/pdf" {
		kind = previews.Page
	}
	_, err = svc.Serve(ctx, sc, uid, victim, kind)
	var un *previews.UnavailableError
	if !errors.As(err, &un) || un.Reason != "pending" {
		t.Fatalf("a missing preview of a remote file: %v", err)
	}
	var queued bool
	if err := stack.db.Pool.QueryRow(ctx, `SELECT q.status = 'pending' AND q.preview_only FROM index_queue q JOIN blobs b ON b.id = q.blob_id WHERE b.blake3 = $1`, victim).Scan(&queued); err != nil || !queued {
		t.Fatalf("not queued as a preview-only row: %v %v", queued, err)
	}
	if err := runScan(ctx, scanOptions{Parallelism: 4}); err != nil {
		t.Fatal(err)
	}
	if _, err := stack.svc.DrainLocal(runCtx); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Serve(ctx, sc, uid, victim, kind); err != nil {
		t.Fatalf("after the next session: %v", err)
	}
	// No extraction ran again for it, and staging is empty again.
	if left, _ := os.ReadDir(stack.staging); len(left) != 0 {
		t.Errorf("staging not purged after the second session: %d entries", len(left))
	}
}
