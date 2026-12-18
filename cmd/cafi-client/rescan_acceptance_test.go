package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/aiconfig"
	"github.com/VincentChalnot/cafi/internal/classify"
	"github.com/VincentChalnot/cafi/internal/fakellm"
	"github.com/VincentChalnot/cafi/internal/fixtures"
	"github.com/VincentChalnot/cafi/internal/llm"
)

// The acceptance criterion of milestone C9, through the real client and the real
// server: classify a scanned tree, change one file, rescan, and only the folder
// that holds it and its ancestors go back to the model.
func TestRescanRequeuesOnlyTheChangedFolderAndItsAncestors(t *testing.T) {
	api, database, worker, addr, token, sourceID := startStack(t)
	ctx := context.Background()

	fake := fakellm.New()
	ts := httptest.NewServer(fake.Handler())
	t.Cleanup(ts.Close)
	fake.SetDefault(func(*fakellm.ChatRequest) fakellm.Reply {
		return fakellm.Reply{JSON: map[string]any{"kind": "thematic_block", "theme": "Divers", "confidence": 0.9, "reasons": []string{"fake"}}}
	})
	cfg, err := aiconfig.Parse([]byte("[llm]\nendpoint = \""+ts.URL+"\"\ntimeout = \"5s\"\n"), "test")
	if err != nil {
		t.Fatal(err)
	}
	svc, err := classify.New(database, llm.New(cfg.LLM, ""), nil, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	// What cafi-server does: after a session, recompute the folders, then rescan.
	worker.OnRebuilt(func(ctx context.Context, id int) {
		if _, err := svc.Rescan(ctx, id); err != nil {
			t.Errorf("rescan: %v", err)
		}
	})

	root := filepath.Join(t.TempDir(), "home")
	m, err := fixtures.Generate(root, 42)
	if err != nil {
		t.Fatal(err)
	}
	useMachine(t, filepath.Join(t.TempDir(), "cafi.db"), addr, token)
	ignore := filepath.Join(t.TempDir(), "ignore.txt")
	if err := os.WriteFile(ignore, []byte(strings.Join(fixtures.ExclusionPatterns(), "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CAFI_IGNORE_FILE", ignore)
	runCLI(t, sourceAddCmd(), "home", root)
	if err := runScan(context.Background(), scanOptions{Parallelism: 4}); err != nil {
		t.Fatal(err)
	}
	waitFresh(t, api)

	// First classification: the whole tree.
	queued, err := database.EnqueueClassification(ctx, sourceID, "", false)
	if err != nil || queued == 0 {
		t.Fatalf("queued %d: %v", queued, err)
	}
	if n, err := svc.Drain(ctx, false); err != nil || int64(n) != queued {
		t.Fatalf("classified %d of %d: %v", n, queued, err)
	}
	asked := len(fake.ChatRequests())

	// An untouched rescan changes nothing.
	if err := runScan(context.Background(), scanOptions{Parallelism: 4}); err != nil {
		t.Fatal(err)
	}
	waitFresh(t, api)
	time.Sleep(300 * time.Millisecond) // the hook runs after the rebuild
	if p := pendingFolders(t, database); len(p) != 0 {
		t.Fatalf("nothing changed, yet queued: %v", p)
	}

	// One file changes on disk.
	todo := filepath.Join(root, "Notes", "todo.txt")
	if err := os.WriteFile(todo, []byte("a much longer todo list than before\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	later := time.Unix(m.File("Notes/todo.txt").Mtime+3600, 0)
	if err := os.Chtimes(todo, later, later); err != nil {
		t.Fatal(err)
	}
	before := rescans(t, database)
	if err := runScan(context.Background(), scanOptions{Parallelism: 4}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(30 * time.Second)
	for rescans(t, database) == before {
		if time.Now().After(deadline) {
			t.Fatal("the rescan hook never ran")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if got := strings.Join(pendingFolders(t, database), "|"); got != "|Notes" {
		t.Fatalf("queued: %q, want the folder and its ancestor (the root) only", got)
	}
	// The folders are looked at again, but the model only sees names, figures and
	// excerpts: nothing it saw has changed, so it is not asked again (and the work
	// is idempotent).
	if n, err := svc.Drain(ctx, false); err != nil || n != 2 {
		t.Fatalf("drained %d: %v", n, err)
	}
	if got := len(fake.ChatRequests()); got != asked {
		t.Fatalf("a changed file that changed nothing the model sees cost %d requests", got-asked)
	}

	// A new file changes what the model sees: that folder and its ancestor are asked again.
	if err := os.WriteFile(filepath.Join(root, "Notes", "idee-nouvelle.txt"), []byte("une idée\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	before = rescans(t, database)
	if err := runScan(context.Background(), scanOptions{Parallelism: 4}); err != nil {
		t.Fatal(err)
	}
	for rescans(t, database) == before {
		if time.Now().After(deadline) {
			t.Fatal("the second rescan hook never ran")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if got := strings.Join(pendingFolders(t, database), "|"); got != "|Notes" {
		t.Fatalf("queued after a new file: %q", got)
	}
	if n, err := svc.Drain(ctx, false); err != nil || n != 2 {
		t.Fatalf("drained %d: %v", n, err)
	}
	var paths []string
	for _, r := range fake.ChatRequests()[asked:] {
		var v struct {
			Path []struct {
				Name string `json:"name"`
			} `json:"path"`
		}
		for _, msg := range r.Messages {
			if msg.Role == "user" {
				_ = json.Unmarshal([]byte(msg.Content), &v)
			}
		}
		var parts []string
		for _, p := range v.Path {
			parts = append(parts, p.Name)
		}
		paths = append(paths, strings.Join(parts, "/"))
	}
	sort.Strings(paths)
	if strings.Join(paths, "|") != "|Notes" {
		t.Errorf("the model was asked about %q, want the root and Notes only", paths)
	}
}

func pendingFolders(t *testing.T, database interface {
	ClassifyPending(context.Context) ([]string, error)
}) []string {
	t.Helper()
	p, err := database.ClassifyPending(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func rescans(t *testing.T, database interface {
	RescanCount(context.Context) (int, error)
}) int {
	t.Helper()
	n, err := database.RescanCount(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return n
}
