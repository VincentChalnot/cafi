package processors

import (
	"context"
	"crypto/rand"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sync"
	"testing"

	"github.com/VincentChalnot/cafi/internal/fixtures"
)

// magikaProcessor is the reference configuration's magika processor, or a skip when the tools are not there
// (CI installs them; `mise run test-toolchain` runs this in the toolchain image).
func magikaProcessor(t *testing.T) (*Config, *Processor) {
	t.Helper()
	if _, err := exec.LookPath("magika"); err != nil {
		t.Skip("magika is not installed")
	}
	if err := exec.Command("python3", "-I", "-c", "import magika, numpy, onnxruntime").Run(); err != nil {
		t.Skip("python3 with the magika package is not installed")
	}
	c, err := Load("../../config/processors.toml")
	if err != nil {
		t.Fatal(err)
	}
	for i := range c.Processors {
		if c.Processors[i].Code == "magika" {
			return c, &c.Processors[i]
		}
	}
	t.Fatal("no magika processor in the reference configuration")
	return nil, nil
}

// The helper gives what the command gives, key by key and value by value, score included, on every file of the
// fixture tree and on the edge cases a blob can be: empty, a few bytes, noise, a text without an extension.
func TestTheMagikaHelperGivesWhatTheCommandGives(t *testing.T) {
	c, p := magikaProcessor(t)
	if p.Service != "magika" {
		t.Fatal("the reference configuration does not use the helper")
	}
	root := filepath.Join(t.TempDir(), "tree")
	m, err := fixtures.Generate(root, 42)
	if err != nil {
		t.Fatal(err)
	}
	type file struct{ path, mime, name string }
	var files []file
	for _, f := range m.Files {
		files = append(files, file{filepath.Join(root, filepath.FromSlash(f.Path)), f.MimeSniffed, filepath.Base(f.Path)})
	}
	edge := t.TempDir()
	noise := make([]byte, 100_000)
	_, _ = rand.Read(noise)
	for name, data := range map[string][]byte{"empty": nil, "tiny": []byte("hi\n"), "seven": []byte("1234567"), "eight": []byte("12345678"),
		"noise.bin": noise, "notes": []byte("Rendez-vous chez le notaire le 12 mars.\nApporter les originaux.\n"), "page.html": []byte("<!doctype html><title>x</title><p>hello")} {
		if err := os.WriteFile(filepath.Join(edge, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
		files = append(files, file{filepath.Join(edge, name), "", name})
	}

	exe, _ := os.Executable()
	oneShot := *p
	oneShot.Service = ""
	command := &Runner{Config: c, WorkDir: t.TempDir(), SandboxExe: exe}
	service := &Runner{Config: c, WorkDir: t.TempDir(), SandboxExe: exe}
	t.Cleanup(service.Close)
	// Eight at a time, as the workers do: a process per file is slow, and the helper takes them one by one.
	var wg sync.WaitGroup
	sem := make(chan struct{}, 8)
	for _, f := range files {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer func() { <-sem; wg.Done() }()
			in := Input{Path: f.path, MIME: f.mime, Filename: f.name}
			want, err := command.Run(context.Background(), &oneShot, in)
			if err != nil {
				t.Errorf("%s: the command: %v", f.name, err)
				return
			}
			got, err := service.Run(context.Background(), p, in)
			if err != nil {
				t.Errorf("%s: the helper: %v", f.name, err)
				return
			}
			if !reflect.DeepEqual(got.Metadata, want.Metadata) {
				t.Errorf("%s:\n helper  %v\n command %v", f.name, got.Metadata, want.Metadata)
			}
		}()
	}
	wg.Wait()
	// It was the helper that answered, one process for all of them.
	service.svcMu.Lock()
	sp := service.pools["magika"]
	service.svcMu.Unlock()
	if sp == nil {
		t.Fatal("the helper never started: the command answered")
	}
	sp.mu.Lock()
	defer sp.mu.Unlock()
	served := 0
	for _, h := range sp.idle {
		served += h.served
	}
	if len(sp.idle) < 1 || len(sp.idle) > p.ServiceWorkers || served != len(files) {
		t.Fatalf("%d helpers (at most %d) served %d of %d blobs", len(sp.idle), p.ServiceWorkers, served, len(files))
	}
}
