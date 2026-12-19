// Command cafi-procbench measures what one processor costs per blob: wall time, and the CPU
// time of the processes it starts, with N concurrent workers, on the fixture tree (and a few
// synthetic files). It runs the processors of a processors file through the same Runner as the
// server, with the same sandbox; a processor with a service is measured with and without it.
//
//	cafi-procbench -config config/processors.toml -code magika -workers 2,8
//
// It reads nothing but the files it generates in a temporary directory.
package main

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/VincentChalnot/cafi/internal/fixtures"
	"github.com/VincentChalnot/cafi/internal/processors"
)

func main() {
	processors.RunSandboxChild()
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "cafi-procbench:", err)
		os.Exit(1)
	}
}

type blob struct {
	path, mime, name string
}

func run() error {
	config := flag.String("config", "config/processors.toml", "processors file")
	codes := flag.String("code", "magika", "processors to measure, comma separated")
	workers := flag.String("workers", "2,8", "worker counts, comma separated")
	blobs := flag.Int("blobs", 400, "blobs per measurement (the files are cycled)")
	repeat := flag.Int("repeat", 3, "measurements per line; the median is printed")
	serviceWorkers := flag.Int("service-workers", 0, "helpers of a service (0: the processor's setting)")
	warm := flag.Bool("warm", true, "run one blob before the clock starts, so that a service is measured once running (its start is printed apart)")
	flag.Parse()
	cfg, err := processors.Load(*config)
	if err != nil {
		return err
	}
	dir, err := os.MkdirTemp("", "procbench-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	files, err := corpus(dir)
	if err != nil {
		return err
	}
	exe, _ := os.Executable()
	fmt.Printf("%-10s %-9s %7s %7s %12s %12s %11s %11s %10s\n", "processor", "mode", "workers", "blobs", "wall ms/blob", "CPU ms/blob", "p50 ms", "p95 ms", "first ms")
	for _, code := range strings.Split(*codes, ",") {
		var p *processors.Processor
		for i := range cfg.Processors {
			if cfg.Processors[i].Code == code {
				p = &cfg.Processors[i]
			}
		}
		if p == nil {
			return fmt.Errorf("no processor %q", code)
		}
		var mine []blob
		for _, f := range files {
			if p.Matches(processors.Subject{MIME: f.mime, Size: 1, Filename: f.name}) {
				mine = append(mine, f)
			}
		}
		if len(mine) == 0 {
			fmt.Printf("%-10s no file of the corpus matches it\n", code)
			continue
		}
		modes := []string{"command"}
		if p.Builtin != "" {
			modes = []string{"builtin"}
		}
		if p.Service != "" {
			modes = append(modes, "service")
		}
		for _, w := range strings.Split(*workers, ",") {
			n, _ := strconv.Atoi(w)
			for _, mode := range modes {
				q := *p
				if mode == "command" {
					q.Service = ""
				}
				if *serviceWorkers > 0 {
					q.ServiceWorkers = *serviceWorkers
				}
				var runs []result
				for range *repeat {
					r, err := measure(cfg, &q, mine, exe, n, *blobs, *warm)
					if err != nil {
						return fmt.Errorf("%s %s: %w", code, mode, err)
					}
					runs = append(runs, r)
				}
				slices.SortFunc(runs, func(a, b result) int { return int(a.wall - b.wall) })
				r := runs[len(runs)/2]
				fmt.Printf("%-10s %-9s %7d %7d %12.1f %12.1f %11.1f %11.1f %10.0f\n", code, mode, n, *blobs,
					ms(r.wall)/float64(*blobs), ms(r.cpu)/float64(*blobs), ms(r.p50), ms(r.p95), ms(r.first))
			}
		}
	}
	return nil
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

type result struct{ wall, cpu, p50, p95, first time.Duration }

// measure runs n blobs through workers goroutines, as the workers of the server do, on a fresh Runner
// (so a service starts cold, and its start is part of the measurement).
func measure(cfg *processors.Config, p *processors.Processor, files []blob, exe string, workers, n int, warm bool) (result, error) {
	r := &processors.Runner{Config: cfg, WorkDir: os.TempDir(), SandboxExe: exe}
	var first time.Duration
	if warm {
		t := time.Now()
		if _, err := r.Run(context.Background(), p, processors.Input{Path: files[0].path, MIME: files[0].mime, Filename: files[0].name, Size: 1}); err != nil && !errors.Is(err, processors.ErrNotApplicable) {
			return result{}, err
		}
		first = time.Since(t)
	}
	var before syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_CHILDREN, &before)
	lat := make([]time.Duration, n)
	var next int
	var mu sync.Mutex
	var firstErr error
	var wg sync.WaitGroup
	start := time.Now()
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				mu.Lock()
				i := next
				next++
				mu.Unlock()
				if i >= n {
					return
				}
				f := files[i%len(files)]
				t := time.Now()
				_, err := r.Run(context.Background(), p, processors.Input{Path: f.path, MIME: f.mime, Filename: f.name, Size: 1})
				lat[i] = time.Since(t)
				if err != nil && !errors.Is(err, processors.ErrNotApplicable) {
					mu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("%s: %w", f.name, err)
					}
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	wall := time.Since(start)
	r.Close() // the helper's CPU is counted once it is reaped
	var after syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_CHILDREN, &after)
	cpu := tv(after.Utime) + tv(after.Stime) - tv(before.Utime) - tv(before.Stime)
	slices.Sort(lat)
	return result{wall: wall, cpu: cpu, p50: lat[n/2], p95: lat[n*95/100], first: first}, firstErr
}

func tv(t syscall.Timeval) time.Duration {
	return time.Duration(t.Sec)*time.Second + time.Duration(t.Usec)*time.Microsecond
}

// corpus is the fixture tree plus a few synthetic files of kinds the tree does not have.
func corpus(dir string) ([]blob, error) {
	root := filepath.Join(dir, "tree")
	m, err := fixtures.Generate(root, 42)
	if err != nil {
		return nil, err
	}
	var out []blob
	for _, f := range m.Files {
		out = append(out, blob{filepath.Join(root, filepath.FromSlash(f.Path)), f.MimeSniffed, filepath.Base(f.Path)})
	}
	syn := filepath.Join(dir, "synthetic")
	if err := os.MkdirAll(syn, 0o755); err != nil {
		return nil, err
	}
	for i := range 64 {
		noise := make([]byte, 1<<10+i*40_000)
		_, _ = rand.Read(noise)
		name := fmt.Sprintf("blob-%02d.bin", i)
		mime := "application/octet-stream"
		if i%4 == 0 {
			noise = []byte(strings.Repeat(fmt.Sprintf("line %d of a text that goes on\n", i), 1+i*50))
			name, mime = fmt.Sprintf("note-%02d.txt", i), "text/plain; charset=utf-8"
		}
		p := filepath.Join(syn, name)
		if err := os.WriteFile(p, noise, 0o600); err != nil {
			return nil, err
		}
		out = append(out, blob{p, mime, name})
	}
	return out, nil
}
