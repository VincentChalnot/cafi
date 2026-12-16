package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/VincentChalnot/cafi/internal/fixtures"
)

// BenchmarkScan measures a complete first scan (walk, hash, state writes,
// events, acks) against a recording server, on the fixture tree and on a
// larger synthetic tree of small files. Run:
//
//	go test ./cmd/cafi-client -run '^$' -bench Scan -benchtime 3x
//
// A scan is bound by SQLite commits when they are issued per file.
func BenchmarkScan(b *testing.B) {
	for _, tc := range []struct {
		name  string
		build func(tb testing.TB, root string)
	}{
		{"fixtures", func(tb testing.TB, root string) {
			if _, err := fixtures.Generate(root, 42); err != nil {
				tb.Fatal(err)
			}
		}},
		{"synthetic-5000", func(tb testing.TB, root string) { synthetic(tb, root, 5000) }},
	} {
		b.Run(tc.name, func(b *testing.B) {
			root := filepath.Join(b.TempDir(), "home")
			tc.build(b, root)
			_, addr := startRecorder(b)
			for range b.N {
				state := filepath.Join(b.TempDir(), "cafi.db")
				useMachine(b, state, addr, "tok")
				runCLI(b, sourceAddCmd(), "home", root)
				b.StartTimer()
				if err := runScan(context.Background(), scanOptions{Parallelism: 4}); err != nil {
					b.Fatal(err)
				}
				b.StopTimer()
			}
		})
	}
}

// synthetic writes n small files spread over n/100 directories.
func synthetic(tb testing.TB, root string, n int) {
	tb.Helper()
	for i := 0; i < n; i++ {
		p := filepath.Join(root, fmt.Sprintf("d%03d", i/100), fmt.Sprintf("f%05d.txt", i))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			tb.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(fmt.Sprintf("file number %d\n", i)), 0o644); err != nil {
			tb.Fatal(err)
		}
	}
}
