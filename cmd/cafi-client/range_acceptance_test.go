package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
)

func (s *spaceStack) get(path, token string, header map[string]string) (*http.Response, error) {
	req, err := http.NewRequest("GET", s.base+path, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	for k, v := range header {
		req.Header.Set(k, v)
	}
	return http.DefaultClient.Do(req)
}

func (s *spaceStack) fetch(path, token string, header map[string]string) (int, http.Header, []byte) {
	s.t.Helper()
	res, err := s.get(path, token, header)
	if err != nil {
		s.t.Fatal(err)
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		s.t.Fatalf("reading the body of %v: %v", header, err)
	}
	return res.StatusCode, res.Header, b
}

func fileIDOf(t *testing.T, database *db.DB, source int, name string) string {
	t.Helper()
	var id string
	if err := database.Pool.QueryRow(context.Background(),
		`SELECT version_id::text FROM file_paths WHERE source_id = $1 AND folder = 'docs' AND filename = $2 AND deleted_at IS NULL`, source, name).Scan(&id); err != nil {
		t.Fatalf("%s of source %d is not indexed: %v", name, source, err)
	}
	return id
}

// Range requests over the real HTTP route, for an original held by a remote
// client (relayed, chunk by chunk) and for one the server reads from its own
// disk: the same bytes, the same answers, and a quota that holds a few groups.
func TestRangeRequestsOnOriginals(t *testing.T) {
	root := filepath.Join(t.TempDir(), "home")
	content := randomFile(64*envGroup+123, 41)
	if err := os.MkdirAll(filepath.Join(root, "docs"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "docs", "range.bin"), content, 0o644); err != nil {
		t.Fatal(err)
	}
	st, database, source := startSpaceStackWith(t, spaceOpts{chunked: true, localRoot: root})
	useMachine(t, filepath.Join(t.TempDir(), "cafi.db"), st.grpcAddr, st.token)
	runCLI(t, sourceAddCmd(), "home", root)
	runCLI(t, sourceAddCmd(), "lcl", root)
	if err := runScan(context.Background(), scanOptions{Parallelism: 1}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { _ = keepAttached(ctx, false); close(done) }()
	defer func() { cancel(); <-done }()
	waitAvailable(t, st.relay, source, true)

	N := len(content)
	for name, id := range map[string]string{"remote": fileIDOf(t, database, source, "range.bin"), "local": fileIDOf(t, database, st.localSource, "range.bin")} {
		t.Run(name, func(t *testing.T) {
			st.t = t
			st.skew.Add(int64(2 * time.Minute)) // the budget of downloads refills
			url := "/api/v1/files/" + id + "/download"
			get := func(h map[string]string) (int, http.Header, []byte) { return st.fetch(url, st.owner, h) }

			code, hdr, body := get(nil)
			etag := hdr.Get("ETag")
			if code != 200 || !bytes.Equal(body, content) || hdr.Get("Accept-Ranges") != "bytes" || etag == "" {
				t.Fatalf("full download: %d, %d bytes, headers %v", code, len(body), hdr)
			}
			if strings.Contains(etag, b3(string(content))[:16]) {
				t.Fatalf("the validator %s shows the digest", etag)
			}
			if hdr.Get("Content-Length") != fmt.Sprint(N) {
				t.Fatalf("Content-Length %q", hdr.Get("Content-Length"))
			}
			for _, tc := range []struct {
				name, rng string
				from, to  int // inclusive
			}{
				{"start", "bytes=0-99", 0, 99},
				{"a group boundary", fmt.Sprintf("bytes=%d-%d", 7*envGroup-10, 7*envGroup+10), 7*envGroup - 10, 7*envGroup + 10},
				{"the middle", fmt.Sprintf("bytes=%d-%d", 30*envGroup+5, 33*envGroup+5), 30*envGroup + 5, 33*envGroup + 5},
				{"open ended", fmt.Sprintf("bytes=%d-", N-200), N - 200, N - 1},
				{"suffix", "bytes=-50", N - 50, N - 1},
				{"past the end is trimmed", fmt.Sprintf("bytes=%d-%d", N-10, N+500), N - 10, N - 1},
			} {
				code, hdr, body := get(map[string]string{"Range": tc.rng})
				if code != 206 || !bytes.Equal(body, content[tc.from:tc.to+1]) || hdr.Get("Content-Range") != fmt.Sprintf("bytes %d-%d/%d", tc.from, tc.to, N) {
					t.Errorf("%s (%s): %d, %d bytes, Content-Range %q", tc.name, tc.rng, code, len(body), hdr.Get("Content-Range"))
				}
			}
			// Unsatisfiable: the answer says how long the file is. Malformed: refused all the same.
			if code, hdr, _ := get(map[string]string{"Range": fmt.Sprintf("bytes=%d-", N+5)}); code != 416 || hdr.Get("Content-Range") != fmt.Sprintf("bytes */%d", N) {
				t.Errorf("a start past the end: %d, Content-Range %q", code, hdr.Get("Content-Range"))
			}
			for _, rng := range []string{"bytes=9-3", "bytes=abc", "items=0-5"} {
				if code, _, _ := get(map[string]string{"Range": rng}); code != 416 && code != 200 {
					t.Errorf("malformed %s: %d", rng, code)
				}
			}
			if code, _, body := get(map[string]string{"Range": "bytes=10-19", "If-Range": etag}); code != 206 || !bytes.Equal(body, content[10:20]) {
				t.Errorf("If-Range with the validator: %d", code)
			}
			if code, _, body := get(map[string]string{"Range": "bytes=10-19", "If-Range": `"another"`}); code != 200 || !bytes.Equal(body, content) {
				t.Errorf("If-Range with another validator must restart: %d, %d bytes", code, len(body))
			}

			// A browser resumes an interrupted download: it keeps what it has and asks for the rest.
			res, err := st.get(url, st.owner, nil)
			if err != nil {
				t.Fatal(err)
			}
			head := make([]byte, 3*envGroup+17)
			if _, err := io.ReadFull(res.Body, head); err != nil {
				t.Fatal(err)
			}
			_ = res.Body.Close() // the connection is gone
			code, _, rest := get(map[string]string{"Range": fmt.Sprintf("bytes=%d-", len(head)), "If-Range": etag})
			if code != 206 || !bytes.Equal(append(head, rest...), content) {
				t.Fatalf("the resumed download: %d, %d bytes", code, len(head)+len(rest))
			}
			deadline := time.Now().Add(3 * time.Second)
			for st.chunkStore.Used() != 0 && time.Now().Before(deadline) {
				time.Sleep(10 * time.Millisecond)
			}
			if st.chunkStore.Used() != 0 {
				t.Fatalf("a download left %d bytes of the quota", st.chunkStore.Used())
			}
		})
	}

	t.Run("a short range asks the client for the groups it needs only", func(t *testing.T) {
		st.t = t
		st.skew.Add(int64(2 * time.Minute))
		id := fileIDOf(t, database, source, "range.bin")
		var mu sync.Mutex
		seen := map[int64]bool{}
		chunkFault = func(_ string, off int64, sl []byte) ([]byte, bool) {
			mu.Lock()
			seen[off] = true
			mu.Unlock()
			return sl, true
		}
		defer func() { chunkFault = nil }()
		offsets := func() []int64 {
			mu.Lock()
			defer mu.Unlock()
			var o []int64
			for k := range seen {
				o = append(o, k)
			}
			sort.Slice(o, func(i, j int) bool { return o[i] < o[j] })
			clear(seen)
			return o
		}
		url := "/api/v1/files/" + id + "/download"
		st.fetch(url, st.owner, map[string]string{"Range": "bytes=0-0"})
		if o := offsets(); fmt.Sprint(o) != "[0]" {
			t.Errorf("one byte at the start fetched the groups at %v", o)
		}
		st.fetch(url, st.owner, map[string]string{"Range": "bytes=-50"})
		if o := offsets(); fmt.Sprint(o) != fmt.Sprint([]int64{int64(64 * envGroup)}) {
			t.Errorf("the last 50 bytes fetched the groups at %v", o)
		}
		st.fetch(url, st.owner, map[string]string{"Range": fmt.Sprintf("bytes=%d-%d", 20*envGroup+1, 20*envGroup+2)})
		if o := offsets(); fmt.Sprint(o) != fmt.Sprint([]int64{int64(20 * envGroup)}) {
			t.Errorf("two bytes in the middle fetched the groups at %v", o)
		}
	})

	t.Run("the first bytes leave before the file has arrived", func(t *testing.T) {
		st.t = t
		st.skew.Add(int64(2 * time.Minute))
		id := fileIDOf(t, database, source, "range.bin")
		release := make(chan struct{})
		chunkFault = func(_ string, off int64, sl []byte) ([]byte, bool) {
			if off >= 16*envGroup {
				<-release
			}
			return sl, true
		}
		defer func() { chunkFault = nil }()
		res, err := st.get("/api/v1/files/"+id+"/download", st.owner, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		if res.StatusCode != 200 {
			t.Fatalf("status %d", res.StatusCode)
		}
		head := make([]byte, 8*envGroup)
		got := make(chan error, 1)
		go func() { _, err := io.ReadFull(res.Body, head); got <- err }()
		select {
		case err := <-got:
			if err != nil || !bytes.Equal(head, content[:len(head)]) {
				t.Fatalf("the first bytes: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("nothing was sent before the whole file arrived")
		}
		close(release)
		rest, err := io.ReadAll(res.Body)
		if err != nil || !bytes.Equal(append(head, rest...), content) {
			t.Fatalf("the rest: %v", err)
		}
	})

	t.Run("a source modified during the download ends it short, never with other bytes", func(t *testing.T) {
		st.t = t
		st.skew.Add(int64(2 * time.Minute))
		id := fileIDOf(t, database, source, "range.bin")
		var once sync.Once
		chunkFault = func(_ string, off int64, sl []byte) ([]byte, bool) {
			time.Sleep(2 * time.Millisecond)
			if off >= 12*envGroup {
				once.Do(func() {
					f, err := os.OpenFile(filepath.Join(root, "docs", "range.bin"), os.O_WRONLY, 0)
					if err == nil {
						_, _ = f.WriteAt(bytes.Repeat([]byte{0x77}, 30*envGroup), 30*envGroup)
						_ = f.Close()
					}
				})
			}
			return sl, true
		}
		defer func() { chunkFault = nil }()
		res, err := st.get("/api/v1/files/"+id+"/download", st.owner, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		if res.StatusCode != 200 {
			t.Fatalf("status %d", res.StatusCode)
		}
		body, err := io.ReadAll(res.Body)
		if err == nil {
			t.Fatalf("a download of a file modified under it ended as complete (%d bytes)", len(body))
		}
		if len(body) > 30*envGroup || !bytes.Equal(body, content[:len(body)]) {
			t.Fatalf("%d bytes were sent, not all of the indexed version", len(body))
		}
	})
}
