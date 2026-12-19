package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/download"
	"github.com/VincentChalnot/cafi/internal/staging"
)

// The faults of a real link, between the real client and the real relay: a
// proxy that counts the bytes the client sends and can sever the connection.
type cutProxy struct {
	ln     net.Listener
	target string
	up     atomic.Int64 // bytes client -> server: the slices
	cutAt  atomic.Int64 // sever when up reaches this (0: never)

	mu    sync.Mutex
	conns []net.Conn
}

func newCutProxy(t *testing.T, target string) *cutProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &cutProxy{ln: ln, target: target}
	t.Cleanup(func() { _ = ln.Close(); p.cut() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			s, err := net.Dial("tcp", target)
			if err != nil {
				_ = c.Close()
				continue
			}
			p.mu.Lock()
			p.conns = append(p.conns, c, s)
			p.mu.Unlock()
			go func() { _, _ = io.Copy(s, &countingReader{c, p}); _ = s.Close(); _ = c.Close() }()
			go func() { _, _ = io.Copy(c, s); _ = s.Close(); _ = c.Close() }()
		}
	}()
	return p
}

type countingReader struct {
	r io.Reader
	p *cutProxy
}

func (c *countingReader) Read(b []byte) (int, error) {
	n, err := c.r.Read(b)
	if total := c.p.up.Add(int64(n)); n > 0 {
		if at := c.p.cutAt.Load(); at > 0 && total >= at && c.p.cutAt.CompareAndSwap(at, 0) {
			go c.p.cut()
		}
	}
	return n, err
}

func (p *cutProxy) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.conns {
		_ = c.Close()
	}
	p.conns = nil
}

func (p *cutProxy) addr() string { return p.ln.Addr().String() }

const (
	envGroup  = 8192
	envWindow = 4
	// A group on the wire is its bytes and the nodes linking it to the root of the tree.
	wireGroup = envGroup + 700
)

type chunkedEnv struct {
	t     *testing.T
	root  string
	relay *download.Relay
	store *staging.Transient
	proxy *cutProxy
}

func randomFile(n int, seed uint64) []byte {
	b := make([]byte, n)
	r := rand.New(rand.NewPCG(seed, 3))
	for i := range b {
		b[i] = byte(r.Uint32())
	}
	return b
}

// startChunkedEnv runs the real relay (staging store of the given quota) behind
// a real gRPC server, and the real daemon of a client holding files, attached
// through a proxy that can be cut.
func startChunkedEnv(t *testing.T, quota int64, files map[string][]byte) *chunkedEnv {
	t.Helper()
	oldMin, oldMax := attachBackoffMin, attachBackoffMax
	attachBackoffMin, attachBackoffMax = 20*time.Millisecond, 100*time.Millisecond
	t.Cleanup(func() { attachBackoffMin, attachBackoffMax = oldMin, oldMax })
	root := filepath.Join(t.TempDir(), "home")
	for p, b := range files {
		full := filepath.Join(root, filepath.FromSlash(p))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	store, err := staging.Open(filepath.Join(t.TempDir(), "staging"), quota)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	relay := download.NewRelay(download.Options{Store: store, Group: envGroup, Window: envWindow, Stall: 700 * time.Millisecond, Timeout: 20 * time.Second})
	_, addr, _ := startRelayServer(t, "127.0.0.1:0", relay)
	proxy := newCutProxy(t, addr)
	useMachine(t, filepath.Join(t.TempDir(), "cafi.db"), proxy.addr(), "tok")
	runCLI(t, sourceAddCmd(), "home", root)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { _ = keepAttached(ctx, false); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	waitAvailable(t, relay, 1, true)
	return &chunkedEnv{t: t, root: root, relay: relay, store: store, proxy: proxy}
}

func (e *chunkedEnv) target(path string, content []byte) download.Target {
	return download.Target{SourceID: 1, Path: path, Blake3: b3(string(content)), Size: int64(len(content))}
}

// emptyStaging asserts nothing is left: no file, no quota.
func (e *chunkedEnv) emptyStaging() {
	e.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for e.store.Used() != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if ents, _ := filepath.Glob(filepath.Join(e.store.Dir(), "*")); len(ents) != 0 || e.store.Used() != 0 || e.store.Parked() != 0 {
		e.t.Fatalf("staging not empty: %v used=%d parked=%d", ents, e.store.Used(), e.store.Parked())
	}
}

func groups(n int) int { return (n + envGroup - 1) / envGroup }

// A file many times the quota streams through the window the quota allows, and
// everything is given back.
func TestChunkedDownloadOfAFileFarOverTheQuota(t *testing.T) {
	content := randomFile(4<<20+777, 1) // 4 MiB in 8 KiB groups, 512 times what the quota could hold...
	quota := int64(envWindow * envGroup)
	e := startChunkedEnv(t, quota, map[string][]byte{"big.bin": content})
	rc, err := e.relay.Open(t.Context(), e.target("big.bin", content))
	if err != nil {
		t.Fatal(err)
	}
	var got bytes.Buffer
	buf := make([]byte, 100_000)
	maxUsed := int64(0)
	for {
		n, err := rc.Read(buf)
		got.Write(buf[:n])
		maxUsed = max(maxUsed, e.store.Used())
		if err != nil {
			if err != io.EOF {
				t.Fatal(err)
			}
			break
		}
	}
	_ = rc.Close()
	if !bytes.Equal(got.Bytes(), content) {
		t.Fatal("the downloaded bytes differ")
	}
	if maxUsed > quota {
		t.Fatalf("the download held %d bytes of a %d-byte quota", maxUsed, quota)
	}
	if up := e.proxy.up.Load(); up > int64(groups(len(content)))*wireGroup+64<<10 {
		t.Fatalf("%d bytes crossed the link for a %d-byte file", up, len(content))
	}
	e.emptyStaging()
}

// The link drops mid-file; the browser resumes where it was (a Range request):
// the new transfer asks for the missing groups only.
func TestChunkedDownloadResumesAfterAConnectionDrop(t *testing.T) {
	content := randomFile(128*envGroup, 2)
	e := startChunkedEnv(t, 1<<20, map[string][]byte{"f.bin": content})
	chunkFault = func(id string, off int64, sl []byte) ([]byte, bool) {
		time.Sleep(2 * time.Millisecond)
		return sl, true
	}
	defer func() { chunkFault = nil }()

	rc, err := e.relay.Open(t.Context(), e.target("f.bin", content))
	if err != nil {
		t.Fatal(err)
	}
	e.proxy.cutAt.Store(e.proxy.up.Load() + int64(50*wireGroup))
	var got []byte
	buf := make([]byte, 4096)
	for {
		n, err := rc.Read(buf)
		got = append(got, buf[:n]...)
		if err != nil {
			if !errors.Is(err, download.ErrOffline) && !errors.Is(err, download.ErrTimeout) {
				t.Fatalf("the cut link surfaced as %v", err)
			}
			break
		}
		if len(got) == len(content) {
			t.Fatal("the connection was never cut")
		}
	}
	_ = rc.Close()
	if !bytes.Equal(got, content[:len(got)]) {
		t.Fatal("bytes released before the drop are not the file's")
	}
	up1 := e.proxy.up.Load()
	if len(got) < 40*envGroup {
		t.Fatalf("only %d bytes arrived before the drop", len(got))
	}
	e.emptyStaging()

	waitAvailable(t, e.relay, 1, false)
	waitAvailable(t, e.relay, 1, true)
	rc, err = e.relay.Open(t.Context(), e.target("f.bin", content))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rc.Seek(int64(len(got)), io.SeekStart); err != nil {
		t.Fatal(err)
	}
	rest, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	}
	_ = rc.Close()
	if !bytes.Equal(append(got, rest...), content) {
		t.Fatal("the resumed file differs")
	}
	missing := groups(len(content)) - len(got)/envGroup
	delta := e.proxy.up.Load() - up1
	t.Logf("fault injection: link cut after %d bytes released (%d groups); phase 1 moved %d bytes; resume moved %d bytes for %d missing groups (a whole file is %d bytes)",
		len(got), len(got)/envGroup, up1, delta, missing, len(content))
	if delta > int64(missing+1)*wireGroup+16<<10 || delta < int64(missing-1)*envGroup {
		t.Fatalf("the resume moved %d bytes for %d missing groups of %d bytes", delta, missing, envGroup)
	}
	e.emptyStaging()
}

func TestChunkedDownloadRefetchesACorruptGroupOverTheRealLink(t *testing.T) {
	content := randomFile(64*envGroup, 3)
	e := startChunkedEnv(t, 1<<20, map[string][]byte{"f.bin": content})
	var hit atomic.Bool
	chunkFault = func(id string, off int64, sl []byte) ([]byte, bool) {
		if off == 20*envGroup && hit.CompareAndSwap(false, true) {
			sl = bytes.Clone(sl)
			sl[len(sl)-17] ^= 0x80 // a byte flipped on the way
		}
		return sl, true
	}
	defer func() { chunkFault = nil }()
	before := e.proxy.up.Load()
	rc, err := e.relay.Open(t.Context(), e.target("f.bin", content))
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || !bytes.Equal(got, content) {
		t.Fatalf("read: %v", err)
	}
	moved := e.proxy.up.Load() - before
	t.Logf("fault injection: one corrupted group: %d bytes crossed the link for %d groups (%d bytes) of file: exactly one group sent twice", moved, 64, len(content))
	if moved < int64(65*envGroup) || moved > int64(65*wireGroup)+16<<10 {
		t.Fatalf("%d bytes moved: want the file plus exactly one group again", moved)
	}
	e.emptyStaging()
}

func TestChunkedDownloadSurvivesALostAnswerAndASlowLink(t *testing.T) {
	content := randomFile(48*envGroup, 4)
	e := startChunkedEnv(t, 1<<20, map[string][]byte{"f.bin": content})
	var lost atomic.Bool
	chunkFault = func(id string, off int64, sl []byte) ([]byte, bool) {
		time.Sleep(25 * time.Millisecond) // 48 * 25 ms: far over the 700 ms stall timeout, yet alive
		return sl, off != 10*envGroup || !lost.CompareAndSwap(false, true)
	}
	defer func() { chunkFault = nil }()
	before := e.proxy.up.Load()
	start := time.Now()
	rc, err := e.relay.Open(t.Context(), e.target("f.bin", content))
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || !bytes.Equal(got, content) {
		t.Fatalf("read: %v", err)
	}
	if time.Since(start) < 700*time.Millisecond {
		t.Fatal("the lost answer was not waited for")
	}
	moved := e.proxy.up.Load() - before
	if moved > int64(48*wireGroup)+16<<10 {
		t.Fatalf("%d bytes moved for a file of 48 groups, one answer of which was lost and not sent twice", moved)
	}
	e.emptyStaging()
}

// The holder's file changes while it is being downloaded: what was released is
// the indexed version, the rest never is, and the next attempt is refused outright.
func TestChunkedDownloadStopsWhenTheSourceChangesMidTransfer(t *testing.T) {
	content := randomFile(100*envGroup, 5)
	e := startChunkedEnv(t, 1<<20, map[string][]byte{"f.bin": content})
	var once atomic.Bool
	chunkFault = func(id string, off int64, sl []byte) ([]byte, bool) {
		time.Sleep(2 * time.Millisecond)
		if off >= 20*envGroup && once.CompareAndSwap(false, true) {
			f, err := os.OpenFile(filepath.Join(e.root, "f.bin"), os.O_WRONLY, 0)
			if err != nil {
				t.Error(err)
				return sl, true
			}
			patch := bytes.Repeat([]byte{0xEE}, 40*envGroup)
			_, _ = f.WriteAt(patch, 60*envGroup) // in place: same inode, same size
			_ = f.Close()
		}
		return sl, true
	}
	defer func() { chunkFault = nil }()
	rc, err := e.relay.Open(t.Context(), e.target("f.bin", content))
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(rc)
	_ = rc.Close()
	if !errors.Is(err, download.ErrChanged) {
		t.Fatalf("got %v, want ErrChanged", err)
	}
	if len(got) > 60*envGroup || !bytes.Equal(got, content[:len(got)]) {
		t.Fatalf("released %d bytes: bytes of two versions must never be mixed", len(got))
	}
	chunkFault = nil
	if _, err := e.relay.Open(t.Context(), e.target("f.bin", content)); !errors.Is(err, download.ErrChanged) {
		t.Fatalf("the next attempt: %v", err)
	}
	e.emptyStaging()
}

func TestChunkedDownloadCancelledStopsTheClient(t *testing.T) {
	content := randomFile(200*envGroup, 6)
	e := startChunkedEnv(t, 1<<20, map[string][]byte{"f.bin": content})
	chunkFault = func(id string, off int64, sl []byte) ([]byte, bool) {
		time.Sleep(10 * time.Millisecond)
		return sl, true
	}
	defer func() { chunkFault = nil }()
	ctx, cancel := context.WithCancel(t.Context())
	rc, err := e.relay.Open(ctx, e.target("f.bin", content))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(rc, make([]byte, 10*envGroup)); err != nil {
		t.Fatal(err)
	}
	cancel()
	_, err = io.ReadAll(rc)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("read after cancel: %v", err)
	}
	_ = rc.Close()
	e.emptyStaging()
	time.Sleep(200 * time.Millisecond) // answers already on the wire
	a := e.proxy.up.Load()
	time.Sleep(300 * time.Millisecond)
	if b := e.proxy.up.Load(); b != a {
		t.Fatalf("the client went on sending after the cancellation (%d more bytes)", b-a)
	}
	if a > int64(40*wireGroup) {
		t.Fatalf("%d bytes crossed the link of a download cancelled after 10 groups", a)
	}
	// The slot of the client is free again.
	rc, err = e.relay.Open(t.Context(), e.target("f.bin", content))
	if err != nil {
		t.Fatalf("after the cancellation: %v", err)
	}
	_ = rc.Close()
	e.emptyStaging()
}
