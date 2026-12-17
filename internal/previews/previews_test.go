package previews

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"image"
	"image/color"
	"image/gif"
	"image/jpeg"
	"image/png"
	"net/http"
	"net/http/httptest"
	neturl "net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zeebo/blake3"
	"golang.org/x/image/bmp"
	"golang.org/x/image/tiff"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/processors"
	"github.com/VincentChalnot/cafi/internal/testdb"
)

// ---- pictures ----------------------------------------------------------------------------

func gradient(w, h int) *image.RGBA {
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			img.Set(x, y, color.RGBA{uint8(x * 255 / w), uint8(y * 255 / h), 128, 255})
		}
	}
	return img
}

func jpegBytes(t testing.TB, w, h int) []byte {
	t.Helper()
	var b bytes.Buffer
	if err := jpeg.Encode(&b, gradient(w, h), nil); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

// withEXIF inserts an APP1 Exif segment (orientation, and a GPS payload that must never come out) after SOI.
func withEXIF(jpg []byte, orientation uint16) []byte {
	tiff := []byte{'M', 'M', 0, 42, 0, 0, 0, 8, 0, 1, 0x01, 0x12, 0, 3, 0, 0, 0, 1, byte(orientation >> 8), byte(orientation), 0, 0, 0, 0, 0, 0}
	tiff = append(tiff, []byte("GPS_SECRET_48.8566N_2.3522E")...)
	seg := append([]byte("Exif\x00\x00"), tiff...)
	out := []byte{0xFF, 0xD8, 0xFF, 0xE1, byte((len(seg) + 2) >> 8), byte(len(seg) + 2)}
	out = append(out, seg...)
	return append(out, jpg[2:]...)
}

func pngBytes(w, h int, alpha bool) []byte {
	img := gradient(w, h)
	if alpha {
		for i := 3; i < len(img.Pix); i += 4 {
			img.Pix[i] = 100
		}
	}
	var b bytes.Buffer
	_ = png.Encode(&b, img)
	return b.Bytes()
}

func dims(t testing.TB, data []byte) (int, int) {
	t.Helper()
	cfg, format, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil || format != "jpeg" {
		t.Fatalf("a preview is a JPEG: %q %v", format, err)
	}
	return cfg.Width, cfg.Height
}

// ---- the world ---------------------------------------------------------------------------

type world struct {
	t       *testing.T
	d       *db.DB
	svc     *Service
	root    string
	cache   string
	tools   string
	user    int
	other   int
	src     int
	sc      authz.Scope
	calls   string // file the fake tools append to
	nowTime time.Time
}

type opts struct {
	mutate  func(*Config)
	noRoot  bool
	noTools bool
}

func newWorld(t *testing.T, o opts) *world {
	t.Helper()
	ctx := context.Background()
	d := db.New(testdb.Pool(t))
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	w := &world{t: t, d: d, root: t.TempDir(), cache: t.TempDir(), tools: t.TempDir(), nowTime: time.Now()}
	var err error
	if w.user, err = d.CreateUser(ctx, "vincent"); err != nil {
		t.Fatal(err)
	}
	if w.other, err = d.CreateUser(ctx, "partner"); err != nil {
		t.Fatal(err)
	}
	var root *string
	if !o.noRoot {
		root = &w.root
	}
	if w.src, err = d.CreateSource(ctx, w.user, "home", 0, root); err != nil {
		t.Fatal(err)
	}
	sc, err := d.LoadScope(ctx, w.user, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	w.sc = sc
	w.calls = filepath.Join(w.tools, "calls.log")
	if !o.noTools {
		w.fakeTools()
	}
	pc, err := processors.Parse(nil, "test")
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{CacheDir: w.cache, Key: []byte("0123456789abcdef0123456789abcdef"), Runner: &processors.Runner{Config: pc, WorkDir: t.TempDir()},
		Tools: map[string]string{"pdftoppm": filepath.Join(w.tools, "pdftoppm"), "ffprobe": filepath.Join(w.tools, "ffprobe"), "ffmpeg": filepath.Join(w.tools, "ffmpeg")},
		Now:   func() time.Time { return w.nowTime }}
	if o.mutate != nil {
		o.mutate(&cfg)
	}
	if w.svc, err = New(d.Pool, cfg); err != nil {
		t.Fatal(err)
	}
	return w
}

// fakeTools writes stand-ins for pdftoppm, ffprobe and ffmpeg: they log their arguments and write a real JPEG.
func (w *world) fakeTools() {
	fixture := filepath.Join(w.tools, "frame.jpg")
	if err := os.WriteFile(fixture, jpegBytes(w.t, 1000, 600), 0o600); err != nil {
		w.t.Fatal(err)
	}
	script := func(name, body string) {
		if err := os.WriteFile(filepath.Join(w.tools, name), []byte("#!/bin/sh\necho \""+name+" $@\" >> "+w.calls+"\n"+body), 0o700); err != nil {
			w.t.Fatal(err)
		}
	}
	script("pdftoppm", "for last; do :; done\ncp "+fixture+" \"$last.jpg\"\n")
	script("ffprobe", "echo 100.5\n")
	script("ffmpeg", "for last; do :; done\ncp "+fixture+" \"$last\"\n")
}

func (w *world) toolCalls(name string) int {
	data, _ := os.ReadFile(w.calls)
	n := 0
	for _, l := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(l, name+" ") {
			n++
		}
	}
	return n
}

// file writes a file under the root and indexes it; it returns the BLAKE3 the index knows.
func (w *world) file(folder, name string, data []byte, mime string) string {
	w.t.Helper()
	dir := filepath.Join(w.root, filepath.FromSlash(folder))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		w.t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), data, 0o644); err != nil {
		w.t.Fatal(err)
	}
	return w.index(folder, name, data, mime)
}

func (w *world) index(folder, name string, data []byte, mime string) string {
	w.t.Helper()
	h := blake3.Sum256(data)
	b3 := fmt.Sprintf("%x", h[:])
	id, err := w.d.UpsertBlob(context.Background(), w.src, b3, mime, int64(len(data)))
	if err != nil {
		w.t.Fatal(err)
	}
	if err := w.d.UpsertFilePath(context.Background(), w.src, folder, name, id, 1700000000); err != nil {
		w.t.Fatal(err)
	}
	return b3
}

func (w *world) serve(b3 string, kind Kind) (*Image, error) {
	return w.svc.Serve(context.Background(), w.sc, w.user, b3, kind)
}

func (w *world) must(b3 string, kind Kind) *Image {
	w.t.Helper()
	img, err := w.serve(b3, kind)
	if err != nil {
		w.t.Fatalf("%s %s: %v", b3[:8], kind, err)
	}
	return img
}

// ---- kinds -------------------------------------------------------------------------------

func TestPicturesAreScaledUprightAndStripped(t *testing.T) {
	w := newWorld(t, opts{})
	// A 600×300 JPEG whose EXIF says "turned right" and carries a GPS payload.
	b3 := w.file("Docs", "a.jpg", withEXIF(jpegBytes(t, 600, 300), 6), "image/jpeg")
	img := w.must(b3, Thumb)
	if img.ContentType != "image/jpeg" || img.ETag == "" {
		t.Fatalf("%+v", img)
	}
	if ww, hh := dims(t, img.Data); ww != 128 || hh != 256 {
		t.Fatalf("scaled to a 256 px long edge and turned upright: %d × %d", ww, hh)
	}
	for _, leak := range []string{"GPS_SECRET", "Exif", "48.8566"} {
		if bytes.Contains(img.Data, []byte(leak)) {
			t.Fatalf("the preview carries %q", leak)
		}
	}
	// The larger variant, never enlarged.
	if ww, hh := dims(t, w.must(b3, Preview).Data); ww != 300 || hh != 600 {
		t.Fatalf("a 600 px picture is not enlarged: %d × %d", ww, hh)
	}
	if len(img.Data) > 512<<10 {
		t.Fatalf("%d bytes", len(img.Data))
	}
}

func TestEveryAllowedPictureFormat(t *testing.T) {
	w := newWorld(t, opts{})
	var gb, bb, tb bytes.Buffer
	_ = gif.Encode(&gb, gradient(400, 100), &gif.Options{NumColors: 64})
	_ = bmp.Encode(&bb, gradient(300, 500))
	_ = tiff.Encode(&tb, gradient(500, 250), nil)
	for name, c := range map[string]struct {
		data []byte
		mime string
		w, h int
	}{
		"png":            {pngBytes(1000, 500, false), "image/png", 256, 128},
		"png with alpha": {pngBytes(300, 300, true), "image/png", 256, 256},
		"gif":            {gb.Bytes(), "image/gif", 256, 64},
		"bmp":            {bb.Bytes(), "image/bmp", 153, 256},
		"tiff":           {tb.Bytes(), "image/tiff", 256, 128},
		"jpeg":           {jpegBytes(t, 800, 200), "image/jpeg", 256, 64},
	} {
		b3 := w.file("F", name+".bin", c.data, c.mime)
		ww, hh := dims(t, w.must(b3, Thumb).Data)
		if ww != c.w || hh != c.h {
			t.Errorf("%s: %d × %d, want %d × %d", name, ww, hh, c.w, c.h)
		}
	}
}

func TestPDFPagesAndVideoPostersComeFromTheSandboxedTools(t *testing.T) {
	w := newWorld(t, opts{})
	pdf := w.file("Docs", "a.pdf", []byte("%PDF-1.7\n1 0 obj<<>>endobj\ntrailer<<>>\n%%EOF\n"), "application/pdf")
	img := w.must(pdf, Page)
	if ww, hh := dims(t, img.Data); ww != 768 || hh != 460 {
		t.Fatalf("a page is 768 px wide: %d × %d", ww, hh)
	}
	if w.toolCalls("pdftoppm") != 1 {
		t.Fatalf("pdftoppm ran %d times", w.toolCalls("pdftoppm"))
	}
	if ww, _ := dims(t, w.must(pdf, Preview).Data); ww != 1000 {
		t.Fatalf("%d", ww) // the fake tool always writes 1000 px: never enlarged
	}
	video := w.file("Videos", "a.mp4", append([]byte("\x00\x00\x00\x18ftypmp42\x00\x00\x00\x00mp42isom"), make([]byte, 100)...), "video/mp4")
	if ww, _ := dims(t, w.must(video, Poster).Data); ww != 512 {
		t.Fatalf("a poster is 512 px: %d", ww)
	}
	calls, _ := os.ReadFile(w.calls)
	if !strings.Contains(string(calls), "-ss 10.050") {
		t.Fatalf("the frame is taken at a tenth of the duration:\n%s", calls)
	}
	// Each kind is for its type only.
	if _, err := w.serve(pdf, Thumb); !isUnavailable(err, "unsupported") {
		t.Fatalf("a thumb of a PDF: %v", err)
	}
	if _, err := w.serve(video, Page); !isUnavailable(err, "unsupported") {
		t.Fatalf("a page of a video: %v", err)
	}
}

func isUnavailable(err error, reason string) bool {
	var u *UnavailableError
	return errors.As(err, &u) && u.Reason == reason
}

func TestWhatIsNeverRendered(t *testing.T) {
	w := newWorld(t, opts{mutate: func(c *Config) { c.MaxInput = 2000; c.MaxPixels = 1_000_000 }})
	for name, c := range map[string]struct {
		data []byte
		mime string
	}{
		"svg":              {[]byte(`<svg xmlns="http://www.w3.org/2000/svg"><script>alert(1)</script></svg>`), "image/svg+xml"},
		"html named jpg":   {[]byte("<html><body onload=alert(1)></body></html>"), "image/jpeg"},
		"an encrypted pdf": {[]byte("%PDF-1.7\ntrailer<</Encrypt 5 0 R>>\n"), "application/pdf"},
		"heic":             {append([]byte("\x00\x00\x00\x18ftypheic"), make([]byte, 40)...), "image/heic"},
		"a text file":      {[]byte("hello"), "text/plain"},
	} {
		b3 := w.file("X", name+".dat", c.data, c.mime)
		kind := Thumb
		if strings.Contains(name, "pdf") {
			kind = Page
		}
		if _, err := w.serve(b3, kind); !isUnavailable(err, "unsupported") {
			t.Errorf("%s: %v", name, err)
		}
	}
	// A decompression bomb: a PNG header announcing 30 000 × 30 000 pixels.
	bomb := pngBytes(10, 10, false)
	copy(bomb[16:], []byte{0, 0, 0x75, 0x30, 0, 0, 0x75, 0x30})
	binary.BigEndian.PutUint32(bomb[29:], crc32.ChecksumIEEE(bomb[12:29]))
	if _, err := w.serve(w.file("X", "bomb.png", bomb, "image/png"), Thumb); !errors.Is(err, ErrTooLarge) {
		t.Errorf("a decompression bomb: %v", err)
	}
	// An input over the limit.
	if _, err := w.serve(w.file("X", "big.jpg", jpegBytes(t, 900, 900), "image/jpeg"), Thumb); !errors.Is(err, ErrTooLarge) {
		t.Errorf("an input over the limit: %v", err)
	}
}

func TestUndecodableFilesFailOnceAndAreRemembered(t *testing.T) {
	w := newWorld(t, opts{})
	bad := append([]byte{0xFF, 0xD8, 0xFF, 0xE0}, bytes.Repeat([]byte{7}, 500)...)
	b3 := w.file("X", "broken.jpg", bad, "image/jpeg")
	var failed *FailedError
	if _, err := w.serve(b3, Thumb); !errors.As(err, &failed) || failed.RetryAfter <= 0 {
		t.Fatalf("%v", err)
	}
	// Remembered: no second attempt before the retry time (the file could be fixed and still not be looked at).
	if err := os.WriteFile(filepath.Join(w.root, "X", "broken.jpg"), jpegBytes(t, 50, 50), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := w.serve(b3, Thumb); !errors.As(err, &failed) {
		t.Fatalf("a failure is remembered: %v", err)
	}
	w.nowTime = w.nowTime.Add(2 * time.Hour)
	if _, err := w.serve(b3, Thumb); !isUnavailable(err, "changed") { // the file differs from the index now
		t.Fatalf("after the retry time: %v", err)
	}
}

func TestAFileChangedSinceTheScanIsNeverPreviewedAsTheBlob(t *testing.T) {
	w := newWorld(t, opts{})
	b3 := w.file("X", "a.jpg", jpegBytes(t, 300, 300), "image/jpeg")
	if err := os.WriteFile(filepath.Join(w.root, "X", "a.jpg"), jpegBytes(t, 301, 300), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := w.serve(b3, Thumb); !isUnavailable(err, "changed") {
		t.Fatalf("%v", err)
	}
	// A file that is gone, or a source whose bytes the server cannot reach.
	b4 := w.index("X", "ghost.jpg", []byte("ghost"), "image/jpeg")
	if _, err := w.serve(b4, Thumb); !isUnavailable(err, "not_local") {
		t.Fatalf("%v", err)
	}
	r := newWorld(t, opts{noRoot: true})
	b5 := r.index("X", "remote.jpg", jpegBytes(t, 100, 100), "image/jpeg")
	if _, err := r.serve(b5, Thumb); !isUnavailable(err, "not_local") {
		t.Fatalf("%v", err)
	}
}

func TestAMissingToolIsUnsupportedNotAFailure(t *testing.T) {
	w := newWorld(t, opts{noTools: true})
	pdf := w.file("Docs", "a.pdf", []byte("%PDF-1.7\n%%EOF\n"), "application/pdf")
	if _, err := w.serve(pdf, Page); !isUnavailable(err, "unsupported") {
		t.Fatalf("%v", err)
	}
}

// ---- access ------------------------------------------------------------------------------

func TestOnlyTheOwnerOfALivePathGetsAPreviewByDigest(t *testing.T) {
	w := newWorld(t, opts{})
	ctx := context.Background()
	b3 := w.file("Perso/Docs", "a.jpg", jpegBytes(t, 300, 300), "image/jpeg")
	w.file("Public", "copy.jpg", jpegBytes(t, 300, 300), "image/jpeg") // the same blob at a second path
	partner := func() authz.Scope {
		sc, err := w.d.LoadScope(ctx, w.other, nil, false)
		if err != nil {
			t.Fatal(err)
		}
		return sc
	}
	// The digest alone grants nothing: somebody who owns no such blob is forbidden, as for one that does not exist.
	if _, err := w.svc.Serve(ctx, partner(), w.other, b3, Thumb); !errors.Is(err, ErrForbidden) {
		t.Fatalf("a digest is not a capability: %v", err)
	}
	// An owner narrowed to browse only cannot read previews either.
	browse, err := w.d.LoadScope(ctx, w.user, []authz.Narrow{{SourceID: w.src, Prefix: "", Perms: []authz.Perm{authz.Browse}}}, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.svc.Serve(ctx, browse, w.user, b3, Thumb); !errors.Is(err, ErrForbidden) {
		t.Fatalf("browse is not content: %v", err)
	}
	// A narrowing that leaves the public copy with content is enough: the answer never says which path allowed it.
	pub, err := w.d.LoadScope(ctx, w.user, []authz.Narrow{{SourceID: w.src, Prefix: "Public", Perms: []authz.Perm{authz.Content}}}, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.svc.Serve(ctx, pub, w.user, b3, Thumb); err != nil {
		t.Fatalf("%v", err)
	}
	for _, id := range []string{strings.Repeat("0", 64), "nothex", strings.Repeat("A", 64)} {
		if _, err := w.serve(id, Thumb); !errors.Is(err, ErrForbidden) {
			t.Errorf("%q: %v", id, err)
		}
	}
	// The access check runs on a cache hit too: the owner made it, the partner may not have it.
	w.must(b3, Thumb)
	if _, err := w.svc.Serve(ctx, partner(), w.other, b3, Thumb); !errors.Is(err, ErrForbidden) {
		t.Fatalf("a cached preview is served without a check: %v", err)
	}
}

// ---- cache, budget, concurrency ---------------------------------------------------------------

func TestTheCacheIsContentAddressedAndBounded(t *testing.T) {
	w := newWorld(t, opts{})
	pdf := w.file("Docs", "a.pdf", []byte("%PDF-1.7\n%%EOF\n"), "application/pdf")
	a, b := w.must(pdf, Page), w.must(pdf, Page)
	if w.toolCalls("pdftoppm") != 1 || a.ETag != b.ETag || !bytes.Equal(a.Data, b.Data) {
		t.Fatalf("a cache hit ran the tool again: %d calls", w.toolCalls("pdftoppm"))
	}
	// Bounded: a cache of 20 KB keeps only the most recent files.
	small := newWorld(t, opts{mutate: func(c *Config) { c.CacheSize = 20 << 10 }})
	var hashes []string
	for i := 0; i < 12; i++ {
		hashes = append(hashes, small.file("F", fmt.Sprintf("%d.jpg", i), jpegBytes(t, 200+i, 200), "image/jpeg"))
	}
	for _, h := range hashes {
		small.must(h, Thumb)
	}
	var total int64
	_ = filepath.Walk(small.cache, func(_ string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			total += info.Size()
		}
		return nil
	})
	if total > 20<<10 {
		t.Fatalf("the cache holds %d bytes, its bound is 20 KB", total)
	}
	if _, ok := small.svc.cache.get(cacheKey(small.user, hashes[len(hashes)-1], Thumb)); !ok {
		t.Fatal("the most recent file was evicted")
	}
}

func TestOneGenerationPerBlobAndKindAtATime(t *testing.T) {
	w := newWorld(t, opts{})
	pdf := w.file("Docs", "a.pdf", []byte("%PDF-1.7\n%%EOF\n"), "application/pdf")
	var wg sync.WaitGroup
	var errs atomic.Int32
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := w.serve(pdf, Page); err != nil {
				errs.Add(1)
			}
		}()
	}
	wg.Wait()
	if errs.Load() != 0 || w.toolCalls("pdftoppm") != 1 {
		t.Fatalf("%d errors, the tool ran %d times for 8 concurrent requests", errs.Load(), w.toolCalls("pdftoppm"))
	}
}

func TestTheDailyBudgetBoundsCacheMisses(t *testing.T) {
	w := newWorld(t, opts{mutate: func(c *Config) { c.DailyBudget = 2 }})
	var hashes []string
	for i := 0; i < 3; i++ {
		hashes = append(hashes, w.file("F", fmt.Sprintf("%d.jpg", i), jpegBytes(t, 100+i, 100), "image/jpeg"))
	}
	w.must(hashes[0], Thumb)
	w.must(hashes[1], Thumb)
	var failed *FailedError
	if _, err := w.serve(hashes[2], Thumb); !errors.As(err, &failed) {
		t.Fatalf("a third miss: %v", err)
	}
	w.must(hashes[0], Thumb) // a hit costs nothing
	w.nowTime = w.nowTime.Add(25 * time.Hour)
	w.must(hashes[2], Thumb)
}

// ---- signed URLs -------------------------------------------------------------------------------

func TestSignedURLsAreBoundExpireAndCannotBeForged(t *testing.T) {
	w := newWorld(t, opts{})
	b3 := strings.Repeat("ab", 32)
	url := w.svc.SignedURL(b3, Thumb, w.user)
	parse := func(u string) (exp int64, sig string) {
		pu, err := neturl.Parse(u)
		if err != nil {
			t.Fatal(err)
		}
		exp, _ = strconv.ParseInt(pu.Query().Get("exp"), 10, 64)
		return exp, pu.Query().Get("sig")
	}
	exp, sig := parse(url)
	if !strings.HasPrefix(url, "/api/v1/blobs/"+b3+"/preview?kind=thumb&u=") || len(sig) != 64 {
		t.Fatalf("%s", url)
	}
	if !w.svc.VerifySigned(b3, Thumb, w.user, exp, sig) {
		t.Fatal("a fresh link is refused")
	}
	for name, ok := range map[string]bool{
		"another user":    w.svc.VerifySigned(b3, Thumb, w.other, exp, sig),
		"another blob":    w.svc.VerifySigned(strings.Repeat("cd", 32), Thumb, w.user, exp, sig),
		"another kind":    w.svc.VerifySigned(b3, Preview, w.user, exp, sig),
		"a later expiry":  w.svc.VerifySigned(b3, Thumb, w.user, exp+3600, sig),
		"a bad signature": w.svc.VerifySigned(b3, Thumb, w.user, exp, strings.Repeat("0", 64)),
	} {
		if ok {
			t.Errorf("accepted: %s", name)
		}
	}
	w.nowTime = w.nowTime.Add(6 * time.Minute)
	if w.svc.VerifySigned(b3, Thumb, w.user, exp, sig) {
		t.Error("an expired link is accepted")
	}
}

// ---- Immich ------------------------------------------------------------------------------------

func TestPicturesImmichManagesComeFromImmichAndNothingIsReadFromTheDisk(t *testing.T) {
	var requests []string
	immich := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		requests = append(requests, r.URL.Path+"?"+r.URL.RawQuery+" key="+r.Header.Get("x-api-key"))
		rw.Header().Set("Content-Type", "image/jpeg")
		// Immich's own thumbnail, with GPS in it: it must not come out either.
		_, _ = rw.Write(withEXIF(jpegBytes(t, 800, 600), 1))
	}))
	defer immich.Close()
	w := newWorld(t, opts{noRoot: true, mutate: func(c *Config) {
		c.Immich = &Immich{BaseURL: immich.URL, APIKey: "k3y"}
		c.SkipPaths = []string{"*:Photos"}
	}})
	ctx := context.Background()
	photo := w.index("Photos/2020", "IMG_1.jpg", []byte("the original, which is on the NAS"), "image/jpeg")
	var id int
	if err := w.d.Pool.QueryRow(ctx, `SELECT id FROM blobs WHERE blake3 = $1`, photo).Scan(&id); err != nil {
		t.Fatal(err)
	}
	if _, err := w.d.Pool.Exec(ctx, `INSERT INTO imports (kind, source_id) VALUES ('immich', $1)`, w.src); err != nil {
		t.Fatal(err)
	}
	if _, err := w.d.Pool.Exec(ctx, `INSERT INTO imported_files (import_id, external_id, folder, filename, mtime, status, reason, blob_id) VALUES (1, 'asset-1', 'Photos/2020', 'IMG_1.jpg', 0, 'matched', 't', $1)`, id); err != nil {
		t.Fatal(err)
	}
	img := w.must(photo, Thumb)
	if ww, hh := dims(t, img.Data); ww != 256 || hh != 192 || bytes.Contains(img.Data, []byte("GPS_SECRET")) {
		t.Fatalf("%d × %d", ww, hh)
	}
	if len(requests) != 1 || requests[0] != "/api/assets/asset-1/thumbnail?size=thumbnail key=k3y" {
		t.Fatalf("%v", requests)
	}
	w.must(photo, Preview)
	if len(requests) != 2 || !strings.Contains(requests[1], "size=preview") {
		t.Fatalf("%v", requests)
	}
	// Under Immich's subtree and not matched: unavailable, and the disk is not read (this source has no root at all).
	unmatched := w.index("Photos/2021", "IMG_2.jpg", []byte("another original"), "image/jpeg")
	if _, err := w.serve(unmatched, Thumb); !isUnavailable(err, "unsupported") {
		t.Fatalf("%v", err)
	}
	// An Immich that fails is a failure, remembered; one that does not know the asset falls through.
	immich.Close()
	broken := w.index("Photos/2022", "IMG_3.jpg", []byte("a third"), "image/jpeg")
	var bid int
	_ = w.d.Pool.QueryRow(ctx, `SELECT id FROM blobs WHERE blake3 = $1`, broken).Scan(&bid)
	if _, err := w.d.Pool.Exec(ctx, `INSERT INTO imported_files (import_id, external_id, folder, filename, mtime, status, reason, blob_id) VALUES (1, 'asset-3', 'Photos/2022', 'IMG_3.jpg', 0, 'matched', 't', $1)`, bid); err != nil {
		t.Fatal(err)
	}
	var failed *FailedError
	if _, err := w.serve(broken, Thumb); !errors.As(err, &failed) {
		t.Fatalf("%v", err)
	}
}

// ---- previews made while the bytes were at hand ------------------------------------------------

func TestPregeneratedPreviewsServeAFileTheServerCannotRead(t *testing.T) {
	var asked []int
	w := newWorld(t, opts{noRoot: true, mutate: func(c *Config) {
		c.RequestPull = func(_ context.Context, id int) error { asked = append(asked, id); return nil }
	}})
	ctx := context.Background()
	// A remote source: the server knows the file by its index entry only, and saw its bytes once, in staging.
	data := withEXIF(jpegBytes(t, 900, 600), 1)
	staged := filepath.Join(t.TempDir(), "staged")
	if err := os.WriteFile(staged, data, 0o600); err != nil {
		t.Fatal(err)
	}
	b3 := w.index("Docs", "a.jpg", data, "image/jpeg")
	if w.svc.Has(b3, "image/jpeg") {
		t.Fatal("made before it was asked")
	}
	if _, err := w.serve(b3, Thumb); !isUnavailable(err, "pending") || len(asked) != 1 {
		t.Fatalf("a preview that does not exist yet is asked for: %v %v", err, asked)
	}
	if err := w.svc.Pregenerate(ctx, b3, staged, "image/jpeg", int64(len(data))); err != nil {
		t.Fatal(err)
	}
	if !w.svc.Has(b3, "image/jpeg") {
		t.Fatal("not kept")
	}
	thumb, big := w.must(b3, Thumb), w.must(b3, Preview)
	if ww, _ := dims(t, thumb.Data); ww != 256 {
		t.Fatalf("%d", ww)
	}
	if ww, _ := dims(t, big.Data); ww != 900 || bytes.Contains(big.Data, []byte("GPS_SECRET")) {
		t.Fatalf("%d", ww)
	}
	if len(asked) != 1 {
		t.Fatalf("served from the artifacts, nothing asked again: %v", asked)
	}
	// Kept, not cached: the least-recently-used cache holds none of it and a flood of other previews cannot push it out.
	if _, ok := w.svc.cache.get(artifactKey(b3, Thumb)); ok {
		t.Fatal("an artifact is in the evictable cache")
	}
	// What the access check forbids stays forbidden.
	partner, _ := w.d.LoadScope(ctx, w.other, nil, false)
	if _, err := w.svc.Serve(ctx, partner, w.other, b3, Thumb); !errors.Is(err, ErrForbidden) {
		t.Fatalf("%v", err)
	}
	// A second call changes nothing.
	if err := w.svc.Pregenerate(ctx, b3, staged, "image/jpeg", int64(len(data))); err != nil {
		t.Fatal(err)
	}
}

func TestPregenerationByType(t *testing.T) {
	w := newWorld(t, opts{noRoot: true})
	ctx := context.Background()
	stage := func(data []byte) string {
		p := filepath.Join(t.TempDir(), "f")
		if err := os.WriteFile(p, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	pdf := []byte("%PDF-1.7\n%%EOF\n")
	b3 := w.index("Docs", "a.pdf", pdf, "application/pdf")
	if err := w.svc.Pregenerate(ctx, b3, stage(pdf), "application/pdf", int64(len(pdf))); err != nil {
		t.Fatal(err)
	}
	if ww, _ := dims(t, w.must(b3, Page).Data); ww != 768 || !w.svc.Has(b3, "application/pdf") {
		t.Fatalf("%d", ww)
	}
	video := append([]byte("\x00\x00\x00\x18ftypmp42\x00\x00\x00\x00mp42isom"), make([]byte, 100)...)
	b4 := w.index("V", "a.mp4", video, "video/mp4")
	if err := w.svc.Pregenerate(ctx, b4, stage(video), "video/mp4", int64(len(video))); err != nil {
		t.Fatal(err)
	}
	if ww, _ := dims(t, w.must(b4, Poster).Data); ww != 512 {
		t.Fatalf("%d", ww)
	}
	// What is not a preview type is left alone, with no error and nothing stored.
	text := []byte("hello")
	b5 := w.index("T", "a.txt", text, "text/plain")
	if err := w.svc.Pregenerate(ctx, b5, stage(text), "text/plain", 5); err != nil || w.svc.Has(b5, "text/plain") {
		t.Fatalf("%v", err)
	}
	if w.svc.Previewable("text/plain") || !w.svc.Previewable("Image/JPEG; charset=x") || !w.svc.Previewable("video/x-matroska") || !w.svc.Previewable("application/pdf") {
		t.Fatal("previewable types")
	}
	// A bomb and an input over the limit make nothing and are not errors of the blob.
	bomb := pngBytes(10, 10, false)
	copy(bomb[16:], []byte{0, 0, 0x75, 0x30, 0, 0, 0x75, 0x30})
	binary.BigEndian.PutUint32(bomb[29:], crc32.ChecksumIEEE(bomb[12:29]))
	b6 := w.index("X", "bomb.png", bomb, "image/png")
	if err := w.svc.Pregenerate(ctx, b6, stage(bomb), "image/png", int64(len(bomb))); err != nil || w.svc.Has(b6, "image/png") {
		t.Fatalf("%v", err)
	}
}

func TestTheArtifactQuotaIsHonouredAndFilesOfVanishedBlobsGoWithThem(t *testing.T) {
	w := newWorld(t, opts{noRoot: true, mutate: func(c *Config) { c.ArtifactSize = 120 << 10 }})
	ctx := context.Background()
	var kept, hashes []string
	var refused int
	for i := 0; i < 12; i++ {
		data := jpegBytes(t, 700+i, 500)
		p := filepath.Join(t.TempDir(), "f")
		if err := os.WriteFile(p, data, 0o600); err != nil {
			t.Fatal(err)
		}
		b3 := w.index("F", fmt.Sprintf("%d.jpg", i), data, "image/jpeg")
		hashes = append(hashes, b3)
		switch err := w.svc.Pregenerate(ctx, b3, p, "image/jpeg", int64(len(data))); {
		case err == nil:
			kept = append(kept, b3)
		case errors.Is(err, ErrQuota):
			refused++
		default:
			t.Fatal(err)
		}
	}
	if len(kept) < 2 || refused == 0 {
		t.Fatalf("kept %d, refused %d: the quota did not bind", len(kept), refused)
	}
	var total int64
	w.svc.artifacts.each(func(_ string, size int64) { total += size })
	if total > 120<<10 {
		t.Fatalf("%d bytes of artifacts, quota 120 KB", total)
	}
	// Nothing already kept was evicted to make room.
	for _, b := range kept {
		if !w.svc.artifacts.has(artifactKey(b, Thumb)) {
			t.Fatal("an artifact was evicted")
		}
	}
	// The last path of a blob disappears: its previews are deleted, the others stay.
	if _, err := w.d.Pool.Exec(ctx, `UPDATE file_paths SET deleted_at = now() WHERE filename = '0.jpg'`); err != nil {
		t.Fatal(err)
	}
	n, err := w.svc.PruneArtifacts(ctx)
	if err != nil || n == 0 || w.svc.artifacts.has(artifactKey(hashes[0], Thumb)) || !w.svc.artifacts.has(artifactKey(kept[len(kept)-1], Thumb)) {
		t.Fatalf("pruned %d: %v", n, err)
	}
}
