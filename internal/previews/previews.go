// Package previews serves small, safe renditions of the files the index knows (docs/specs/10-triage-workflows.md,
// section G): a thumbnail of a picture, the first page of a PDF, a frame of a video. It is not a download route:
// nothing it returns is the original, and what it returns is always an image of its own making, re-encoded from the
// pixels, with no EXIF, no GPS and no name.
package previews

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/singleflight"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/processors"
	"github.com/VincentChalnot/cafi/internal/staging"
)

// Kind is a rendition.
type Kind string

// The kinds of spec 10 §G.1.
const (
	Thumb   Kind = "thumb"   // a picture, 256 px on its long edge
	Page    Kind = "page"    // the first page of a PDF, 768 px
	Poster  Kind = "poster"  // a frame of a video, 512 px
	Preview Kind = "preview" // the larger variant of the three, 1024 px
)

func (k Kind) edge() int {
	switch k {
	case Thumb:
		return 256
	case Page:
		return 768
	case Poster:
		return 512
	}
	return 1024
}

// ParseKind validates a kind.
func ParseKind(s string) (Kind, bool) {
	switch k := Kind(s); k {
	case Thumb, Page, Poster, Preview:
		return k, true
	}
	return "", false
}

// generatorVersion is part of every cache key: a change of how previews are made starts a new cache.
const generatorVersion = "g2"

// Errors a caller maps to answers (docs/api.md): the codes of spec 10 §G.2.
var (
	// ErrForbidden: no live path of the blob lies where the caller has the content permission, or there is no such
	// blob: the two are not told apart.
	ErrForbidden = errors.New("preview forbidden")
	// ErrFailed: the tool refused or timed out; remembered, not retried before RetryAfter.
	ErrFailed = errors.New("preview failed")
)

// UnavailableError: no readable bytes, or a format previews are not made of.
type UnavailableError struct {
	// Reason: not_local (the bytes are on a machine the server does not read), changed (the file differs from
	// what was indexed), unsupported (format, tool, or a subtree Immich manages without a match), disabled.
	Reason string
}

func (e *UnavailableError) Error() string { return "preview unavailable: " + e.Reason }

// FailedError carries when a failed generation may be retried.
type FailedError struct{ RetryAfter time.Duration }

func (e *FailedError) Error() string { return ErrFailed.Error() }
func (e *FailedError) Unwrap() error { return ErrFailed }

// Image is a rendition ready to send.
type Image struct {
	Data        []byte
	ContentType string
	// ETag is the cache key: the answer for it never changes.
	ETag string
}

// Config configures a Service. Zero values take the defaults of the spec.
type Config struct {
	// CacheDir and CacheSize (default 2 GiB) bound the cache of previews made on demand (least recently used out).
	CacheDir  string
	CacheSize int64
	// ArtifactDir and ArtifactSize (default 5 GiB) hold the previews made while the bytes were pulled into staging, for the
	// files the server cannot read again (remote sources): they are never evicted, only deleted with the last path of their
	// blob, and when the quota is used up nothing more is made (default ArtifactDir: "artifacts" next to CacheDir).
	ArtifactDir  string
	ArtifactSize int64
	// RequestPull asks for a blob to be pulled again to make its previews (db.EnqueuePreview); nil: a file the server
	// cannot read is simply not_local.
	RequestPull func(ctx context.Context, blobID int) error
	// MaxInput is the largest picture or document read (default 512 MB; PDFs 200 MB, videos 8 GB).
	MaxInput, MaxPDF, MaxVideo int64
	// MaxPixels is the decode budget against decompression bombs (default 100 MP).
	MaxPixels int64
	// MaxOutput is the largest rendition (default 512 KB).
	MaxOutput int
	// Concurrency is how many renditions are made at once (default 2).
	Concurrency int
	// Timeout is the time a tool may take (default 20 s).
	Timeout time.Duration
	// DailyBudget is the cache misses a person may cause per day (default 2000); 0 takes the default.
	DailyBudget int
	// FailureRetry is how long a failure is remembered (default 1 hour).
	FailureRetry time.Duration
	// Roots overrides the root directory of a local source, by source code.
	Roots map[string]string
	// SkipPaths are the "<source or *>:<folder>" subtrees Immich manages: their files are never read from the disk.
	SkipPaths []string
	// Key signs the URLs handed out with a card.
	Key []byte
	// TTL of a signed URL (default 5 minutes).
	TTL time.Duration
	// Immich, when set, serves the pictures it knows (a blob matched in an Immich import) from its own thumbnails.
	Immich *Immich
	// Runner runs the tools (pdftoppm, ffprobe, ffmpeg) in the sandbox of the content processors.
	Runner *processors.Runner
	// Tools overrides the executables ("pdftoppm", "ffprobe", "ffmpeg").
	Tools map[string]string
	Now   func() time.Time
}

// Service makes and serves previews.
type Service struct {
	cfg       Config
	pool      *pgxpool.Pool
	cache     *cache
	artifacts *cache
	group     singleflight.Group
	sem       chan struct{}

	mu     sync.Mutex
	budget map[string]int
}

// New builds a Service on a pool.
func New(pool *pgxpool.Pool, cfg Config) (*Service, error) {
	if cfg.CacheDir == "" {
		return nil, errors.New("previews need a cache directory")
	}
	if cfg.CacheSize <= 0 {
		cfg.CacheSize = 2 << 30
	}
	if cfg.MaxInput <= 0 {
		cfg.MaxInput = 512 << 20
	}
	if cfg.MaxPDF <= 0 {
		cfg.MaxPDF = 200 << 20
	}
	if cfg.MaxVideo <= 0 {
		cfg.MaxVideo = 8 << 30
	}
	if cfg.MaxPixels <= 0 {
		cfg.MaxPixels = 100_000_000
	}
	if cfg.MaxOutput <= 0 {
		cfg.MaxOutput = 512 << 10
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 2
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 20 * time.Second
	}
	if cfg.DailyBudget <= 0 {
		cfg.DailyBudget = 2000
	}
	if cfg.FailureRetry <= 0 {
		cfg.FailureRetry = time.Hour
	}
	if cfg.TTL <= 0 {
		cfg.TTL = 5 * time.Minute
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if len(cfg.Key) < 16 {
		return nil, errors.New("previews need a signing key of at least 16 bytes")
	}
	if cfg.ArtifactSize <= 0 {
		cfg.ArtifactSize = 5 << 30
	}
	if cfg.ArtifactDir == "" {
		cfg.ArtifactDir = filepath.Join(filepath.Dir(filepath.Clean(cfg.CacheDir)), "artifacts")
	}
	c, err := newCache(cfg.CacheDir, cfg.CacheSize)
	if err != nil {
		return nil, err
	}
	art, err := newCache(cfg.ArtifactDir, cfg.ArtifactSize)
	if err != nil {
		return nil, err
	}
	art.fixed = true
	return &Service{cfg: cfg, pool: pool, cache: c, artifacts: art, sem: make(chan struct{}, cfg.Concurrency), budget: map[string]int{}}, nil
}

// ---- signed URLs ------------------------------------------------------------------------

func (s *Service) mac(b3 string, kind Kind, user int, exp int64) string {
	m := hmac.New(sha256.New, s.cfg.Key)
	_, _ = fmt.Fprintf(m, "%s|%s|%d|%d", b3, kind, user, exp)
	return fmt.Sprintf("%x", m.Sum(nil))
}

// SignedURL is the URL a browser can use in an <img>: bound to the user and the blob, valid for a few minutes.
// The signature replaces the bearer token, not the check of the user's rights, which runs on every request.
func (s *Service) SignedURL(b3 string, kind Kind, user int) string {
	exp := s.cfg.Now().Add(s.cfg.TTL).Unix()
	return fmt.Sprintf("/api/v1/blobs/%s/preview?kind=%s&u=%d&exp=%d&sig=%s", b3, kind, user, exp, s.mac(b3, kind, user, exp))
}

// VerifySigned checks a signed URL's parameters.
func (s *Service) VerifySigned(b3 string, kind Kind, user int, exp int64, sig string) bool {
	if exp < s.cfg.Now().Unix() {
		return false
	}
	return hmac.Equal([]byte(sig), []byte(s.mac(b3, kind, user, exp)))
}

// ---- serving -------------------------------------------------------------------------------

type blobInfo struct {
	id      int
	size    int64
	mime    string
	allowed bool
	// immichManaged: a live path is under a subtree Immich manages, so the file is never read from the disk.
	immichManaged bool
	locations     []location
}

type location struct{ code, root, folder, name string }

func isHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, c := range s {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func under(prefix, path string) bool {
	return prefix == "" || path == prefix || strings.HasPrefix(path, prefix+"/")
}

// access finds the blob and decides whether the caller may have a preview of it: at least one live path on
// which they hold content. Neither a missing blob nor one only reachable through paths they cannot see says so.
func (s *Service) access(ctx context.Context, sc authz.Scope, b3 string) (*blobInfo, error) {
	var bi blobInfo
	// Only the caller's own inventory: the digest alone never selects a row of somebody else's.
	err := s.pool.QueryRow(ctx, `SELECT id, size, coalesce(mime_type, '') FROM blobs WHERE blake3 = $1 AND owner_id = $2`, b3, sc.UserID).Scan(&bi.id, &bi.size, &bi.mime)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrForbidden
	}
	if err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `
		SELECT fp.source_id, s.code, s.path, fp.folder, fp.filename FROM file_paths fp JOIN sources s ON s.id = fp.source_id
		 WHERE fp.blob_id = $1 AND fp.deleted_at IS NULL ORDER BY fp.mtime, fp.id LIMIT 200`, bi.id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var src int
		var l location
		var root *string
		if err := rows.Scan(&src, &l.code, &root, &l.folder, &l.name); err != nil {
			return nil, err
		}
		if !sc.Can(authz.Content, src, l.folder) {
			continue
		}
		bi.allowed = true
		if r, ok := s.cfg.Roots[l.code]; ok {
			l.root = r
		} else if root != nil {
			l.root = *root
		}
		for _, e := range s.cfg.SkipPaths {
			sc, pfx, _ := strings.Cut(e, ":")
			if (sc == "*" || sc == l.code) && under(strings.Trim(pfx, "/"), l.folder) {
				bi.immichManaged = true
			}
		}
		bi.locations = append(bi.locations, l)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if !bi.allowed {
		return nil, ErrForbidden
	}
	return &bi, nil
}

func (s *Service) allow(user int) bool {
	day := s.cfg.Now().UTC().Format("2006-01-02") + "/" + strconv.Itoa(user)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.budget[day] >= s.cfg.DailyBudget {
		return false
	}
	s.budget[day]++
	for k := range s.budget { // yesterday's counters are not needed
		if !strings.HasPrefix(k, s.cfg.Now().UTC().Format("2006-01-02")) {
			delete(s.budget, k)
		}
	}
	return true
}

func artifactKey(b3 string, kind Kind) string {
	return b3 + "." + string(kind) + "." + generatorVersion + ".jpg"
}

// cacheKey is the key of a rendition made on demand. Unlike an artifact, whose bytes were verified when it was made,
// a rendition can come from an inventory claim (Immich's thumbnail of a matched digest): it is partitioned by owner,
// so one inventory's claim never serves another.
func cacheKey(owner int, b3 string, kind Kind) string {
	return b3 + ".u" + strconv.Itoa(owner) + "." + string(kind) + "." + generatorVersion + ".jpg"
}

// Serve returns the rendition of a blob for a caller, from the cache or made now. The access check runs on every
// call, cached or not.
func (s *Service) Serve(ctx context.Context, sc authz.Scope, userID int, b3 string, kind Kind) (*Image, error) {
	if !isHex64(b3) {
		return nil, ErrForbidden
	}
	bi, err := s.access(ctx, sc, b3)
	if err != nil {
		return nil, err
	}
	return s.serve(ctx, userID, sc.UserID, b3, bi, kind)
}

// File is one live version of an indexed file the caller was already authorized to read the content of.
type File struct {
	OwnerID    int
	BlobID     int
	Blake3     string
	Size       int64
	Mime       string
	SourceID   int
	SourceCode string
	Folder     string
	Filename   string
}

// ServeFile returns the rendition of one file version. The caller has resolved f under the requester's rights (own
// file, or content access to a space); nothing here widens that, and the digest alone grants nothing.
func (s *Service) ServeFile(ctx context.Context, userID int, f File, kind Kind) (*Image, error) {
	if !isHex64(f.Blake3) {
		return nil, ErrForbidden
	}
	bi := &blobInfo{id: f.BlobID, size: f.Size, mime: f.Mime, allowed: true}
	l := location{code: f.SourceCode, folder: f.Folder, name: f.Filename}
	var root *string
	if err := s.pool.QueryRow(ctx, `SELECT path FROM sources WHERE id = $1`, f.SourceID).Scan(&root); err != nil {
		return nil, err
	}
	if r, ok := s.cfg.Roots[l.code]; ok {
		l.root = r
	} else if root != nil {
		l.root = *root
	}
	for _, e := range s.cfg.SkipPaths {
		sc, pfx, _ := strings.Cut(e, ":")
		if (sc == "*" || sc == l.code) && under(strings.Trim(pfx, "/"), l.folder) {
			bi.immichManaged = true
		}
	}
	bi.locations = []location{l}
	return s.serve(ctx, userID, f.OwnerID, f.Blake3, bi, kind)
}

func (s *Service) serve(ctx context.Context, userID, owner int, b3 string, bi *blobInfo, kind Kind) (*Image, error) {
	akey, key := artifactKey(b3, kind), cacheKey(owner, b3, kind)
	if data, ok := s.artifacts.get(akey); ok {
		return &Image{Data: data, ContentType: "image/jpeg", ETag: `"` + akey + `"`}, nil
	}
	if data, ok := s.cache.get(key); ok {
		return &Image{Data: data, ContentType: "image/jpeg", ETag: `"` + key + `"`}, nil
	}
	if until, ok := s.cache.failedUntil(key, s.cfg.Now()); ok {
		return nil, &FailedError{RetryAfter: until.Sub(s.cfg.Now())}
	}
	if !s.allow(userID) {
		return nil, &FailedError{RetryAfter: time.Hour}
	}
	v, err, _ := s.group.Do(key, func() (any, error) {
		select {
		case s.sem <- struct{}{}:
			defer func() { <-s.sem }()
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		data, err := s.generate(context.WithoutCancel(ctx), b3, bi, kind)
		switch {
		case err == nil:
			if perr := s.cache.put(key, data); perr != nil {
				return nil, perr
			}
			return data, nil
		case errors.As(err, new(*UnavailableError)), errors.Is(err, ErrTooLarge):
			return nil, err
		default:
			s.cache.fail(key, s.cfg.Now().Add(s.cfg.FailureRetry))
			return nil, &FailedError{RetryAfter: s.cfg.FailureRetry}
		}
	})
	if err != nil {
		return nil, err
	}
	return &Image{Data: v.([]byte), ContentType: "image/jpeg", ETag: `"` + key + `"`}, nil
}

func (s *Service) generate(ctx context.Context, b3 string, bi *blobInfo, kind Kind) ([]byte, error) {
	// A picture Immich knows is served from Immich's own thumbnail: nothing is read from the disk.
	if s.cfg.Immich != nil && (kind == Thumb || kind == Preview) {
		data, err := s.cfg.Immich.fetch(ctx, s.pool, bi.id, kind)
		if err == nil {
			return renderImage(newReadSeeker(data), kind.edge(), s.cfg.MaxPixels, s.cfg.MaxOutput)
		}
		if !errors.Is(err, errNoImmichAsset) {
			return nil, err
		}
	}
	if bi.immichManaged {
		return nil, &UnavailableError{Reason: "unsupported"} // Immich's, and not matched: the disk is not read
	}
	var lastErr error = &UnavailableError{Reason: "not_local"}
	changed, remote := false, false
	for _, l := range bi.locations {
		if l.root == "" {
			remote = true
			continue
		}
		data, err := s.render(ctx, l, b3, bi, kind)
		switch {
		case err == nil:
			return data, nil
		case errors.Is(err, staging.ErrChanged):
			changed = true
		case errors.Is(err, os.ErrNotExist):
		default:
			return nil, err
		}
	}
	if changed {
		return nil, &UnavailableError{Reason: "changed"}
	}
	// The bytes are on a machine the server only hears from: the previews are made when they are pulled. One that is
	// missing (the file arrived before previews were on, or the quota was full) is asked for now, and made at the next
	// session of the client that holds the file.
	if remote && s.cfg.RequestPull != nil {
		if err := s.cfg.RequestPull(ctx, bi.id); err != nil {
			return nil, err
		}
		return nil, &UnavailableError{Reason: "pending"}
	}
	return nil, lastErr
}

// Sniff and decode the same private snapshot, never the source path again.
func (s *Service) render(ctx context.Context, l location, b3 string, bi *blobInfo, kind Kind) ([]byte, error) {
	maxSize := max(s.cfg.MaxInput, s.cfg.MaxPDF, s.cfg.MaxVideo)
	if bi.size > maxSize {
		return nil, ErrTooLarge
	}
	snap, err := staging.SnapshotLocal(ctx, "", l.root, l.folder, l.name, bi.size, b3, maxSize)
	if err != nil {
		return nil, err
	}
	defer snap.Close()
	path := snap.Path
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	head := make([]byte, 512)
	n, _ := io.ReadFull(f, head)
	_ = f.Close()
	typ := sniff(head[:n])
	limit := s.cfg.MaxInput
	switch typ {
	case typePDF:
		limit = s.cfg.MaxPDF
	case typeVideo:
		limit = s.cfg.MaxVideo
	}
	if (typ == typeImage && kind != Thumb && kind != Preview) || (typ == typePDF && kind != Page && kind != Preview) || (typ == typeVideo && kind != Poster && kind != Preview) {
		return nil, &UnavailableError{Reason: "unsupported"}
	}
	switch typ {
	case "":
		return nil, &UnavailableError{Reason: "unsupported"}
	}
	if bi.size > limit {
		return nil, ErrTooLarge
	}
	return s.renderFile(ctx, path, b3, bi.size, typ, kind)
}

// renderFile makes a rendition of a file already known to be the blob: verified here for a local file, or when it
// was pulled into staging.
func (s *Service) renderFile(ctx context.Context, path, b3 string, size int64, typ string, kind Kind) ([]byte, error) {
	switch typ {
	case typeImage:
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		defer func() { _ = f.Close() }()
		return renderImage(f, kind.edge(), s.cfg.MaxPixels, s.cfg.MaxOutput)
	case typePDF:
		return s.renderPDF(ctx, path, b3, size, kind)
	default:
		return s.renderVideo(ctx, path, b3, size, kind)
	}
}
