package duplicates

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeebo/blake3"

	"github.com/VincentChalnot/cafi/internal/paths"
	"github.com/VincentChalnot/cafi/internal/phash"
)

// Origins of a hash, as stored in blob_phash.origin.
const (
	OriginServer  = "server"
	OriginClient  = "client"
	OriginPreview = "immich-preview"
)

// Blob is an image blob that needs a hash.
type Blob struct {
	ID     int
	Blake3 string
	Size   int64
	Mime   string
}

// Errors a Provider returns. Anything else is a transient failure.
var (
	// ErrNotAvailable: this provider has no pixels for the blob.
	ErrNotAvailable = errors.New("no content available from this provider")
	// ErrChanged: the bytes found do not hash to the blob's BLAKE3: the file
	// changed since the scan, and must not be attributed to this blob.
	ErrChanged = errors.New("content differs from the indexed blob")
)

// Provider supplies the bytes of an image to hash. It is the seam between the
// hash computation and wherever the bytes come from: files the server can read
// (LocalFiles, below and in the fixtures), the content pulled from a client
// (phase 3: the remote pull implements this interface when it lands), or a
// derived rendition such as an Immich preview.
//
// Implementations never log paths, names or any content.
type Provider interface {
	// Open returns the bytes of the blob's image and the origin to record, or
	// ErrNotAvailable / ErrChanged.
	Open(ctx context.Context, b Blob) (rc io.ReadCloser, origin string, err error)
}

// LocalFiles reads originals the server can reach on its own filesystem: the
// sources registered with a path (strategy "local"), or the roots given
// explicitly (source code -> directory). The bytes are verified against the
// BLAKE3 of the blob (spec 04 §2.4): a file modified since the scan is
// ErrChanged, never hashed.
type LocalFiles struct {
	Pool *pgxpool.Pool
	// Roots overrides the root directory of a source, by source code.
	Roots map[string]string
}

// Open implements Provider.
func (l *LocalFiles) Open(ctx context.Context, b Blob) (io.ReadCloser, string, error) {
	rows, err := l.Pool.Query(ctx, `
SELECT s.code, s.path, fp.folder, fp.filename
  FROM file_paths fp JOIN sources s ON s.id = fp.source_id
 WHERE fp.blob_id = $1 AND fp.deleted_at IS NULL
 ORDER BY fp.mtime, fp.id LIMIT 5`, b.ID)
	if err != nil {
		return nil, "", err
	}
	type loc struct{ code, root, folder, name string }
	var locs []loc
	for rows.Next() {
		var code string
		var root *string
		var x loc
		if err := rows.Scan(&code, &root, &x.folder, &x.name); err != nil {
			rows.Close()
			return nil, "", err
		}
		x.code = code
		if r, ok := l.Roots[code]; ok {
			x.root = r
		} else if root != nil {
			x.root = *root
		}
		if x.root != "" {
			locs = append(locs, x)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, "", err
	}
	changed := false
	for _, x := range locs {
		data, err := readVerified(filepath.Join(x.root, filepath.FromSlash(paths.JoinPath(x.folder, x.name))), b)
		switch {
		case err == nil:
			return io.NopCloser(bytes.NewReader(data)), OriginServer, nil
		case errors.Is(err, ErrChanged):
			changed = true
		}
	}
	if changed {
		return nil, "", ErrChanged
	}
	return nil, "", ErrNotAvailable
}

// readVerified reads a file fully and checks it is the blob.
func readVerified(path string, b Blob) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, ErrNotAvailable
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, phash.MaxBytes+1))
	if err != nil {
		return nil, ErrNotAvailable
	}
	sum := blake3.Sum256(data)
	if hex.EncodeToString(sum[:]) != strings.ToLower(b.Blake3) {
		return nil, ErrChanged
	}
	return data, nil
}

// ImmichPreviews fetches the preview rendition of the Immich asset a blob was
// matched to (spec 07), through Immich's API: GET /api/assets/{id}/thumbnail
// ?size=preview, with a key that only needs the asset.view permission. Only
// the preview is ever requested: the original is never downloaded (plan §4).
// The request changes nothing on the Immich side.
type ImmichPreviews struct {
	Pool    *pgxpool.Pool
	BaseURL string
	APIKey  string
	HTTP    *http.Client
}

// Open implements Provider.
func (p *ImmichPreviews) Open(ctx context.Context, b Blob) (io.ReadCloser, string, error) {
	var asset string
	err := p.Pool.QueryRow(ctx, `
SELECT f.external_id FROM imported_files f JOIN imports i ON i.id = f.import_id
 WHERE i.kind = 'immich' AND f.blob_id = $1 AND f.status = 'matched'
 ORDER BY f.id LIMIT 1`, b.ID).Scan(&asset)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, "", ErrNotAvailable
	}
	if err != nil {
		return nil, "", err
	}
	u := strings.TrimRight(p.BaseURL, "/") + "/api/assets/" + url.PathEscape(asset) + "/thumbnail?size=preview"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, "", err
	}
	req.Header.Set("x-api-key", p.APIKey)
	cl := p.HTTP
	if cl == nil {
		cl = &http.Client{Timeout: 60 * time.Second}
	}
	resp, err := cl.Do(req)
	if err != nil {
		// The URL carries the asset id: report the class only.
		return nil, "", errors.New("immich preview request failed")
	}
	switch {
	case resp.StatusCode == http.StatusNotFound:
		resp.Body.Close()
		return nil, "", ErrNotAvailable
	case resp.StatusCode != http.StatusOK:
		resp.Body.Close()
		return nil, "", fmt.Errorf("immich preview: HTTP %d", resp.StatusCode)
	}
	return resp.Body, OriginPreview, nil
}

// Chain tries providers in order and uses the first that has the blob.
type Chain []Provider

// Open implements Provider. ErrChanged from one provider is remembered but
// does not stop the next one; a transient error does.
func (c Chain) Open(ctx context.Context, b Blob) (io.ReadCloser, string, error) {
	var changed bool
	for _, p := range c {
		rc, origin, err := p.Open(ctx, b)
		switch {
		case err == nil:
			return rc, origin, nil
		case errors.Is(err, ErrNotAvailable):
		case errors.Is(err, ErrChanged):
			changed = true
		default:
			return nil, "", err
		}
	}
	if changed {
		return nil, "", ErrChanged
	}
	return nil, "", ErrNotAvailable
}
