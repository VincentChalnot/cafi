package duplicates

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/phash"
	"github.com/VincentChalnot/cafi/internal/scanner"
	"github.com/VincentChalnot/cafi/internal/staging"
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
	// Skip lists subtrees whose files are never read here (D270), from
	// ParseSkipPrefixes. Nothing else reads them either: a blob whose only
	// paths are skipped is left to the next provider of the chain.
	Skip []SkipPrefix
}

// SkipPrefix is a subtree of one source of one owner that LocalFiles never
// reads. Built only by ParseSkipPrefixes, so that it is always valid.
type SkipPrefix struct {
	owner  int
	source string // code
	prefix string // canonical, source-relative, whole path elements
}

// String is the operator's form, SOURCE:PREFIX.
func (s SkipPrefix) String() string { return s.source + ":" + s.prefix }

// ParseSkipPrefixes validates the values of --skip-local-prefix (SOURCE:PREFIX)
// for one owner. SOURCE is the code of a live source of that owner (the
// owner's, never another owner's of the same code); when several of the
// owner's codes fit before a colon the value is ambiguous. PREFIX is a
// source-relative path of whole elements in canonical form (internal/paths,
// scanner.NormalizePrefixes): no leading or trailing slash, no backslash, no
// empty, "." or ".." element. Equal values are merged.
func ParseSkipPrefixes(ctx context.Context, pool *pgxpool.Pool, owner int, specs []string) ([]SkipPrefix, error) {
	if len(specs) == 0 {
		return nil, nil
	}
	if owner <= 0 {
		return nil, errors.New("--skip-local-prefix needs one source owner")
	}
	rows, err := pool.Query(ctx, `SELECT code FROM sources WHERE user_id = $1 AND retired_at IS NULL`, owner)
	if err != nil {
		return nil, err
	}
	codes := map[string]bool{}
	for rows.Next() {
		var c string
		if err := rows.Scan(&c); err != nil {
			rows.Close()
			return nil, err
		}
		codes[c] = true
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	seen := map[SkipPrefix]bool{}
	var out []SkipPrefix
	for _, spec := range specs {
		split := -1
		for i := range len(spec) {
			if spec[i] != ':' || !codes[spec[:i]] {
				continue
			}
			if split >= 0 {
				return nil, fmt.Errorf("invalid --skip-local-prefix %q: ambiguous SOURCE before the colon", spec)
			}
			split = i
		}
		if split < 0 {
			if !strings.Contains(spec, ":") {
				return nil, fmt.Errorf("invalid --skip-local-prefix %q: want SOURCE:PREFIX", spec)
			}
			return nil, fmt.Errorf("invalid --skip-local-prefix %q: no such source of this owner before the colon", spec)
		}
		prefix := spec[split+1:]
		if prefix == "" || strings.ContainsAny(prefix, "\\") || strings.HasPrefix(prefix, "/") || strings.HasSuffix(prefix, "/") || prefix != strings.TrimSpace(prefix) {
			return nil, fmt.Errorf("invalid --skip-local-prefix %q: PREFIX is a source-relative path, '/' separated, with no leading or trailing slash, backslash or surrounding space", spec)
		}
		norm, err := scanner.NormalizePrefixes([]string{prefix})
		if err != nil {
			return nil, fmt.Errorf("invalid --skip-local-prefix %q: %w", spec, err)
		}
		sp := SkipPrefix{owner: owner, source: spec[:split], prefix: norm[0]}
		if !seen[sp] {
			seen[sp] = true
			out = append(out, sp)
		}
	}
	return out, nil
}

// Open implements Provider.
func (l *LocalFiles) Open(ctx context.Context, b Blob) (io.ReadCloser, string, error) {
	// The skipped subtrees are left out of the query, not of its result: the
	// LIMIT then counts eligible paths only, so a copy outside them is found
	// however many skipped copies sort before it.
	args := []any{b.ID}
	bind := func(v any) string { args = append(args, v); return fmt.Sprintf("$%d", len(args)) }
	var skip strings.Builder
	for _, k := range l.Skip {
		skip.WriteString(" AND NOT (s.user_id = " + bind(k.owner) + " AND s.code = " + bind(k.source) + " AND " +
			authz.PrefixCond(bind, "(CASE WHEN fp.folder = '' THEN fp.filename ELSE fp.folder || '/' || fp.filename END)", k.prefix) + ")")
	}
	rows, err := l.Pool.Query(ctx, `
SELECT s.code, s.path, fp.folder, fp.filename
  FROM file_paths fp JOIN sources s ON s.id = fp.source_id
 WHERE fp.blob_id = $1 AND fp.deleted_at IS NULL`+skip.String()+`
 ORDER BY fp.mtime, fp.id LIMIT 5`, args...)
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
	if b.Size > phash.MaxBytes {
		return nil, "", ErrNotAvailable
	}
	changed := false
	var data bytes.Buffer
	for _, x := range locs {
		data.Reset()
		err := staging.CopyLocal(ctx, &data, x.root, x.folder, x.name, b.Size, strings.ToLower(b.Blake3))
		switch {
		case err == nil:
			return io.NopCloser(&data), OriginServer, nil
		case errors.Is(err, staging.ErrChanged):
			changed = true
		}
	}
	if changed {
		return nil, "", ErrChanged
	}
	return nil, "", ErrNotAvailable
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
