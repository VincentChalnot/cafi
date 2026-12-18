package previews

import (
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
)

// Immich proxies the thumbnails of Immich for the pictures it manages: the asset id comes from the importer's
// tables, the key only needs the asset.view permission, and the original is never requested.
type Immich struct {
	BaseURL string
	APIKey  string
	HTTP    *http.Client
}

var errNoImmichAsset = errors.New("the blob is not matched to an Immich asset")

// maxImmichBytes bounds what a thumbnail response may weigh before it is decoded.
const maxImmichBytes = 32 << 20

func (im *Immich) fetch(ctx context.Context, pool *pgxpool.Pool, blobID int, kind Kind) ([]byte, error) {
	var asset string
	err := pool.QueryRow(ctx, `
		SELECT f.external_id FROM imported_files f JOIN imports i ON i.id = f.import_id
		 WHERE i.kind = 'immich' AND f.blob_id = $1 AND f.status = 'matched' ORDER BY f.id LIMIT 1`, blobID).Scan(&asset)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, errNoImmichAsset
	}
	if err != nil {
		return nil, err
	}
	size := "thumbnail"
	if kind == Preview {
		size = "preview"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(im.BaseURL, "/")+"/api/assets/"+url.PathEscape(asset)+"/thumbnail?size="+size, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("x-api-key", im.APIKey)
	cl := im.HTTP
	if cl == nil {
		cl = &http.Client{Timeout: 30 * time.Second}
	}
	resp, err := cl.Do(req)
	if err != nil {
		return nil, errors.New("immich thumbnail request failed") // the URL carries the asset id: the class only
	}
	defer func() { _ = resp.Body.Close() }()
	switch {
	case resp.StatusCode == http.StatusNotFound:
		return nil, errNoImmichAsset
	case resp.StatusCode != http.StatusOK:
		return nil, fmt.Errorf("immich thumbnail: HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxImmichBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxImmichBytes {
		return nil, ErrTooLarge
	}
	return data, nil
}
