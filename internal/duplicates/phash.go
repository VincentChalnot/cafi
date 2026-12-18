package duplicates

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/VincentChalnot/cafi/internal/phash"
)

// hashableMimes are the types phash can decode (the sniffed MIME of the client).
var hashableMimes = []string{"image/jpeg", "image/png", "image/gif", "image/webp"}

// PHashOptions configure ComputePHashes.
type PHashOptions struct {
	OwnerID int // zero for an operator run over all owners
	Workers int // concurrent images (default 4)
	Limit   int // stop after this many blobs (0: no limit)
	// Retry also tries the blobs that failed before.
	Retry    bool
	Progress func(string)
}

// PHashReport holds aggregates only.
type PHashReport struct {
	Candidates  int64            `json:"candidates"`
	Hashed      int64            `json:"hashed"`
	ByOrigin    map[string]int64 `json:"by_origin"`
	Flat        int64            `json:"flat"`
	Unavailable int64            `json:"unavailable"` // no provider has the bytes (yet)
	Changed     int64            `json:"changed"`     // file modified since the scan
	Transient   int64            `json:"transient"`   // provider error, will be retried
	Failed      map[string]int64 `json:"failed"`      // error class -> count, remembered in blob_phash_errors
	Seconds     float64          `json:"seconds"`
}

// ComputePHashes hashes the image blobs that have no hash yet, taking the
// bytes from the provider. Blobs the provider cannot serve are left alone for a
// later run; blobs that cannot be decoded are remembered.
func ComputePHashes(ctx context.Context, pool *pgxpool.Pool, prov Provider, opt PHashOptions) (*PHashReport, error) {
	start := time.Now()
	if opt.Workers <= 0 {
		opt.Workers = 4
	}
	rep := &PHashReport{ByOrigin: map[string]int64{}, Failed: map[string]int64{}}
	say := func(f string, a ...any) {
		if opt.Progress != nil {
			opt.Progress(fmt.Sprintf(f, a...))
		}
	}
	var mu sync.Mutex
	var after int
	for {
		page, err := candidates(ctx, pool, opt.OwnerID, after, 500, opt.Retry)
		if err != nil {
			return rep, err
		}
		if len(page) == 0 {
			break
		}
		after = page[len(page)-1].ID
		if opt.Limit > 0 && int(rep.Candidates)+len(page) > opt.Limit {
			page = page[:opt.Limit-int(rep.Candidates)]
		}
		jobs := make(chan Blob)
		var wg sync.WaitGroup
		var firstErr error
		for w := 0; w < opt.Workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for b := range jobs {
					err := hashOne(ctx, pool, prov, b, rep, &mu)
					if err != nil {
						mu.Lock()
						if firstErr == nil {
							firstErr = err
						}
						mu.Unlock()
					}
				}
			}()
		}
		for _, b := range page {
			jobs <- b
		}
		close(jobs)
		wg.Wait()
		rep.Candidates += int64(len(page))
		if firstErr != nil {
			return rep, firstErr
		}
		say("pHash: %d images seen, %d hashed, %d unavailable", rep.Candidates, rep.Hashed, rep.Unavailable)
		if opt.Limit > 0 && int(rep.Candidates) >= opt.Limit {
			break
		}
	}
	rep.Seconds = time.Since(start).Seconds()
	return rep, nil
}

func hashOne(ctx context.Context, pool *pgxpool.Pool, prov Provider, b Blob, rep *PHashReport, mu *sync.Mutex) error {
	count := func(f func()) { mu.Lock(); f(); mu.Unlock() }
	rc, origin, err := prov.Open(ctx, b)
	switch {
	case errors.Is(err, ErrNotAvailable):
		count(func() { rep.Unavailable++ })
		return nil
	case errors.Is(err, ErrChanged):
		count(func() { rep.Changed++ })
		return nil
	case err != nil:
		if ctx.Err() != nil {
			return ctx.Err()
		}
		count(func() { rep.Transient++ })
		return nil
	}
	res, err := phash.Decode(rc)
	rc.Close()
	if err != nil {
		class := "undecodable"
		if errors.Is(err, phash.ErrTooLarge) {
			class = "too_large"
		}
		if _, e := pool.Exec(ctx, `
INSERT INTO blob_phash_errors (blob_id, origin, reason) VALUES ($1, $2, $3)
ON CONFLICT (blob_id) DO UPDATE SET origin = EXCLUDED.origin, reason = EXCLUDED.reason, attempted_at = now()`,
			b.ID, origin, class); e != nil {
			return e
		}
		count(func() { rep.Failed[class]++ })
		return nil
	}
	if _, err := pool.Exec(ctx, `
INSERT INTO blob_phash (blob_id, phash, width, height, flat, origin) VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (blob_id) DO UPDATE SET phash = EXCLUDED.phash, width = EXCLUDED.width, height = EXCLUDED.height,
  flat = EXCLUDED.flat, origin = EXCLUDED.origin, computed_at = now()`,
		b.ID, int64(res.Hash), res.Width, res.Height, res.Flat, origin); err != nil {
		return err
	}
	if _, err := pool.Exec(ctx, `DELETE FROM blob_phash_errors WHERE blob_id = $1`, b.ID); err != nil {
		return err
	}
	count(func() {
		rep.Hashed++
		rep.ByOrigin[origin]++
		if res.Flat {
			rep.Flat++
		}
	})
	return nil
}

// candidates lists image blobs with a live path and no hash, by blob id.
func candidates(ctx context.Context, pool *pgxpool.Pool, owner, after, n int, retry bool) ([]Blob, error) {
	q := `
SELECT b.id, b.blake3, b.size, b.mime_type FROM blobs b
 WHERE b.id > $1 AND b.mime_type = ANY($2) AND b.size > 0 AND ($4::int = 0 OR b.owner_id = $4)
   AND NOT EXISTS (SELECT 1 FROM blob_phash p WHERE p.blob_id = b.id)
   AND EXISTS (SELECT 1 FROM file_paths fp WHERE fp.blob_id = b.id AND fp.deleted_at IS NULL)`
	if !retry {
		q += ` AND NOT EXISTS (SELECT 1 FROM blob_phash_errors e WHERE e.blob_id = b.id)`
	}
	q += ` ORDER BY b.id LIMIT $3`
	rows, err := pool.Query(ctx, q, after, hashableMimes, n, owner)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Blob
	for rows.Next() {
		var b Blob
		var mime *string
		if err := rows.Scan(&b.ID, &b.Blake3, &b.Size, &mime); err != nil {
			return nil, err
		}
		if mime != nil {
			b.Mime = *mime
		}
		out = append(out, b)
	}
	return out, rows.Err()
}
