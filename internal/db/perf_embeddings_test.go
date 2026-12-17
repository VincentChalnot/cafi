package db

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// TestPerfSemanticSearch measures fused search latency over a synthetic corpus
// (spec 06 §9: p95 hybrid under 500 ms at 2M vectors). Not a regression test:
// it needs a dedicated database (CAFI_PERF_DB, migrated or not) and fills it,
// so it only runs when asked (give the database a large maintenance_work_mem,
// and max_parallel_maintenance_workers = 0 in a container with a small /dev/shm):
//
//	CAFI_PERF_DB=postgres://cafi:cafi@host/cafi_perf CAFI_PERF_VECTORS=200000 go test -run PerfSemantic -v ./internal/db
func TestPerfSemanticSearch(t *testing.T) {
	dsn := os.Getenv("CAFI_PERF_DB")
	if dsn == "" {
		t.Skip("set CAFI_PERF_DB to measure")
	}
	vectors, _ := strconv.Atoi(os.Getenv("CAFI_PERF_VECTORS"))
	if vectors == 0 {
		vectors = 200000
	}
	const dim = 384
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	d := New(pool)
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	m, err := d.EnsureModel(ctx, "perf-e5-small", dim, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.ActivateModel(ctx, m.ID); err != nil {
		t.Fatal(err)
	}
	var have int
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM blob_embeddings WHERE model_id = $1`, m.ID).Scan(&have)
	rng := rand.New(rand.NewSource(7))
	unit := func() []float32 {
		v := make([]float32, dim)
		var n float64
		for i := range v {
			v[i] = float32(rng.NormFloat64())
			n += float64(v[i]) * float64(v[i])
		}
		for i := range v {
			v[i] /= float32(math.Sqrt(n))
		}
		return v
	}
	if have < vectors {
		t.Logf("generating %d vectors (%d present)", vectors-have, have)
		uid, _ := d.CreateUser(ctx, fmt.Sprintf("perf-%d", time.Now().UnixNano()))
		var sources []int
		for _, code := range []string{"home", "nas"} {
			id, err := d.CreateSource(ctx, uid, code, 0, nil)
			if err != nil {
				t.Fatal(err)
			}
			sources = append(sources, id)
		}
		const perBatch = 1000
		start := time.Now()
		for done := have; done < vectors; done += perBatch {
			n := min(perBatch, vectors-done)
			hashes, mimes, sizes := make([]string, n), make([]string, n), make([]int64, n)
			for i := range hashes {
				hashes[i] = fmt.Sprintf("perf-%d-%d", uid, done+i)
				mimes[i] = []string{"application/pdf", "text/plain", "image/jpeg"}[(done+i)%3]
				sizes[i] = int64(1000 + (done+i)%5000)
			}
			tx, err := pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(ctx, `INSERT INTO blobs (blake3, mime_type, size) SELECT u.h, u.m, u.s FROM unnest($1::text[], $2::text[], $3::bigint[]) u(h, m, s)`, hashes, mimes, sizes); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO file_paths (source_id, folder, filename, blob_id, mtime)
				SELECT ($2::int[])[1 + (b.id % 2)], 'dir' || (b.id % 50), 'file-' || b.id || '.dat', b.id, 1700000000 + b.id
				  FROM blobs b WHERE b.blake3 = ANY($1)`, hashes, sources); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO blob_content (blob_id, processor_code, block_index, block_kind, content, char_count)
				SELECT b.id, 'pdf2md', 0, 'whole', 'synthetic text of blob ' || b.id || ' invoices receipts paperwork', 40 FROM blobs b WHERE b.blake3 = ANY($1)`, hashes); err != nil {
				t.Fatal(err)
			}
			vecs := make([]string, n)
			for i := range vecs {
				vecs[i] = VecText(unit())
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO blob_embeddings (content_id, model_id, chunk_index, char_start, char_end, embedding)
				SELECT c.id, $2, 0, 0, 40, v.e::public.halfvec
				  FROM (SELECT c2.id, row_number() OVER (ORDER BY c2.id) rn FROM blob_content c2 JOIN blobs b ON b.id = c2.blob_id WHERE b.blake3 = ANY($1)) c
				  JOIN (SELECT e, row_number() OVER () rn FROM unnest($3::text[]) e) v ON v.rn = c.rn`, hashes, m.ID, vecs); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
		}
		t.Logf("generated in %s", time.Since(start).Round(time.Second))
	}
	start := time.Now()
	built, err := d.EnsureVectorIndex(ctx, m, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("index built=%v in %s", built, time.Since(start).Round(time.Second))
	_, _ = pool.Exec(ctx, `ANALYZE blob_embeddings`)
	_, _ = pool.Exec(ctx, `ANALYZE blob_content`)

	var uid int
	_ = pool.QueryRow(ctx, `SELECT user_id FROM sources WHERE code = 'home' ORDER BY id DESC LIMIT 1`).Scan(&uid)
	measure := func(label string, p FusedParams) {
		const runs = 100
		var lat []time.Duration
		var results int
		for i := 0; i < runs; i++ {
			p.QueryVec = unit()
			t0 := time.Now()
			res, err := d.SearchFused(ctx, ownerScope(t, d, uid), p)
			if err != nil {
				t.Fatal(err)
			}
			lat = append(lat, time.Since(t0))
			results = len(res.Hits)
		}
		sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
		t.Logf("%-34s p50 %-8s p95 %-8s max %-8s (%d hits)", label, lat[runs/2].Round(time.Millisecond), lat[runs*95/100].Round(time.Millisecond), lat[runs-1].Round(time.Millisecond), results)
	}
	base := FusedParams{SearchParams: SearchParams{Q: "invoices receipts", Limit: 20, MaxPaths: 3, Timeout: 30 * time.Second}, K: 200, Model: m,
		Weights: Weights{Filename: 1, Content: 1, Semantic: 1, RRFK: 60}}
	sem := base
	sem.Arms = []string{ArmSemantic}
	measure("semantic, no filter", sem)
	filtered := sem
	filtered.Sources, filtered.MimePrefixes = []string{"home"}, []string{"application/"}
	measure("semantic, source+mime filter", filtered)
	narrow := sem
	narrow.PathPrefix = "dir7"
	measure("semantic, one folder", narrow)
	hyb := base
	hyb.Arms = []string{ArmFilename, ArmContent, ArmSemantic}
	measure("hybrid, no filter", hyb)
	hf := hyb
	hf.Sources, hf.MimePrefixes = []string{"home"}, []string{"application/"}
	measure("hybrid, source+mime filter", hf)
}
