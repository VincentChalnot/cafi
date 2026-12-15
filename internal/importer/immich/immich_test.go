package immich_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/fixtures"
	"github.com/VincentChalnot/cafi/internal/importer"
	"github.com/VincentChalnot/cafi/internal/importer/immich"
	"github.com/VincentChalnot/cafi/internal/importer/importertest"
)

const home = "/mnt/media/homes/vincent"

// immichWorld is a Cafi database with the fixtures indexed, and, in the same
// private schema, an Immich v3.4.2 database built from Immich's own
// migrations (testdata/immich-v3.4.2-schema.sql, scripts/gen-immich-schema.sh)
// and filled with assets that describe the fixtures. Never a copy of a real
// database.
type immichWorld struct {
	*importertest.World
	m     *fixtures.Manifest
	blobs map[string]int
}

func newWorld(t *testing.T) *immichWorld {
	t.Helper()
	w := importertest.New(t)
	schema, err := os.ReadFile(filepath.Join("testdata", "immich-"+immich.TargetVersion+"-schema.sql"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Pool.Exec(context.Background(), string(schema)); err != nil {
		t.Fatalf("loading the Immich schema: %v", err)
	}
	m, err := fixtures.Generate(filepath.Join(t.TempDir(), "home"), 42)
	if err != nil {
		t.Fatal(err)
	}
	return &immichWorld{World: w, m: m, blobs: w.IndexManifest(m)}
}

func (w *immichWorld) exec(sql string, args ...any) {
	w.T.Helper()
	if _, err := w.Pool.Exec(context.Background(), sql, args...); err != nil {
		w.T.Fatalf("%v\n%s", err, sql)
	}
}

// addAsset inserts an Immich asset the way Immich would for an external
// library file. size < 0 leaves the EXIF size unknown.
func (w *immichWorld) addAsset(id, path string, size, mtime int64, group string) {
	w.T.Helper()
	var dup any
	if group != "" {
		dup = group
	}
	w.exec(`INSERT INTO asset (id, "ownerId", type, "originalPath", "fileCreatedAt", "fileModifiedAt", checksum, "originalFileName",
	                           "localDateTime", "checksumAlgorithm", "isExternal", "duplicateId", width, height)
	        VALUES ($1, gen_random_uuid(), 'IMAGE', $2::text, to_timestamp($3::bigint), to_timestamp($3::bigint) + interval '0.75 seconds',
	                decode(md5($2) || '00000000', 'hex'), 'f', to_timestamp($3::bigint), 'sha1-path', true, $4::uuid, 640, 480)`, id, path, mtime, dup)
	var sz any
	if size >= 0 {
		sz = size
	}
	w.exec(`INSERT INTO asset_exif ("assetId", "fileSizeInByte", latitude, longitude, make) VALUES ($1, $2, 48.8584, 2.2945, 'ACME')`, id, sz)
}

func uuid(i int) string { return fmt.Sprintf("00000000-0000-4000-8000-%012d", i) }

func (w *immichWorld) open(t *testing.T, opt immich.Options) *immich.Source {
	t.Helper()
	s, err := immich.Open(context.Background(), w.DSN, opt)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func vec(seed int) string {
	var sb strings.Builder
	sb.WriteString("[")
	for i := 0; i < 512; i++ {
		if i > 0 {
			sb.WriteString(",")
		}
		fmt.Fprintf(&sb, "%.4f", float64((i*7+seed)%100)/100)
	}
	sb.WriteString("]")
	return sb.String()
}

func TestImport(t *testing.T) {
	w := newWorld(t)
	ctx := context.Background()

	// Pictures of the fixtures, as Immich sees them in an external library mounted at home.
	var pics []string
	for _, f := range w.m.Files {
		if strings.HasPrefix(f.MimeSniffed, "image/") && !f.Excluded {
			pics = append(pics, f.Path)
		}
	}
	if len(pics) < 8 {
		t.Fatalf("fixtures have only %d pictures", len(pics))
	}
	for i, p := range pics {
		f := w.m.File(p)
		grp := ""
		if f.ExactGroup != "" {
			grp = uuid(900 + len(f.ExactGroup)) // same group id for the same group id length: grouped below
		}
		w.addAsset(uuid(i+1), home+"/"+p, f.Size, f.Mtime, grp)
	}
	// Special cases.
	trashed, nosize, changed, outside, unscanned := uuid(1001), uuid(1002), uuid(1003), uuid(1004), uuid(1005)
	w.addAsset(trashed, home+"/"+pics[0], w.m.File(pics[0]).Size, w.m.File(pics[0]).Mtime, "")
	w.exec(`UPDATE asset SET "deletedAt" = now() WHERE id = $1`, trashed)
	w.addAsset(nosize, home+"/"+pics[1]+".copy", -1, 1, "")
	w.Index(pics[1]+".copy", "cc", 5, 1)
	f2 := w.m.File(pics[2])
	w.addAsset(changed, home+"/"+pics[2]+".v2", f2.Size, f2.Mtime, "")
	w.Index(pics[2]+".v2", "dd", f2.Size+1, f2.Mtime)                        // the file grew after Immich saw it
	w.addAsset(outside, "/usr/src/app/upload/library/abc/x.jpg", 10, 10, "") // managed upload: not under the home
	w.addAsset(unscanned, home+"/Never/Scanned.jpg", 10, 10, "")

	// OCR on the first picture (two lines, out of reading order), CLIP on the first three.
	w.exec(`INSERT INTO asset_ocr ("assetId", x1,y1,x2,y2,x3,y3,x4,y4, "boxScore", "textScore", text, "isVisible") VALUES
	        ($1, 0,20,1,20,1,30,0,30, 1,1, 'second line', true),
	        ($1, 0,10,1,10,1,20,0,20, 1,1, 'first line', true),
	        ($1, 0,40,1,40,1,50,0,50, 1,1, 'hidden line', false)`, uuid(1))
	for i := 1; i <= 3; i++ {
		w.exec(`INSERT INTO smart_search ("assetId", embedding) VALUES ($1, $2::public.vector(512))`, uuid(i), vec(i))
	}

	src := w.open(t, immich.Options{})
	if src.ClipModel() != immich.DefaultClipModel {
		t.Errorf("clip model %q", src.ClipModel())
	}
	var lines []string
	rep, err := importer.Run(ctx, w.Pool, src, importer.Options{
		SourceID: w.SourceID, Maps: []importer.PrefixMap{{From: home, To: ""}}, Progress: func(l string) { lines = append(lines, l) },
	})
	if err != nil {
		t.Fatal(err)
	}
	n := int64(len(pics))
	if rep.Skipped["deleted"] != 1 {
		t.Errorf("trashed assets: %v", rep.Skipped)
	}
	if rep.OutsideMap != 1 {
		t.Errorf("outside the mapping: %d, want 1 (the managed upload)", rep.OutsideMap)
	}
	if rep.Matched != n || rep.Stale != 2 || rep.Orphan != 1 {
		t.Errorf("matched/stale/orphan = %d/%d/%d, want %d/2/1: %v", rep.Matched, rep.Stale, rep.Orphan, n, rep.Reasons)
	}
	if rep.Reasons["stale/unknown_size"] != 1 || rep.Reasons["stale/size_changed"] != 1 || rep.Reasons["orphan/not_indexed"] != 1 {
		t.Errorf("reasons: %v", rep.Reasons)
	}

	// The mtime Immich stores has a fraction of a second: matching is on whole seconds.
	// OCR: visible lines only, in reading order, on the right blob, as OCR.
	texts := w.BlobTexts(w.blobs[pics[0]])
	if len(texts) != 1 || texts[0].Kind != "ocr" || texts[0].Content != "first line\nsecond line" {
		t.Errorf("OCR: %+v", texts)
	}
	// Embeddings: only the three, 512 dimensions, in their own table with the model.
	var cnt, dims int
	var model string
	if err := w.Pool.QueryRow(ctx, `SELECT count(*), max(public.vector_dims(embedding)), max(model) FROM immich_clip_embeddings`).Scan(&cnt, &dims, &model); err != nil {
		t.Fatal(err)
	}
	if cnt != 3 || dims != 512 || model != immich.DefaultClipModel {
		t.Errorf("embeddings: %d x %d dims, model %q", cnt, dims, model)
	}
	var onFirst int
	if err := w.Pool.QueryRow(ctx, `
SELECT count(*) FROM immich_clip_embeddings e JOIN imported_files f ON f.id = e.imported_file_id WHERE f.blob_id = $1`, w.blobs[pics[0]]).Scan(&onFirst); err != nil {
		t.Fatal(err)
	}
	if onFirst != 1 {
		t.Errorf("embedding of the first picture is on %d rows of its blob", onFirst)
	}
	// Immich's checksum of an external file is a hash of the PATH: recorded as such.
	var algo string
	if err := w.Pool.QueryRow(ctx, `SELECT DISTINCT hash_algo FROM imported_files WHERE status='matched'`).Scan(&algo); err != nil {
		t.Fatal(err)
	}
	if algo != "immich:sha1-path" {
		t.Errorf("hash algo %q", algo)
	}
	// EXIF is stored, GPS included...
	var lat float64
	if err := w.Pool.QueryRow(ctx, `
SELECT (data->>'latitude')::float8 FROM imported_metadata m JOIN imported_files f ON f.id = m.imported_file_id WHERE f.blob_id = $1`,
		w.blobs[pics[0]]).Scan(&lat); err != nil || lat != 48.8584 {
		t.Errorf("stored latitude %v, err %v", lat, err)
	}
	// ...but never reaches the report or the progress lines.
	repJSON, _ := json.Marshal(rep)
	for _, out := range append(lines, string(repJSON)) {
		for _, secret := range []string{"48.85", "2.2945", "ACME", "first line"} {
			if strings.Contains(out, secret) {
				t.Errorf("output leaks %q: %s", secret, out)
			}
		}
	}
	// Duplicate groups of matched assets are carried, per record.
	var groups int
	if err := w.Pool.QueryRow(ctx, `SELECT count(DISTINCT duplicate_group) FROM imported_files WHERE status='matched'`).Scan(&groups); err != nil {
		t.Fatal(err)
	}
	if int64(groups) != rep.DupGroups {
		t.Errorf("dup groups %d vs report %d", groups, rep.DupGroups)
	}
}

// The importer opens Immich's database read-only: nothing can be written
// through its connection, and nothing is.
func TestImmichConnectionIsReadOnly(t *testing.T) {
	w := newWorld(t)
	w.addAsset(uuid(1), home+"/a.jpg", 1, 1, "")
	var before int
	if err := w.Pool.QueryRow(context.Background(), `SELECT count(*) FROM asset`).Scan(&before); err != nil {
		t.Fatal(err)
	}
	src := w.open(t, immich.Options{})
	rep, err := importer.Run(context.Background(), w.Pool, src, importer.Options{SourceID: w.SourceID})
	if err != nil || rep.Read != 1 {
		t.Fatalf("%v %+v", err, rep)
	}
	var after int
	_ = w.Pool.QueryRow(context.Background(), `SELECT count(*) FROM asset`).Scan(&after)
	if before != after {
		t.Error("asset table changed")
	}
}

func TestSchemaChecks(t *testing.T) {
	w := newWorld(t)
	ctx := context.Background()

	// A newer Immich: explicit refusal naming both versions.
	w.exec(`INSERT INTO kysely_migrations (name, "timestamp") VALUES ('1796376249454-KeepClipModelForExistingInstances', '')`)
	_, err := immich.Open(ctx, w.DSN, immich.Options{})
	if err == nil || !strings.Contains(err.Error(), "1796376249454") || !strings.Contains(err.Error(), immich.TargetVersion) {
		t.Fatalf("a newer schema must be refused explicitly, got %v", err)
	}
	// ...unless the columns are known to be the same.
	if s, err := immich.Open(ctx, w.DSN, immich.Options{AllowOtherSchema: true}); err != nil {
		t.Errorf("--allow-other-schema: %v", err)
	} else {
		s.Close()
	}

	// A renamed or retyped column is refused even then.
	w.exec(`ALTER TABLE asset_ocr RENAME COLUMN "isVisible" TO "visible"`)
	_, err = immich.Open(ctx, w.DSN, immich.Options{AllowOtherSchema: true})
	if err == nil || !strings.Contains(err.Error(), "asset_ocr.isVisible is missing") {
		t.Fatalf("missing column: %v", err)
	}
	w.exec(`ALTER TABLE asset_ocr RENAME COLUMN "visible" TO "isVisible"`)
	w.exec(`ALTER TABLE asset_exif ALTER COLUMN "fileSizeInByte" TYPE integer`)
	_, err = immich.Open(ctx, w.DSN, immich.Options{AllowOtherSchema: true})
	if err == nil || !strings.Contains(err.Error(), "asset_exif.fileSizeInByte is integer, expected bigint") {
		t.Fatalf("retyped column: %v", err)
	}
}

func TestNotImmich(t *testing.T) {
	w := importertest.New(t) // Cafi's own schema
	_, err := immich.Open(context.Background(), w.DSN, immich.Options{})
	if err == nil || !strings.Contains(err.Error(), "not the Immich schema") {
		t.Errorf("got %v", err)
	}
}

func TestServerVersionFromAPI(t *testing.T) {
	w := newWorld(t)
	var gotKey, gotMethod, gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		gotKey, gotMethod, gotPath = r.Header.Get("x-api-key"), r.Method, r.URL.Path
		_, _ = rw.Write([]byte(`{"major":3,"minor":4,"patch":2}`))
	}))
	defer srv.Close()
	s := w.open(t, immich.Options{APIURL: srv.URL, APIKey: "k"})
	if s.Version() != "v3.4.2" || gotKey != "k" || gotMethod != http.MethodGet || gotPath != "/api/server/version" {
		t.Errorf("version %q, key %q, %s %s", s.Version(), gotKey, gotMethod, gotPath)
	}
	// An API that fails is an error, not a silently unknown version.
	bad := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) { rw.WriteHeader(401) }))
	defer bad.Close()
	if _, err := immich.Open(context.Background(), w.DSN, immich.Options{APIURL: bad.URL}); err == nil {
		t.Error("an unreachable or unauthorised API must fail the import")
	}
}

func TestClipModelFromConfiguration(t *testing.T) {
	w := newWorld(t)
	w.exec(`CREATE TABLE IF NOT EXISTS system_metadata (key varchar NOT NULL PRIMARY KEY, value jsonb)`)
	w.exec(`INSERT INTO system_metadata (key, value) VALUES ('system-config', '{"machineLearning":{"clip":{"modelName":"ViT-L-14__openai"}}}')
	        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`)
	if got := w.open(t, immich.Options{}).ClipModel(); got != "ViT-L-14__openai" {
		t.Errorf("model %q", got)
	}
	if got := w.open(t, immich.Options{ClipModel: "x"}).ClipModel(); got != "x" {
		t.Errorf("explicit model %q", got)
	}
}
