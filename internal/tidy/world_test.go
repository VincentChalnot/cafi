package tidy

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/testdb"
)

// world is a small household on a private schema: user vincent owns the source "home"; partner has
// whatever a test grants. Folders, verdicts and a validated taxonomy are in place.
type world struct {
	t       *testing.T
	d       *db.DB
	store   *Store
	vincent int
	partner int
	home    int
	sc      authz.Scope // vincent's
	clock   time.Time
	blobSeq int
}

type wfile struct {
	folder, name string
	size         int64
	mtime        int64
}

var wMtime = int64(1710000000)

func newWorld(t *testing.T) *world {
	t.Helper()
	ctx := context.Background()
	d := db.New(testdb.Pool(t))
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	w := &world{t: t, d: d, clock: time.Unix(wMtime, 0).AddDate(3, 0, 0)}
	var err error
	if w.vincent, err = d.CreateUser(ctx, "vincent"); err != nil {
		t.Fatal(err)
	}
	if w.partner, err = d.CreateUser(ctx, "partner"); err != nil {
		t.Fatal(err)
	}
	if w.home, err = d.CreateSource(ctx, w.vincent, "home", 0, nil); err != nil {
		t.Fatal(err)
	}
	w.store = NewStore(d, nil, nil)
	w.store.Now = func() time.Time { return w.clock }
	w.reload()
	return w
}

func (w *world) reload() {
	w.t.Helper()
	sc, err := w.d.LoadScope(context.Background(), w.vincent, nil, false)
	if err != nil {
		w.t.Fatal(err)
	}
	w.sc = sc
}

// narrowed is a credential of vincent restricted to the given permissions of home, with the denied subtrees
// hidden: the only way someone sees less than the owner (a source belongs to one user).
func (w *world) narrowed(perms []authz.Perm, hidden ...string) authz.Scope {
	w.t.Helper()
	return w.narrowedBy([]authz.Narrow{{SourceID: w.home, Perms: perms}}, hidden...)
}

func (w *world) narrowedBy(narrow []authz.Narrow, hidden ...string) authz.Scope {
	w.t.Helper()
	var denies []authz.Grant
	for _, h := range hidden {
		denies = append(denies, authz.Grant{SourceID: w.home, Prefix: h, Deny: true, Perms: authz.All})
	}
	return authz.Compile(w.vincent, []int{w.home}, denies, narrow, false)
}

func (w *world) scopeOf(user int) authz.Scope {
	w.t.Helper()
	sc, err := w.d.LoadScope(context.Background(), user, nil, false)
	if err != nil {
		w.t.Fatal(err)
	}
	return sc
}

// files adds files with distinct content, one blob each, and rebuilds the folders.
func (w *world) files(fs ...wfile) {
	w.t.Helper()
	ctx := context.Background()
	for _, f := range fs {
		w.blobSeq++
		w.fileBlob(f, fmt.Sprintf("blob-%d", w.blobSeq))
	}
	w.rebuild()
	_ = ctx
}

func (w *world) fileBlob(f wfile, hash string) {
	w.t.Helper()
	ctx := context.Background()
	if f.size == 0 {
		f.size = 1000
	}
	if f.mtime == 0 {
		f.mtime = wMtime
	}
	blob, err := w.d.UpsertBlob(ctx, w.home, hash, "application/pdf", f.size)
	if err != nil {
		w.t.Fatal(err)
	}
	if err := w.d.UpsertFilePath(ctx, w.home, f.folder, f.name, blob, f.mtime); err != nil {
		w.t.Fatal(err)
	}
}

func (w *world) rebuild() {
	w.t.Helper()
	if _, err := w.d.RebuildFolders(context.Background(), w.home); err != nil {
		w.t.Fatal(err)
	}
}

func (w *world) exec(q string, args ...any) {
	w.t.Helper()
	if _, err := w.d.Pool.Exec(context.Background(), q, args...); err != nil {
		w.t.Fatalf("%s: %v", q, err)
	}
}

// category validates a taxonomy category with its labels.
func (w *world) category(canonical string, labels ...string) {
	w.t.Helper()
	var id int
	if err := w.d.Pool.QueryRow(context.Background(), `INSERT INTO theme_categories (owner_id, canonical, status, validated_at) VALUES ($1, $2, 'validated', now()) RETURNING id`, w.vincent, canonical).Scan(&id); err != nil {
		w.t.Fatal(err)
	}
	for _, l := range labels {
		w.exec(`INSERT INTO theme_labels (owner_id, label, display, category_id) VALUES ($1, $2, $2, $3)`, w.vincent, l, id)
	}
}

// decide records a decision on a folder of home: a model's by default.
func (w *world) decide(path, kind, theme string, conf float64) int64 {
	w.t.Helper()
	id, _, err := w.d.InsertDecision(context.Background(), db.Decision{SourceID: w.home, NodeType: db.NodeFolder, Path: path, Kind: kind, Theme: theme, Confidence: conf,
		Reasons: []string{"test"}, Source: db.SrcLLM, PromptVersion: "t", Model: "m", InputHash: fmt.Sprint(path, kind, theme, conf, time.Now().UnixNano())})
	if err != nil {
		w.t.Fatal(err)
	}
	return id
}

// household is the world every store test starts from.
func household(t *testing.T) *world {
	w := newWorld(t)
	w.files(
		wfile{"Downloads/Impots 2023", "avis.pdf", 4000, 0}, wfile{"Downloads/Impots 2023", "taxe.pdf", 2000, 0},
		wfile{"Downloads/Taxes 2022", "c.pdf", 3000, 0},
		wfile{"Downloads/Facturettes", "f1.pdf", 500, 0},
		wfile{"Documents/Factures", "old.pdf", 500, 0},
		wfile{"Downloads/myapp", "main.go", 100, 0}, wfile{"Downloads/myapp", "go.mod", 50, 0}, wfile{"Downloads/myapp/pkg", "a.go", 50, 0},
		wfile{"Photos/2020", "img.jpg", 9000, 0},
		wfile{"Perso/Secret", "s.pdf", 700, 0},
		wfile{"Misc/low", "x.pdf", 10, 0},
	)
	w.category("Impôts", "impots", "taxes")
	w.category("Factures", "factures")
	w.decide("Downloads/Impots 2023", db.KindBlock, "Impôts", 0.9)
	w.decide("Downloads/Taxes 2022", db.KindBlock, "taxes", 0.85)
	w.decide("Downloads/Facturettes", db.KindBlock, "factures", 0.9)
	w.decide("Downloads/myapp", db.KindProject, "go app", 0.95)
	w.decide("Photos/2020", db.KindBlock, "impots", 0.99)
	w.decide("Perso/Secret", db.KindBlock, "factures", 0.9)
	w.decide("Misc/low", db.KindBlock, "impots", 0.3)
	return w
}

func (w *world) plan(req CreateRequest) (*Plan, *Change) {
	w.t.Helper()
	if req.Name == "" {
		req.Name = "test plan"
	}
	p, ch, err := w.store.CreatePlan(context.Background(), w.sc, w.vincent, req)
	if err != nil {
		w.t.Fatal(err)
	}
	return p, ch
}

func (w *world) ops(planID int64, f OpFilter) []OpRow {
	w.t.Helper()
	if f.Limit == 0 {
		f.Limit = 1000
	}
	rows, _, err := w.store.ListOps(context.Background(), w.sc, planID, f)
	if err != nil {
		w.t.Fatal(err)
	}
	return rows
}

func (w *world) op(planID int64, srcPath string) OpRow {
	w.t.Helper()
	for _, o := range w.ops(planID, OpFilter{}) {
		if o.SrcPath == srcPath && o.State != StateRejected {
			return o
		}
	}
	for _, o := range w.ops(planID, OpFilter{}) {
		if o.SrcPath == srcPath {
			return o
		}
	}
	w.t.Fatalf("no operation on %s", srcPath)
	return OpRow{}
}

func (w *world) patch(planID, opID int64, p OpPatch) *PatchResult {
	w.t.Helper()
	r, err := w.store.PatchOp(context.Background(), w.sc, w.vincent, planID, opID, p)
	if err != nil {
		w.t.Fatal(err)
	}
	return r
}

func str(s string) *string { return &s }

func codeSet(cs []Conflict) string {
	var out []string
	for _, c := range cs {
		out = append(out, c.Code)
	}
	return strings.Join(out, ",")
}
