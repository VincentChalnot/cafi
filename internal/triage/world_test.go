package triage

import (
	"context"
	"fmt"
	"testing"

	"github.com/VincentChalnot/cafi/internal/aiconfig"
	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/classify"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/testdb"
)

type world struct {
	t       *testing.T
	d       *db.DB
	store   *Store
	vincent int
	partner int
	home    int
	sc      authz.Scope
	seq     int
}

func newWorld(t *testing.T) *world {
	t.Helper()
	ctx := context.Background()
	d := db.New(testdb.Pool(t))
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	w := &world{t: t, d: d}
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
	defaults, err := aiconfig.Parse(nil, "defaults")
	if err != nil {
		t.Fatal(err)
	}
	cur, err := classify.NewCurator(d, nil, defaults.Classify, nil)
	if err != nil {
		t.Fatal(err)
	}
	w.store = New(d, cur, []string{"*:Photos"})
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

// file adds a file of the given size; call rebuild afterwards.
func (w *world) file(folder, name string, size int64, mime string) {
	w.t.Helper()
	w.seq++
	b, err := w.d.UpsertBlob(context.Background(), w.home, fmt.Sprintf("blob-%d", w.seq), mime, size)
	if err != nil {
		w.t.Fatal(err)
	}
	if err := w.d.UpsertFilePath(context.Background(), w.home, folder, name, b, 1700000000+int64(w.seq)); err != nil {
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

func (w *world) llm(path, kind, theme string, conf float64) {
	w.t.Helper()
	_, _, err := w.d.InsertDecision(context.Background(), db.Decision{SourceID: w.home, NodeType: db.NodeFolder, Path: path, Kind: kind, Theme: theme, Confidence: conf, Source: db.SrcLLM,
		PromptVersion: "t", Model: "m", InputHash: fmt.Sprint(path, kind, theme, conf), Reasons: []string{"why " + path}})
	if err != nil {
		w.t.Fatal(err)
	}
}

func (w *world) human(path, kind, theme string) int64 {
	w.t.Helper()
	id, err := w.store.Curator.Correct(context.Background(), w.vincent, w.home, db.NodeFolder, path, kind, theme, "")
	if err != nil {
		w.t.Fatal(err)
	}
	return id
}

func (w *world) folder(path string) *db.Folder {
	w.t.Helper()
	f, err := w.d.GetFolderByPath(context.Background(), w.sc, "home", path)
	if err != nil {
		w.t.Fatalf("folder %q: %v", path, err)
	}
	return f
}

func (w *world) queue(f QueueFilter) *Page {
	w.t.Helper()
	if f.Scope.UserID == 0 {
		f.Scope, f.UserID = w.sc, w.vincent
	}
	p, err := w.store.Queue(context.Background(), f)
	if err != nil {
		w.t.Fatal(err)
	}
	return p
}

func paths(p *Page) []string {
	out := []string{}
	for _, it := range p.Items {
		out = append(out, it.Path)
	}
	return out
}

// household has three folders of different value, a project, and dependency, covered and tidy-tool ones.
func household(t *testing.T) *world {
	w := newWorld(t)
	for i := range 10 {
		w.file("Downloads/Divers 2021", fmt.Sprintf("IMG_%04d.jpg", i), 1_000_000, "image/jpeg") // 10 MB, the model is 55 % sure
	}
	w.file("Misc/petit", "a.txt", 1000, "text/plain") // 1 KB, unclassified
	for i := range 5 {
		w.file("Documents/Factures", fmt.Sprintf("f%d.pdf", i), 1_000_000, "application/pdf") // 5 MB, 95 % sure
	}
	w.file("code/app", "main.go", 100, "text/plain")
	w.file("code/app", "go.mod", 50, "text/plain")
	w.file("code/app/internal", "x.go", 50, "text/plain")
	w.file("code/app/node_modules/dep", "d.js", 9_000_000, "text/javascript")
	w.file("Photos/2020", "p.jpg", 4_000_000, "image/jpeg")
	w.rebuild()
	w.llm("Downloads/Divers 2021", db.KindBlock, "Vacances", 0.55)
	w.llm("Documents/Factures", db.KindBlock, "Factures", 0.95)
	w.llm("code/app", db.KindProject, "go app", 0.9)
	return w
}
