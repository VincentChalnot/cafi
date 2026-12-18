package triage

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/aiconfig"
	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/classify"
	"github.com/VincentChalnot/cafi/internal/db"
)

func (w *world) card(path string) *Card {
	w.t.Helper()
	c, err := w.store.Card(context.Background(), w.sc, w.vincent, w.folder(path))
	if err != nil {
		w.t.Fatal(err)
	}
	return c
}

func TestTheCardCarriesTheEvidence(t *testing.T) {
	w := household(t)
	w.exec(`INSERT INTO tidy_plans (name, scope, layout_hash, taxonomy_ver, created_by) VALUES ('p', '{}', 'l', 't', $1)`, w.vincent)
	w.exec(`INSERT INTO tidy_ops (plan_id, seq, kind, node_type, src_source_id, src_path, dst_source_id, dst_path, basis, rationale) VALUES (1, 1, 'move_folder', 'folder', $1, 'Downloads/Divers 2021', $1, 'Documents/Vacances', '{"rule": "documents"}', '{}')`, w.home)
	w.file("Downloads/Divers 2021", "scan.pdf", 500, "application/pdf")
	w.file("Downloads/Divers 2021", "clip.mp4", 500, "video/mp4")
	w.rebuild()
	w.llm("Downloads/Autre", db.KindBlock, "Divers", 0.5) // a sibling
	c := w.card("Downloads/Divers 2021")
	if c.Source != "home" || strings.Join(c.Breadcrumb, "/") != "Downloads/Divers 2021" || c.Files != 12 || c.Bytes != 10_001_000 {
		t.Fatalf("%+v", c)
	}
	v := c.Verdict
	if v == nil || v.Kind != db.KindBlock || v.Theme != "Vacances" || v.Confidence != 0.55 || v.Source != db.SrcLLM || len(v.Reasons) != 1 || v.PromptVersion != "t" || v.Model != "m" {
		t.Errorf("verdict %+v", v)
	}
	if len(c.Types) != 3 || c.Types[0].Type != "image/jpeg" || c.Types[0].Files != 10 || c.Types[0].Share < 0.83 || c.Types[0].Share > 0.84 {
		t.Errorf("types %+v", c.Types)
	}
	if len(c.Samples) == 0 || len(c.Samples) > maxSamples {
		t.Errorf("samples %v", c.Samples)
	}
	kinds := map[string]bool{}
	for _, p := range c.Previews {
		kinds[p.Kind] = true
	}
	if len(c.Previews) != maxPreviews || !kinds["thumb"] {
		t.Errorf("previews %+v", c.Previews)
	}
	if c.Proposed == nil || c.Proposed.Path != "Documents/Vacances" || c.Proposed.Rule != "documents" {
		t.Errorf("proposed %+v", c.Proposed)
	}
	if c.Parent != nil || c.Previous != nil || len(c.Alternatives) != 0 || !c.InQueue {
		t.Errorf("parent %+v previous %+v alt %v", c.Parent, c.Previous, c.Alternatives)
	}
	// Context: a parent's verdict and a sibling's.
	w.human("Downloads", db.KindMixed, "")
	c = w.card("Downloads/Divers 2021")
	if c.Parent == nil || c.Parent.Kind != db.KindMixed || c.Parent.Source != db.SrcHuman {
		t.Errorf("parent %+v", c.Parent)
	}
	if c.Siblings.Total != 0 { // Autre has no files: it is not a folder
		t.Errorf("siblings %+v", c.Siblings)
	}
	// The dependency directories are named and weighed, not counted.
	app := w.card("code/app")
	if app.DependencyBytes != 9_000_000 || app.DependencyDirs != 1 || app.Bytes != 200 || app.Project == nil {
		t.Errorf("project card %+v", app)
	}
}

func TestACheckedCardSaysWhoDecidedBefore(t *testing.T) {
	w := household(t)
	ctx := context.Background()
	if _, err := w.store.Curator.Correct(ctx, w.partner, w.home, db.NodeFolder, "Downloads/Divers 2021", db.KindBlock, "Vacances", "à la mer"); err != nil {
		t.Fatal(err)
	}
	w.exec(`INSERT INTO review_flags (source_id, path, reason, change_ratio, flagged_at) VALUES ($1, 'Downloads/Divers 2021', 'content_changed', 0.5, now() + interval '1 second')`, w.home)
	c := w.card("Downloads/Divers 2021")
	if c.Previous == nil || c.Previous.By != "partner" || c.Previous.Theme != "Vacances" || c.Previous.Note != "à la mer" {
		t.Fatalf("%+v", c.Previous)
	}
}

func TestPreviewsAreOfferedOnlyToThoseWhoMayReadContent(t *testing.T) {
	w := household(t)
	ctx := context.Background()
	if _, err := w.d.AddGrant(ctx, db.NewGrant{UserID: &w.partner, SourceID: w.home, Perms: []authz.Perm{authz.Browse}}); err != nil {
		t.Fatal(err)
	}
	partner := w.scopeOf(w.partner)
	f, err := w.d.GetFolderByPath(ctx, partner, "home", "Downloads/Divers 2021")
	if err != nil {
		t.Fatal(err)
	}
	c, err := w.store.Card(ctx, partner, w.partner, f)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Previews) != 0 || len(c.Samples) == 0 {
		t.Fatalf("browse shows names, not images: %+v", c)
	}
}

// The folder name decides a fake embedding: a signature that mentions Corse is the first axis, Taxes the second.
type fakeEmbedder struct{}

func (fakeEmbedder) ActiveModel() *db.EmbedModel {
	return &db.EmbedModel{ID: 1, Code: "fake", Dimension: 3, Active: true}
}
func (fakeEmbedder) QueryVector(_ context.Context, q string) ([]float32, error) {
	switch {
	case strings.Contains(q, "Corse"):
		return []float32{1, 0, 0}, nil
	case strings.Contains(q, "Taxes"):
		return []float32{0, 1, 0}, nil
	}
	return []float32{0, 0, 1}, nil
}
func (fakeEmbedder) LabelVectors(context.Context, []string) (map[string][]float32, error) {
	return nil, nil
}

func TestAlternativesAndSimilaritySeeMeaning(t *testing.T) {
	w := newWorld(t)
	ctx := context.Background()
	for _, f := range []string{"Archive/Corse 2019", "Archive/Taxes 2019", "Trip/Corse", "Trip/CorseBis", "Trip/Autre"} {
		w.file(f, "a.jpg", 1000, "image/jpeg")
	}
	w.rebuild()
	w.exec(`INSERT INTO embedding_models (code, dimension, active) VALUES ('fake', 3, true)`)
	for _, c := range []struct{ canonical, label string }{{"Vacances", "vacances"}, {"Impôts", "impots"}, {"Brouillon", "brouillon"}} {
		w.exec(`WITH c AS (INSERT INTO theme_categories (canonical, status) VALUES ($1, 'validated') RETURNING id) INSERT INTO theme_labels (label, display, category_id) SELECT $2, $2, id FROM c`, c.canonical, c.label)
	}
	defaults, _ := aiconfig.Parse(nil, "defaults")
	cur, err := classify.NewCurator(w.d, fakeEmbedder{}, defaults.Classify, nil)
	if err != nil {
		t.Fatal(err)
	}
	w.store.Curator = cur
	w.human("Archive/Corse 2019", db.KindBlock, "Vacances")
	w.human("Archive/Taxes 2019", db.KindBlock, "Impôts")
	w.llm("Trip/Corse", db.KindBlock, "Divers", 0.5)
	w.llm("Trip/CorseBis", db.KindBlock, "Autre chose", 0.5)
	w.llm("Trip/Autre", db.KindBlock, "Brouillon", 0.5)

	c := w.card("Trip/Corse")
	if len(c.Alternatives) != 2 || c.Alternatives[0].Theme != "Vacances" || c.Alternatives[0].Cosine != 1 || c.Alternatives[1].Theme != "Impôts" {
		t.Fatalf("alternatives %+v", c.Alternatives)
	}
	sims, err := w.store.Similar(ctx, w.sc, w.vincent, w.folder("Trip/Corse"))
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, s := range sims {
		got[s.Path] = fmt.Sprint(s.Why, s.Cosine)
	}
	if len(got) != 1 || got["Trip/CorseBis"] != "[similar_signature] 1" {
		t.Fatalf("similar %v", got)
	}
}
