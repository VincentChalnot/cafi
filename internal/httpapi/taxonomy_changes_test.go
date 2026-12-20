package httpapi

import (
	"context"
	"fmt"
	"testing"
)

func movesByLabel(t *testing.T, r resp) map[string]map[string]any {
	t.Helper()
	out := map[string]map[string]any{}
	for _, m := range list(r.body["moves"]) {
		m := m.(map[string]any)
		out[m["label"].(string)] = m
	}
	return out
}

func categoryByName(t *testing.T, e *env, name string) map[string]any {
	t.Helper()
	for _, c := range list(e.get("/api/v1/taxonomy").body["categories"]) {
		if c.(map[string]any)["canonical"] == name {
			return c.(map[string]any)
		}
	}
	return nil
}

func labelOf(c map[string]any, label string) map[string]any {
	for _, l := range list(c["labels"]) {
		if l.(map[string]any)["label"] == label {
			return l.(map[string]any)
		}
	}
	return nil
}

// A consolidation can be run as a preview: it says what it would attach and create, with the folders each label
// covers, and changes nothing.
func TestConsolidationPreviewChangesNothing(t *testing.T) {
	e := newCuratedEnv(t)
	const path = "/api/v1/taxonomy/consolidate"

	r := e.post(path+"?dry_run=true", ``)
	e.expect(r, 200, "")
	e.validate("POST", path, "200", r)
	moves := movesByLabel(t, r)
	if r.body["dry_run"] != true || len(moves) != 3 || r.body["labels"] != float64(3) || r.body["new_categories"] != float64(2) || r.body["attached"] != float64(1) || r.body["folders"] != float64(4) {
		t.Fatalf("preview: %s", r.raw)
	}
	for _, label := range []string{"factures", "invoices", "voyages"} {
		m := moves[label]
		if m == nil {
			t.Fatalf("no move for %q: %s", label, r.raw)
		}
		to := m["to"].(map[string]any)
		if m["from"] != nil || to["id"] != float64(0) || m["similarity"] == nil {
			t.Errorf("%s: %v", label, m)
		}
	}
	if moves["factures"]["folders"] != float64(2) || moves["invoices"]["folders"] != float64(1) || moves["voyages"]["folders"] != float64(1) {
		t.Errorf("folders per label: %s", r.raw)
	}
	if moves["factures"]["to"].(map[string]any)["canonical"] != moves["invoices"]["to"].(map[string]any)["canonical"] {
		t.Errorf("the two names of an invoice go to different categories: %s", r.raw)
	}
	tax := e.get("/api/v1/taxonomy")
	if len(list(tax.body["categories"])) != 0 || len(list(tax.body["unassigned"])) != 3 {
		t.Fatalf("a preview changed the taxonomy: %s", tax.raw)
	}

	// The real run does what the preview said, and says nothing label by label.
	r = e.post(path, ``)
	e.expect(r, 200, "")
	e.validate("POST", path, "200", r)
	if r.body["dry_run"] != false || len(list(r.body["moves"])) != 0 || r.body["new_categories"] != float64(2) || r.body["attached"] != float64(1) {
		t.Errorf("applied: %s", r.raw)
	}
	// Nothing left to propose.
	r = e.post(path+"?dry_run=true", ``)
	if len(list(r.body["moves"])) != 0 || r.body["unchanged"] != float64(3) {
		t.Errorf("preview after the run: %s", r.raw)
	}
	e.expect(e.post(path+"?dry_run=maybe", ``), 422, CodeInvalidQuery)
	e.expect(e.post(path+"?dry=true", ``), 400, CodeBadRequest)
}

// A merge or a move says what it changed, and can be put back: the category comes back as it was, with the labels
// it held and how they were pinned.
func TestMergeAndMoveCanBePreviewedAndUndone(t *testing.T) {
	e := newCuratedEnv(t)
	e.expect(e.post("/api/v1/taxonomy/consolidate", ``), 200, "")
	fact, voy := categoryByName(t, e, "Factures"), categoryByName(t, e, "Voyages")
	fid, vid := int(fact["id"].(float64)), int(voy["id"].(float64))
	merge := fmt.Sprintf("/api/v1/taxonomy/categories/%d/merge", vid)
	body := fmt.Sprintf(`{"into":%d}`, fid)
	undo := func(id any) string { return fmt.Sprintf("/api/v1/taxonomy/changes/%v/undo", id) }
	count := func() int { return len(list(e.get("/api/v1/taxonomy").body["categories"])) }

	// Preview of a merge: nothing moves, nothing is recorded.
	r := e.post(merge+"?dry_run=true", body)
	e.expect(r, 200, "")
	e.validate("POST", "/api/v1/taxonomy/categories/{id}/merge", "200", r)
	moves := movesByLabel(t, r)
	rm := r.body["removed_category"].(map[string]any)
	if r.body["dry_run"] != true || r.body["undo_id"] != nil || r.body["folders"] != float64(1) || rm["id"] != float64(vid) || rm["canonical"] != "Voyages" ||
		len(moves) != 1 || moves["voyages"]["from"].(map[string]any)["id"] != float64(vid) || moves["voyages"]["to"].(map[string]any)["id"] != float64(fid) {
		t.Fatalf("merge preview: %s", r.raw)
	}
	if count() != 2 || e.count(`SELECT count(*) FROM taxonomy_changes`) != 0 {
		t.Fatal("a preview changed something")
	}

	// The merge itself, then its undo: same id, name and status, the label as unpinned as it was.
	r = e.post(merge, body)
	e.expect(r, 200, "")
	e.validate("POST", "/api/v1/taxonomy/categories/{id}/merge", "200", r)
	merged := r.body["undo_id"]
	if r.body["dry_run"] != false || merged == nil || count() != 1 || labelOf(categoryByName(t, e, "Factures"), "voyages")["pinned"] != true {
		t.Fatalf("merge: %s", r.raw)
	}
	u := e.post(undo(merged), ``)
	e.expect(u, 200, "")
	e.validate("POST", "/api/v1/taxonomy/changes/{id}/undo", "200", u)
	if u.body["kind"] != "merge" || u.body["restored"] != float64(1) || u.body["skipped"] != float64(0) {
		t.Errorf("undo: %s", u.raw)
	}
	back := categoryByName(t, e, "Voyages")
	if back == nil || int(back["id"].(float64)) != vid || back["status"] != "pending" || labelOf(back, "voyages")["pinned"] != false || labelOf(categoryByName(t, e, "Factures"), "voyages") != nil {
		t.Errorf("after the undo: %v", e.get("/api/v1/taxonomy").raw)
	}
	e.expect(e.post(undo(merged), ``), 409, CodeConflict) // once only
	e.expect(e.post(undo(999999), ``), 404, CodeNotFound)
	e.expect(e.post(undo(0), ``), 400, CodeBadRequest)

	// A merge cannot be put back over a category that took its name, nor into one that is gone.
	r = e.post(merge, body)
	e.expect(r, 200, "")
	merged = r.body["undo_id"]
	ctx := context.Background()
	if _, err := e.d.CreateCategory(ctx, e.userID, "Voyages"); err != nil {
		t.Fatal(err)
	}
	e.expect(e.post(undo(merged), ``), 409, CodeConflict)
	if count() != 2 { // Factures and the new Voyages: the failed undo changed nothing
		t.Errorf("categories after a refused undo: %d", count())
	}
	if got := e.count(`SELECT count(*) FROM taxonomy_changes WHERE undone_at IS NOT NULL`); got != 1 {
		t.Errorf("a refused undo was recorded as done: %d", got)
	}
	// A label someone moved elsewhere since stays where it is.
	if _, err := e.d.Pool.Exec(ctx, `DELETE FROM theme_categories WHERE canonical = 'Voyages'`); err != nil {
		t.Fatal(err)
	}
	e.expect(e.post("/api/v1/taxonomy/labels/move", `{"label":"voyages","category_id":null}`), 200, "")
	u = e.post(undo(merged), ``)
	e.expect(u, 200, "")
	if u.body["restored"] != float64(0) || u.body["skipped"] != float64(1) || labelOf(categoryByName(t, e, "Voyages"), "voyages") != nil {
		t.Errorf("undo of a merge whose label moved on: %s", u.raw)
	}
}

func TestMoveCanBePreviewedAndUndone(t *testing.T) {
	e := newCuratedEnv(t)
	ctx := context.Background()
	const path = "/api/v1/taxonomy/labels/move"
	undo := func(id any) string { return fmt.Sprintf("/api/v1/taxonomy/changes/%v/undo", id) }
	other, err := e.d.CreateCategory(ctx, e.userID, "Loisirs")
	if err != nil {
		t.Fatal(err)
	}

	// A label that belongs to no category: the move creates its row, the undo removes it.
	to := fmt.Sprintf(`{"label":"Voyages","category_id":%d}`, other)
	r := e.post(path+"?dry_run=true", to)
	e.expect(r, 200, "")
	e.validate("POST", path, "200", r)
	m := list(r.body["moves"])[0].(map[string]any)
	if r.body["dry_run"] != true || r.body["undo_id"] != nil || r.body["removed_category"] != nil || m["from"] != nil || m["to"].(map[string]any)["canonical"] != "Loisirs" ||
		m["folders"] != float64(1) || r.body["folders"] != float64(1) || m["display"] != "Voyages" {
		t.Fatalf("preview: %s", r.raw)
	}
	if e.count(`SELECT count(*) FROM theme_labels`) != 0 {
		t.Fatal("a preview wrote a label")
	}
	r = e.post(path, to)
	e.expect(r, 200, "")
	e.validate("POST", path, "200", r)
	id := r.body["undo_id"]
	if id == nil || e.count(`SELECT count(*) FROM theme_labels WHERE label = 'voyages' AND pinned AND category_id IS NOT NULL`) != 1 {
		t.Fatalf("move: %s", r.raw)
	}
	e.expect(e.post(undo(id), ``), 200, "")
	if e.count(`SELECT count(*) FROM theme_labels`) != 0 {
		t.Error("the undo left a row for a label that had none")
	}

	// A label in a category: back to it, with its spelling, pin and similarity.
	e.expect(e.post("/api/v1/taxonomy/consolidate", ``), 200, "")
	voy := categoryByName(t, e, "Voyages")
	vid := int(voy["id"].(float64))
	before := labelOf(voy, "voyages")
	r = e.post(path+"?dry_run=true", to)
	m = list(r.body["moves"])[0].(map[string]any)
	if m["from"].(map[string]any)["id"] != float64(vid) || m["to"].(map[string]any)["id"] != float64(other) {
		t.Errorf("preview of a label in a category: %s", r.raw)
	}
	r = e.post(path, to)
	e.expect(r, 200, "")
	first := r.body["undo_id"]
	r = e.post(path, `{"label":"voyages","category_id":null}`)
	e.expect(r, 200, "")
	second := r.body["undo_id"]
	// The first move cannot be put back under the second: the label has moved on.
	e.expect(e.post(undo(first), ``), 409, CodeConflict)
	e.expect(e.post(undo(second), ``), 200, "")
	e.expect(e.post(undo(first), ``), 200, "")
	after := labelOf(categoryByName(t, e, "Voyages"), "voyages")
	if after == nil || after["pinned"] != before["pinned"] || after["display"] != before["display"] || fmt.Sprint(after["similarity"]) != fmt.Sprint(before["similarity"]) {
		t.Errorf("label after the undos: %v, before: %v", after, before)
	}
}

// ?similar=N lists the N categories whose names are the closest, and only when asked.
func TestTaxonomyListsSimilarCategories(t *testing.T) {
	e := newCuratedEnv(t)
	e.expect(e.post("/api/v1/taxonomy/consolidate", ``), 200, "")
	plain := e.get("/api/v1/taxonomy")
	for _, c := range list(plain.body["categories"]) {
		if _, ok := c.(map[string]any)["similar_categories"]; ok {
			t.Fatalf("similar categories without being asked: %s", plain.raw)
		}
	}
	r := e.get("/api/v1/taxonomy?similar=3")
	e.expect(r, 200, "")
	e.validate("GET", "/api/v1/taxonomy", "200", r)
	for _, c := range list(r.body["categories"]) {
		c := c.(map[string]any)
		near := list(c["similar_categories"])
		if len(near) != 1 { // two categories: each has one other
			t.Fatalf("%v: %s", c["canonical"], r.raw)
		}
		n := near[0].(map[string]any)
		if n["id"] == c["id"] || n["canonical"] == c["canonical"] || n["similarity"] == nil {
			t.Errorf("%v: %v", c["canonical"], n)
		}
	}
	r = e.get("/api/v1/taxonomy?similar=0")
	for _, c := range list(r.body["categories"]) {
		if _, ok := c.(map[string]any)["similar_categories"]; ok {
			t.Errorf("similar=0: %s", r.raw)
		}
	}
	e.expect(e.get("/api/v1/taxonomy?similar=11"), 422, CodeInvalidQuery)
	e.expect(e.get("/api/v1/taxonomy?similar=x"), 400, CodeBadRequest)
	// Without an embedding service the lists are left out: the taxonomy still answers.
	plainEnv := newEnv(t, nil)
	if r := plainEnv.get("/api/v1/taxonomy?similar=2"); r.status != 200 {
		t.Errorf("without an embedder: %d %s", r.status, r.raw)
	}
}
