package httpapi

import (
	"context"
	"fmt"
	"testing"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
)

func categoryNames(r resp) []string {
	var out []string
	for _, c := range r.body["categories"].([]any) {
		out = append(out, c.(map[string]any)["canonical"].(string))
	}
	return out
}

// Every user has their own taxonomy: the same name is two categories, an id of someone else's is "not
// found", someone with no source of their own cannot edit anything, and a credential narrowed to part of
// the archive cannot consolidate it.
func TestEachUserHasTheirOwnTaxonomy(t *testing.T) {
	w := buildWorld(t, true)
	ctx := context.Background()
	mine, err := w.d.CreateCategory(ctx, w.partnerID, "Famille")
	if err != nil {
		t.Fatal(err)
	}
	if err := w.d.AssignLabel(ctx, w.partnerID, "vacances", "Vacances", &mine, nil, true); err != nil {
		t.Fatal(err)
	}
	if err := w.d.SetCategoryStatus(ctx, w.partnerID, mine, db.CategoryValidated); err != nil {
		t.Fatal(err)
	}

	r := w.do("GET", "/api/v1/taxonomy", "", w.partner)
	w.expect(r, 200, "")
	if got := categoryNames(r); len(got) != 1 || got[0] != "Famille" {
		t.Errorf("the partner's categories: %v", got)
	}
	if v := r.body["vocabulary"].([]any); len(v) != 1 || v[0] != "Famille" {
		t.Errorf("the partner's vocabulary: %v", v)
	}
	for _, name := range categoryNames(w.get("/api/v1/taxonomy")) {
		if name == "Famille" {
			t.Error("the owner is shown the partner's category")
		}
	}

	// The same name, in the other taxonomy, is not a conflict; the owner's ids stay out of reach.
	w.expect(w.do("PATCH", fmt.Sprintf("/api/v1/taxonomy/categories/%d", mine), `{"canonical":"Comptabilité"}`, w.partner), 204, "")
	w.expect(w.do("PATCH", fmt.Sprintf("/api/v1/taxonomy/categories/%d", mine), `{"canonical":"Famille"}`, w.token), 404, CodeNotFound)
	w.expect(w.do("POST", "/api/v1/taxonomy/labels/move", `{"label":"factures","category_id":null}`, w.partner), 404, CodeNotFound)
	w.expect(w.do("POST", "/api/v1/taxonomy/labels/move", fmt.Sprintf(`{"label":"vacances","category_id":%d}`, mine), w.token), 404, CodeNotFound)
	if n := w.count(`SELECT count(*) FROM theme_categories WHERE canonical = 'Comptabilité'`); n != 2 {
		t.Errorf("%d categories named Comptabilité, want one per owner", n)
	}

	// A change is its owner's: the partner cannot put back what the owner merged, nor read that it exists.
	a, _ := w.d.CreateCategory(ctx, w.userID, "Archive A")
	b, _ := w.d.CreateCategory(ctx, w.userID, "Archive B")
	merged := w.do("POST", fmt.Sprintf("/api/v1/taxonomy/categories/%d/merge", a), fmt.Sprintf(`{"into":%d}`, b), w.token)
	w.expect(merged, 200, "")
	undo := fmt.Sprintf("/api/v1/taxonomy/changes/%v/undo", merged.body["undo_id"])
	w.expect(w.do("POST", undo, ``, w.partner), 404, CodeNotFound)
	w.expect(w.do("POST", undo, ``, w.stranger), 403, CodeForbidden)
	w.expect(w.do("POST", undo, ``, w.readToken()), 403, CodeForbidden)
	w.expect(w.do("POST", undo, ``, w.token), 200, "")

	// Without a source of one's own there is nothing to organise.
	w.expect(w.do("PATCH", fmt.Sprintf("/api/v1/taxonomy/categories/%d", mine), `{"status":"rejected"}`, w.stranger), 403, CodeForbidden)

	// Consolidation covers the whole archive of the caller: not for a narrowed credential.
	narrow := w.issue(w.userID, "admin", []authz.Narrow{{SourceID: w.home, Prefix: "docs", Perms: []authz.Perm{authz.Browse, authz.Decide}}})
	w.expect(w.do("POST", "/api/v1/taxonomy/consolidate", ``, narrow), 403, CodeForbidden)
	w.expect(w.do("POST", "/api/v1/taxonomy/consolidate", ``, w.token), 422, CodeModeUnavailable)
}
