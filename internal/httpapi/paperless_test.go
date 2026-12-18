package httpapi

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
)

func TestPaperlessCandidatesAndDecisionsOverHTTP(t *testing.T) {
	e := newEnv(t, nil)
	ctx := context.Background()
	mt := ts(e.clock.AddDate(0, -3, 0).UTC().Format(time.RFC3339))
	addFiles(t, e.d, e.home, []file{
		{"docs/Impôts", "2023.pdf", "p1", "application/pdf", 1000, mt},
		{"docs/Impôts", "2022.pdf", "p2", "application/pdf", 2000, mt - 86400},
		{"docs/Impôts", "scan_avis.jpg", "p3", "image/jpeg", 300, mt},
		{"docs/Impôts", "notes.txt", "p4", "text/plain", 20, mt},
		{"docs/Impôts/copies", "2023 (copie).pdf", "p1", "application/pdf", 1000, mt + 100},
		{"docs/Factures", "edf.pdf", "f1", "application/pdf", 500, mt},
		{"Projets/app/.git", "HEAD", "g1", "text/plain", 10, mt},
		{"Projets/app/Impôts", "spec.pdf", "p5", "application/pdf", 700, mt},
		{"Photos/Impôts", "scan.jpg", "p6", "image/jpeg", 400, mt},
	})
	if _, err := e.d.RebuildFolders(ctx, e.home); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ canonical, label string }{{"Impôts", "impots"}, {"Factures", "factures"}} {
		var id int
		if err := e.d.Pool.QueryRow(ctx, `INSERT INTO theme_categories (canonical, status, validated_at) VALUES ($1, 'validated', now()) RETURNING id`, c.canonical).Scan(&id); err != nil {
			t.Fatal(err)
		}
		if _, err := e.d.Pool.Exec(ctx, `INSERT INTO theme_labels (label, display, category_id) VALUES ($1, $1, $2)`, c.label, id); err != nil {
			t.Fatal(err)
		}
	}
	e.decide("docs/Impôts", db.KindBlock, "impots", 0.9, "d1")
	e.decide("docs/Factures", db.KindBlock, "factures", 0.9, "d2")
	e.decide("Projets/app/Impôts", db.KindBlock, "impots", 0.9, "d3")
	e.decide("Photos/Impôts", db.KindBlock, "impots", 0.9, "d4")
	if _, err := e.d.Pool.Exec(ctx, `INSERT INTO blob_content (blob_id, processor_code, block_index, content, char_count)
		SELECT id, 'pdf', 0, 'Avis d''imposition 2023 ' || repeat('x', 600), 640 FROM blobs WHERE blake3 = 'p1'`); err != nil {
		t.Fatal(err)
	}
	if caps := list(e.get("/api/v1/session").body["server"].(map[string]any)["capabilities"]); !containsAny(caps, "paperless") {
		t.Fatalf("capabilities: %v", caps)
	}

	// Nothing is flagged yet: no candidate.
	r := e.get("/api/v1/paperless/candidates")
	e.expect(r, 200, "")
	e.validate("GET", "/api/v1/paperless/candidates", "200", r)
	if r.body["total"] != float64(0) || len(list(r.body["items"])) != 0 {
		t.Fatalf("%s", r.raw)
	}
	// Flagging a category in the taxonomy screen makes its documents candidates.
	var catID int
	if err := e.d.Pool.QueryRow(ctx, `SELECT id FROM theme_categories WHERE canonical = 'Impôts'`).Scan(&catID); err != nil {
		t.Fatal(err)
	}
	e.expect(e.patch(fmt.Sprintf("/api/v1/taxonomy/categories/%d", catID), `{"paperless": true}`), 204, "")
	tx := e.get("/api/v1/taxonomy")
	e.validate("GET", "/api/v1/taxonomy", "200", tx)
	for _, c := range list(tx.body["categories"]) {
		if c.(map[string]any)["canonical"] == "Impôts" && c.(map[string]any)["paperless"] != true {
			t.Fatalf("%s", tx.raw)
		}
	}

	r = e.get("/api/v1/paperless/candidates")
	e.expect(r, 200, "")
	e.validate("GET", "/api/v1/paperless/candidates", "200", r)
	// One per content, in path order; no text file, no other category, nothing in a project, nothing under Photos.
	if names(r.body["items"], "path") != "docs/Impôts/2022.pdf|docs/Impôts/2023.pdf|docs/Impôts/avis-imposition-2022.pdf|docs/Impôts/scan_avis.jpg" || r.body["total"] != float64(4) {
		t.Fatalf("%s", r.raw)
	}
	byName := map[string]map[string]any{}
	for _, it := range list(r.body["items"]) {
		byName[it.(map[string]any)["filename"].(string)] = it.(map[string]any)
	}
	c23 := byName["2023.pdf"]
	if c23["copies"] != float64(2) || c23["category"] != "Impôts" || c23["suggested_title"] != "2023" || !strings.HasPrefix(c23["excerpt"].(string), "Avis d'imposition 2023") ||
		len(c23["excerpt"].(string)) != 400 || c23["preview_url"] != nil || len(list(c23["suggested_tags"])) != 1 {
		t.Fatalf("%v", c23)
	}
	if byName["scan_avis.jpg"]["suggested_title"] != "scan avis" {
		t.Fatalf("%v", byName["scan_avis.jpg"])
	}
	// Pages.
	p1 := e.get("/api/v1/paperless/candidates?limit=2")
	e.expect(p1, 200, "")
	if len(list(p1.body["items"])) != 2 || p1.body["next_cursor"] == "" {
		t.Fatalf("%s", p1.raw)
	}
	p2 := e.get("/api/v1/paperless/candidates?limit=2&cursor=" + url.QueryEscape(p1.body["next_cursor"].(string)))
	e.expect(p2, 200, "")
	if names(p2.body["items"], "path") != "docs/Impôts/avis-imposition-2022.pdf|docs/Impôts/scan_avis.jpg" || p2.body["next_cursor"] != "" {
		t.Fatalf("%s", p2.raw)
	}
	e.expect(e.get("/api/v1/paperless/candidates?cursor=garbage"), 422, CodeInvalidQuery)
	e.expect(e.get("/api/v1/paperless/candidates?path=nothing"), 200, "")
	if n := e.get("/api/v1/paperless/candidates?path=docs/Factures").body["total"]; n != float64(0) {
		t.Fatalf("%v", n)
	}

	// Send one: an accepted operation in the "Paperless" plan, and the document is no longer a candidate.
	r = e.post("/api/v1/paperless/decisions", `{"action": "send", "blake3s": ["p1"]}`)
	e.expect(r, 200, "")
	e.validate("POST", "/api/v1/paperless/decisions", "200", r)
	if r.body["decided"] != float64(1) || r.body["operations_created"] != float64(1) {
		t.Fatalf("%s", r.raw)
	}
	plan := int(r.body["plan_id"].(float64))
	ops := list(e.get(fmt.Sprintf("/api/v1/plans/%d/ops?kind=copy_to_paperless", plan)).body["operations"])
	if len(ops) != 1 {
		t.Fatalf("%v", ops)
	}
	op := ops[0].(map[string]any)
	if op["kind"] != "copy_to_paperless" || op["state"] != "accepted" || op["src_path"] != "docs/Impôts/2023.pdf" || op["blake3"] != "p1" {
		t.Fatalf("%v", op)
	}
	if pl := e.get(fmt.Sprintf("/api/v1/plans/%d", plan)).body; pl["name"] != "Paperless" {
		t.Fatalf("%v", pl)
	}
	// Saying it again changes nothing.
	r = e.post("/api/v1/paperless/decisions", `{"action": "send", "blake3s": ["p1", "p1"]}`)
	e.expect(r, 200, "")
	if r.body["decided"] != float64(0) || r.body["skipped"].(map[string]any)["already_send"] != float64(1) {
		t.Fatalf("%s", r.raw)
	}
	if n := len(list(e.get(fmt.Sprintf("/api/v1/plans/%d/ops?kind=copy_to_paperless", plan)).body["operations"])); n != 1 {
		t.Fatalf("%d operations", n)
	}
	if e.get("/api/v1/paperless/candidates").body["total"] != float64(3) {
		t.Fatal("the sent document is still a candidate")
	}

	// Not an administrative document: remembered, and no operation.
	r = e.post("/api/v1/paperless/decisions", `{"action": "not_admin", "blake3s": ["p2"]}`)
	e.expect(r, 200, "")
	if r.body["decided"] != float64(1) || r.body["operations_created"] != float64(0) {
		t.Fatalf("%s", r.raw)
	}
	c := e.get("/api/v1/paperless/candidates")
	if c.body["total"] != float64(2) || c.body["settled"].(map[string]any)["sent"] != float64(1) || c.body["settled"].(map[string]any)["not_admin"] != float64(1) || c.body["settled"].(map[string]any)["share"] != 0.5 {
		t.Fatalf("%s", c.raw)
	}
	// Changing one's mind about a sent document withdraws the operation; the latest word wins.
	e.expect(e.post("/api/v1/paperless/decisions", `{"action": "not_admin", "blake3s": ["p1"]}`), 200, "")
	for _, o := range list(e.get(fmt.Sprintf("/api/v1/plans/%d/ops?kind=copy_to_paperless", plan)).body["operations"]) {
		if o.(map[string]any)["state"] != "rejected" {
			t.Fatalf("%v", o)
		}
	}
	r = e.post("/api/v1/paperless/decisions", `{"action": "send", "blake3s": ["p1"]}`)
	e.expect(r, 200, "")
	if r.body["operations_created"] != float64(1) {
		t.Fatalf("a document sent again gets a new operation: %s", r.raw)
	}

	// A whole folder, with the count the person confirmed.
	folder := int(e.folder("home", "docs/Impôts")["id"].(float64))
	e.expect(e.post("/api/v1/paperless/decisions", fmt.Sprintf(`{"action": "send", "folder_id": %d}`, folder)), 422, CodeInvalidQuery)
	e.expect(e.post("/api/v1/paperless/decisions", fmt.Sprintf(`{"action": "send", "folder_id": %d, "expected": 7}`, folder)), 409, CodeConflict)
	r = e.post("/api/v1/paperless/decisions", fmt.Sprintf(`{"action": "send", "folder_id": %d, "expected": 2}`, folder))
	e.expect(r, 200, "")
	if r.body["operations_created"] != float64(2) {
		t.Fatalf("%s", r.raw)
	}
	if e.get("/api/v1/paperless/candidates").body["total"] != float64(0) {
		t.Fatal("candidates left")
	}

	// Any file a person adds; never a protected subtree, never a type Paperless does not take.
	r = e.post("/api/v1/paperless/decisions", `{"action": "send", "blake3s": ["f1", "p6", "p4", "unknown"]}`)
	e.expect(r, 200, "")
	sk := r.body["skipped"].(map[string]any)
	if r.body["operations_created"] != float64(1) || sk["protected"] != float64(1) || sk["not_found"] != float64(2) {
		t.Fatalf("%s", r.raw)
	}

	// Refusals.
	e.expect(e.post("/api/v1/paperless/decisions", `{"action": "burn", "blake3s": ["p1"]}`), 422, CodeInvalidQuery)
	e.expect(e.post("/api/v1/paperless/decisions", `{"action": "send"}`), 422, CodeInvalidQuery)
	e.expect(e.post("/api/v1/paperless/decisions", `{"action": "send", "blake3s": ["p1"], "folder_id": 1}`), 422, CodeInvalidQuery)
	e.expect(e.post("/api/v1/paperless/decisions", `{"action": "send", "folder_id": 99999, "expected": 0}`), 404, CodeNotFound)
	e.expect(e.post("/api/v1/paperless/decisions", `{"action": "send", "blake3s": ["`+strings.Repeat("a", 3)+`"], "colour": "red"}`), 400, CodeBadRequest)
	e.expect(e.do("POST", "/api/v1/paperless/decisions", `{"action": "send", "blake3s": ["p1"]}`, e.readToken()), 403, CodeForbidden)
	var n int
	if err := e.d.Pool.QueryRow(ctx, `SELECT count(*) FROM paperless_decisions`).Scan(&n); err != nil || n != 7 {
		t.Fatalf("history: %d %v", n, err)
	}
}
