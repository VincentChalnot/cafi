package httpapi

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
)

func TestProjectCatalogueOverHTTP(t *testing.T) {
	e := newEnv(t, nil)
	ctx := context.Background()
	ago := func(days int) string { return e.clock.AddDate(0, 0, -days).UTC().Format(time.RFC3339) }
	addFiles(t, e.d, e.home, []file{
		{"mono/.git", "HEAD", "j1", "text/plain", 10, ts(ago(600))},
		{"scripts", "Makefile", "j4", "text/plain", 5, ts(ago(1500))},
		{"video/Corse", "Corse.prproj", "j5", "application/gzip", 1000, ts(ago(900))},
		{"video/Corse/Footage", "a.mp4", "j6", "video/mp4", 9000, ts(ago(899))},
		{"docs/Impôts", "a.pdf", "j7", "application/pdf", 100, ts(ago(30))},
	})
	if _, err := e.d.RebuildFolders(ctx, e.home); err != nil {
		t.Fatal(err)
	}
	e.decide("video/Corse", db.KindProject, "", 0.9, "p1")
	e.decide("mono", db.KindProject, "", 0.9, "p2")
	id := func(path string) int { return int(e.folder("home", path)["id"].(float64)) }
	state := func(path string) string {
		var s string
		if err := e.d.Pool.QueryRow(ctx, `SELECT state FROM current_project_states WHERE path = $1`, path).Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	put := func(path, body string) resp {
		return e.do("PUT", fmt.Sprintf("/api/v1/projects/%d/state", id(path)), body, e.token)
	}
	archiveOps := func(planID float64) []any {
		r := e.get(fmt.Sprintf("/api/v1/plans/%d/ops?kind=archive_project&limit=50", int(planID)))
		e.expect(r, 200, "")
		var open []any
		for _, o := range list(r.body["operations"]) {
			if o.(map[string]any)["state"] != "rejected" {
				open = append(open, o)
			}
		}
		return open
	}

	// Nobody said anything yet: the catalogue says how long each project has been idle, and suggests.
	r := e.get("/api/v1/projects?order=review")
	e.expect(r, 200, "")
	e.validate("GET", "/api/v1/projects", "200", r)
	if names(r.body["projects"], "path") != "scripts|mono|video/Corse" && names(r.body["projects"], "path") != "scripts|video/Corse|mono" {
		t.Fatalf("flagged projects come first, then the idlest: %s", names(r.body["projects"], "path"))
	}
	for _, p := range list(r.body["projects"]) {
		c := p.(map[string]any)["catalogue"].(map[string]any)
		if c["state"] != nil || c["suggest_archive"] != true || c["idle_months"].(float64) < 18 || c["no_manifest"] != false {
			t.Fatalf("%v", p)
		}
	}

	// A plan that covers video/ only.
	pr := e.post("/api/v1/plans", `{"name": "Video", "scope": {"sources": ["home"], "path_prefix": "video"}}`)
	e.expect(pr, 201, "")
	covering := pr.body["plan"].(map[string]any)["id"].(float64)

	// Marking it archived proposes the operation in that plan, with no idle requirement of its own.
	r = put("video/Corse", `{"state": "archived", "note": "client delivered"}`)
	e.expect(r, 200, "")
	e.validate("PUT", "/api/v1/projects/{id}/state", "200", r)
	a := r.body["archive"].(map[string]any)
	if a["action"] != "proposed" || a["plan_id"] != covering || r.body["state_by"] != "vincent" {
		t.Fatalf("%s", r.raw)
	}
	ops := archiveOps(covering)
	if len(ops) != 1 || ops[0].(map[string]any)["src_path"] != "video/Corse" || ops[0].(map[string]any)["state"] != "proposed" {
		t.Fatalf("%v", ops)
	}
	if dst := ops[0].(map[string]any)["dst_path"].(string); dst != fmt.Sprintf("Archives/Projets/%d/Corse", e.clock.AddDate(0, 0, -899).Year()) {
		t.Fatalf("%s", dst)
	}
	// Saying it twice makes one operation.
	r = put("video/Corse", `{"state": "archived", "note": "client delivered"}`)
	e.expect(r, 200, "")
	if r.body["archive"].(map[string]any)["action"] != "existing" || len(archiveOps(covering)) != 1 {
		t.Fatalf("%s", r.raw)
	}

	// A project that no plan covers goes to the person's "Archive" plan.
	r = put("mono", `{"state": "archived"}`)
	e.expect(r, 200, "")
	manual := r.body["archive"].(map[string]any)
	if manual["action"] != "proposed" || manual["plan_id"] == covering {
		t.Fatalf("%s", r.raw)
	}
	if plans := e.get("/api/v1/plans"); names(plans.body["plans"], "name") != "Archive|Video" {
		t.Fatalf("%s", plans.raw)
	}

	// Filters.
	for url, want := range map[string]string{
		"/api/v1/projects?state=archived":               "mono|video/Corse",
		"/api/v1/projects?state=none":                   "scripts",
		"/api/v1/projects?state=none&idle_for=18m":      "scripts",
		"/api/v1/projects?idle_for=3y":                  "scripts",
		"/api/v1/projects?state=active":                 "",
		"/api/v1/projects?order=idle&state=archived":    "video/Corse|mono",
		"/api/v1/projects?state=archived&order=-mtime":  "mono|video/Corse",
		"/api/v1/projects?state=archived&idle_for=100y": "",
	} {
		r := e.get(url)
		e.expect(r, 200, "")
		if got := names(r.body["projects"], "path"); got != want {
			t.Errorf("%s: %q, want %q", url, got, want)
		}
	}
	e.expect(e.get("/api/v1/projects?idle_for=soon"), 422, CodeInvalidQuery)
	e.expect(e.get("/api/v1/projects?state=lost"), 422, CodeInvalidQuery)
	arch := list(e.get("/api/v1/projects?state=archived&order=idle").body["projects"])[0].(map[string]any)["catalogue"].(map[string]any)
	if arch["state"] != "archived" || arch["note"] != "client delivered" || arch["suggest_archive"] != false || arch["state_by"] != "vincent" {
		t.Fatalf("%v", arch)
	}

	// Changing its mind withdraws the operation that was not approved; the history keeps both statements.
	r = put("video/Corse", `{"state": "active"}`)
	e.expect(r, 200, "")
	if w := r.body["archive"].(map[string]any); w["action"] != "withdrawn" || len(archiveOps(covering)) != 0 {
		t.Fatalf("%s", r.raw)
	}
	var n int
	if err := e.d.Pool.QueryRow(ctx, `SELECT count(*) FROM project_states WHERE path = 'video/Corse'`).Scan(&n); err != nil || n != 3 {
		t.Fatalf("%d %v", n, err)
	}
	if got := state("video/Corse"); got != "active" {
		t.Fatal(got)
	}
	// And archiving it again proposes it again.
	r = put("video/Corse", `{"state": "archived"}`)
	e.expect(r, 200, "")
	if r.body["archive"].(map[string]any)["action"] != "proposed" || len(archiveOps(covering)) != 1 {
		t.Fatalf("%s", r.raw)
	}

	// Refusals.
	e.expect(put("docs/Impôts", `{"state": "archived"}`), 422, CodeInvalidQuery) // not a project
	e.expect(put("mono", `{"state": "lost"}`), 422, CodeInvalidQuery)
	e.expect(put("mono", `{"state": "unsure", "note": "`+fmt.Sprintf("%0501d", 0)+`"}`), 422, CodeInvalidQuery)
	e.expect(put("mono", `{"state": "unsure", "colour": "red"}`), 400, CodeBadRequest)
	e.expect(e.do("PUT", fmt.Sprintf("/api/v1/projects/%d/state", id("mono")), `{"state":"unsure"}`, e.readToken()), 403, CodeForbidden)
	e.expect(e.do("PUT", "/api/v1/projects/99999/state", `{"state":"unsure"}`, e.token), 404, CodeFolderNotFound)

	// The success measure.
	st := e.get("/api/v1/triage/stats")
	e.expect(st, 200, "")
	e.validate("GET", "/api/v1/triage/stats", "200", st)
	pj := st.body["projects"].(map[string]any)
	if pj["total"] != float64(3) || pj["settled"] != float64(2) || pj["archived_bytes"].(float64) < 1000 {
		t.Fatalf("%v", pj)
	}
}
