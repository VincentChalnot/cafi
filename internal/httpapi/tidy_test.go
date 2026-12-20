package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/duplicates"
)

// tidyEnv is the household of the API tests with two validated categories and two verdicts:
// docs/Impôts and docs/Factures EDF want to go to Documents/.
func tidyEnv(t *testing.T) *env {
	e := newEnv(t, nil)
	ctx := context.Background()
	for _, c := range []struct{ canonical, label string }{{"Impôts", "impots"}, {"Factures", "factures edf"}} {
		var id int
		if err := e.d.Pool.QueryRow(ctx, `INSERT INTO theme_categories (owner_id, canonical, status, validated_at) VALUES ($1, $2, 'validated', now()) RETURNING id`, e.userID, c.canonical).Scan(&id); err != nil {
			t.Fatal(err)
		}
		if _, err := e.d.Pool.Exec(ctx, `INSERT INTO theme_labels (owner_id, label, display, category_id) VALUES ($1, $2, $2, $3)`, e.userID, c.label, id); err != nil {
			t.Fatal(err)
		}
	}
	e.decide("docs/Impôts", db.KindBlock, "impots", 0.9, "h1")
	e.decide("docs/Factures EDF", db.KindBlock, "factures edf", 0.95, "h2")
	return e
}

func (e *env) createPlan() int {
	e.t.Helper()
	r := e.post("/api/v1/plans", `{"name": "Spring tidy", "scope": {"sources": ["home"]}}`)
	e.expect(r, 201, "")
	return int(r.body["plan"].(map[string]any)["id"].(float64))
}

func (e *env) validate(method, pattern, status string, r resp) {
	e.t.Helper()
	doc := loadOpenAPI(e.t)
	var v any
	_ = json.Unmarshal(r.raw, &v)
	if errs := doc.schemaErrors(doc.responseSchema(method, pattern, status), v, method+" "+pattern); len(errs) > 0 {
		e.t.Errorf("%s %s does not match the OpenAPI schema:\n  %s\n%s", method, pattern, strings.Join(errs, "\n  "), r.raw)
	}
}

func TestTidyPlanLifecycleOverHTTP(t *testing.T) {
	e := tidyEnv(t)
	if caps := list(e.get("/api/v1/session").body["server"].(map[string]any)["capabilities"]); !containsAny(caps, "tidy") || !containsAny(caps, "duplicates.decide") {
		t.Fatalf("capabilities: %v", caps)
	}
	r := e.post("/api/v1/plans", `{"name": "Spring tidy", "scope": {"sources": ["home"]}}`)
	e.expect(r, 201, "")
	e.validate("POST", "/api/v1/plans", "201", r)
	plan := r.body["plan"].(map[string]any)
	id := int(plan["id"].(float64))
	sum := plan["summary"].(map[string]any)
	if plan["name"] != "Spring tidy" || plan["status"] != "draft" || sum["operations"] != float64(2) || sum["blocked"] != float64(0) || sum["bytes_to_move"] != float64(210000) {
		t.Fatalf("plan: %s", r.raw)
	}
	if skipped, _ := sum["skipped"].(map[string]any); skipped["no_decision"] == nil {
		t.Fatalf("the summary says why folders were left alone: %s", r.raw)
	}
	base := fmt.Sprintf("/api/v1/plans/%d", id)

	r = e.get("/api/v1/plans")
	e.expect(r, 200, "")
	e.validate("GET", "/api/v1/plans", "200", r)
	if len(list(r.body["plans"])) != 1 {
		t.Fatalf("%s", r.raw)
	}
	r = e.get(base)
	e.expect(r, 200, "")
	e.validate("GET", "/api/v1/plans/{id}", "200", r)

	r = e.get(base + "/ops?state=proposed&order=-impact&limit=10")
	e.expect(r, 200, "")
	e.validate("GET", "/api/v1/plans/{id}/ops", "200", r)
	ops := list(r.body["operations"])
	if len(ops) != 2 || r.body["total"] != float64(2) {
		t.Fatalf("%s", r.raw)
	}
	first := ops[0].(map[string]any)
	if first["src_path"] != "docs/Impôts" || first["dst_path"] != "Documents/Impôts" || first["kind"] != "move_folder" || first["confidence"].(float64) < 0.89 {
		t.Fatalf("%v", first)
	}
	opURL := fmt.Sprintf("%s/ops/%d", base, int(first["id"].(float64)))
	r = e.get(opURL)
	e.expect(r, 200, "")
	e.validate("GET", "/api/v1/plans/{id}/ops/{op}", "200", r)
	if len(list(r.body["events"])) != 1 {
		t.Fatalf("%s", r.raw)
	}

	// Reading a token cannot change anything.
	rt := e.readToken()
	e.expect(e.do("PATCH", opURL, `{"state":"accepted"}`, rt), 403, CodeForbidden)
	e.expect(e.do("POST", "/api/v1/plans", `{"name":"x"}`, rt), 403, CodeForbidden)

	r = e.patch(opURL, `{"state": "accepted"}`)
	e.expect(r, 200, "")
	e.validate("PATCH", "/api/v1/plans/{id}/ops/{op}", "200", r)
	if r.body["state"] != "accepted" || r.body["state_by"] != "vincent" {
		t.Fatalf("%s", r.raw)
	}
	e.expect(e.patch(opURL, `{"dst_path": "a/../b"}`), 422, CodeInvalidQuery)
	e.expect(e.patch(opURL, `{"state": "applied"}`), 422, CodeInvalidQuery)
	e.expect(e.patch(opURL, `{"colour": "red"}`), 400, CodeBadRequest)
	e.expect(e.patch(fmt.Sprintf("%s/ops/99999", base), `{"state":"rejected"}`), 404, CodeNotFound)

	r = e.get(base + "/tree?side=target")
	e.expect(r, 200, "")
	e.validate("GET", "/api/v1/plans/{id}/tree", "200", r)
	if nodes := list(r.body["nodes"]); len(nodes) != 1 || nodes[0].(map[string]any)["name"] != "Documents" {
		t.Fatalf("%s", r.raw)
	}

	// Bulk and its undo.
	r = e.post(base+"/bulk", `{"action": "accept", "filter": {"path": "docs"}}`)
	e.expect(r, 200, "")
	e.validate("POST", "/api/v1/plans/{id}/bulk", "200", r)
	batch := int(r.body["batch_id"].(float64))
	if r.body["changed"] != float64(1) {
		t.Fatalf("%s", r.raw)
	}
	r = e.post(fmt.Sprintf("%s/bulk/%d/undo", base, batch), "")
	e.expect(r, 200, "")
	e.validate("POST", "/api/v1/plans/{id}/bulk/{batch}/undo", "200", r)
	if r.body["restored"] != float64(1) {
		t.Fatalf("%s", r.raw)
	}
	e.expect(e.post(base+"/bulk", `{"action": "burn"}`), 422, CodeInvalidQuery)
	e.expect(e.post(base+"/bulk", `{"action": "accept", "filter": {"side": "left"}}`), 422, CodeInvalidQuery)

	// Approve.
	e.expect(e.post(base+"/bulk", `{"action": "accept"}`), 200, "")
	r = e.post(base+"/approve", `{"scope": {"path": "", "side": "source"}, "note": "ok"}`)
	e.expect(r, 201, "")
	e.validate("POST", "/api/v1/plans/{id}/approve", "201", r)
	rev := r.body["revision"].(map[string]any)
	if rev["rev"] != float64(1) || len(rev["sha256"].(string)) != 64 || len(list(rev["ops"])) != 2 {
		t.Fatalf("%s", r.raw)
	}
	r = e.get(base + "/revisions")
	e.expect(r, 200, "")
	e.validate("GET", "/api/v1/plans/{id}/revisions", "200", r)
	r = e.get(base + "/revisions/1")
	e.expect(r, 200, "")
	e.validate("GET", "/api/v1/plans/{id}/revisions/{rev}", "200", r)
	md1 := e.get(base + "/revisions/1?format=md")
	md2 := e.get(base + "/revisions/1?format=md")
	if md1.status != 200 || string(md1.raw) != string(md2.raw) || !strings.Contains(string(md1.raw), "Move folder `home:docs/Impôts` → `home:Documents/Impôts`") || md1.header.Get("Content-Type") != "text/markdown; charset=utf-8" {
		t.Fatalf("%d %s", md1.status, md1.raw)
	}
	r = e.get(base + "/revisions/1/export")
	e.expect(r, 200, "")
	if !strings.Contains(r.header.Get("Content-Disposition"), "plan-") {
		t.Fatalf("%v", r.header)
	}
	e.expect(e.get(base+"/revisions/9"), 404, CodeNotFound)
	e.expect(e.get(base+"/revisions/1?format=pdf"), 422, CodeInvalidQuery)

	r = e.get(base + "/events")
	e.expect(r, 200, "")
	e.validate("GET", "/api/v1/plans/{id}/events", "200", r)
	if len(list(r.body["events"])) < 6 {
		t.Fatalf("%s", r.raw)
	}
	// Refresh and regenerate have nothing to do on a fresh plan.
	r = e.post(base+"/refresh", "")
	e.expect(r, 200, "")
	e.validate("POST", "/api/v1/plans/{id}/refresh", "200", r)
	r = e.post(base+"/regenerate", "")
	e.expect(r, 200, "")
	e.validate("POST", "/api/v1/plans/{id}/regenerate", "200", r)
	if r.body["added"] != float64(0) || r.body["unchanged"] != float64(2) {
		t.Fatalf("%s", r.raw)
	}
	r = e.do("PATCH", base, `{"status": "archived"}`, e.token)
	e.expect(r, 200, "")
	if r.body["status"] != "archived" {
		t.Fatalf("%s", r.raw)
	}
	e.expect(e.get("/api/v1/plans/999"), 404, CodeNotFound)
	e.expect(e.get(base+"/ops?colour=red"), 400, CodeBadRequest)
	e.expect(e.get(base+"/ops?conflict=maybe"), 422, CodeInvalidQuery)

	// The audit log knows who planned and approved.
	if n := e.count(`SELECT count(*) FROM audit_log WHERE action IN ('plan_create', 'plan_approve')`); n != 2 {
		t.Fatalf("%d audit rows", n)
	}
}

func containsAny(l []any, s string) bool {
	for _, x := range l {
		if x == s {
			return true
		}
	}
	return false
}

func TestAcceptingABlockedOperationIsAConflict(t *testing.T) {
	e := tidyEnv(t)
	// Documents/Factures exists already: the target of docs/Factures EDF is taken.
	if _, err := e.d.Pool.Exec(context.Background(), `UPDATE theme_categories SET canonical = 'Docs' WHERE canonical = 'Factures'`); err != nil {
		t.Fatal(err)
	}
	e.decide("docs/2024", db.KindBlock, "factures edf", 0.9, "h3")
	id := e.createPlan()
	r := e.get(fmt.Sprintf("/api/v1/plans/%d/ops?conflict=blocking", id))
	e.expect(r, 200, "")
	ops := list(r.body["operations"])
	if len(ops) != 2 {
		t.Fatalf("two folders want the same target: %s", r.raw)
	}
	op := ops[0].(map[string]any)
	cs := list(op["conflicts"])
	if len(cs) != 1 || cs[0].(map[string]any)["code"] != "dst_taken_by_op" || cs[0].(map[string]any)["detail"].(map[string]any)["suggest"] != "suffix" {
		t.Fatalf("%v", op["conflicts"])
	}
	url := fmt.Sprintf("/api/v1/plans/%d/ops/%d", id, int(op["id"].(float64)))
	r = e.patch(url, `{"state": "accepted"}`)
	e.expect(r, 409, CodeConflict)
	if d := r.body["error"].(map[string]any)["details"].(map[string]any); d["reason"] != "blocked" || d["operation"] == nil {
		t.Fatalf("%s", r.raw)
	}
	e.expect(e.patch(url, `{"collision": "suffix", "state": "accepted"}`), 200, "")
}

func TestDuplicateClusterDecisionOverHTTP(t *testing.T) {
	e := tidyEnv(t)
	if _, err := duplicates.BuildClusters(context.Background(), e.d.Pool, duplicates.BuildOptions{}); err != nil {
		t.Fatal(err)
	}
	cl := e.get("/api/v1/duplicates/clusters?kind=exact")
	e.expect(cl, 200, "")
	cid := int(list(cl.body["clusters"])[0].(map[string]any)["id"].(float64))
	url := fmt.Sprintf("/api/v1/duplicates/clusters/%d/decision", cid)

	e.expect(e.do("POST", url, `{"action":"keep"}`, e.readToken()), 403, CodeForbidden)
	e.expect(e.post(url, `{"action":"dance"}`), 422, CodeInvalidQuery)
	e.expect(e.post("/api/v1/duplicates/clusters/99999/decision", `{"action":"keep"}`), 404, CodeNotFound)
	r := e.post(url, `{"action":"keep"}`)
	e.expect(r, 200, "")
	e.validate("POST", "/api/v1/duplicates/clusters/{id}/decision", "200", r)
	// blobA lives in home and in nas: one path goes, one stays.
	if r.body["operations_created"] != float64(1) || r.body["kind"] != "exact" {
		t.Fatalf("%s", r.raw)
	}
	planID := int(r.body["plan_id"].(float64))
	reviewID := r.body["review_id"]
	r = e.get(fmt.Sprintf("/api/v1/plans/%d/ops?kind=delete_copy", planID))
	e.expect(r, 200, "")
	op := list(r.body["operations"])[0].(map[string]any)
	if op["state"] != "accepted" || op["dst_path"] != nil || op["node_type"] != "file" {
		t.Fatalf("%v", op)
	}
	// The list says what was decided and filters on it.
	un := e.get("/api/v1/duplicates/clusters?kind=exact&state=unresolved")
	dec := e.get("/api/v1/duplicates/clusters?kind=exact&state=decided")
	e.expect(un, 200, "")
	e.expect(dec, 200, "")
	e.validate("GET", "/api/v1/duplicates/clusters", "200", dec)
	// The environment has two exact clusters; only the first was decided.
	if un.body["total"] != float64(1) || dec.body["total"] != float64(1) || list(un.body["clusters"])[0].(map[string]any)["decision"] != nil ||
		list(un.body["clusters"])[0].(map[string]any)["id"] == list(dec.body["clusters"])[0].(map[string]any)["id"] {
		t.Fatalf("state filter: unresolved %s, decided %s", un.raw, dec.raw)
	}
	d := list(dec.body["clusters"])[0].(map[string]any)["decision"].(map[string]any)
	if d["action"] != "keep" || d["review_id"] != reviewID || d["plan_id"] != float64(planID) || d["decided_at"] == nil {
		t.Fatalf("decision on the row: %v", d)
	}
	e.expect(e.get("/api/v1/duplicates/clusters?state=resolved"), 422, CodeInvalidQuery)
	one := e.get(fmt.Sprintf("/api/v1/duplicates/clusters/%d", cid))
	e.expect(one, 200, "")
	e.validate("GET", "/api/v1/duplicates/clusters/{id}", "200", one)
	if one.body["decision"] == nil {
		t.Fatalf("decision on the cluster: %s", one.raw)
	}
	rv := e.get(fmt.Sprintf("/api/v1/duplicates/reviews?cluster_id=%d", cid))
	e.expect(rv, 200, "")
	e.validate("GET", "/api/v1/duplicates/reviews", "200", rv)
	if reviews := list(rv.body["reviews"]); len(reviews) != 1 || reviews[0].(map[string]any)["action"] != "keep" {
		t.Fatalf("%s", rv.raw)
	}
}
