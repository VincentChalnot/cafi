package httpapi

import (
	"fmt"
	"net/url"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/db"
)

func (e *env) triageItem(path string) map[string]any {
	e.t.Helper()
	r := e.get("/api/v1/triage/queue?limit=200")
	e.expect(r, 200, "")
	for _, x := range list(r.body["items"]) {
		if x.(map[string]any)["path"] == path {
			return x.(map[string]any)
		}
	}
	return nil
}

func TestTriageOverHTTP(t *testing.T) {
	e := newEnv(t, nil)
	e.decide("docs/Impôts", db.KindBlock, "Impôts", 0.9, "h1")
	e.decide("docs/2024", db.KindBlock, "Factures", 0.4, "h2")
	e.decide("docs/2023", db.KindBlock, "Factures", 0.5, "h3")
	if caps := list(e.get("/api/v1/session").body["server"].(map[string]any)["capabilities"]); !containsAny(caps, "triage") {
		t.Fatalf("capabilities: %v", caps)
	}

	r := e.get("/api/v1/triage/queue?limit=3")
	e.expect(r, 200, "")
	e.validate("GET", "/api/v1/triage/queue", "200", r)
	items := list(r.body["items"])
	if len(items) != 3 || r.body["next_cursor"] == "" || r.body["total"].(float64) < 5 {
		t.Fatalf("%s", r.raw)
	}
	prev := items[0].(map[string]any)["impact"].(float64)
	for _, x := range items[1:] {
		imp := x.(map[string]any)["impact"].(float64)
		if imp > prev {
			t.Errorf("not ordered by impact: %s", r.raw)
		}
		prev = imp
	}
	next := e.get("/api/v1/triage/queue?limit=3&cursor=" + url.QueryEscape(r.body["next_cursor"].(string)))
	e.expect(next, 200, "")
	for _, a := range items {
		for _, b := range list(next.body["items"]) {
			if a.(map[string]any)["path"] == b.(map[string]any)["path"] {
				t.Errorf("shown twice: %v", a)
			}
		}
	}
	e.expect(e.get("/api/v1/triage/queue?cursor=garbage"), 422, CodeInvalidQuery)
	e.expect(e.get("/api/v1/triage/queue?colour=red"), 400, CodeBadRequest)
	e.expect(e.get("/api/v1/triage/queue?who=nobody"), 422, CodeInvalidQuery)
	e.expect(e.get("/api/v1/triage/queue?source=nowhere"), 422, CodeInvalidQuery)

	id := int(e.triageItem("docs/2024")["folder_id"].(float64))
	card := e.get(fmt.Sprintf("/api/v1/triage/cards/%d", id))
	e.expect(card, 200, "")
	e.validate("GET", "/api/v1/triage/cards/{id}", "200", card)
	if card.body["path"] != "docs/2024" || card.body["verdict"].(map[string]any)["theme"] != "Factures" || len(list(card.body["samples"])) == 0 {
		t.Fatalf("%s", card.raw)
	}
	sim := e.get(fmt.Sprintf("/api/v1/triage/cards/%d/similar", id))
	e.expect(sim, 200, "")
	e.validate("GET", "/api/v1/triage/cards/{id}/similar", "200", sim)
	// docs/2023 has the same theme and a name pattern: a similar sibling.
	if s := list(sim.body["similar"]); len(s) != 1 || s[0].(map[string]any)["path"] != "docs/2023" {
		t.Fatalf("%s", sim.raw)
	}
	e.expect(e.get("/api/v1/triage/cards/99999"), 404, CodeFolderNotFound)

	// Decisions: read-only tokens cannot, bad batches are refused whole.
	rt := e.readToken()
	e.expect(e.do("POST", "/api/v1/triage/decisions", `{"actions":[{"folder_id":1,"action":"accept"}]}`, rt), 403, CodeForbidden)
	e.expect(e.post("/api/v1/triage/decisions", `{"actions":[]}`), 422, CodeInvalidQuery)
	e.expect(e.post("/api/v1/triage/decisions", fmt.Sprintf(`{"actions":[{"folder_id":%d,"action":"correct","kind":"unknown"}]}`, id)), 422, CodeInvalidQuery)
	e.expect(e.post("/api/v1/triage/decisions", `{"actions":[{"folder_id":99999,"action":"accept"}]}`), 404, CodeFolderNotFound)
	e.expect(e.post("/api/v1/triage/decisions", `{"actions":[{"folder_id":1,"action":"accept","colour":1}]}`), 400, CodeBadRequest)

	other := int(e.triageItem("docs/2023")["folder_id"].(float64))
	reviewed := card.body["verdict"].(map[string]any)["decision_id"].(float64)
	body := fmt.Sprintf(`{"actions":[{"folder_id":%d,"action":"correct","theme":"Comptabilité","expected_decision_id":%.0f}],"apply_to_similar_of":%d,"apply_to":[%d]}`, id, reviewed, id, other)
	r = e.post("/api/v1/triage/decisions", body)
	e.expect(r, 200, "")
	e.validate("POST", "/api/v1/triage/decisions", "200", r)
	batch := int(r.body["batch_id"].(float64))
	if len(list(r.body["decisions"])) != 2 {
		t.Fatalf("%s", r.raw)
	}
	if e.triageItem("docs/2024") != nil || e.triageItem("docs/2023") != nil {
		t.Error("decided cards are still in the queue")
	}
	// The decision is the person's: the folder says so.
	f := e.get(fmt.Sprintf("/api/v1/folders/%d/classification", id))
	e.expect(f, 200, "")
	if d := f.body["current"].(map[string]any); d["source"] != "human" || d["theme"] != "Comptabilité" || d["decided_by"] != "vincent" || d["batch_id"] != float64(batch) {
		t.Fatalf("%s", f.raw)
	}
	e.expect(e.post("/api/v1/triage/decisions", fmt.Sprintf(`{"actions":[{"folder_id":%d,"action":"accept"}]}`, id)), 422, CodeInvalidQuery)
	e.expect(e.post("/api/v1/triage/decisions", fmt.Sprintf(`{"actions":[{"folder_id":%d,"action":"accept","expected_decision_id":%.0f}]}`, id, reviewed)), 409, CodeStaleCard)

	r = e.post(fmt.Sprintf("/api/v1/triage/batches/%d/undo", batch), "")
	e.expect(r, 200, "")
	if r.body["undone"] != float64(2) {
		t.Fatalf("%s", r.raw)
	}
	if e.triageItem("docs/2024") == nil {
		t.Error("an undone card is back")
	}
	e.expect(e.post("/api/v1/triage/batches/9999/undo", ""), 404, CodeNotFound)

	// Skips.
	e.expect(e.post("/api/v1/triage/skips", fmt.Sprintf(`{"folder_id":%d}`, id)), 200, "")
	if it := e.triageItem("docs/2024"); it["skipped"] != true {
		t.Errorf("%v", it)
	}
	e.expect(e.do("DELETE", fmt.Sprintf("/api/v1/triage/skips/%d", id), "", e.token), 200, "")
	if it := e.triageItem("docs/2024"); it["skipped"] != false {
		t.Errorf("%v", it)
	}
	e.expect(e.post("/api/v1/triage/skips", `{"folder_id":99999}`), 404, CodeFolderNotFound)

	// Stats.
	r = e.get("/api/v1/triage/stats")
	e.expect(r, 200, "")
	e.validate("GET", "/api/v1/triage/stats", "200", r)
	users := list(r.body["users"])
	if len(users) != 1 || users[0].(map[string]any)["decisions"] != float64(2) || users[0].(map[string]any)["undo_rate"] != float64(1) {
		t.Fatalf("%s", r.raw)
	}
	e.expect(e.get("/api/v1/triage/stats?since=yesterday"), 422, CodeInvalidQuery)
	if n := e.count(`SELECT count(*) FROM audit_log WHERE action = 'triage_decisions'`); n != 1 {
		t.Errorf("%d audit rows", n)
	}
	if strings.Contains(string(e.get("/api/v1/audit").raw), "Comptabilité") {
		t.Error("a theme in the audit log")
	}
}
