package httpapi

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/db"
)

func (w *world) classify(token string, folder, kind, theme string) resp {
	w.t.Helper()
	return w.do("POST", fmt.Sprintf("/api/v1/folders/%d/classification", w.folderID("home", folder)), fmt.Sprintf(`{"kind":%q,"theme":%q,"note":"by hand"}`, kind, theme), token)
}

func (w *world) effective(path string) (kind, theme, by string) {
	w.t.Helper()
	r := w.get(fmt.Sprintf("/api/v1/folders/%d/classification", w.folderID("home", path)))
	c, _ := r.body["current"].(map[string]any)
	if c == nil {
		return "", "", ""
	}
	by, _ = c["decided_by"].(string)
	return c["kind"].(string), c["theme"].(string), by
}

func (w *world) audits(query string) []map[string]any {
	w.t.Helper()
	r := w.get("/api/v1/audit?limit=1000&" + query)
	w.expect(r, 200, "")
	var out []map[string]any
	for _, e := range list(r.body["entries"]) {
		out = append(out, e.(map[string]any))
	}
	return out
}

func count(entries []map[string]any, action string) int {
	n := 0
	for _, e := range entries {
		if e["action"] == action {
			n++
		}
	}
	return n
}

// The owner decides a folder twice: both are in the history with his name, the latest wins, and nobody else can
// decide, see or undo anything on his folders.
func TestOnlyTheOwnerDecidesAndItIsAttributed(t *testing.T) {
	w := buildWorld(t, false)
	folder := "docs/2023"
	id := w.folderID("home", folder)

	w.expect(w.classify(w.token, folder, "thematic_block", "Vacances"), 201, "")
	w.expect(w.classify(w.token, folder, "thematic_block", "Voyages"), 201, "")
	if kind, theme, by := w.effective(folder); kind != "thematic_block" || theme != "Voyages" || by != "vincent" {
		t.Fatalf("effective: %s %s by %q", kind, theme, by)
	}
	det := w.get(fmt.Sprintf("/api/v1/folders/%d/classification", id))
	if len(list(det.body["history"])) != 2 {
		t.Errorf("history: %s", det.raw)
	}
	// There are no two people to disagree.
	if r := w.get("/api/v1/classification/conflicts"); r.body["total"] != float64(0) {
		t.Errorf("conflicts: %s", r.raw)
	}
	// The partner cannot decide on the owner's folder, nor read its classification.
	w.expect(w.classify(w.partner, folder, "thematic_block", "Autre"), 404, CodeFolderNotFound)
	w.expect(w.do("GET", fmt.Sprintf("/api/v1/folders/%d/classification", id), "", w.partner), 404, CodeFolderNotFound)
	if entries := w.audits(""); count(entries, "decision") != 2 {
		t.Errorf("audit: decision %d", count(entries, "decision"))
	}
}

// Undo appends; the previous verdict is effective again; nothing is rewritten. Only the author may undo.
func TestUndoRestoresThePreviousVerdictWithoutRewritingHistory(t *testing.T) {
	w := buildWorld(t, false)
	ctx := context.Background()
	folder := "docs/2024"
	w.decide(folder, "thematic_block", "Factures (model)", 0.7, "m1")
	w.expect(w.classify(w.token, folder, "thematic_block", "Factures"), 201, "")
	first := w.effectiveID(folder)
	w.expect(w.classify(w.token, folder, "project", "Dossier 2024"), 201, "")
	second := w.effectiveID(folder)

	w.expect(w.do("POST", fmt.Sprintf("/api/v1/decisions/%d/undo", first), "", w.token), 409, CodeConflict) // decided again since
	// Nobody else can see the decision, let alone undo it.
	w.expect(w.do("POST", fmt.Sprintf("/api/v1/decisions/%d/undo", second), "", w.stranger), 404, CodeNotFound)
	w.expect(w.do("POST", fmt.Sprintf("/api/v1/decisions/%d/undo", second), "", w.partner), 404, CodeNotFound)
	before := w.count(`SELECT count(*) FROM decisions`)
	w.expect(w.do("POST", fmt.Sprintf("/api/v1/decisions/%d/undo", second), "", w.token), 204, "")
	if kind, theme, by := w.effective(folder); theme != "Factures" || by != "vincent" || kind != "thematic_block" {
		t.Errorf("after the undo: %s %s by %q", kind, theme, by)
	}
	if after := w.count(`SELECT count(*) FROM decisions`); after != before {
		t.Errorf("history rewritten: %d rows, was %d", after, before)
	}
	w.expect(w.do("POST", fmt.Sprintf("/api/v1/decisions/%d/undo", second), "", w.token), 409, CodeConflict) // already undone
	// A model's decision is not undoable, and neither is one nobody can see.
	var llm int64
	if err := w.d.Pool.QueryRow(ctx, `SELECT id FROM decisions WHERE source = 'llm' LIMIT 1`).Scan(&llm); err != nil {
		t.Fatal(err)
	}
	w.expect(w.do("POST", fmt.Sprintf("/api/v1/decisions/%d/undo", llm), "", w.token), 409, CodeConflict)
	w.expect(w.do("POST", "/api/v1/decisions/999999/undo", "", w.token), 404, CodeNotFound)
	// Undoing the last human decision brings the model's back.
	w.expect(w.do("POST", fmt.Sprintf("/api/v1/decisions/%d/undo", first), "", w.token), 204, "")
	if kind, theme, by := w.effective(folder); theme != "Factures (model)" || by != "" || kind != "thematic_block" {
		t.Errorf("the model's verdict is not back: %s %s by %q", kind, theme, by)
	}
	if n := count(w.audits(""), "undo"); n != 2 {
		t.Errorf("%d undo rows", n)
	}
}

func (w *world) effectiveID(path string) int64 {
	w.t.Helper()
	r := w.get(fmt.Sprintf("/api/v1/folders/%d/classification", w.folderID("home", path)))
	return int64(r.body["current"].(map[string]any)["id"].(float64))
}

// A bulk action is undone node by node, leaving alone what was decided since.
func TestUndoingABatchRespectsLaterDecisions(t *testing.T) {
	w := buildWorld(t, false)
	ctx := context.Background()
	batch, err := w.d.NextBatchID(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"docs/2023", "docs/2024", "Photos"} {
		if _, _, err := w.d.InsertDecision(ctx, db.Decision{SourceID: w.home, NodeType: db.NodeFolder, Path: p, Kind: db.KindBlock, Theme: "Lot", Confidence: 1,
			Source: db.SrcHuman, DecidedBy: &w.userID, BatchID: &batch}); err != nil {
			t.Fatal(err)
		}
	}
	w.expect(w.classify(w.token, "docs/2024", "project", "Autre"), 201, "") // decided again since
	// Somebody else's batch id is no batch at all.
	w.expect(w.do("POST", fmt.Sprintf("/api/v1/decision-batches/%d/undo", batch), "", w.partner), 404, CodeNotFound)
	r := w.do("POST", fmt.Sprintf("/api/v1/decision-batches/%d/undo", batch), "", w.token)
	w.expect(r, 200, "")
	refused := list(r.body["refused"])
	if r.body["undone"] != float64(2) || len(refused) != 1 || refused[0].(map[string]any)["path"] != "docs/2024" {
		t.Errorf("batch undo: %s", r.raw)
	}
	if _, theme, _ := w.effective("docs/2024"); theme != "Autre" {
		t.Errorf("a later decision was overridden: %s", theme)
	}
	if k, _, _ := w.effective("docs/2023"); k != "" {
		t.Errorf("docs/2023 should have no decision left: %s", k)
	}
	w.expect(w.do("POST", "/api/v1/decision-batches/424242/undo", "", w.token), 404, CodeNotFound)
}

// Existing human decisions become the owner's when the attribution columns arrive.
func TestMigrationAttributesExistingHumanDecisionsToTheOwner(t *testing.T) {
	w := buildWorld(t, false)
	ctx := context.Background()
	// Take the schema back to before 00062 (past the migrations that came after it), write what the old code
	// wrote, and come forward.
	for {
		var n int
		if err := w.d.Pool.QueryRow(ctx, `SELECT count(*) FROM information_schema.tables WHERE table_schema = current_schema() AND table_name = 'decision_undos'`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
		if err := w.d.Down(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := w.d.Pool.Exec(ctx, `INSERT INTO decisions (source_id, node_type, path, kind, theme, confidence, source, note) VALUES ($1, 'folder', 'docs/2023', 'thematic_block', 'Vieux', 1, 'human', 'old')`, w.home); err != nil {
		t.Fatal(err)
	}
	if _, err := w.d.Pool.Exec(ctx, `INSERT INTO decisions (source_id, node_type, path, kind, theme, confidence, source, prompt_version, model, input_hash) VALUES ($1, 'folder', 'docs/2023', 'unknown', '', 0, 'llm', 'p', 'm', 'h')`, w.home); err != nil {
		t.Fatal(err)
	}
	if err := w.d.Up(ctx); err != nil {
		t.Fatal(err)
	}
	var by *int
	if err := w.d.Pool.QueryRow(ctx, `SELECT decided_by FROM decisions WHERE source = 'human'`).Scan(&by); err != nil || by == nil || *by != w.userID {
		t.Errorf("human decision attributed to %v (%v), want the owner %d", by, err, w.userID)
	}
	if err := w.d.Pool.QueryRow(ctx, `SELECT decided_by FROM decisions WHERE source = 'llm' AND path = 'docs/2023'`).Scan(&by); err != nil || by != nil {
		t.Errorf("a model decision has an author: %v", by)
	}
	if kind, theme, _ := w.effective("docs/2023"); kind != "thematic_block" || theme != "Vieux" {
		t.Errorf("the human decision is no longer effective: %s %s", kind, theme)
	}
	// The history is still append-only.
	if _, err := w.d.Pool.Exec(ctx, `UPDATE decisions SET note = 'x'`); err == nil || !strings.Contains(err.Error(), "append-only") {
		t.Errorf("decisions can be updated: %v", err)
	}
}

// Who may read the audit log, what is in it, and what is not.
func TestTheAuditLogIsReadByWhoMayAndHoldsNoSecret(t *testing.T) {
	w := buildWorld(t, false)
	ctx := context.Background()
	w.expect(w.classify(w.token, "docs/2023", "thematic_block", "Factures"), 201, "")
	w.expect(w.classify(w.token, "docs/2024", "thematic_block", "Dossier"), 201, "")
	w.expect(w.do("POST", "/api/v1/search", `{"q":"invoice","mode":"content"}`, w.token), 200, "")
	w.expect(w.do("POST", "/api/v1/search", `{"q":"mine","mode":"content"}`, w.partner), 200, "")
	w.expect(w.do("POST", "/api/v1/search", `{"q":"invoice"}`, w.token), 200, "") // a name search reads no content

	entries := w.audits("")
	if count(entries, "decision") != 2 || count(entries, "content_read") != 1 {
		t.Errorf("owner's view: decision %d, content_read %d: %v", count(entries, "decision"), count(entries, "content_read"), entries)
	}
	for _, e := range entries {
		if e["action"] == "source_removed" {
			continue // the fixture's removal of its second source, made by the command line
		}
		if e["action"] == "decision" && (e["source"] != "home" || e["path_prefix"] == nil) {
			t.Errorf("a decision row without its source and path: %v", e)
		}
		if e["actor"] == nil || e["via"] == nil || !strings.HasPrefix(e["via"].(string), "web_token:") {
			t.Errorf("who and how: %v", e)
		}
	}
	// What the partner does is the partner's: the owner's log never shows it.
	for _, e := range entries {
		if e["actor"] == "partner" {
			t.Errorf("the owner reads the partner's rows: %v", e)
		}
	}
	// Whoever owns no source reads nothing of the sources' log; everyone reads their own rows.
	w.expect(w.do("GET", "/api/v1/audit", "", w.stranger), 403, CodeForbidden)
	r := w.do("GET", "/api/v1/audit/mine", "", w.partner)
	w.expect(r, 200, "")
	for _, e := range list(r.body["entries"]) {
		if e.(map[string]any)["actor"] != "partner" {
			t.Errorf("the partner reads %v", e)
		}
	}
	if r.body["total"] != float64(1) {
		t.Errorf("the partner's own rows: %s", r.raw)
	}
	if r := w.do("GET", "/api/v1/audit/mine", "", w.stranger); r.body["total"] != float64(0) {
		t.Errorf("a stranger's own rows: %s", r.raw)
	}
	if got := w.audits("actor=vincent&action=decision"); len(got) != 2 {
		t.Errorf("filter: %v", got)
	}
	raw := w.get("/api/v1/audit?format=jsonl")
	if ct := raw.header.Get("Content-Type"); ct != "application/x-ndjson" || len(strings.Split(strings.TrimSpace(string(raw.raw)), "\n")) != len(entries) {
		t.Errorf("jsonl: %q %d lines for %d entries", ct, len(strings.Split(strings.TrimSpace(string(raw.raw)), "\n")), len(entries))
	}
	w.expect(w.get("/api/v1/audit?nope=1"), 400, CodeBadRequest)
	w.expect(w.get("/api/v1/audit?since=yesterday"), 422, CodeInvalidQuery)

	var all string
	if err := w.d.Pool.QueryRow(ctx, `SELECT coalesce(string_agg(row_to_json(a)::text, ' '), '') FROM audit_log a`).Scan(&all); err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{w.token, w.partner, "invoice", "Dossier", "Factures", "euros"} {
		if strings.Contains(all, secret) {
			t.Errorf("the audit log contains %q", secret[:min(len(secret), 12)])
		}
	}
	if !strings.Contains(all, hashOf("invoice")) {
		t.Error("the query is not there as a hash")
	}
}
