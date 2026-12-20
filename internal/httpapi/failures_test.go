package httpapi

import (
	"context"
	"net/url"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/authz"
)

// failedRow records a failed row of the extraction queue (stage extraction) or of the embedding queue.
func (e *env) failedRow(table, blake3, updated, message string, attempts int) {
	e.t.Helper()
	q := `INSERT INTO index_queue (blob_id, status, attempts, last_error, updated_at) SELECT id, 'failed', $2, $3, $4::timestamptz FROM blobs WHERE blake3 = $1`
	if table == "embed_queue" {
		q = `INSERT INTO embed_queue (blob_id, model_id, status, attempts, last_error, updated_at) SELECT id, (SELECT id FROM embedding_models WHERE active), 'failed', $2, $3, $4::timestamptz FROM blobs WHERE blake3 = $1`
	}
	if _, err := e.d.Pool.Exec(context.Background(), q, blake3, attempts, message, updated); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) failedFolder(path, updated, message string, attempts int) {
	e.t.Helper()
	if _, err := e.d.Pool.Exec(context.Background(), `INSERT INTO classify_queue (source_id, path, depth, status, attempts, last_error, updated_at)
		VALUES ($1, $2, $3, 'failed', $4, $5, $6::timestamptz)`, e.home, path, strings.Count(path, "/")+1, attempts, message, updated); err != nil {
		e.t.Fatal(err)
	}
}

func failureKeys(items any) []string {
	var out []string
	for _, it := range list(items) {
		m := it.(map[string]any)
		out = append(out, m["stage"].(string)+":"+m["source"].(string)+":"+m["path"].(string))
	}
	return out
}

// The failures the three queues hold are listed together, the latest attempt first, with what they are about,
// and paged by a cursor that never repeats or skips a row, ties included.
func TestIndexFailuresListsTheQueuesTogether(t *testing.T) {
	e := newEnv(t, nil)
	ctx := context.Background()
	m, err := e.d.EnsureModel(ctx, "test-model", 3, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.d.ActivateModel(ctx, m.ID); err != nil {
		t.Fatal(err)
	}
	const same = "2024-01-05T12:00:00Z"
	e.failedRow("index_queue", "blobB", same, "tool exited with status 2", 3)
	e.failedRow("index_queue", "blobF", same, "timed out", 2)
	e.failedRow("index_queue", "blobA", "2024-02-01T09:00:00Z", strings.Repeat("é", 600), 5) // a copy in home and one in nas
	e.failedRow("embed_queue", "blobC", same, "embedding service answered 500", 4)
	e.failedFolder("docs/2024", "2024-03-01T08:00:00Z", "the model answered nothing usable", 2)
	e.failedFolder("docs/2023", same, "rejected", 1)
	// Rows that are not failures are not listed.
	e.queueRowFor("blobD", "pending")

	r := e.get("/api/v1/index/failures")
	e.expect(r, 200, "")
	e.validate("GET", "/api/v1/index/failures", "200", r)
	all := failureKeys(r.body["items"])
	if r.body["total"] != float64(6) || len(all) != 6 || r.body["next_cursor"] != nil {
		t.Fatalf("all: %s", r.raw)
	}
	first, second := list(r.body["items"])[0].(map[string]any), list(r.body["items"])[1].(map[string]any)
	if all[0] != "classification:home:docs/2024" || first["blake3"] != nil || first["size"] != nil || first["path_count"] != nil || first["attempts"] != float64(2) ||
		first["error"] != "the model answered nothing usable" || first["last_attempt_at"] != "2024-03-01T08:00:00Z" {
		t.Errorf("the newest failure: %v", first)
	}
	if second["stage"] != "extraction" || second["blake3"] != "blobA" || second["path_count"] != float64(2) || second["source"] != "home" ||
		second["path"] != "docs/2024/invoice-acme-2024.pdf" || second["size"] != float64(284719) || second["mime_type"] != "application/pdf" || second["attempts"] != float64(5) {
		t.Errorf("a blob held twice: %v", second)
	}
	if msg := second["error"].(string); len([]rune(msg)) != 500 {
		t.Errorf("the error is cut to 500 characters, got %d", len([]rune(msg)))
	}
	// At the same instant: classification, then embedding, then extraction.
	var stages []string
	for _, k := range all[2:] {
		stages = append(stages, strings.SplitN(k, ":", 2)[0])
	}
	if strings.Join(stages, ",") != "classification,embedding,extraction,extraction" {
		t.Errorf("order of ties: %v", all)
	}
	if all[2] != "classification:home:docs/2023" || !strings.HasPrefix(all[3], "embedding:home:") {
		t.Errorf("ties: %v", all)
	}

	// Pages of two, then of one, rebuild the same list.
	for _, size := range []int{1, 2, 4} {
		var got []string
		cursor := ""
		for pages := 0; ; pages++ {
			q := "/api/v1/index/failures?limit=" + itoa(size)
			if cursor != "" {
				q += "&cursor=" + url.QueryEscape(cursor)
			}
			p := e.get(q)
			e.expect(p, 200, "")
			if p.body["total"] != float64(6) {
				t.Fatalf("total on a page: %s", p.raw)
			}
			got = append(got, failureKeys(p.body["items"])...)
			next, _ := p.body["next_cursor"].(string)
			if next == "" {
				break
			}
			if pages > 10 {
				t.Fatal("the cursor never ends")
			}
			cursor = next
		}
		if strings.Join(got, "|") != strings.Join(all, "|") {
			t.Errorf("pages of %d: %v, want %v", size, got, all)
		}
	}

	// Filters: a stage, a source (a copy in nas only lists that copy), both together.
	if got := failureKeys(e.get("/api/v1/index/failures?stage=classification").body["items"]); len(got) != 2 {
		t.Errorf("classification: %v", got)
	}
	nas := e.get("/api/v1/index/failures?source=nas")
	e.expect(nas, 200, "")
	if keys := failureKeys(nas.body["items"]); len(keys) != 1 || !strings.HasPrefix(keys[0], "extraction:nas:") || nas.body["total"] != float64(1) ||
		list(nas.body["items"])[0].(map[string]any)["path_count"] != float64(1) {
		t.Errorf("nas: %s", nas.raw)
	}
	if r := e.get("/api/v1/index/failures?stage=embedding&source=home"); r.body["total"] != float64(1) {
		t.Errorf("embedding in home: %s", r.raw)
	}
	if r := e.get("/api/v1/index/failures?source=nowhere"); r.body["total"] != float64(0) || len(list(r.body["items"])) != 0 {
		t.Errorf("unknown source: %s", r.raw)
	}
	e.expect(e.get("/api/v1/index/failures?stage=ocr"), 422, CodeInvalidQuery)
	e.expect(e.get("/api/v1/index/failures?limit=0"), 422, CodeInvalidQuery)
	e.expect(e.get("/api/v1/index/failures?cursor=not-a-cursor"), 422, CodeInvalidQuery)
	e.expect(e.get("/api/v1/index/failures?nope=1"), 400, CodeBadRequest)
}

func (e *env) queueRowFor(blake3, status string) {
	e.t.Helper()
	if _, err := e.d.Pool.Exec(context.Background(), `INSERT INTO index_queue (blob_id, status) SELECT id, $2 FROM blobs WHERE blake3 = $1`, blake3, status); err != nil {
		e.t.Fatal(err)
	}
}

// A person reads the failures of the files and folders they can browse and nobody else's; with no embedding model
// the embedding queue is not read.
func TestIndexFailuresStayInTheCallersScope(t *testing.T) {
	w := buildWorld(t, true)
	w.failedRow("index_queue", "blobA", "2024-02-01T09:00:00Z", "visible failure in docs/2024", 1)
	w.failedRow("index_queue", "blobP1", "2024-02-02T09:00:00Z", "the partner's own failure", 1)
	w.failedFolder("docs/2024", "2024-03-01T08:00:00Z", "visible folder failure", 1)

	owner := w.get("/api/v1/index/failures")
	w.expect(owner, 200, "")
	// blobA, blobH3, docs/2024 and Perso/Avocat: not the partner's.
	if owner.body["total"] != float64(4) || len(list(owner.body["items"])) != 4 {
		t.Fatalf("the owner: %s", owner.raw)
	}
	for name, c := range map[string]struct {
		tok  string
		want string
	}{
		"partner":  {w.partner, "extraction:pnas:private/partner-notes.txt"},
		"stranger": {w.stranger, ""},
	} {
		r := w.do("GET", "/api/v1/index/failures", "", c.tok)
		w.expect(r, 200, "")
		got := strings.Join(failureKeys(r.body["items"]), "|")
		if got != c.want || (c.want == "" && r.body["total"] != float64(0)) {
			t.Errorf("%s reads %s", name, r.raw)
		}
	}
	narrow := w.issue(w.userID, "admin", []authz.Narrow{{SourceID: w.home, Prefix: "docs/2024", Perms: []authz.Perm{authz.Browse}}})
	r := w.do("GET", "/api/v1/index/failures", "", narrow)
	w.expect(r, 200, "")
	if got := strings.Join(failureKeys(r.body["items"]), "|"); got != "classification:home:docs/2024|extraction:home:docs/2024/invoice-acme-2024.pdf" || r.body["total"] != float64(2) {
		t.Errorf("narrowed: %s", r.raw)
	}
	// The path of a blob with a copy outside the credential's view is the copy inside it.
	if p := list(r.body["items"])[1].(map[string]any); p["path_count"] != float64(1) {
		t.Errorf("a blob seen through a narrowed credential: %v", p)
	}
}

// The error text of a failure never shows the server's own directories (the tool's message carries them), the
// class is what the stage recorded, and a path cut by the length bound is not left half visible.
func TestIndexFailuresHideServerPathsAndSayTheClass(t *testing.T) {
	e := newEnv(t, func(c *Config) { c.ServerDirs = []string{"/var/lib/cafi/staging", "/tmp"} })
	raw := "pdftotext: exit status 1: Error: open /var/lib/cafi/staging/ab/cd.part: no such file; and /tmp/cafi-run-7/out.txt (kept docs/a.pdf)"
	e.failedRow("index_queue", "blobB", "2024-01-05T12:00:00Z", raw, 0)
	e.failedRow("index_queue", "blobF", "2024-01-04T12:00:00Z", strings.Repeat("x", 495)+" /var/lib/cafi/staging/ab/cd.part", 2)
	if _, err := e.d.Pool.Exec(context.Background(), `UPDATE index_queue SET error_class = 'tool_error' WHERE blob_id = (SELECT id FROM blobs WHERE blake3 = 'blobB')`); err != nil {
		t.Fatal(err)
	}
	e.failedFolder("docs/2024", "2024-03-01T08:00:00Z", "the model answered nothing usable", 2)

	r := e.do("GET", "/api/v1/index/failures", "", e.token)
	e.expect(r, 200, "")
	e.validate("GET", "/api/v1/index/failures", "200", r)
	byStage := map[string][]map[string]any{}
	for _, it := range list(r.body["items"]) {
		m := it.(map[string]any)
		byStage[m["stage"].(string)] = append(byStage[m["stage"].(string)], m)
	}
	ex := byStage["extraction"]
	if len(ex) != 2 {
		t.Fatalf("extraction failures: %v", ex)
	}
	if got, want := ex[0]["error"], "pdftotext: exit status 1: Error: open <server path>: no such file; and <server path> (kept docs/a.pdf)"; got != want {
		t.Fatalf("error text:\n got %v\nwant %v", got, want)
	}
	if ex[0]["error_class"] != "tool_error" || ex[1]["error_class"] != nil {
		t.Fatalf("classes: %v / %v", ex[0]["error_class"], ex[1]["error_class"])
	}
	// A path that starts before the 500-character cut is replaced before the cut, not shown half.
	if got := ex[1]["error"].(string); strings.Contains(got, "/var") || strings.Contains(got, "staging") || len([]rune(got)) != 500 {
		t.Fatalf("a path at the cut: %q", got[len(got)-30:])
	}
	if c := byStage["classification"][0]; c["error_class"] != nil || c["error"] != "the model answered nothing usable" {
		t.Fatalf("classification: %v", c)
	}
}
