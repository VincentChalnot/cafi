package httpapi

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/db"
)

func storeBlocks(t *testing.T, e *env, hash string, texts ...string) {
	t.Helper()
	var id int
	if err := e.d.Pool.QueryRow(context.Background(), `SELECT id FROM blobs WHERE blake3 = $1`, hash).Scan(&id); err != nil {
		t.Fatal(err)
	}
	var blocks []db.Block
	for i, text := range texts {
		blocks = append(blocks, db.Block{Index: i, Kind: "page", Label: fmt.Sprintf("page %d", i+1), Text: text})
	}
	if err := e.d.StoreResult(context.Background(), id, db.ProcessorResult{Code: "pdf2md", ConfigHash: "h", Status: "ok", Blocks: blocks}); err != nil {
		t.Fatal(err)
	}
}

// Every page of a misspelled query is answered by the same (fuzzy) search.
func TestFuzzyFallbackAppliesToEveryPage(t *testing.T) {
	e := newEnv(t, nil)
	var files []file
	for i := range 25 {
		files = append(files, file{"Docs", fmt.Sprintf("quittance-%02d.pdf", i), fmt.Sprintf("h-quit-%d", i), "application/pdf", 10, ts("2024-01-01T00:00:00Z")})
	}
	addFiles(t, e.d, e.home, files)
	seen := map[string]bool{}
	for _, c := range []struct{ offset, want int }{{0, 10}, {10, 10}, {20, 5}, {30, 0}} {
		r := e.post("/api/v1/search", fmt.Sprintf(`{"q": "quitance", "limit": 10, "offset": %d}`, c.offset))
		e.expect(r, 200, "")
		got := filenames(r)
		if len(got) != c.want || r.body["total"] != float64(25) || r.body["fuzzy"] != true {
			t.Fatalf("offset %d: %d results, total=%v fuzzy=%v", c.offset, len(got), r.body["total"], r.body["fuzzy"])
		}
		for _, n := range got {
			if seen[n] {
				t.Errorf("%s on two pages", n)
			}
			seen[n] = true
		}
	}
}

// has_content is honoured by every arm of every mode.
func TestHasContentFilterAppliesToEveryArm(t *testing.T) {
	e := newFusedEnv(t)
	addFiles(t, e.d, e.home, []file{
		{"Bare", "vehicle-report.bin", "h-bare-1", "application/octet-stream", 10, ts("2024-01-01T00:00:00Z")},
		{"Bare", "archive-scan.bin", "h-bare-2", "application/octet-stream", 10, ts("2024-01-01T00:00:00Z")},
	})
	search := func(mode, q, hasContent string) []string {
		t.Helper()
		r := e.search(fmt.Sprintf(`{"q": %q, "mode": %q, "limit": 100, "filters": {"has_content": %s}}`, q, mode, hasContent))
		e.expect(r, 200, "")
		got := filenames(r)
		if int(r.body["total"].(float64)) != len(got) {
			t.Errorf("%s %q has_content=%s: total %v for %d results", mode, q, hasContent, r.body["total"], len(got))
		}
		return got
	}
	has := func(list []string, name string) bool {
		for _, n := range list {
			if n == name {
				return true
			}
		}
		return false
	}
	for _, mode := range []string{"content", "semantic"} {
		if got := search(mode, "archive record", "false"); len(got) != 0 {
			t.Errorf("%s with has_content=false: %v", mode, got)
		}
		for _, v := range []string{"true", "null"} {
			if got := search(mode, "vehicle allowance", v); len(got) == 0 || has(got, "vehicle-report.bin") {
				t.Errorf("%s with has_content=%s: %v", mode, v, got)
			}
		}
	}
	// Hybrid: the blobs with content are all excluded by false, the filename arm still answers.
	if got := search("hybrid", "company car policy", "false"); len(got) != 0 {
		t.Errorf("hybrid has_content=false returned files with content: %v", got)
	}
	if got := search("hybrid", "vehicle report", "false"); len(got) != 1 || got[0] != "vehicle-report.bin" {
		t.Errorf("hybrid has_content=false: %v", got)
	}
	if got := search("hybrid", "vehicle report", "true"); has(got, "vehicle-report.bin") {
		t.Errorf("hybrid has_content=true returned a blob without content: %v", got)
	}
	if got := search("hybrid", "vehicle report", "null"); !has(got, "vehicle-report.bin") {
		t.Errorf("hybrid without the filter lost the filename hit: %v", got)
	}
}

// One long document does not take the place of the others in an arm's window.
func TestLongDocumentDoesNotCrowdOutOthers(t *testing.T) {
	e := newEnv(t, func(c *Config) { c.Fusion = Fusion{K: 3} })
	addFiles(t, e.d, e.home, []file{
		{"Docs", "long.pdf", "h-long", "application/pdf", 10, ts("2024-01-01T00:00:00Z")},
		{"Docs", "short.pdf", "h-short", "application/pdf", 10, ts("2024-01-01T00:00:00Z")},
	})
	var blocks []string
	for range 12 { // 12 blocks: more than 3·K = 9
		blocks = append(blocks, "zebra zebra zebra zebra")
	}
	storeBlocks(t, e, "h-long", blocks...)
	storeBlocks(t, e, "h-short", "zebra "+strings.Repeat("and an unrelated filler word ", 30))
	r := e.post("/api/v1/search", `{"q": "zebra", "mode": "content"}`)
	e.expect(r, 200, "")
	if got := filenames(r); len(got) != 2 || got[0] != "long.pdf" || got[1] != "short.pdf" {
		t.Errorf("results: %v", got)
	}
	if r.body["total"] != float64(2) || r.body["total_is_estimate"] != false {
		t.Errorf("total=%v estimate=%v", r.body["total"], r.body["total_is_estimate"])
	}
}

// A file named exactly like the query goes first even when it has no indexed
// content and another blob wins in two arms.
func TestExactFilenameGoesFirstInHybrid(t *testing.T) {
	e := newFusedEnv(t)
	addFiles(t, e.d, e.home, []file{{"Misc", "Vehicle-Guidelines.txt", "h-exact", "text/plain; charset=utf-8", 10, ts("2024-01-01T00:00:00Z")}})
	r := e.search(`{"q": "vehicle-guidelines.txt", "mode": "hybrid"}`)
	e.expect(r, 200, "")
	got := filenames(r)
	if len(got) < 2 || got[0] != "Vehicle-Guidelines.txt" {
		t.Fatalf("results: %v", got)
	}
	var winner bool
	for _, n := range got {
		winner = winner || n == "note-17.pdf"
	}
	if !winner {
		t.Errorf("the content and semantic arms found nothing to compete with: %v", got)
	}
}
