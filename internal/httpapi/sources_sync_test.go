package httpapi

import (
	"context"
	"testing"

	"github.com/VincentChalnot/cafi/internal/authz"
)

func (e *env) sourceSync(code, token string) map[string]any {
	e.t.Helper()
	r := e.do("GET", "/api/v1/sources", "", token)
	e.expect(r, 200, "")
	for _, s := range list(r.body["sources"]) {
		if m := s.(map[string]any); m["code"] == code {
			return m["sync"].(map[string]any)
		}
	}
	e.t.Fatalf("no source %s: %s", code, r.raw)
	return nil
}

// GET /sources says whether a scan is running, when the last one began and ended, how many events it recorded and
// how it failed; a person who sees part of the source gets the state without the count.
func TestSourcesCarryTheirScanState(t *testing.T) {
	w := buildWorld(t, false)
	e := w.env
	ctx := context.Background()
	st := e.sourceSync("home", e.token)
	if st["state"] != "idle" || st["started_at"] != nil || st["finished_at"] != nil || st["files_received"] != float64(0) || st["error"] != nil {
		t.Fatalf("never scanned: %v", st)
	}
	if err := e.d.BeginSourceSync(ctx, []int{e.home}); err != nil {
		t.Fatal(err)
	}
	if err := e.d.AddSourceSyncProgress(ctx, map[int]int64{e.home: 42}); err != nil {
		t.Fatal(err)
	}
	st = e.sourceSync("home", e.token)
	if st["state"] != "syncing" || st["started_at"] == nil || st["finished_at"] != nil || st["files_received"] != float64(42) {
		t.Fatalf("scanning: %v", st)
	}
	narrow := w.issue(e.userID, "admin", []authz.Narrow{{SourceID: e.home, Prefix: "docs", Perms: []authz.Perm{authz.Browse}}})
	if n := e.sourceSync("home", narrow); n["state"] != "syncing" || n["files_received"] != nil {
		t.Fatalf("a partial view: %v", n)
	}
	if err := e.d.EndSourceSync(ctx, []int{e.home}, "grpc unavailable"); err != nil {
		t.Fatal(err)
	}
	st = e.sourceSync("home", e.token)
	if st["state"] != "idle" || st["finished_at"] == nil || st["error"] != "grpc unavailable" || st["files_received"] != float64(42) {
		t.Fatalf("scanned: %v", st)
	}
}
