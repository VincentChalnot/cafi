package httpapi

import (
	"context"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/download"
)

// queueRow puts a blob in the extraction queue with the given status and times.
func (e *env) queueRow(blake3, status, created, updated string) {
	e.t.Helper()
	if _, err := e.d.Pool.Exec(context.Background(), `INSERT INTO index_queue (blob_id, status, created_at, updated_at)
		SELECT id, $2, $3::timestamptz, $4::timestamptz FROM blobs WHERE blake3 = $1`, blake3, status, created, updated); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) dashboardPart(name string, token string) map[string]any {
	e.t.Helper()
	r := e.do("GET", "/api/v1/dashboard", "", token)
	e.expect(r, 200, "")
	e.validate("GET", "/api/v1/dashboard", "200", r)
	return r.body[name].(map[string]any)
}

// The dashboard tells whether each queue moves: when a row last finished, how long the oldest waits, and for
// extraction which sources the waiting blobs need (and whether a client is there for them).
func TestDashboardSaysWhetherTheQueuesMove(t *testing.T) {
	relay := download.NewRelay(download.Options{Heartbeat: 20 * time.Millisecond, Silence: 5 * time.Second})
	e := newEnv(t, func(c *Config) { c.Downloads = relay })
	ctx := context.Background()

	ex := e.dashboardPart("extraction", e.token)
	if ex["last_progress_at"] != nil || ex["oldest_pending_at"] != nil || len(list(ex["awaiting_sources"])) != 0 {
		t.Fatalf("empty queue: %v", ex)
	}
	e.queueRow("blobB", "done", "2024-01-01T00:00:00Z", "2024-01-05T12:00:00Z")
	e.queueRow("blobC", "done", "2024-01-01T00:00:00Z", "2024-02-10T12:00:00Z")   // the latest completion
	e.queueRow("blobF", "failed", "2024-01-01T00:00:00Z", "2024-04-01T12:00:00Z") // a failure is not progress
	e.queueRow("blobD", "pending", "2023-11-01T00:00:00Z", "2024-04-02T12:00:00Z")
	e.queueRow("blobG", "pending", "2023-12-01T00:00:00Z", "2023-12-01T00:00:00Z")
	e.queueRow("blobA", "awaiting_source", "2024-01-01T00:00:00Z", "2024-03-01T12:00:00Z") // a copy in home and one in nas
	e.queueRow("blobE", "awaiting_source", "2024-01-01T00:00:00Z", "2024-03-05T12:00:00Z") // home only
	ex = e.dashboardPart("extraction", e.token)
	if ex["last_progress_at"] != "2024-02-10T12:00:00Z" || ex["oldest_pending_at"] != "2023-11-01T00:00:00Z" {
		t.Fatalf("extraction times: %v", ex)
	}
	aw := list(ex["awaiting_sources"])
	if len(aw) != 2 {
		t.Fatalf("awaiting sources: %v", aw)
	}
	home, nas := aw[0].(map[string]any), aw[1].(map[string]any)
	if home["source"] != "home" || home["blobs"] != float64(2) || home["since"] != "2024-03-01T12:00:00Z" || home["online"] != false ||
		nas["source"] != "nas" || nas["blobs"] != float64(1) || nas["online"] != false {
		t.Fatalf("awaiting sources: %v", aw)
	}
	if q := ex["queue"].(map[string]any); q["awaiting_source"] != float64(2) {
		t.Fatalf("the counts still say what they said: %v", q)
	}
	// A pending blob that only a client can supply (no local copy) is named too: it waits for a session, not for a
	// worker. One with a local copy is not.
	if got := list(ex["waiting_for_client"]); len(got) != 0 {
		t.Fatalf("nothing waits for a client yet: %v", got)
	}
	if _, err := e.d.Pool.Exec(ctx, `UPDATE index_queue SET route = -1 WHERE blob_id IN (SELECT id FROM blobs WHERE blake3 = 'blobD')`); err != nil {
		t.Fatal(err)
	}
	wc := list(e.dashboardPart("extraction", e.token)["waiting_for_client"])
	if len(wc) != 1 || wc[0].(map[string]any)["source"] != "home" || wc[0].(map[string]any)["blobs"] != float64(1) ||
		wc[0].(map[string]any)["since"] != "2024-04-02T12:00:00Z" || wc[0].(map[string]any)["online"] != false {
		t.Fatalf("waiting for a client: %v", wc)
	}
	// A client attached for nas: it is online, and still named while its blobs wait.
	granted := map[string]int{"home": e.home, "nas": e.nas}
	attach(t, relay, granted, func() bool { return relay.Online(e.nas) }, []string{download.PresenceCapability}, 0, "nas")
	aw = list(e.dashboardPart("extraction", e.token)["awaiting_sources"])
	if aw[0].(map[string]any)["online"] != false || aw[1].(map[string]any)["online"] != true {
		t.Fatalf("online follows the attachment: %v", aw)
	}

	// Embedding and classification have their own.
	m, err := e.d.EnsureModel(ctx, "test-model", 3, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.d.ActivateModel(ctx, m.ID); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`INSERT INTO embed_queue (blob_id, model_id, status, created_at, updated_at) SELECT id, ` + itoa(m.ID) + `, 'done', '2024-01-01T00:00:00Z', '2024-05-01T08:00:00Z' FROM blobs WHERE blake3 = 'blobB'`,
		`INSERT INTO embed_queue (blob_id, model_id, status, created_at, updated_at) SELECT id, ` + itoa(m.ID) + `, 'pending', '2024-04-01T00:00:00Z', '2024-04-01T00:00:00Z' FROM blobs WHERE blake3 = 'blobC'`,
		`INSERT INTO classify_queue (source_id, path, depth, status, created_at, updated_at) VALUES (` + itoa(e.home) + `, 'docs/2024', 2, 'done', '2024-01-01T00:00:00Z', '2024-06-01T09:00:00Z')`,
		`INSERT INTO classify_queue (source_id, path, depth, status, created_at, updated_at) VALUES (` + itoa(e.home) + `, 'docs/2023', 2, 'pending', '2024-05-15T00:00:00Z', '2024-05-15T00:00:00Z')`,
	} {
		if _, err := e.d.Pool.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	em := e.dashboardPart("embedding", e.token)
	if em["last_progress_at"] != "2024-05-01T08:00:00Z" || em["oldest_pending_at"] != "2024-04-01T00:00:00Z" {
		t.Fatalf("embedding: %v", em)
	}
	cl := e.dashboardPart("classification", e.token)
	if cl["last_progress_at"] != "2024-06-01T09:00:00Z" || cl["oldest_pending_at"] != "2024-05-15T00:00:00Z" {
		t.Fatalf("classification: %v", cl)
	}
}

// What a person sees of the queues is what they see of the files: nobody learns of another person's queue, and a
// narrowed credential reads the part it can browse.
func TestQueueActivityStaysInTheCallersScope(t *testing.T) {
	w := buildWorld(t, true)
	w.queueRow("blobA", "awaiting_source", "2024-01-01T00:00:00Z", "2024-03-03T12:00:00Z")  // docs/2024
	w.queueRow("blobH5", "awaiting_source", "2024-01-01T00:00:00Z", "2024-03-02T12:00:00Z") // docs/Confidentiel
	w.queueRow("blobH1", "done", "2024-01-01T00:00:00Z", "2031-03-02T12:00:00Z")            // Perso/Avocat
	w.queueRow("blobH2", "pending", "2022-01-01T00:00:00Z", "2022-01-01T00:00:00Z")         // Perso/Avocat
	w.queueRow("blobP1", "awaiting_source", "2023-01-01T00:00:00Z", "2023-02-01T00:00:00Z") // the partner's own file
	for name, tok := range map[string]string{"partner": w.partner, "stranger": w.stranger} {
		ex := w.dashboardPart("extraction", tok)
		aw := list(ex["awaiting_sources"])
		if name == "stranger" && len(aw) != 0 || name == "partner" && (len(aw) != 1 || aw[0].(map[string]any)["source"] != "pnas" || aw[0].(map[string]any)["blobs"] != float64(1)) ||
			ex["last_progress_at"] != nil || ex["oldest_pending_at"] != nil {
			t.Errorf("%s reads %v", name, ex)
		}
	}
	narrow := w.issue(w.userID, "admin", []authz.Narrow{{SourceID: w.home, Prefix: "docs/2024", Perms: []authz.Perm{authz.Browse}}})
	ex := w.dashboardPart("extraction", narrow)
	if aw := list(ex["awaiting_sources"]); len(aw) != 1 || aw[0].(map[string]any)["blobs"] != float64(1) || aw[0].(map[string]any)["since"] != "2024-03-03T12:00:00Z" ||
		ex["last_progress_at"] != nil || ex["oldest_pending_at"] != nil {
		t.Errorf("a credential reads queue rows of files it cannot browse: %v", ex)
	}
	whole := w.dashboardPart("extraction", w.token)
	if aw := list(whole["awaiting_sources"]); len(aw) != 1 || aw[0].(map[string]any)["source"] != "home" || aw[0].(map[string]any)["blobs"] != float64(2) ||
		whole["last_progress_at"] != "2031-03-02T12:00:00Z" || whole["oldest_pending_at"] != "2022-01-01T00:00:00Z" {
		t.Errorf("the owner: %v", whole)
	}
}
