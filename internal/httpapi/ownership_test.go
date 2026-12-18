package httpapi

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/authz"
)

// P2-10: the statistics count live blobs only, whether the credential is narrowed or sees everything, after a
// deletion (an orphaned blob) and after a same-path replacement (the old version's blob is orphaned too).
func TestStatisticsCountOnlyLiveBlobsInEveryView(t *testing.T) {
	w := buildWorld(t, false)
	ctx := context.Background()
	full := w.issue(w.userID, "admin", []authz.Narrow{{SourceID: w.home, Prefix: "", Perms: authz.All}})
	check := func(step string) {
		t.Helper()
		var live int
		if err := w.d.Pool.QueryRow(ctx, `SELECT count(DISTINCT blob_id) FROM file_paths fp JOIN sources s ON s.id = fp.source_id
			WHERE fp.deleted_at IS NULL AND s.user_id = $1 AND s.retired_at IS NULL`, w.userID).Scan(&live); err != nil {
			t.Fatal(err)
		}
		unrestricted := w.get("/api/v1/stats")
		w.expect(unrestricted, 200, "")
		if unrestricted.body["blobs"] != float64(live) {
			t.Errorf("%s: unrestricted stats count %v blobs, %d are live", step, unrestricted.body["blobs"], live)
		}
		// A credential narrowed to the whole of "home" sees fewer sources than the unrestricted one only if it must;
		// what it counts in "home" is counted with the same rule.
		narrowed := w.do("GET", "/api/v1/stats", "", full)
		w.expect(narrowed, 200, "")
		var liveHome int
		if err := w.d.Pool.QueryRow(ctx, `SELECT count(DISTINCT blob_id) FROM file_paths WHERE source_id = $1 AND deleted_at IS NULL`, w.home).Scan(&liveHome); err != nil {
			t.Fatal(err)
		}
		if narrowed.body["blobs"] != float64(liveHome) {
			t.Errorf("%s: narrowed stats count %v blobs, %d are live", step, narrowed.body["blobs"], liveHome)
		}
	}
	check("initially")
	// A deletion orphans the blob of the file nothing else holds.
	if _, err := w.d.Pool.Exec(ctx, `UPDATE file_paths SET deleted_at = now() WHERE source_id = $1 AND filename = 'README.md'`, w.home); err != nil {
		t.Fatal(err)
	}
	check("after a deletion")
	// A replacement at the same path orphans the previous blob.
	blob, err := w.d.UpsertBlob(ctx, w.home, h64("new"), "text/plain", 7)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.d.UpsertFilePath(ctx, w.home, "", "notes.txt", blob, ts("2025-01-01T00:00:00Z")); err != nil {
		t.Fatal(err)
	}
	check("after a replacement")
}

// P1-08: the undo uses the credential of the request: a token narrowed away from deciding, a read token, a token that
// cannot see the folder and another user cannot undo; the owner's unrestricted admin credential can.
func TestUndoUsesTheRequestCredential(t *testing.T) {
	w := buildWorld(t, false)
	folder := "docs/2024"
	w.expect(w.classify(w.token, folder, "thematic_block", "Factures"), 201, "")
	id := w.effectiveID(folder)
	url := fmt.Sprintf("/api/v1/decisions/%d/undo", id)
	browseOnly := w.issue(w.userID, "admin", []authz.Narrow{{SourceID: w.home, Prefix: "", Perms: []authz.Perm{authz.Browse}}})
	elsewhere := w.issue(w.userID, "admin", []authz.Narrow{{SourceID: w.home, Prefix: "docs/2023", Perms: authz.All}})
	readOnly := w.issue(w.userID, "read", nil)
	w.expect(w.do("POST", url, "", browseOnly), 403, CodeForbidden)
	w.expect(w.do("POST", url, "", elsewhere), 404, CodeNotFound)
	w.expect(w.do("POST", url, "", readOnly), 403, CodeForbidden)
	w.expect(w.do("POST", url, "", w.partner), 404, CodeNotFound)
	if _, theme, _ := w.effective(folder); theme != "Factures" {
		t.Fatalf("a refused undo changed the verdict: %s", theme)
	}
	// Inside what a narrowed token may decide, the author's own undo goes through; once, and never as someone else.
	deciding := w.issue(w.userID, "admin", []authz.Narrow{{SourceID: w.home, Prefix: "docs", Perms: []authz.Perm{authz.Browse, authz.Decide}}})
	w.expect(w.do("POST", url, "", deciding), 204, "")
	if _, _, by := w.effective(folder); by != "" { // the model's verdict is back
		t.Errorf("the undo did not take effect: decided by %q", by)
	}
}

// P1-09 reframed: a member of a space learns nothing of the parts of the owner's tree that are not selected: no
// folder above or beside the selection, no count or size that includes unselected files, no hidden evidence.
func TestASpaceRevealsNothingAboutWhatIsNotSelected(t *testing.T) {
	w, id := spacesWorld(t, &fakeDownloads{})
	w.expect(invite(w, id, "partner", "metadata"), 200, "")
	// The selection is docs/2024 and one photo deep in Photos/2020/Corse. Nothing above or beside them exists for the member.
	for _, folder := range []string{"Photos", "Photos/2020", "Photos/2020/Corse", "docs", "2023", "2025", "Perso", "Downloads"} {
		r := w.do("GET", "/api/v1/spaces/"+id+"/files?folder="+folder, "", w.partner)
		w.expect(r, 200, "")
		if len(list(r.body["folders"])) != 0 || len(list(r.body["files"])) != 0 || r.body["total"] != float64(0) {
			t.Errorf("folder %q: %s", folder, r.raw)
		}
	}
	// The totals a member gets are those of the selected files only.
	r := w.do("GET", "/api/v1/spaces/"+id+"/files?folder=2024", "", w.partner)
	if r.body["total"] != float64(2) {
		t.Errorf("2024: %s", r.raw)
	}
	// The member's own statistics, folders and projects are their own organization: the space adds nothing to them.
	if st := w.do("GET", "/api/v1/stats", "", w.partner); st.body["paths"] != float64(len(partnerFiles)) {
		t.Errorf("stats of a member: %s", st.raw)
	}
	for _, p := range []string{"/api/v1/folders?q=2024", "/api/v1/folders?q=Corse", "/api/v1/projects", "/api/v1/duplicates", "/api/v1/classification/review"} {
		if got := w.do("GET", p, "", w.partner); strings.Contains(string(got.raw), "2024") || strings.Contains(string(got.raw), "Corse") {
			t.Errorf("%s shows a received file: %s", p, trunc(string(got.raw)))
		}
	}
	// The owner's duplicate of the pinned photo is not announced to the member as a copy.
	w.expect(w.do("GET", "/api/v1/blobs/"+hexD, "", w.partner), 200, "")
	pb := w.do("GET", "/api/v1/blobs/"+hexD, "", w.partner)
	if len(list(pb.body["paths"])) != 1 {
		t.Errorf("the member's page of a digest he shares with the owner: %s", pb.raw)
	}
}

// The trust boundary: a digest reported by one owner's client never makes another owner's derivatives eligible, and
// the same digest reported twice is two separate inventories whose derived data never meet.
func TestAnUnverifiedDigestClaimNeverBorrowsAnotherOwnersDerivatives(t *testing.T) {
	w := buildWorld(t, false)
	ctx := context.Background()
	w.storeContent("blobA", "confidential invoice total 120 euros")
	// The partner's client claims the owner's digest for a file of his own.
	blob, err := w.d.UpsertBlob(ctx, w.pnas, "blobA", "application/pdf", 284719)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.d.UpsertFilePath(ctx, w.pnas, "Claims", "claimed.pdf", blob, ts("2025-01-01T00:00:00Z")); err != nil {
		t.Fatal(err)
	}
	var owners int
	if err := w.d.Pool.QueryRow(ctx, `SELECT count(DISTINCT owner_id) FROM blobs WHERE blake3 = 'blobA'`).Scan(&owners); err != nil || owners != 2 {
		t.Fatalf("the claim joined the inventories: %d owners, %v", owners, err)
	}
	var derived int
	if err := w.d.Pool.QueryRow(ctx, `SELECT count(*) FROM blob_content bc JOIN blobs b ON b.id = bc.blob_id WHERE b.owner_id = $1`, w.partnerID).Scan(&derived); err != nil || derived != 0 {
		t.Fatalf("the partner's blob has derivatives it never produced: %d %v", derived, err)
	}
	if err := w.d.Pool.QueryRow(ctx, `SELECT count(*) FROM blob_embeddings be JOIN blob_content bc ON bc.id = be.content_id JOIN blobs b ON b.id = bc.blob_id WHERE b.owner_id = $1`, w.partnerID).Scan(&derived); err != nil || derived != 0 {
		t.Fatalf("embeddings: %d %v", derived, err)
	}
	// Through the API: no extracted text, no content hit, no metadata for the claimant; the owner is unaffected.
	b := w.do("GET", "/api/v1/blobs/blobA", "", w.partner)
	w.expect(b, 200, "")
	if len(list(b.body["content_blocks"])) != 0 || strings.Contains(string(b.raw), "confidential") {
		t.Errorf("the claimant reads the owner's text: %s", b.raw)
	}
	if n := w.searchTotal(w.partner, `{"q":"confidential","mode":"content"}`); n != 0 {
		t.Errorf("content search finds the owner's text through a claimed digest: %v", n)
	}
	if n := w.searchTotal(w.token, `{"q":"confidential","mode":"content"}`); n != 1 {
		t.Errorf("the owner's own search: %v", n)
	}
	// The claimed digest is the claimant's to verify: their blob is queued for their own processing, not served from another's.
	if n := w.count(`SELECT count(*) FROM blobs WHERE blake3 = 'blobA' AND owner_id = ` + fmt.Sprint(w.partnerID)); n != 1 {
		t.Errorf("the claimant's blob: %d", n)
	}
}
