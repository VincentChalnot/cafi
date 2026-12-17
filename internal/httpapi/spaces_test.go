package httpapi

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/download"
)

type nopCloser struct{ *bytes.Reader }

func (nopCloser) Close() error { return nil }

// fakeDownloads is the transport: it records the exact tuples it was asked for.
type fakeDownloads struct {
	targets []download.Target
	data    []byte
	avail   bool
	err     error
}

func (f *fakeDownloads) Available(_ context.Context, t download.Target) (bool, error) {
	f.targets = append(f.targets, t)
	return f.avail, f.err
}

func (f *fakeDownloads) Open(_ context.Context, t download.Target) (io.ReadSeekCloser, error) {
	f.targets = append(f.targets, t)
	if f.err != nil {
		return nil, f.err
	}
	return nopCloser{bytes.NewReader(f.data)}, nil
}

func (w *world) fileID(source int, folder, name string) string {
	w.t.Helper()
	var id string
	if err := w.d.Pool.QueryRow(context.Background(), `SELECT version_id::text FROM file_paths WHERE source_id = $1 AND folder = $2 AND filename = $3 AND deleted_at IS NULL`, source, folder, name).Scan(&id); err != nil {
		w.t.Fatal(err)
	}
	return id
}

func spacesWorld(t *testing.T, dl *fakeDownloads) (*world, string) {
	t.Helper()
	w := buildWorldWith(t, true, func(c *Config) { c.Downloads = dl })
	r := w.do("POST", "/api/v1/spaces", `{"name":"Taxes"}`, w.token)
	w.expect(r, 200, "")
	id := r.body["id"].(string)
	// A whole folder (dynamic) and one photo (pinned to its version).
	w.expect(w.do("POST", "/api/v1/spaces/"+id+"/items", fmt.Sprintf(`{"folder_id":%d}`, w.folderID("home", "docs/2024")), w.token), 200, "")
	w.expect(w.do("POST", "/api/v1/spaces/"+id+"/items", fmt.Sprintf(`{"file_id":%q}`, w.fileID(w.home, "Photos/2020/Corse", "IMG_2041.jpg")), w.token), 200, "")
	return w, id
}

func invite(w *world, id, user, access string) resp {
	return w.do("PUT", "/api/v1/spaces/"+id+"/members", fmt.Sprintf(`{"username":%q,"access":%q}`, user, access), w.token)
}

func TestAMetadataMemberSeesNamesAndNothingElse(t *testing.T) {
	w, id := spacesWorld(t, &fakeDownloads{})
	w.expect(invite(w, id, "partner", "metadata"), 200, "")

	r := w.do("GET", "/api/v1/spaces", "", w.partner)
	w.expect(r, 200, "")
	rec := list(r.body["received"])
	if len(list(r.body["owned"])) != 0 || len(rec) != 1 {
		t.Fatalf("spaces: %s", r.raw)
	}
	sp := rec[0].(map[string]any)
	if sp["name"] != "Taxes" || sp["owner"] != "vincent" || sp["access"] != "metadata" || sp["members"] != nil || sp["items"] != nil {
		t.Errorf("a member's view of the space: %v", sp)
	}
	// The files of the space, rooted at the selected names. No source, no private path.
	root := w.do("GET", "/api/v1/spaces/"+id+"/files", "", w.partner)
	w.expect(root, 200, "")
	if f := list(root.body["folders"]); len(f) != 1 || f[0] != "2024" || root.body["total"] != float64(1) {
		t.Errorf("root: %s", root.raw)
	}
	if fs := list(root.body["files"]); len(fs) != 1 || fs[0].(map[string]any)["filename"] != "IMG_2041.jpg" || fs[0].(map[string]any)["folder"] != "" {
		t.Errorf("a pinned file has no ancestor: %s", root.raw)
	}
	sub := w.do("GET", "/api/v1/spaces/"+id+"/files?folder=2024", "", w.partner)
	w.expect(sub, 200, "")
	if fs := list(sub.body["files"]); len(fs) != 2 || fs[1].(map[string]any)["filename"] != "invoice-acme-2024.pdf" || fs[1].(map[string]any)["owner"] != "vincent" {
		t.Errorf("2024: %s", sub.raw)
	}
	// Nothing of the owner's coordinates anywhere in what the member reads.
	secretsOfOwner := []string{"docs", "Photos", "Corse", "blobA", "blobD", "home", "Perso", "nas", "blake3"}
	check := func(what string, r resp) {
		for _, s := range secretsOfOwner {
			if strings.Contains(string(r.raw), s) {
				t.Errorf("%s mentions %q: %s", what, s, trunc(string(r.raw)))
			}
		}
	}
	check("spaces", w.do("GET", "/api/v1/spaces", "", w.partner))
	check("root", root)
	check("2024", sub)
	check("space", w.do("GET", "/api/v1/spaces/"+id, "", w.partner))

	// Search: names across own and received, no content, no hash.
	s := w.do("POST", "/api/v1/search", `{"q":"invoice"}`, w.partner)
	w.expect(s, 200, "")
	res := s.results()
	if len(res) != 1 || res[0]["blake3"] != nil || res[0]["has_content"] != false || len(list(res[0]["highlights"])) != 0 {
		t.Fatalf("search: %s", s.raw)
	}
	p0 := list(res[0]["paths"])[0].(map[string]any)
	if p0["owner"] != "vincent" || p0["access"] != "metadata" || p0["folder"] != "2024" || p0["space_id"] != id || p0["file_id"] == "" {
		t.Errorf("path: %v", p0)
	}
	check("search", s)
	// The other invoice, the copy on the nas and the hidden subtrees are not in the space.
	for _, q := range []string{`{"q":"2023"}`, `{"q":"contrat"}`, `{"q":"avocat"}`, `{"q":"IMG_2041","scope":"personal"}`} {
		if n := w.searchTotal(w.partner, q); n != 0 {
			t.Errorf("%s found %v", q, n)
		}
	}
	if n := w.searchTotal(w.partner, `{"q":"IMG_2041","scope":"received"}`); n != 1 {
		t.Errorf("the pinned photo: %v", n)
	}
	// Content search sees nothing without content access, and no snippet ever leaves.
	if n := w.searchTotal(w.partner, `{"q":"invoice","mode":"content","scope":"received"}`); n != 0 {
		t.Errorf("content search through a metadata space: %v", n)
	}
	// The digest of a shared file opens nothing; the file itself offers no content.
	w.expect(w.do("GET", "/api/v1/blobs/blobA", "", w.partner), 404, CodeBlobNotFound)
	fid := w.fileID(w.home, "docs/2024", "invoice-acme-2024.pdf")
	w.expect(w.do("GET", "/api/v1/files/"+fid+"/availability", "", w.partner), 403, CodeContentForbidden)
	w.expect(w.do("GET", "/api/v1/files/"+fid+"/download", "", w.partner), 403, CodeContentForbidden)
	// A file of the owner's outside the space does not exist for the member.
	other := w.fileID(w.home, "docs/2023", "invoice-acme-2023.pdf")
	w.expect(w.do("GET", "/api/v1/files/"+other+"/download", "", w.partner), 404, CodeFileNotFound)
	w.expect(w.do("GET", "/api/v1/files/not-a-uuid/download", "", w.partner), 404, CodeFileNotFound)

	// A received space is read-only; a stranger cannot even tell it exists.
	w.expect(w.do("PUT", "/api/v1/spaces/"+id+"/members", `{"username":"stranger","access":"content"}`, w.partner), 403, CodeNotOwner)
	w.expect(w.do("PATCH", "/api/v1/spaces/"+id, `{"name":"x"}`, w.partner), 403, CodeNotOwner)
	w.expect(w.do("DELETE", "/api/v1/spaces/"+id, "", w.partner), 403, CodeNotOwner)
	w.expect(w.do("POST", "/api/v1/spaces/"+id+"/items", fmt.Sprintf(`{"file_id":%q}`, fid), w.partner), 403, CodeNotOwner)
	w.expect(w.do("GET", "/api/v1/spaces/"+id, "", w.stranger), 404, CodeSpaceNotFound)
	w.expect(w.do("GET", "/api/v1/spaces/"+id+"/files", "", w.stranger), 404, CodeSpaceNotFound)
	w.expect(w.do("PUT", "/api/v1/spaces/"+id+"/members", `{"username":"stranger","access":"content"}`, w.stranger), 404, CodeSpaceNotFound)
	if n := w.searchTotal(w.stranger, `{"q":"invoice"}`); n != 0 {
		t.Errorf("a stranger finds %v", n)
	}
	// A member cannot pin a file of somebody else's, nor the owner a file of the partner's.
	mine := w.do("POST", "/api/v1/spaces", `{"name":"Mine"}`, w.partner)
	w.expect(mine, 200, "")
	mid := mine.body["id"].(string)
	w.expect(w.do("POST", "/api/v1/spaces/"+mid+"/items", fmt.Sprintf(`{"file_id":%q}`, fid), w.partner), 404, CodeFileNotFound)
	w.expect(w.do("POST", "/api/v1/spaces/"+id+"/items", fmt.Sprintf(`{"file_id":%q}`, w.fileID(w.pnas, "Pics", "mine.jpg")), w.token), 404, CodeFileNotFound)
	// The received file cannot be re-shared either: it is not the partner's to select.
	w.expect(w.do("POST", "/api/v1/spaces/"+mid+"/items", fmt.Sprintf(`{"file_id":%q}`, w.fileID(w.home, "Photos/2020/Corse", "IMG_2041.jpg")), w.partner), 404, CodeFileNotFound)
}

func TestAContentMemberSearchesPreviewsAndDownloadsTheOriginal(t *testing.T) {
	dl := &fakeDownloads{data: []byte("%PDF original bytes"), avail: true}
	w, id := spacesWorld(t, dl)
	w.storeContent("blobA", "invoice total 120 euros")
	w.expect(invite(w, id, "partner", "content"), 200, "")
	fid := w.fileID(w.home, "docs/2024", "invoice-acme-2024.pdf")

	// Content search: a snippet, still no hash, no private path.
	s := w.do("POST", "/api/v1/search", `{"q":"euros","mode":"content","scope":"received"}`, w.partner)
	w.expect(s, 200, "")
	res := s.results()
	if len(res) != 1 || res[0]["blake3"] != nil || res[0]["has_content"] != true || len(list(res[0]["highlights"])) == 0 {
		t.Fatalf("content search: %s", s.raw)
	}
	for _, x := range []string{"docs/2024", "blobA", "home"} {
		if strings.Contains(string(s.raw), x) {
			t.Errorf("content search mentions %q", x)
		}
	}
	// The same words in the owner's other file are not reachable.
	if n := w.searchTotal(w.partner, `{"q":"euros","mode":"content"}`); n != 1 {
		t.Errorf("content search in every scope: %v", n)
	}

	// Availability and download use the exact live tuple of the owner's file, nothing from the URL.
	av := w.do("GET", "/api/v1/files/"+fid+"/availability", "", w.partner)
	w.expect(av, 200, "")
	if av.body["available"] != true {
		t.Errorf("availability: %s", av.raw)
	}
	dr := w.do("GET", "/api/v1/files/"+fid+"/download", "", w.partner)
	w.expect(dr, 200, "")
	if string(dr.raw) != "%PDF original bytes" || !strings.HasPrefix(dr.header.Get("Content-Disposition"), "attachment") ||
		!strings.Contains(dr.header.Get("Cache-Control"), "no-store") || dr.header.Get("X-Content-Type-Options") != "nosniff" ||
		dr.header.Get("Content-Type") != "application/octet-stream" {
		t.Errorf("download: %q %v", dr.raw, dr.header)
	}
	want := download.Target{SourceID: w.home, Path: "docs/2024/invoice-acme-2024.pdf", Blake3: "blobA", Size: 284719}
	for _, got := range dl.targets {
		if got != want {
			t.Errorf("target %+v, want %+v", got, want)
		}
	}
	if len(dl.targets) != 2 {
		t.Errorf("%d transport calls", len(dl.targets))
	}
	// Errors of the transport are told apart; none leaks the holder.
	for err, want := range map[error]struct {
		status int
		code   string
	}{download.ErrOffline: {503, CodeSourceOffline}, download.ErrChanged: {409, CodeOriginalChanged}, download.ErrBusy: {429, CodeDownloadBusy}, download.ErrTimeout: {504, CodeDownloadTimeout}} {
		dl.err = err
		w.expect(w.do("GET", "/api/v1/files/"+fid+"/download", "", w.partner), want.status, want.code)
	}
	dl.err = download.ErrOffline
	if av := w.do("GET", "/api/v1/files/"+fid+"/availability", "", w.partner); av.body["available"] != false {
		t.Errorf("offline availability: %s", av.raw)
	}
	dl.err = nil
	// Downloads are in the owner's audit, with who.
	var n int
	if err := w.d.Pool.QueryRow(context.Background(), `SELECT count(*) FROM audit_log a JOIN users u ON u.id = a.actor_user_id WHERE a.action = 'file_downloaded' AND u.username = 'partner' AND a.source_id = $1`, w.home).Scan(&n); err != nil || n != 1 {
		t.Errorf("download audit rows: %d %v", n, err)
	}
	if r := w.get("/api/v1/audit?action=file_downloaded"); len(list(r.body["entries"])) != 1 {
		t.Errorf("the owner does not read the download: %s", r.raw)
	}
	// An unrestricted credential only: a token narrowed to some of the partner's sources reaches no space.
	narrow := w.issue(w.partnerID, "admin", []authz.Narrow{{SourceID: w.pnas, Prefix: "", Perms: authz.All}})
	w.expect(w.do("GET", "/api/v1/files/"+fid+"/download", "", narrow), 404, CodeFileNotFound)
	w.expect(w.do("GET", "/api/v1/spaces", "", narrow), 403, CodeForbidden)
	w.expect(w.do("POST", "/api/v1/search", `{"q":"invoice","scope":"received"}`, narrow), 403, CodeForbidden)
	if n := w.searchTotal(narrow, `{"q":"invoice"}`); n != 0 {
		t.Errorf("a narrowed credential searches the spaces: %v", n)
	}
	if sess := w.do("GET", "/api/v1/session", "", narrow); sess.body["can_manage_spaces"] != false {
		t.Errorf("session: %s", sess.raw)
	}
	if sess := w.get("/api/v1/session"); sess.body["can_manage_spaces"] != true {
		t.Errorf("session: %s", sess.raw)
	}
	// Revocation is immediate, for the next request.
	w.expect(w.do("DELETE", fmt.Sprintf("/api/v1/spaces/%s/members/%d", id, w.partnerID), "", w.token), 200, "")
	w.expect(w.do("GET", "/api/v1/files/"+fid+"/download", "", w.partner), 404, CodeFileNotFound)
	w.expect(w.do("GET", "/api/v1/spaces/"+id+"/files", "", w.partner), 404, CodeSpaceNotFound)
	if n := w.searchTotal(w.partner, `{"q":"invoice"}`); n != 0 {
		t.Errorf("after the revocation: %v", n)
	}
}

func TestAPinnedFileDoesNotFollowItsReplacementAndAFolderDoes(t *testing.T) {
	w, id := spacesWorld(t, &fakeDownloads{})
	w.expect(invite(w, id, "partner", "content"), 200, "")
	ctx := context.Background()
	pinned := w.fileID(w.home, "Photos/2020/Corse", "IMG_2041.jpg")
	w.expect(w.do("GET", "/api/v1/files/"+pinned+"/availability", "", w.partner), 200, "")

	// The owner replaces the file at the same path: the new version was never shared.
	blob, err := w.d.UpsertBlob(ctx, w.home, h64("replacement"), "image/jpeg", 111)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.d.UpsertFilePath(ctx, w.home, "Photos/2020/Corse", "IMG_2041.jpg", blob, ts("2025-01-01T00:00:00Z")); err != nil {
		t.Fatal(err)
	}
	w.expect(w.do("GET", "/api/v1/files/"+pinned+"/availability", "", w.partner), 404, CodeFileNotFound)
	w.expect(w.do("GET", "/api/v1/files/"+w.fileID(w.home, "Photos/2020/Corse", "IMG_2041.jpg")+"/availability", "", w.partner), 404, CodeFileNotFound)
	if n := w.searchTotal(w.partner, `{"q":"IMG_2041"}`); n != 0 {
		t.Errorf("the replacement is found: %v", n)
	}
	own := w.do("GET", "/api/v1/spaces/"+id, "", w.token)
	inactive := 0
	for _, it := range list(own.body["items"]) {
		if it.(map[string]any)["active"] == false {
			inactive++
			if it.(map[string]any)["kind"] != "file" {
				t.Errorf("an inactive folder: %v", it)
			}
		}
	}
	if inactive != 1 {
		t.Errorf("items: %s", own.raw)
	}

	// A file added later under an included folder is shared; a sibling folder is not.
	addFiles(t, w.d, w.home, []file{
		{"docs/2024/sous", "later.pdf", "blobL", "application/pdf", 10, ts("2025-02-01T00:00:00Z")},
		{"docs/2025", "elsewhere.pdf", "blobM", "application/pdf", 10, ts("2025-02-01T00:00:00Z")},
	})
	if n := w.searchTotal(w.partner, `{"q":"later"}`); n != 1 {
		t.Errorf("a new file under an included folder: %v", n)
	}
	if n := w.searchTotal(w.partner, `{"q":"elsewhere"}`); n != 0 {
		t.Errorf("a sibling folder: %v", n)
	}
	sub := w.do("GET", "/api/v1/spaces/"+id+"/files?folder=2024/sous", "", w.partner)
	if fs := list(sub.body["files"]); len(fs) != 1 || fs[0].(map[string]any)["folder"] != "2024/sous" {
		t.Errorf("public folder names: %s", sub.raw)
	}
	// A deleted file stops being shared; deleting the space revokes everything.
	if _, err := w.d.Pool.Exec(ctx, `UPDATE file_paths SET deleted_at = now() WHERE filename = 'later.pdf'`); err != nil {
		t.Fatal(err)
	}
	if n := w.searchTotal(w.partner, `{"q":"later"}`); n != 0 {
		t.Errorf("a deleted file: %v", n)
	}
	w.expect(w.do("DELETE", "/api/v1/spaces/"+id, "", w.token), 204, "")
	w.expect(w.do("GET", "/api/v1/spaces/"+id, "", w.partner), 404, CodeSpaceNotFound)
	if n := w.searchTotal(w.partner, `{"q":"invoice"}`); n != 0 {
		t.Errorf("after the space is gone: %v", n)
	}
}

func TestSpaceManagementIsOwnerOnlyAndValidated(t *testing.T) {
	w, id := spacesWorld(t, &fakeDownloads{})
	w.expect(w.do("POST", "/api/v1/spaces", `{"name":"  "}`, w.token), 422, CodeInvalidQuery)
	w.expect(invite(w, id, "nobody", "metadata"), 422, CodeInvalidUser)
	w.expect(invite(w, id, "vincent", "metadata"), 422, CodeInvalidUser)
	w.expect(invite(w, id, "partner", "admin"), 422, CodeInvalidQuery)
	// Inviting twice changes the access, once.
	w.expect(invite(w, id, "partner", "metadata"), 200, "")
	r := invite(w, id, "partner", "content")
	w.expect(r, 200, "")
	if m := list(r.body["members"]); len(m) != 1 || m[0].(map[string]any)["access"] != "content" {
		t.Errorf("members: %s", r.raw)
	}
	// A selection of folders and files of other owners, and of nothing, is refused.
	w.expect(w.do("POST", "/api/v1/spaces/"+id+"/items", fmt.Sprintf(`{"folder_id":%d}`, w.partnerFolder("Pics")), w.token), 404, "")
	w.expect(w.do("POST", "/api/v1/spaces/"+id+"/items", `{}`, w.token), 422, CodeInvalidQuery)
	// Duplicate selections do not fail and do not multiply.
	for range 2 {
		w.expect(w.do("POST", "/api/v1/spaces/"+id+"/items", fmt.Sprintf(`{"folder_id":%d}`, w.folderID("home", "docs/2024")), w.token), 200, "")
	}
	got := w.do("GET", "/api/v1/spaces/"+id, "", w.token)
	if n := len(list(got.body["items"])); n != 2 {
		t.Errorf("items: %s", got.raw)
	}
	// A read-scope token reads spaces but cannot change them.
	ro := w.issue(w.userID, "read", nil)
	w.expect(w.do("GET", "/api/v1/spaces/"+id, "", ro), 200, "")
	w.expect(invite(w, id, "stranger", "metadata"), 200, "")
	w.expect(w.do("PUT", "/api/v1/spaces/"+id+"/members", `{"username":"partner","access":"metadata"}`, ro), 403, CodeForbidden)
	// Removing a selection removes what it opened.
	item := list(got.body["items"])[0].(map[string]any)["id"].(string)
	w.expect(w.do("DELETE", "/api/v1/spaces/"+id+"/items/"+item, "", w.token), 200, "")
	w.expect(w.do("DELETE", "/api/v1/spaces/"+id+"/items/"+item, "", w.token), 404, "")
	w.expect(w.do("DELETE", "/api/v1/spaces/"+id+"/items/nope", "", w.token), 404, "")
}

func (w *world) partnerFolder(path string) int {
	w.t.Helper()
	var id int
	if err := w.d.Pool.QueryRow(context.Background(), `SELECT id FROM folders WHERE source_id = $1 AND path = $2`, w.pnas, path).Scan(&id); err != nil {
		w.t.Fatal(err)
	}
	return id
}
