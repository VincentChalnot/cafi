package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/auth"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/download"
	"github.com/VincentChalnot/cafi/internal/fixtures"
	"github.com/VincentChalnot/cafi/internal/httpapi"
	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
	"github.com/VincentChalnot/cafi/internal/server"
	"github.com/VincentChalnot/cafi/internal/staging"
	"github.com/VincentChalnot/cafi/internal/testdb"
	"github.com/VincentChalnot/cafi/internal/webauth"
	"google.golang.org/grpc"
)

// spaceStack is the whole path of a download: a real client (scan, then daemon)
// attached to the real gRPC server, the relay it feeds, and the HTTP API that
// opens downloads on that same relay for the members of a space.
type spaceStack struct {
	t          *testing.T
	base       string
	relay      *download.Relay
	source     int
	owner      string
	content    string // web token of a member with content access
	metadata   string // web token of a member with metadata access
	grpcAddr   string
	token      string
	chunkStore *staging.Transient
	// skew moves the server's clock forward: the per-user download budget (30 a minute) refills.
	skew *atomic.Int64
	// localSource is a source the server reads from its own disk (chunked stacks with a localRoot).
	localSource int
}

// spaceOpts selects what the stack serves downloads with: by default the
// whole-file path of the relay; chunked, a staging store, the chunked relay
// and the server's own disk for a local source.
type spaceOpts struct {
	chunked   bool
	localRoot string
}

type apiResponse struct {
	status int
	header http.Header
	raw    []byte
}

func (r apiResponse) code() string {
	var b struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	_ = json.Unmarshal(r.raw, &b)
	return b.Error.Code
}

func (s *spaceStack) do(method, path, body, token string) apiResponse {
	s.t.Helper()
	req, err := http.NewRequest(method, s.base+path, strings.NewReader(body))
	if err != nil {
		s.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		s.t.Fatal(err)
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	return apiResponse{status: res.StatusCode, header: res.Header, raw: raw}
}

func (s *spaceStack) expect(r apiResponse, status int, code string) {
	s.t.Helper()
	if r.status != status || (code != "" && r.code() != code) {
		s.t.Fatalf("status %d code %q, want %d %q: %s", r.status, r.code(), status, code, r.raw)
	}
}

func startSpaceStack(t *testing.T) (*spaceStack, *db.DB, int) {
	return startSpaceStackWith(t, spaceOpts{})
}

func startSpaceStackWith(t *testing.T, so spaceOpts) (*spaceStack, *db.DB, int) {
	t.Helper()
	ctx := context.Background()
	database := db.New(testdb.Pool(t))
	if err := database.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	var ids [3]int
	for i, name := range []string{"vincent", "partner", "guest"} {
		id, err := database.CreateUser(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
	}
	source, err := database.CreateSource(ctx, ids[0], "home", db.StrategyRemote, nil)
	if err != nil {
		t.Fatal(err)
	}
	secret, hash, err := auth.GenerateSecret()
	if err != nil {
		t.Fatal(err)
	}
	tokenID, err := database.CreateToken(ctx, ids[0], "machine", hash, "9999-12-31T23:59:59Z")
	if err != nil {
		t.Fatal(err)
	}
	granted := []int{source}
	localSource := 0
	if so.localRoot != "" {
		if localSource, err = database.CreateSource(ctx, ids[0], "lcl", db.StrategyLocal, &so.localRoot); err != nil {
			t.Fatal(err)
		}
		granted = append(granted, localSource)
	}
	if err := database.AddTokenSources(ctx, tokenID, granted); err != nil {
		t.Fatal(err)
	}

	ropts := download.Options{MaxBytes: 8 << 20, Stall: 5 * time.Second, Timeout: 20 * time.Second}
	var store *staging.Transient
	if so.chunked {
		if store, err = staging.Open(filepath.Join(t.TempDir(), "staging"), 4*envWindow*envGroup); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.Close() })
		ropts.Store, ropts.Group, ropts.Window = store, envGroup, envWindow
	}
	relay := download.NewRelay(ropts)
	var downloads download.Service = relay
	if store != nil {
		downloads = download.NewLocal(database.LocalSourceRoot, store, relay, envGroup, envWindow)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.StreamInterceptor(auth.NewInterceptor(database).StreamInterceptor()))
	indexer := server.NewIndexerServer(database, false)
	indexer.Relay = relay
	cafiv1.RegisterIndexerServer(srv, indexer)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	jwtSecret := strings.Repeat("acceptance-secret-", 3)
	verifier, err := webauth.NewVerifier(database, jwtSecret)
	if err != nil {
		t.Fatal(err)
	}
	var skew atomic.Int64
	httpSrv := httptest.NewServer(httpapi.New(httpapi.Config{
		DB: database, Verifier: verifier, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		RateLimit: 1000, RateBurst: 1000, Downloads: downloads,
		Now: func() time.Time { return time.Now().Add(time.Duration(skew.Load())) },
	}).Handler())
	t.Cleanup(httpSrv.Close)
	issue := func(user int) string {
		jwt, _, err := webauth.Issue(ctx, database, jwtSecret, user, "acceptance", "admin", time.Hour, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		return jwt
	}
	return &spaceStack{
		t: t, base: httpSrv.URL, relay: relay, source: source, grpcAddr: lis.Addr().String(), token: auth.FormatToken(tokenID, secret),
		owner: issue(ids[0]), content: issue(ids[1]), metadata: issue(ids[2]), localSource: localSource, chunkStore: store, skew: &skew,
	}, database, source
}

// A member of a space downloads an original from the owner's machine through
// the relay: the real client scans and serves, the real server indexes and
// relays, the HTTP API authorizes by the space and never by the path.
func TestSpaceMembersDownloadThroughTheLiveClient(t *testing.T) {
	st, database, source := startSpaceStack(t)

	// A fixture file of the generated tree: its indexed identity is what the relay verifies.
	root := filepath.Join(t.TempDir(), "home")
	m, err := fixtures.Generate(root, 42)
	if err != nil {
		t.Fatal(err)
	}
	var pick *fixtures.FileLabel
	for _, f := range m.Files {
		if !f.Excluded && f.Size > 0 && f.Size < 1<<20 && (pick == nil || f.Size > pick.Size) {
			pick = f
		}
	}
	if pick == nil {
		t.Fatal("the fixture tree has no file to download")
	}
	abs := filepath.Join(root, filepath.FromSlash(pick.Path))
	original, err := os.ReadFile(abs)
	if err != nil {
		t.Fatal(err)
	}

	useMachine(t, filepath.Join(t.TempDir(), "cafi.db"), st.grpcAddr, st.token)
	runCLI(t, sourceAddCmd(), "home", root)
	if err := runScan(context.Background(), scanOptions{Parallelism: 1}); err != nil {
		t.Fatal(err)
	}

	// The owner shares exactly this file version and invites two people.
	var fileID string
	folder, name := filepath.ToSlash(filepath.Dir(pick.Path)), filepath.Base(pick.Path)
	if folder == "." {
		folder = ""
	}
	if err := database.Pool.QueryRow(context.Background(),
		`SELECT version_id::text FROM file_paths WHERE source_id = $1 AND folder = $2 AND filename = $3 AND deleted_at IS NULL`,
		source, folder, name).Scan(&fileID); err != nil {
		t.Fatalf("the scan did not index %s: %v", pick.Path, err)
	}
	r := st.do("POST", "/api/v1/spaces", `{"name":"Papers"}`, st.owner)
	st.expect(r, 200, "")
	var sp struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(r.raw, &sp); err != nil {
		t.Fatal(err)
	}
	st.expect(st.do("POST", "/api/v1/spaces/"+sp.ID+"/items", fmt.Sprintf(`{"file_id":%q}`, fileID), st.owner), 200, "")
	invite := func(user, access string) {
		st.expect(st.do("PUT", "/api/v1/spaces/"+sp.ID+"/members", fmt.Sprintf(`{"username":%q,"access":%q}`, user, access), st.owner), 200, "")
	}
	invite("partner", "content")
	invite("guest", "metadata")

	// The owner's machine attaches: the daemon is the only holder of the bytes.
	attach := func() (stop func()) {
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { _ = keepAttached(ctx, false); close(done) }()
		waitAvailable(t, st.relay, source, true)
		return func() { cancel(); <-done }
	}
	stop := attach()
	defer func() { stop() }()

	url := "/api/v1/files/" + fileID
	// Content access: the verified original, as an attachment.
	st.expect(st.do("GET", url+"/availability", "", st.content), 200, "")
	if av := st.do("GET", url+"/availability", "", st.content); !strings.Contains(string(av.raw), `"available":true`) {
		t.Errorf("availability: %s", av.raw)
	}
	dl := st.do("GET", url+"/download", "", st.content)
	st.expect(dl, 200, "")
	if string(dl.raw) != string(original) {
		t.Errorf("the download is %d bytes, want the %d bytes of the original", len(dl.raw), len(original))
	}
	if !strings.HasPrefix(dl.header.Get("Content-Disposition"), "attachment") || dl.header.Get("X-Content-Type-Options") != "nosniff" {
		t.Errorf("download headers: %v", dl.header)
	}

	// Metadata access names the file and nothing more: no bytes, no probing of the owner's machine.
	st.expect(st.do("GET", url+"/download", "", st.metadata), 403, httpapi.CodeContentForbidden)
	st.expect(st.do("GET", url+"/availability", "", st.metadata), 403, httpapi.CodeContentForbidden)

	// A file that changed since it was indexed is never released under the old identity.
	changed := append([]byte(nil), original...)
	changed[0] ^= 0xff
	if err := os.WriteFile(abs, changed, 0o644); err != nil {
		t.Fatal(err)
	}
	st.expect(st.do("GET", url+"/download", "", st.content), 409, httpapi.CodeOriginalChanged)
	if err := os.WriteFile(abs, original, 0o644); err != nil {
		t.Fatal(err)
	}
	st.expect(st.do("GET", url+"/download", "", st.content), 200, "")

	// The owner's machine goes away: the member is told the source is offline, not that the file is gone.
	stop()
	stop = func() {}
	waitAvailable(t, st.relay, source, false)
	st.expect(st.do("GET", url+"/download", "", st.content), 503, httpapi.CodeSourceOffline)
	if av := st.do("GET", url+"/availability", "", st.content); av.status != 200 || !strings.Contains(string(av.raw), `"available":false`) {
		t.Errorf("offline availability: %d %s", av.status, av.raw)
	}

	// A revoked membership reaches nothing, whether or not the machine is there.
	stop = attach()
	st.expect(st.do("GET", url+"/download", "", st.content), 200, "")
	var partnerID int
	if err := database.Pool.QueryRow(context.Background(), `SELECT id FROM users WHERE username = 'partner'`).Scan(&partnerID); err != nil {
		t.Fatal(err)
	}
	st.expect(st.do("DELETE", fmt.Sprintf("/api/v1/spaces/%s/members/%d", sp.ID, partnerID), "", st.owner), 200, "")
	st.expect(st.do("GET", url+"/download", "", st.content), 404, httpapi.CodeFileNotFound)
	st.expect(st.do("GET", url+"/availability", "", st.content), 404, httpapi.CodeFileNotFound)
}
