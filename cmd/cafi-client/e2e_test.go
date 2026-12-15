package main

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/VincentChalnot/cafi/internal/auth"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/fixtures"
	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
	"github.com/VincentChalnot/cafi/internal/server"
	"github.com/VincentChalnot/cafi/internal/testdb"
	"google.golang.org/grpc"
)

// End to end: fixtures -> real client scan -> real gRPC server -> PostgreSQL.
// The index must hold exactly what the manifest says, and a rescan must be a
// no-op for the database too. Uses DATABASE_URL when set, else a container.
func TestScanFixturesEndToEnd(t *testing.T) {
	ctx := context.Background()
	database := db.New(testdb.Pool(t))
	if err := database.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	secret, hash, err := auth.GenerateSecret()
	if err != nil {
		t.Fatal(err)
	}
	userID, err := database.CreateUser(ctx, "vincent")
	if err != nil {
		t.Fatal(err)
	}
	sourceID, err := database.CreateSource(ctx, userID, "home", 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	tokenID, err := database.CreateToken(ctx, userID, "t", hash, "9999-12-31T23:59:59Z")
	if err != nil {
		t.Fatal(err)
	}
	if err := database.AddTokenSources(ctx, tokenID, []int{sourceID}); err != nil {
		t.Fatal(err)
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.StreamInterceptor(auth.NewInterceptor(database).StreamInterceptor()))
	cafiv1.RegisterIndexerServer(srv, server.NewIndexerServer(database, false))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	root := filepath.Join(t.TempDir(), "home")
	m, err := fixtures.Generate(root, 42)
	if err != nil {
		t.Fatal(err)
	}
	useMachine(t, filepath.Join(t.TempDir(), "cafi.db"), lis.Addr().String(), auth.FormatToken(tokenID, secret))
	runCLI(t, sourceAddCmd(), "home", root)
	if err := scan(false); err != nil {
		t.Fatal(err)
	}

	rows, err := database.QueryFilePaths(ctx, []int{sourceID}, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != len(m.Files) {
		t.Fatalf("index has %d paths, fixtures have %d files", len(rows), len(m.Files))
	}
	distinct := map[string]bool{}
	for _, f := range m.Files {
		distinct[f.Blake3] = true
	}
	for _, r := range rows {
		path := r.Filename
		if r.Folder != "" {
			path = r.Folder + "/" + r.Filename
		}
		f := m.File(path)
		if f == nil {
			t.Fatalf("indexed path %q is not in the manifest", path)
		}
		if r.Blake3 != f.Blake3 || r.Size != f.Size || r.Mtime != f.Mtime {
			t.Errorf("%s: indexed %s/%d/%d, manifest %s/%d/%d", path, r.Blake3, r.Size, r.Mtime, f.Blake3, f.Size, f.Mtime)
		}
	}
	var blobs int
	if err := database.Pool.QueryRow(ctx, `SELECT count(*) FROM blobs`).Scan(&blobs); err != nil {
		t.Fatal(err)
	}
	if blobs != len(distinct) {
		t.Errorf("%d blobs, fixtures have %d distinct contents (%d exact-duplicate groups)", blobs, len(distinct), countGroups(m, fixtures.GroupExact))
	}

	// A rescan changes nothing; a deletion is mirrored.
	if err := scan(false); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(root, "Notes", "todo.txt")); err != nil {
		t.Fatal(err)
	}
	if err := scan(false); err != nil {
		t.Fatal(err)
	}
	rows, err = database.QueryFilePaths(ctx, []int{sourceID}, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != len(m.Files)-1 {
		t.Errorf("after deleting one file the index has %d paths, want %d", len(rows), len(m.Files)-1)
	}
}

func countGroups(m *fixtures.Manifest, kind string) int {
	n := 0
	for _, g := range m.Groups {
		if g.Kind == kind {
			n++
		}
	}
	return n
}
