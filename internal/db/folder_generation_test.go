package db

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"

	"github.com/VincentChalnot/cafi/internal/testdb"
)

func generationDB(t *testing.T) *DB {
	t.Helper()
	d := New(testdb.Pool(t))
	if err := d.RunMigrations(context.Background()); err != nil {
		t.Fatal(err)
	}
	return d
}

func remoteSource(t *testing.T, d *DB) int {
	t.Helper()
	uid, err := d.CreateUser(context.Background(), "u")
	if err != nil {
		t.Fatal(err)
	}
	src, err := d.CreateSource(context.Background(), uid, "nas", StrategyRemote, nil)
	if err != nil {
		t.Fatal(err)
	}
	return src
}

// The path change invalidates the folders in its own statement: a claim made
// right after it, before anyone rebuilt, finds nothing eligible, so a file of a
// project that did not exist in the old snapshot is never pulled.
func TestPathChangeInvalidatesFoldersBeforeAnyClaim(t *testing.T) {
	ctx := context.Background()
	d := generationDB(t)
	src := remoteSource(t, d)
	add := func(folder, name, hash string) int {
		id, err := d.UpsertBlob(ctx, src, hash, "text/plain", 10)
		if err != nil {
			t.Fatal(err)
		}
		if err := d.UpsertFilePath(ctx, src, folder, name, id, 1); err != nil {
			t.Fatal(err)
		}
		if err := d.EnqueueBlob(ctx, id, 10, QueuePending, "", false); err != nil {
			t.Fatal(err)
		}
		return id
	}
	notes := add("docs", "notes.txt", "notes")
	if _, err := d.RebuildFolders(ctx, src); err != nil {
		t.Fatal(err)
	}
	policy := ContentPolicy{SkipProjects: true}

	// A new project appears after the build; its files are already queued.
	add("newproj", "go.mod", "gomod")
	add("newproj", "main.go", "maingo")
	if c, err := d.ClaimPull(ctx, "t", []int{src}, policy, 1<<30); err != nil || c != nil {
		t.Fatalf("claimed %+v (%v) from a source whose folders are stale", c, err)
	}

	if _, err := d.RebuildFolders(ctx, src); err != nil {
		t.Fatal(err)
	}
	c, err := d.ClaimPull(ctx, "t", []int{src}, policy, 1<<30)
	if err != nil || c == nil || c.BlobID != notes {
		t.Fatalf("after the rebuild: %+v (%v), want the notes only", c, err)
	}
	if c, err := d.ClaimPull(ctx, "t", []int{src}, policy, 1<<30); err != nil || c != nil {
		t.Fatalf("a project file was claimed: %+v (%v)", c, err)
	}
}

// A change that raced a rebuild stays recorded, and what removed the last file
// of a source is recovered even though no live path is left to look for.
func TestStaleSourcesAreRecoveredAfterACrash(t *testing.T) {
	ctx := context.Background()
	d := generationDB(t)
	src := remoteSource(t, d)
	id, _ := d.UpsertBlob(ctx, src, "only", "text/plain", 1)
	if err := d.UpsertFilePath(ctx, src, "a", "only.txt", id, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := d.RebuildFolders(ctx, src); err != nil {
		t.Fatal(err)
	}
	if ids, err := d.SourcesNeedingFolders(ctx); err != nil || len(ids) != 0 {
		t.Fatalf("%v %v", ids, err)
	}

	// Last file gone; the process dies before anything was scheduled.
	if err := d.MarkFileDeleted(ctx, src, "a", "only.txt"); err != nil {
		t.Fatal(err)
	}
	if ids, err := d.SourcesNeedingFolders(ctx); err != nil || !reflect.DeepEqual(ids, []int{src}) {
		t.Fatalf("a source emptied by a deletion is not recovered: %v %v", ids, err)
	}
	// Deleting it again changes nothing and invalidates nothing more.
	var gen int64
	_ = d.Pool.QueryRow(ctx, `SELECT index_generation FROM sources WHERE id = $1`, src).Scan(&gen)
	if err := d.MarkFileDeleted(ctx, src, "a", "only.txt"); err != nil {
		t.Fatal(err)
	}
	var again int64
	_ = d.Pool.QueryRow(ctx, `SELECT index_generation FROM sources WHERE id = $1`, src).Scan(&again)
	if gen != again {
		t.Fatal("a repeated deletion advanced the generation")
	}

	// The rebuild publishes, but the notification to the consumers fails: it
	// stays owed, and the next start replays it until it succeeds.
	boom := errors.New("consumer down")
	if _, err := d.RebuildFoldersWithHook(ctx, src, func(context.Context, int) error { return boom }); !errors.Is(err, boom) {
		t.Fatalf("hook failure not reported: %v", err)
	}
	if n := len(foldersByPath(t, d, src)); n != 0 {
		t.Fatalf("%d folders left for an empty source", n)
	}
	if ids, _ := d.SourcesNeedingFolders(ctx); !reflect.DeepEqual(ids, []int{src}) {
		t.Fatalf("the owed notification is not recovered: %v", ids)
	}
	called := 0
	if _, err := d.RebuildFoldersWithHook(ctx, src, func(context.Context, int) error { called++; return nil }); err != nil || called != 1 {
		t.Fatalf("replay: %d %v", called, err)
	}
	if ids, _ := d.SourcesNeedingFolders(ctx); len(ids) != 0 {
		t.Fatalf("still needed after the replay: %v", ids)
	}
}

// Rebuilding while a client keeps changing the source never fails to
// serialize (it did, at publication, when the rebuild was a repeatable-read
// transaction updating the row every ingested event updates), and a change
// made during a rebuild leaves the source stale rather than falsely fresh.
func TestRebuildAmidstIngestionNeverFailsToSerialize(t *testing.T) {
	ctx := context.Background()
	d := generationDB(t)
	src := remoteSource(t, d)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range 150 {
			id, err := d.UpsertBlob(ctx, src, fmt.Sprintf("h%d", i), "text/plain", 1)
			if err == nil {
				err = d.UpsertFilePath(ctx, src, fmt.Sprintf("d%d", i%7), fmt.Sprintf("f%d", i), id, int64(i))
			}
			if err == nil {
				err = d.TouchSourceSeen(ctx, src)
			}
			if err != nil {
				t.Errorf("ingesting: %v", err)
				return
			}
		}
	}()
	for range 25 {
		if _, err := d.RebuildFolders(ctx, src); err != nil {
			t.Errorf("rebuild: %v", err)
			break
		}
	}
	wg.Wait()
	if _, err := d.RebuildFolders(ctx, src); err != nil {
		t.Fatal(err)
	}
	if ids, _ := d.SourcesNeedingFolders(ctx); len(ids) != 0 {
		t.Fatalf("stale after a quiet rebuild: %v", ids)
	}
	if got := foldersByPath(t, d, src)[""].FileCount; got != 150 {
		t.Fatalf("root counts %d files, want 150", got)
	}
}
