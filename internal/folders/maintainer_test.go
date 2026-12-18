package folders

import (
	"context"
	"github.com/VincentChalnot/cafi/internal/authz/authztest"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/testdb"
)

func TestMaintainerRebuildsScheduledSourcesAndBackfills(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	d := db.New(testdb.Pool(t))
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	uid, _ := d.CreateUser(ctx, "vincent")
	var sources []int
	for _, code := range []string{"a", "b"} {
		id, err := d.CreateSource(ctx, uid, code, 0, nil)
		if err != nil {
			t.Fatal(err)
		}
		blob, _ := d.UpsertBlob(ctx, id, "hash-"+code, "text/plain", 10)
		if err := d.UpsertFilePath(ctx, id, "dir/sub", "f.txt", blob, 100); err != nil {
			t.Fatal(err)
		}
		sources = append(sources, id)
	}

	m := NewMaintainer(d, 10*time.Millisecond)
	go m.Run(ctx)

	// Explicit requests are coalesced and processed.
	m.Schedule(sources[0])
	m.Schedule(sources[0])
	if err := m.WaitIdle(ctx); err != nil {
		t.Fatal(err)
	}
	st, err := d.GetSourceFolderState(ctx, authztest.Scope(t, d, uid), "a")
	if err != nil || st.FoldersBuiltAt == nil {
		t.Fatalf("source a not built: %+v %v", st, err)
	}
	if st, _ := d.GetSourceFolderState(ctx, authztest.Scope(t, d, uid), "b"); st.FoldersBuiltAt != nil {
		t.Error("source b was rebuilt although nobody asked")
	}

	// Backfill picks up what was never built, and only that.
	if err := m.Backfill(ctx); err != nil {
		t.Fatal(err)
	}
	if err := m.WaitIdle(ctx); err != nil {
		t.Fatal(err)
	}
	if st, _ := d.GetSourceFolderState(ctx, authztest.Scope(t, d, uid), "b"); st.FoldersBuiltAt == nil {
		t.Error("backfill did not build source b")
	}
	f, err := d.GetFolderByPath(ctx, authztest.Scope(t, d, uid), "b", "dir/sub")
	if err != nil || f.FileCount != 1 || f.TotalSize != 10 {
		t.Errorf("backfilled folder: %+v %v", f, err)
	}
	if ids, _ := d.SourcesNeedingFolders(ctx); len(ids) != 0 {
		t.Errorf("still needing folders: %v", ids)
	}
}

func TestMaintainerTellsWhenASourceWasRebuilt(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	d := db.New(testdb.Pool(t))
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	uid, _ := d.CreateUser(ctx, "vincent")
	id, _ := d.CreateSource(ctx, uid, "a", 0, nil)
	blob, _ := d.UpsertBlob(ctx, id, "h", "text/plain", 10)
	_ = d.UpsertFilePath(ctx, id, "dir", "f.txt", blob, 100)

	m := NewMaintainer(d, 10*time.Millisecond)
	got := make(chan int, 4)
	m.OnRebuilt(func(_ context.Context, sourceID int) error {
		// What the callback sees is the rebuilt state.
		if f, err := d.GetFolderByPath(ctx, authztest.Scope(t, d, uid), "a", "dir"); err != nil || f.FileCount != 1 {
			t.Errorf("not rebuilt yet: %v", err)
		}
		got <- sourceID
		return nil
	})
	go m.Run(ctx)
	m.Schedule(id)
	if sid := <-got; sid != id {
		t.Errorf("source %d", sid)
	}
	if err := m.Refresh(ctx, id); err != nil {
		t.Fatal(err)
	}
	if sid := <-got; sid != id {
		t.Errorf("refresh: source %d", sid)
	}
}
