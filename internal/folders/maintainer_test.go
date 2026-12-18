package folders

import (
	"context"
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
		blob, _ := d.UpsertBlob(ctx, "hash-"+code, "text/plain", 10)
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
	st, err := d.GetSourceFolderState(ctx, uid, "a")
	if err != nil || st.FoldersBuiltAt == nil {
		t.Fatalf("source a not built: %+v %v", st, err)
	}
	if st, _ := d.GetSourceFolderState(ctx, uid, "b"); st.FoldersBuiltAt != nil {
		t.Error("source b was rebuilt although nobody asked")
	}

	// Backfill picks up what was never built, and only that.
	if err := m.Backfill(ctx); err != nil {
		t.Fatal(err)
	}
	if err := m.WaitIdle(ctx); err != nil {
		t.Fatal(err)
	}
	if st, _ := d.GetSourceFolderState(ctx, uid, "b"); st.FoldersBuiltAt == nil {
		t.Error("backfill did not build source b")
	}
	f, err := d.GetFolderByPath(ctx, uid, "b", "dir/sub")
	if err != nil || f.FileCount != 1 || f.TotalSize != 10 {
		t.Errorf("backfilled folder: %+v %v", f, err)
	}
	if ids, _ := d.SourcesNeedingFolders(ctx); len(ids) != 0 {
		t.Errorf("still needing folders: %v", ids)
	}
}
