package db

import (
	"context"
	"testing"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/testdb"
)

func syncOf(t *testing.T, d *DB, sc authz.Scope) SyncState {
	t.Helper()
	srcs, err := d.ListSourcesWithStats(context.Background(), sc)
	if err != nil || len(srcs) != 1 {
		t.Fatalf("sources: %+v %v", srcs, err)
	}
	return srcs[0].Sync
}

// Sessions on one source make a burst: it starts with the first, counts what they record, ends with the last, and
// remembers the first failure; a new burst forgets the previous one. A restart ends what was open.
func TestSourceSyncBursts(t *testing.T) {
	ctx := context.Background()
	d := New(testdb.Pool(t))
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	userID, src := seedSource(t, d, []seedFile{{"a", "x.txt", "h1", "text/plain", 1, 1}})
	owner := authz.Compile(userID, []int{src}, nil, nil, false)

	if st := syncOf(t, d, owner); st.Active || st.StartedAt != nil || st.FinishedAt != nil || *st.FilesReceived != 0 || st.Error != nil {
		t.Fatalf("never synced: %+v", st)
	}
	if err := d.BeginSourceSync(ctx, []int{src}); err != nil {
		t.Fatal(err)
	}
	first := syncOf(t, d, owner)
	if !first.Active || first.StartedAt == nil || first.FinishedAt != nil {
		t.Fatalf("first session: %+v", first)
	}
	// A second client joins the burst: it neither restarts it nor resets the count.
	if err := d.AddSourceSyncProgress(ctx, map[int]int64{src: 5}); err != nil {
		t.Fatal(err)
	}
	if err := d.BeginSourceSync(ctx, []int{src}); err != nil {
		t.Fatal(err)
	}
	joined := syncOf(t, d, owner)
	if !joined.StartedAt.Equal(*first.StartedAt) || *joined.FilesReceived != 5 {
		t.Fatalf("a second session restarted the burst: %+v", joined)
	}
	// One of them fails; the burst goes on until the last one is over, and keeps the first failure.
	if err := d.EndSourceSync(ctx, []int{src}, "grpc canceled"); err != nil {
		t.Fatal(err)
	}
	if st := syncOf(t, d, owner); !st.Active || st.FinishedAt != nil {
		t.Fatalf("one session of two ended: %+v", st)
	}
	if err := d.EndSourceSync(ctx, []int{src}, "sqlstate 40001"); err != nil {
		t.Fatal(err)
	}
	done := syncOf(t, d, owner)
	if done.Active || done.FinishedAt == nil || done.Error == nil || *done.Error != "grpc canceled" || *done.FilesReceived != 5 {
		t.Fatalf("burst over: %+v", done)
	}
	// Closing a session nobody opened changes nothing.
	if err := d.EndSourceSync(ctx, []int{src}, "x"); err != nil {
		t.Fatal(err)
	}
	if st := syncOf(t, d, owner); st.Active || *st.Error != "grpc canceled" {
		t.Fatalf("an extra end: %+v", st)
	}
	// The next burst forgets the last one.
	if err := d.BeginSourceSync(ctx, []int{src}); err != nil {
		t.Fatal(err)
	}
	if st := syncOf(t, d, owner); !st.Active || st.Error != nil || *st.FilesReceived != 0 || st.FinishedAt != nil {
		t.Fatalf("new burst: %+v", st)
	}
	// A server that stopped leaves a session open: the next start closes it, with a reason.
	if err := d.InterruptSourceSyncs(ctx); err != nil {
		t.Fatal(err)
	}
	if st := syncOf(t, d, owner); st.Active || st.FinishedAt == nil || st.Error == nil || *st.Error != "server restarted" {
		t.Fatalf("after a restart: %+v", st)
	}
}

// A person who sees only part of a source learns the state of its scans, not how many events the whole source received.
func TestSyncCountIsHiddenFromAPartialView(t *testing.T) {
	ctx := context.Background()
	d := New(testdb.Pool(t))
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	_, src := seedSource(t, d, []seedFile{{"a/b", "x.txt", "h1", "text/plain", 1, 1}, {"c", "y.txt", "h2", "text/plain", 1, 1}})
	guest, err := d.CreateUser(ctx, "guest")
	if err != nil {
		t.Fatal(err)
	}
	if err := d.BeginSourceSync(ctx, []int{src}); err != nil {
		t.Fatal(err)
	}
	if err := d.AddSourceSyncProgress(ctx, map[int]int64{src: 7}); err != nil {
		t.Fatal(err)
	}
	part := authz.Compile(guest, nil, []authz.Grant{{SourceID: src, Prefix: "a", Perms: []authz.Perm{authz.Browse}}}, nil, false)
	st := syncOf(t, d, part)
	if !st.Active || st.StartedAt == nil || st.FilesReceived != nil {
		t.Fatalf("partial view: %+v", st)
	}
	whole := authz.Compile(guest, nil, []authz.Grant{{SourceID: src, Prefix: "", Perms: []authz.Perm{authz.Browse}}}, nil, false)
	if st := syncOf(t, d, whole); st.FilesReceived == nil || *st.FilesReceived != 7 {
		t.Fatalf("whole view: %+v", st)
	}
}
