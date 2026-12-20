package db

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"testing"

	"github.com/VincentChalnot/cafi/internal/testdb"
)

// The stored current decision of the folders (folder_current_decisions, migration 00097) is derived: whatever
// happens to a folder's history, it stays what the view current_decisions (the reference rule) gives. A random
// sequence of model verdicts, human verdicts by the owner and by somebody else, batches, undos, batch undos, file
// decisions, repeated writes (idempotent) and policy changes, with the table checked after every step.
func TestStoredCurrentDecisionsFollowTheHistory(t *testing.T) {
	ctx := context.Background()
	d := New(testdb.Pool(t))
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	owner, src := seedSource(t, d, sampleFiles)
	guest, err := d.CreateUser(ctx, "guest")
	if err != nil {
		t.Fatal(err)
	}
	paths := []string{"docs", "docs/2021", "photos", "code/app", "code"}
	kinds := []string{KindProject, KindBlock, KindMixed}
	check := func(seed int64, step int, what string) {
		t.Helper()
		n, err := d.FolderCurrentDecisionsDrift(ctx, 0)
		if err != nil {
			t.Fatal(err)
		}
		if n != 0 {
			t.Fatalf("seed %d, step %d (%s): %d folder(s) where the stored decision is not the history's", seed, step, what, n)
		}
	}
	for seed := int64(1); seed <= 12; seed++ {
		rng := rand.New(rand.NewSource(seed))
		var human []int64 // ids of human decisions, to undo
		var batches []int64
		for step := 0; step < 60; step++ {
			path := paths[rng.Intn(len(paths))]
			x := Decision{SourceID: src, NodeType: NodeFolder, Path: path, Kind: kinds[rng.Intn(len(kinds))],
				Theme: fmt.Sprint("t", rng.Intn(4)), Confidence: 0.5, Source: SrcLLM, PromptVersion: "p1", Model: "m",
				InputHash: fmt.Sprint(seed, "-", rng.Intn(25))}
			what := ""
			switch op := rng.Intn(10); op {
			case 0, 1: // a model verdict (the same input hash twice is one row)
				what = "model"
			case 2, 3, 4: // a human verdict of the owner or of somebody else, alone or in a batch
				who := owner
				if rng.Intn(3) == 0 {
					who = guest
				}
				x.Source, x.DecidedBy, what = SrcHuman, &who, "human"
				if rng.Intn(2) == 0 {
					b, err := d.NextBatchID(ctx)
					if err != nil {
						t.Fatal(err)
					}
					batches = append(batches, b)
					x.BatchID = &b
					what = "human in a batch"
				}
			case 5: // a decision on a file, which is not a folder's
				x.NodeType, what = "file", "file"
			case 6: // a policy change
				pol := []string{"last_writer", "owner_priority"}[rng.Intn(2)]
				if _, err := d.Pool.Exec(ctx, `UPDATE sources SET decision_policy = $2 WHERE id = $1`, src, pol); err != nil {
					t.Fatal(err)
				}
				check(seed, step, "policy "+pol)
				continue
			case 7, 8: // an undo by somebody (refused for most: the node moved on, or it is not theirs)
				if len(human) > 0 {
					id := human[rng.Intn(len(human))]
					who := []int{owner, guest}[rng.Intn(2)]
					_, _ = d.UndoDecision(ctx, ownerScope(t, d, who), id, who)
				}
				check(seed, step, "undo")
				continue
			default: // a batch undo
				if len(batches) > 0 {
					_, _ = d.UndoBatch(ctx, ownerScope(t, d, owner), batches[rng.Intn(len(batches))], owner)
				}
				check(seed, step, "batch undo")
				continue
			}
			id, inserted, err := d.InsertDecision(ctx, x)
			if err != nil {
				t.Fatal(err)
			}
			if inserted && x.Source == SrcHuman {
				human = append(human, id)
			}
			check(seed, step, what)
		}
	}

	// The rebuild gives back what the triggers keep, and repairs a table that was changed by hand.
	var before int64
	if err := d.Pool.QueryRow(ctx, `SELECT count(*) FROM folder_current_decisions`).Scan(&before); err != nil || before == 0 {
		t.Fatalf("the random runs left %d stored decisions (%v): the test checks nothing", before, err)
	}
	if _, err := d.Pool.Exec(ctx, `DELETE FROM folder_current_decisions WHERE path = 'docs'`); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Pool.Exec(ctx, `UPDATE folder_current_decisions SET decision_id = (SELECT min(id) FROM decisions WHERE node_type = 'folder')
		WHERE path = 'photos'`); err != nil {
		t.Fatal(err)
	}
	if n, _ := d.FolderCurrentDecisionsDrift(ctx, 0); n == 0 {
		t.Fatal("a hand-made change is not seen by the check")
	}
	if _, err := d.RebuildFolderCurrentDecisions(ctx, 0); err != nil {
		t.Fatal(err)
	}
	if n, err := d.FolderCurrentDecisionsDrift(ctx, 0); err != nil || n != 0 {
		t.Fatalf("after the rebuild: %d, %v", n, err)
	}
	var after int64
	if err := d.Pool.QueryRow(ctx, `SELECT count(*) FROM folder_current_decisions`).Scan(&after); err != nil || after != before {
		t.Errorf("the rebuild keeps %d rows, the triggers kept %d (%v)", after, before, err)
	}
}

// Two transactions that decide the same folder at once: the stored winner is the later decision, not whichever
// transaction finished its trigger last.
func TestStoredCurrentDecisionOfAFolderDecidedConcurrently(t *testing.T) {
	ctx := context.Background()
	d := New(testdb.Pool(t))
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	owner, src := seedSource(t, d, sampleFiles)
	for round := 0; round < 20; round++ {
		path := fmt.Sprint("race/", round)
		var wg sync.WaitGroup
		for w := 0; w < 8; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 5; i++ {
					if _, _, err := d.InsertDecision(ctx, Decision{SourceID: src, NodeType: NodeFolder, Path: path, Kind: KindBlock,
						Theme: "x", Confidence: 1, Source: SrcHuman, DecidedBy: &owner, InputHash: fmt.Sprint(w, "-", i)}); err != nil {
						t.Error(err)
					}
				}
			}()
		}
		wg.Wait()
	}
	if n, err := d.FolderCurrentDecisionsDrift(ctx, 0); err != nil || n != 0 {
		t.Fatalf("after concurrent writers: %d folder(s) differ from the history (%v)", n, err)
	}
}
