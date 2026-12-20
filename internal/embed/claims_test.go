package embed

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
)

// vectors builds the chunks worker would store for a blob's current blocks.
func (s *stack) vectors(blob int) []db.ChunkVector {
	s.t.Helper()
	blocks, err := s.d.BlocksToEmbed(context.Background(), []int{blob}, nil)
	if err != nil {
		s.t.Fatal(err)
	}
	var out []db.ChunkVector
	for _, b := range blocks {
		out = append(out, db.ChunkVector{ContentID: b.ID, Chunk: 0, Start: 0, End: len([]rune(b.Text)), Vec: make([]float32, dim)})
	}
	return out
}

func (s *stack) claimOne(blob int) db.EmbedClaim {
	s.t.Helper()
	claims, err := s.d.ClaimEmbedBatch(context.Background(), "w", s.svc.Model.ID, 10)
	if err != nil || len(claims) != 1 || claims[0].BlobID != blob {
		s.t.Fatalf("claim: %v %v", claims, err)
	}
	return claims[0]
}

func TestAStaleEmbeddingWorkerCannotOverwriteTheNewerClaim(t *testing.T) {
	ctx := context.Background()
	for name, stale := range map[string]func(*stack, db.EmbedClaim, []db.ChunkVector) error{
		"success": func(s *stack, c db.EmbedClaim, v []db.ChunkVector) error {
			return s.d.StoreEmbeddings(ctx, c, s.svc.Model.ID, v)
		},
		"failure": func(s *stack, c db.EmbedClaim, _ []db.ChunkVector) error {
			_, err := s.d.FailEmbed(ctx, c, time.Minute, 3, db.ClassOther, "late failure")
			return err
		},
		"hard failure": func(s *stack, c db.EmbedClaim, _ []db.ChunkVector) error {
			return s.d.HardFailEmbed(ctx, c, db.ClassOther, "late failure")
		},
		"release": func(s *stack, c db.EmbedClaim, _ []db.ChunkVector) error {
			if err := s.d.ReleaseEmbed(ctx, []db.EmbedClaim{c}, 0); err != nil {
				return err
			}
			return db.ErrLostEmbedClaim // a release of a lost claim is a silent no-op
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := newStack(t)
			blob := s.content("a.txt", "plaintext", "premier bloc")
			a := s.claimOne(blob)
			staleVectors := s.vectors(blob)
			// More text arrives while A is working: the row is reset to pending.
			s.store(blob, "plaintext", "premier bloc", "second bloc, plus riche")
			b := s.claimOne(blob)
			if a.ClaimID == b.ClaimID {
				t.Fatal("two leases share a claim id")
			}
			if err := s.d.StoreEmbeddings(ctx, b, s.svc.Model.ID, s.vectors(blob)); err != nil {
				t.Fatal(err)
			}
			if err := stale(s, a, staleVectors); !errors.Is(err, db.ErrLostEmbedClaim) {
				t.Fatalf("the stale worker was not refused: %v", err)
			}
			if st, attempts, e := s.queue(blob); st != db.EmbedDone || attempts != 0 || e != "" {
				t.Errorf("B's outcome was overwritten: %s %d %q", st, attempts, e)
			}
			if got := s.count(`SELECT count(*) FROM blob_embeddings e JOIN blob_content c ON c.id = e.content_id WHERE c.blob_id = $1`, blob); got != 2 {
				t.Errorf("B's %d vectors did not survive", got)
			}
		})
	}
}

func TestEmbedBacklogDryRunAndLimitUseOneCandidateSet(t *testing.T) {
	s := newStack(t)
	ctx := context.Background()
	oldModel := s.svc.Model
	s.content("old.txt", "plaintext", "queued for the active model")
	missing := s.content("missing.txt", "plaintext", "content stored before any queue row")
	if _, err := s.d.Pool.Exec(ctx, `DELETE FROM embed_queue WHERE blob_id = $1`, missing); err != nil {
		t.Fatal(err)
	}
	// Configuration B is recorded but nothing activates it.
	if found, err := s.d.FindModel(ctx, "model-b"); err != nil || found != nil {
		t.Fatalf("unknown model: %v %v", found, err)
	}
	if n, err := s.d.CountEmbeddingCandidates(ctx, 0, 0); err != nil || n != 2 {
		t.Fatalf("dry run with an unrecorded model: %d %v", n, err)
	}
	b, err := s.d.EnsureModel(ctx, "model-b", dim, true)
	if err != nil {
		t.Fatal(err)
	}
	for limit, want := range map[int]int64{0: 2, 1: 1, 2: 2, 5: 2} {
		if n, err := s.d.CountEmbeddingCandidates(ctx, b.ID, limit); err != nil || n != want {
			t.Errorf("dry run, limit %d: %d %v", limit, n, err)
		}
	}
	if active, _ := s.d.ActiveModel(ctx); active.ID != oldModel.ID {
		t.Errorf("a dry run changed the active model: %+v", active)
	}
	if got := s.count(`SELECT count(*) FROM embed_queue WHERE model_id = $1`, b.ID); got != 0 {
		t.Errorf("a dry run queued %d rows", got)
	}
	// The same bound applies to the real enqueue, whatever mix of rows it meets.
	if n, err := s.d.EnqueueEmbeddings(ctx, b.ID, 1); err != nil || n != 1 {
		t.Fatalf("enqueue --limit 1: %d %v", n, err)
	}
	if got := s.count(`SELECT count(*) FROM embed_queue WHERE model_id = $1`, b.ID); got != 1 {
		t.Errorf("%d rows queued for B with --limit 1", got)
	}
	if n, err := s.d.EnqueueEmbeddings(ctx, b.ID, 1); err != nil || n != 1 {
		t.Fatalf("second pass: %d %v", n, err)
	}
	if n, err := s.d.EnqueueEmbeddings(ctx, b.ID, 0); err != nil || n != 0 {
		t.Fatalf("nothing is left to queue: %d %v", n, err)
	}
}
