package embed

import (
	"context"
	"strings"
	"testing"
)

// The dashboard learns whether the embedding service answers from the workers' own batches: nothing is recorded
// before one ran, a refusal to answer is "down" with a fixed sentence (never the service's text), and an answer is
// "up" again, with since moving only when the state changes.
func TestTheEmbeddingServiceStateFollowsTheBatches(t *testing.T) {
	s := newStack(t)
	ctx := context.Background()
	if st, err := s.d.GetEmbeddingServiceState(ctx); err != nil || st != nil {
		t.Fatalf("before any batch: %v %v", st, err)
	}
	blob := s.content("a.txt", "plaintext", "texte à vectoriser")
	s.fake.SetAvailable(false)
	if _, err := s.svc.RunOnce(ctx); err == nil {
		t.Fatal("RunOnce with the service down succeeded")
	}
	down, err := s.d.GetEmbeddingServiceState(ctx)
	if err != nil || down == nil || down.State != "down" || down.LastOKAt != nil || down.LastError == nil || *down.LastError != "embedding service unavailable" {
		t.Fatalf("after a failed batch: %+v %v", down, err)
	}
	if down.Endpoint == nil || strings.ContainsAny(*down.Endpoint, "?@") || strings.Count(*down.Endpoint, "/") != 2 {
		t.Fatalf("endpoint is scheme and host only: %v", down.Endpoint)
	}

	s.fake.SetAvailable(true)
	// The released row waits a fraction of the poll interval; it is not what is tested here.
	if _, err := s.d.Pool.Exec(ctx, `UPDATE embed_queue SET available_after = now() WHERE blob_id = $1`, blob); err != nil {
		t.Fatal(err)
	}
	if s.run() != 1 {
		t.Fatalf("the blob %d was not embedded once the service answered", blob)
	}
	up, err := s.d.GetEmbeddingServiceState(ctx)
	if err != nil || up == nil || up.State != "up" || up.LastOKAt == nil || up.LastError != nil || up.Since.Before(down.Since) {
		t.Fatalf("after an answered batch: %+v %v", up, err)
	}
	// Still up on the next batch: the state is not rewritten within the minute, and since does not move.
	s.content("b.txt", "plaintext", "autre texte")
	s.run()
	again, _ := s.d.GetEmbeddingServiceState(ctx)
	if again.State != "up" || !again.Since.Equal(up.Since) {
		t.Fatalf("since moved without a change: %+v then %+v", up, again)
	}
}
