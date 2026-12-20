package embed

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/VincentChalnot/cafi/internal/db"
)

// Only 400, 413 and 422 say the text is wrong; the other client errors say the
// service is not available to this worker (credentials, a missing route).
func TestOnlyInvalidInputStatusesRejectTheText(t *testing.T) {
	for status, want := range map[int]string{
		400: "rejected", 413: "rejected", 422: "rejected",
		401: "transient", 403: "transient", 404: "transient", 405: "transient", 414: "transient", 415: "transient", 424: "transient",
		408: "transient", 425: "transient", 429: "transient", 500: "transient", 502: "transient", 503: "transient", 504: "transient",
	} {
		err := error(&RequestError{Status: status})
		if got := Rejected(err); got != (want == "rejected") {
			t.Errorf("HTTP %d: Rejected = %v", status, got)
		}
		if got := Transient(err); got != (want == "transient") {
			t.Errorf("HTTP %d: Transient = %v", status, got)
		}
	}
}

// A service that answers 401, 403 or 404 to everything (credentials, a route
// that is gone) is not a verdict on the blobs: no bisection, one request, the
// rows go back to pending without an attempt, and the error is returned as is.
func TestAServiceAnsweringNotFoundIsPolledNotAFailure(t *testing.T) {
	for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			s := newStack(t)
			var blobs []int
			for _, name := range []string{"a", "b", "c"} {
				// 3 blobs, 12 chunks: three requests at a batch size of 4, more if it were bisected.
				blobs = append(blobs, s.content(name+".txt", "plaintext", strings.Repeat("Une phrase de longueur fixe. ", 40)))
			}
			var calls atomic.Int32
			svc := s.serviceAt(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				calls.Add(1)
				http.Error(w, "refused", status)
			}))
			_, err := svc.RunOnce(context.Background())
			var re *RequestError
			if err == nil || !Transient(err) || Rejected(err) || !errors.As(err, &re) || re.Status != status {
				t.Fatalf("RunOnce: %v", err)
			}
			if n := calls.Load(); n != 1 {
				t.Errorf("%d requests, want exactly 1 (no bisection)", n)
			}
			for _, blob := range blobs {
				if st, attempts, e := s.queue(blob); st != db.EmbedPending || attempts != 0 || e != "" {
					t.Errorf("blob %d: %s, %d attempts, %q", blob, st, attempts, e)
				}
			}
			if s.count(`SELECT count(*) FROM blob_embeddings`) != 0 {
				t.Error("vectors were stored")
			}
		})
	}
}

// A 422 on one chunk is still isolated: its blob fails, its neighbours are embedded.
func TestA422IsIsolatedToItsBlob(t *testing.T) {
	s := newStack(t)
	good1 := s.content("g1.txt", "plaintext", "bon texte numéro un")
	bad := s.content("bad.txt", "plaintext", "un texte avec POISON dedans")
	good2 := s.content("g2.txt", "plaintext", "bon texte numéro deux")
	fake := s.fake.Handler()
	svc := s.serviceAt(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), "POISON") {
			http.Error(w, "input validation error", http.StatusUnprocessableEntity)
			return
		}
		r.Body = io.NopCloser(strings.NewReader(string(body)))
		fake.ServeHTTP(w, r)
	}))
	if _, err := svc.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, b := range []int{good1, good2} {
		if st, _, _ := s.queue(b); st != db.EmbedDone {
			t.Errorf("good blob %d: %s", b, st)
		}
	}
	if st, _, e := s.queue(bad); st != db.EmbedFailed || !strings.Contains(e, "422") {
		t.Errorf("bad blob: %s %q", st, e)
	}
}
