package indexer

import (
	"context"
	"strings"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/processors"
)

// Priority orders the queue (lower first). Informative files first: documents
// and text before images before audio and video, and within each class the
// small before the large, so the queue drains in file count quickly and large
// media trickle in behind (spec 04 §8). The queue's own ORDER BY adds the exact
// size as a tie-break.
func Priority(mime string, size int64) int {
	m := strings.ToLower(mime)
	class := 100
	switch {
	case strings.HasPrefix(m, "text/"), m == "application/pdf", strings.Contains(m, "officedocument"),
		strings.Contains(m, "opendocument"), m == "application/json", m == "application/xml", strings.HasSuffix(m, "+xml"):
		class = 10
	case strings.HasPrefix(m, "image/"):
		class = 60
	case strings.HasPrefix(m, "audio/"), strings.HasPrefix(m, "video/"):
		class = 120
	}
	bucket := 80
	switch {
	case size < 64<<10:
		bucket = 0
	case size < 1<<20:
		bucket = 8
	case size < 16<<20:
		bucket = 16
	case size < 256<<20:
		bucket = 32
	}
	return class + bucket
}

// Plan decides what happens to a new blob: queued with a priority when some
// processor matches, otherwise skipped at once so the queue reflects reality.
func Plan(cfg *processors.Config, ref db.BlobRef) (status string, priority int, reason string) {
	status, priority, reason, _ = PlanWith(cfg, ref, nil)
	return status, priority, reason
}

// PlanWith is Plan when previews are made: a blob of a type previews are made of is worth pulling even if no
// processor matches it (previewOnly: the row only makes the previews).
func PlanWith(cfg *processors.Config, ref db.BlobRef, pv PreviewMaker) (status string, priority int, reason string, previewOnly bool) {
	if len(cfg.For(processors.Subject{MIME: ref.Mime, Size: ref.Size, Filename: ref.Filename})) == 0 {
		if pv != nil && pv.Previewable(ref.Mime) {
			return db.QueuePending, Priority(ref.Mime, ref.Size), "", true
		}
		return db.QueueSkipped, 0, db.SkipNoProcessor, false
	}
	return db.QueuePending, Priority(ref.Mime, ref.Size), "", false
}

// PreviewMaker makes the previews of a file while its bytes are at hand (internal/previews).
type PreviewMaker interface {
	// Previewable: files of this claimed MIME type may be worth previews.
	Previewable(mime string) bool
	// Pregenerate makes and keeps the previews of a verified file.
	Pregenerate(ctx context.Context, blake3, path, mime string, size int64) error
	// Has: the previews of this blob are all made.
	Has(blake3, mime string) bool
}
