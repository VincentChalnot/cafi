package indexer

import (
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
	if len(cfg.For(processors.Subject{MIME: ref.Mime, Size: ref.Size, Filename: ref.Filename})) == 0 {
		return db.QueueSkipped, 0, db.SkipNoProcessor
	}
	return db.QueuePending, Priority(ref.Mime, ref.Size), ""
}
