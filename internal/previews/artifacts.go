package previews

import (
	"context"
	"errors"
	"io"
	"os"
	"strings"
)

// kindsFor are the renditions made while a file's bytes are at hand: the one a card shows and the larger one.
func kindsFor(typ string) []Kind {
	switch typ {
	case typeImage:
		return []Kind{Thumb, Preview}
	case typePDF:
		return []Kind{Page, Preview}
	case typeVideo:
		return []Kind{Poster, Preview}
	}
	return nil
}

// Previewable reports whether a file of this claimed MIME type may be worth previews (the bytes decide in the end).
func (s *Service) Previewable(mime string) bool {
	m := strings.ToLower(strings.TrimSpace(strings.SplitN(mime, ";", 2)[0]))
	switch m {
	case "image/jpeg", "image/png", "image/gif", "image/webp", "image/bmp", "image/tiff", "application/pdf":
		return true
	}
	return strings.HasPrefix(m, "video/")
}

// PreviewableMIMEs are the patterns of Previewable, for the queries that look for blobs still to do.
func PreviewableMIMEs() []string {
	return []string{"image/jpeg", "image/png", "image/gif", "image/webp", "image/bmp", "image/tiff", "application/pdf", "video/"}
}

// Has reports whether the previews of a blob of this MIME type are all made already.
func (s *Service) Has(b3, mime string) bool {
	typ := typeOfMIME(mime)
	for _, k := range kindsFor(typ) {
		if !s.artifacts.has(artifactKey(b3, k)) {
			return false
		}
	}
	return typ != ""
}

func typeOfMIME(mime string) string {
	m := strings.ToLower(strings.TrimSpace(strings.SplitN(mime, ";", 2)[0]))
	switch {
	case m == "application/pdf":
		return typePDF
	case strings.HasPrefix(m, "video/"):
		return typeVideo
	case strings.HasPrefix(m, "image/"):
		return typeImage
	}
	return ""
}

// Pregenerate makes and keeps the previews of a file whose bytes the caller has just verified (a blob pulled into
// staging, or read from a local source): they are the only ones that can ever be made for a file the server cannot
// read again. They go to the artifact store, which is never evicted; when its quota is used up nothing more is
// made (ErrQuota). A type or a tool previews are not made of is not an error: nothing is made.
func (s *Service) Pregenerate(ctx context.Context, b3, path, mime string, size int64) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	head := make([]byte, 512)
	n, _ := io.ReadFull(f, head)
	_ = f.Close()
	typ := sniff(head[:n])
	limit := s.cfg.MaxInput
	switch typ {
	case typePDF:
		limit = s.cfg.MaxPDF
	case typeVideo:
		limit = s.cfg.MaxVideo
	}
	if typ == "" || size > limit {
		return nil
	}
	select {
	case s.sem <- struct{}{}:
		defer func() { <-s.sem }()
	case <-ctx.Done():
		return ctx.Err()
	}
	var first error
	for _, k := range kindsFor(typ) {
		key := artifactKey(b3, k)
		if s.artifacts.has(key) {
			continue
		}
		data, err := s.renderFile(ctx, path, b3, size, typ, k)
		if err != nil {
			if ue := (*UnavailableError)(nil); errors.As(err, &ue) || errors.Is(err, ErrTooLarge) {
				continue
			}
			if first == nil {
				first = err
			}
			continue
		}
		if err := s.artifacts.put(key, data); err != nil {
			return err
		}
	}
	return first
}

// PruneArtifacts deletes the previews of blobs that have no live path any more, and reports how many files went.
func (s *Service) PruneArtifacts(ctx context.Context) (int, error) {
	byBlob := map[string][]string{}
	s.artifacts.each(func(name string, _ int64) {
		if len(name) >= 64 {
			byBlob[name[:64]] = append(byBlob[name[:64]], name)
		}
	})
	var hashes []string
	for h := range byBlob {
		hashes = append(hashes, h)
	}
	removed := 0
	for i := 0; i < len(hashes); i += 500 {
		chunk := hashes[i:min(i+500, len(hashes))]
		rows, err := s.pool.Query(ctx, `SELECT b.blake3 FROM blobs b WHERE b.blake3 = ANY($1)
			AND EXISTS (SELECT 1 FROM file_paths fp WHERE fp.blob_id = b.id AND fp.deleted_at IS NULL)`, chunk)
		if err != nil {
			return removed, err
		}
		live := map[string]bool{}
		for rows.Next() {
			var h string
			if err := rows.Scan(&h); err != nil {
				rows.Close()
				return removed, err
			}
			live[h] = true
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return removed, err
		}
		for _, h := range chunk {
			if live[h] {
				continue
			}
			for _, name := range byBlob[h] {
				s.artifacts.remove(name)
				removed++
			}
		}
	}
	return removed, nil
}
