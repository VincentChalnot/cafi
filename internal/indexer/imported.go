package indexer

import (
	"context"

	"github.com/VincentChalnot/cafi/internal/db"
)

// ImportedContent answers whether text that another tool already extracted
// (Sist2, Immich: milestone C3) exists for a blob. OCR runs only when there is
// neither a text layer nor imported text, so this is what lets the imports
// spare the server its slowest processor.
//
// kinds are "text" and "ocr". The importers (C3) provide the real
// implementation over their tables (DBImported); NoImported is the default for
// callers without importers, and tests
// use StaticImported.
type ImportedContent interface {
	Has(ctx context.Context, blobID int, kinds []string) (bool, error)
}

// NoImported knows no imported content.
type NoImported struct{}

// Has implements ImportedContent.
func (NoImported) Has(context.Context, int, []string) (bool, error) { return false, nil }

// StaticImported is a fixed answer per blob id: the kinds available for it.
type StaticImported map[int][]string

// Has implements ImportedContent.
func (s StaticImported) Has(_ context.Context, blobID int, kinds []string) (bool, error) {
	for _, have := range s[blobID] {
		for _, want := range kinds {
			if have == want {
				return true, nil
			}
		}
	}
	return false, nil
}

// DBImported answers from the tables the importers fill (C3, migration 00020):
// a blob has imported content when a matched imported file of any import points
// at it and carries text of one of the kinds.
type DBImported struct{ DB *db.DB }

// Has implements ImportedContent.
func (i DBImported) Has(ctx context.Context, blobID int, kinds []string) (bool, error) {
	var ok bool
	err := i.DB.Pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM imported_files f
			JOIN imported_texts t ON t.imported_file_id = f.id
			WHERE f.blob_id = $1 AND f.status = 'matched' AND t.kind = ANY($2) AND t.char_count > 0)`,
		blobID, kinds).Scan(&ok)
	return ok, err
}
