package indexer

import "context"

// ImportedContent answers whether text that another tool already extracted
// (Sist2, Immich: milestone C3) exists for a blob. OCR runs only when there is
// neither a text layer nor imported text, so this is what lets the imports
// spare the server its slowest processor.
//
// kinds are "text" and "ocr". The importers (C3) provide the real
// implementation over their tables; until then NoImported is used, and tests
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
