package fixtures

import "fmt"

// Profile is the size of a generated corpus.
type Profile string

// Corpus profiles. Small is the historical hand-written tree (docs/fixtures.md)
// and stays the default: other code and tests rely on its exact content. Medium
// and large add the same tree a generated bulk (bulk.go) that scales it up.
const (
	ProfileSmall  Profile = "small"
	ProfileMedium Profile = "medium"
	ProfileLarge  Profile = "large"
)

// Profiles lists the profile names, smallest first.
var Profiles = []Profile{ProfileSmall, ProfileMedium, ProfileLarge}

// Options configure GenerateWith.
type Options struct {
	Seed uint64
	// Profile selects the corpus size; the zero value is ProfileSmall.
	Profile Profile
	// Broken adds the deliberately damaged files (broken.go) to a small
	// corpus. The medium and large profiles always include them.
	Broken bool
}

// bulkScale holds the counts the bulk areas are generated with. They are design
// parameters of the profiles, chosen from measurements (docs/decisions.md D276),
// not properties of the product.
type bulkScale struct {
	// Photo library: years of events, photos per event (a share has variants and copies).
	photoYears, eventsPerYear, photosPerEvent int
	// Documents: years of invoices and statements for every supplier.
	paperYears int
	// Flat folders with many direct children.
	phoneDump, downloadsDump, scanDump int
	// A folder of many small sub-folders (a customer file per directory).
	manyDirs int
	// Code and creative projects, and the number of source files of a project (up to).
	projects, filesPerProject, creative int
	// Deep nesting: chains of folders and their depth.
	chains, chainDepth int
	// Archives (zip), and scanned PDFs that need OCR.
	zips, ocrScans int
}

var scales = map[Profile]*bulkScale{
	ProfileMedium: {
		photoYears: 6, eventsPerYear: 8, photosPerEvent: 24,
		paperYears: 4,
		phoneDump:  600, downloadsDump: 500, scanDump: 400, manyDirs: 120,
		projects: 40, filesPerProject: 24, creative: 8,
		chains: 4, chainDepth: 14,
		zips: 40, ocrScans: 6,
	},
	ProfileLarge: {
		photoYears: 12, eventsPerYear: 24, photosPerEvent: 40,
		paperYears: 9,
		phoneDump:  6000, downloadsDump: 5000, scanDump: 4000, manyDirs: 3000,
		projects: 240, filesPerProject: 60, creative: 40,
		chains: 12, chainDepth: 26,
		zips: 400, ocrScans: 20,
	},
}

// scale returns the bulk parameters of the profile, nil for the historical tree.
func (p Profile) scale() (*bulkScale, error) {
	switch p {
	case "", ProfileSmall:
		return nil, nil
	case ProfileMedium, ProfileLarge:
		return scales[p], nil
	}
	return nil, fmt.Errorf("fixtures: unknown profile %q (want small, medium or large)", p)
}
