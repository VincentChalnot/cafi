// Package fixtures generates a deterministic, seeded directory tree that looks
// like a messy personal home directory, together with a manifest of the
// labels a correct indexer/classifier is expected to produce for it.
//
// The manifest is the test oracle for later milestones (folder tree and
// statistics, project detection, duplicates, content extraction,
// classification). Its format is documented in docs/fixtures.md.
package fixtures

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
)

// ManifestVersion is bumped whenever the manifest format changes in a way
// that a consumer must notice.
const ManifestVersion = 1

// Node kinds, as defined by the classification deliverable.
const (
	KindProject       = "project"
	KindThematicBlock = "thematic_block"
	KindMixed         = "mixed"
)

// Project categories.
const (
	CategoryCode     = "code"
	CategoryCreative = "creative"
	CategoryOther    = "other"
)

// Project marker confidence levels.
const (
	// ConfidenceHigh: a strong marker identifies the project.
	ConfidenceHigh = "high"
	// ConfidenceLow: only a weak marker (e.g. a lone Makefile) exists; the
	// directory must be sent to review.
	ConfidenceLow = "low"
	// ConfidenceNone: a human would call it a project but no marker exists.
	ConfidenceNone = "none"
)

// Group kinds.
const (
	GroupExact = "exact"
	GroupNear  = "near"
)

// Manifest is the oracle for one generated tree.
type Manifest struct {
	Version int    `json:"version"`
	Seed    uint64 `json:"seed"`
	// Profile names the corpus profile (medium, large); absent for the
	// historical tree, which is the small profile.
	Profile string `json:"profile,omitempty"`
	// Dirs lists every directory of the tree (the root is the empty path),
	// sorted by path.
	Dirs []*DirLabel `json:"dirs"`
	// Files lists every regular file, sorted by path.
	Files []*FileLabel `json:"files"`
	// Groups lists exact and near duplicate groups, sorted by id.
	Groups []*Group `json:"groups"`
}

// DirLabel is the expected label of a directory.
type DirLabel struct {
	// Path is relative to the tree root, slash-separated, no leading or
	// trailing slash. The root is "".
	Path string `json:"path"`
	// Kind is project, thematic_block or mixed. Empty for a directory that
	// lives inside a project (see InsideProject): the project is classified
	// as a whole and its content is not.
	Kind string `json:"kind,omitempty"`
	// Theme is the expected theme, in French. Empty for mixed directories.
	Theme string `json:"theme,omitempty"`
	// ThemeAliases are acceptable alternative spellings or synonyms.
	ThemeAliases []string `json:"theme_aliases,omitempty"`
	// GenericName is true when the directory name carries no information
	// ("Nouveau dossier", "tmp", "Téléchargements"...).
	GenericName bool `json:"generic_name,omitempty"`
	// Protected is true for subtrees Cafi must never rearrange (Photos/).
	Protected bool `json:"protected,omitempty"`
	// Excluded is true for directories removed by the default exclusion
	// rules (git internals except .git/HEAD, node_modules, @eaDir, #recycle, caches...). They and
	// everything below them are ignored by the statistics.
	Excluded bool `json:"excluded,omitempty"`
	// InsideProject is the path of the topmost enclosing project root, for
	// directories strictly below a project root.
	InsideProject string `json:"inside_project,omitempty"`
	// DependencyDir is the name of the dependency directory (vendor,
	// node_modules, bower_components…) this directory is or is below. Markers
	// in it make no project, its files are not indexed, and the directory is
	// not classified.
	DependencyDir string `json:"dependency_dir,omitempty"`
	// Project describes a project root (Kind == project).
	Project *ProjectLabel `json:"project,omitempty"`
	// Subproject describes a nested project root. The topmost project wins
	// the classification; nested roots are only noted.
	Subproject *ProjectLabel `json:"subproject,omitempty"`
	// DirectFileCount is the number of non-excluded files directly in the
	// directory.
	DirectFileCount int `json:"direct_file_count"`
	// FileCount is the number of non-excluded files below the directory,
	// recursively.
	FileCount int `json:"file_count"`
	// TotalSize is the sum of the sizes of those files, in bytes.
	TotalSize int64 `json:"total_size"`
}

// ProjectLabel describes a project root.
type ProjectLabel struct {
	// Type is the ecosystem or tool: go, node, rust, premiere, blender...
	Type     string `json:"type"`
	Category string `json:"category"`
	// Markers are the files or directories, relative to the project root,
	// that identify it. Empty when ConfidenceNone.
	Markers []string `json:"markers"`
	// MarkerDetectable is false when no marker exists and only a reader of
	// the content can tell it is a project.
	MarkerDetectable bool   `json:"marker_detectable"`
	Confidence       string `json:"confidence"`
	// ReviewReason is why a low-confidence project is flagged when it is not
	// the weakness of its marker: "dependency dir without manifest" for a folder
	// known only by the vendor/ (or node_modules/…) in it, whose Markers are
	// that directory.
	ReviewReason string `json:"review_reason,omitempty"`
	// Subprojects lists the nested project roots (full paths from the tree
	// root). Only set on the topmost project.
	Subprojects []string `json:"subprojects,omitempty"`
}

// FileLabel is the expected label of a regular file.
type FileLabel struct {
	Path  string `json:"path"`
	Size  int64  `json:"size"`
	Mtime int64  `json:"mtime"`
	// Blake3 is the lowercase hex BLAKE3 of the full content.
	Blake3 string `json:"blake3"`
	// MimeSniffed is what net/http.DetectContentType returns for the first
	// 512 bytes, i.e. what the client reports today.
	MimeSniffed string `json:"mime_sniffed"`
	// Excluded is true when the file is below an excluded directory.
	Excluded bool `json:"excluded,omitempty"`
	// MisleadingExtension is true when the real format differs from what the
	// extension announces; TrueType then names the real format.
	MisleadingExtension bool   `json:"misleading_extension,omitempty"`
	TrueType            string `json:"true_type,omitempty"`
	// ImageID identifies the underlying picture: files with the same
	// ImageID are the same picture (copy, resize, recompression...), files
	// with different ImageIDs must never be grouped.
	ImageID string `json:"image_id,omitempty"`
	// Variant names how the file was derived from the original picture.
	Variant string `json:"variant,omitempty"`
	// ExactGroup and NearGroup reference Groups.
	ExactGroup string `json:"exact_group,omitempty"`
	NearGroup  string `json:"near_group,omitempty"`
	// PDF is set on real PDF documents.
	PDF *PDFLabel `json:"pdf,omitempty"`
	// Broken names how a deliberately damaged file is broken (see the Broken*
	// constants). Extraction, previews and decoders are expected to fail on it
	// or to yield nothing; it must never take the pipeline down.
	Broken string `json:"broken,omitempty"`
}

// PDFLabel describes a PDF document.
type PDFLabel struct {
	Pages int `json:"pages"`
	// TextLayer is true when the text can be extracted without OCR.
	TextLayer bool `json:"text_layer"`
	// ExpectedWords are lowercase words that extraction (text layer) or OCR
	// (scan) must recover.
	ExpectedWords []string `json:"expected_words"`
}

// Group is a set of duplicate files.
type Group struct {
	ID      string   `json:"id"`
	Kind    string   `json:"kind"`
	Members []string `json:"members"`
}

// Write stores the manifest as indented JSON.
func (m *Manifest) Write(path string) error {
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o644)
}

// LoadManifest reads a manifest written by Write.
func LoadManifest(path string) (*Manifest, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("decoding manifest %s: %w", path, err)
	}
	if m.Version != ManifestVersion {
		return nil, fmt.Errorf("manifest %s has version %d, want %d", path, m.Version, ManifestVersion)
	}
	return &m, nil
}

// Dir returns the label of the directory at path, or nil.
func (m *Manifest) Dir(path string) *DirLabel {
	i := sort.Search(len(m.Dirs), func(i int) bool { return m.Dirs[i].Path >= path })
	if i < len(m.Dirs) && m.Dirs[i].Path == path {
		return m.Dirs[i]
	}
	return nil
}

// File returns the label of the file at path, or nil.
func (m *Manifest) File(path string) *FileLabel {
	i := sort.Search(len(m.Files), func(i int) bool { return m.Files[i].Path >= path })
	if i < len(m.Files) && m.Files[i].Path == path {
		return m.Files[i]
	}
	return nil
}

// Projects returns the labels of all top-level project roots.
func (m *Manifest) Projects() []*DirLabel {
	var out []*DirLabel
	for _, d := range m.Dirs {
		if d.Kind == KindProject {
			out = append(out, d)
		}
	}
	return out
}

// ExclusionPatterns are gitignore-style patterns that remove exactly what the
// manifest marks as excluded (the default exclusion rules of the plan). A
// scan that uses them as its ignore file indexes the manifest's non-excluded
// files, so statistics can be compared with the manifest.
func ExclusionPatterns() []string {
	// Of git internals only HEAD is kept: a directory has no row of its own in
	// the index, and ".git/HEAD" is how a .git marker stays visible.
	return []string{"**/.git/*", "!**/.git/HEAD", "node_modules/", "target/", "__pycache__/", "@eaDir/", `\#recycle/`}
}
