package classify

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path"
	"sort"
	"strings"
	"time"

	"github.com/VincentChalnot/cafi/internal/aiconfig"
	"github.com/VincentChalnot/cafi/internal/db"
)

// SummaryVersion is bumped whenever the shape or the sampling of the summary
// changes, so decisions made on a different summary are told apart.
const SummaryVersion = 1

// Summary is everything the model sees about a folder: bounded in size
// whatever the folder holds, deterministic for a given state of the index.
type Summary struct {
	Version int    `json:"summary_version"`
	Source  string `json:"source"`
	// Path is the folder path from the source root, each segment marked
	// informative or generic (a generic name tells nothing about the content).
	Path       []Segment      `json:"path"`
	Stats      Stats          `json:"stats"`
	FileNames  []string       `json:"file_names_sample,omitempty"`
	Subfolders *Subfolders    `json:"subfolders,omitempty"`
	Excerpts   []ExcerptEntry `json:"text_excerpts,omitempty"`
	Project    *ProjectInfo   `json:"project_detection,omitempty"`
	// DependencyDirs are the dependency directories (vendor, node_modules…)
	// below the folder, by name and count only: what is in them is nobody's
	// work and is left out of every figure and list above.
	DependencyDirs []DependencyInfo `json:"dependency_dirs,omitempty"`
	Vocabulary     []string         `json:"theme_vocabulary,omitempty"`
	Examples       []Example        `json:"corrected_examples,omitempty"`
}

// DependencyInfo names the dependency directories of one name below a folder.
type DependencyInfo struct {
	Name        string `json:"name"`
	Directories int    `json:"directories"`
	Files       int64  `json:"files"`
}

// Stats are the figures of the folder. The files of its dependency directories
// are not in them (see Summary.DependencyDirs).
type Stats struct {
	FilesHere  int64    `json:"files_here"`
	FilesTotal int64    `json:"files_total"`
	Subfolders int      `json:"subfolder_count"`
	SizeMB     int64    `json:"size_mb"`
	Types      []string `json:"top_types,omitempty"`
	OldestFile string   `json:"oldest_file,omitempty"`
	NewestFile string   `json:"newest_file,omitempty"`
}

// Subfolders lists the direct sub-folders with the decision already taken on
// them (bottom-up: they are decided before their parent).
type Subfolders struct {
	Shown int        `json:"shown"`
	Items []SubEntry `json:"items"`
}

// SubEntry is one sub-folder.
type SubEntry struct {
	Name        string `json:"name"`
	Informative bool   `json:"informative_name"`
	Files       int64  `json:"files"`
	// DependencyDir marks a dependency directory: counted, never decided.
	DependencyDir bool   `json:"dependency_dir,omitempty"`
	Decision      *Known `json:"decision,omitempty"`
}

// Known is a decision already taken on a node.
type Known struct {
	Kind       string  `json:"kind"`
	Theme      string  `json:"theme,omitempty"`
	Confidence float64 `json:"confidence"`
	Source     string  `json:"source"`
}

// ExcerptEntry is the beginning of the text of a file.
type ExcerptEntry struct {
	File string `json:"file"`
	Text string `json:"text"`
}

// ProjectInfo is the project detection result (C2), given to the model as
// evidence, not as an order.
type ProjectInfo struct {
	Detected    bool     `json:"detected"`
	Type        string   `json:"type,omitempty"`
	Category    string   `json:"category,omitempty"`
	Confidence  string   `json:"confidence,omitempty"`
	Markers     []string `json:"markers,omitempty"`
	Subprojects int      `json:"nested_projects,omitempty"`
	// ReviewReason is why the detection is only a guess when it is not the
	// weakness of the markers: "dependency dir without manifest".
	ReviewReason string `json:"review_reason,omitempty"`
}

// Example is a decision a human took on a similar folder.
type Example struct {
	Folder string   `json:"folder"`
	Kind   string   `json:"kind"`
	Theme  string   `json:"theme,omitempty"`
	Why    []string `json:"reasons,omitempty"`
}

// Render is the JSON text of the summary, the user message of the request.
func (s *Summary) Render() string {
	b, _ := json.Marshal(s)
	return string(b)
}

// Hash identifies what the model saw: with the prompt version and the model, it
// is the key of idempotence.
func (s *Summary) Hash() string {
	h := sha256.Sum256([]byte(s.Render()))
	return hex.EncodeToString(h[:16])
}

// Fit shrinks the summary until it renders within maxChars: the least valuable
// parts go first (excerpts, then the sample of names, then the sub-folders,
// then the examples). Names of the path and the stats always stay.
func (s *Summary) Fit(maxChars int) {
	steps := []func() bool{
		func() bool { return halveExcerptText(s) },
		func() bool { return dropLast(&s.Excerpts) },
		func() bool { return halveNames(s) },
		func() bool { return halveSubfolders(s) },
		func() bool { return dropLast(&s.Examples) },
		func() bool { return dropLast(&s.Vocabulary) },
	}
	for len(s.Render()) > maxChars {
		progressed := false
		for _, step := range steps {
			if step() {
				progressed = true
				if len(s.Render()) <= maxChars {
					return
				}
			}
		}
		if !progressed {
			return
		}
	}
}

func halveExcerptText(s *Summary) bool {
	changed := false
	for i := range s.Excerpts {
		if r := []rune(s.Excerpts[i].Text); len(r) > 60 {
			s.Excerpts[i].Text = string(r[:len(r)/2]) + "…"
			changed = true
		}
	}
	return changed
}

func dropLast[T any](v *[]T) bool {
	if len(*v) == 0 {
		return false
	}
	*v = (*v)[:len(*v)-1]
	return true
}

func halveNames(s *Summary) bool {
	if len(s.FileNames) <= 3 {
		return false
	}
	s.FileNames = s.FileNames[:len(s.FileNames)/2]
	return true
}

func halveSubfolders(s *Summary) bool {
	if s.Subfolders == nil || len(s.Subfolders.Items) <= 3 {
		return false
	}
	s.Subfolders.Items = s.Subfolders.Items[:len(s.Subfolders.Items)/2]
	s.Subfolders.Shown = len(s.Subfolders.Items)
	return true
}

// SampleNames picks up to n names that represent the files: every extension
// gets a share of the places in proportion to its files (at least one while
// places last), and inside an extension the names are spread evenly through the
// sorted list so the sample covers the whole range, not just its beginning.
func SampleNames(files []db.SampleFile, n int) []string {
	if n <= 0 || len(files) == 0 {
		return nil
	}
	groups := map[string][]string{}
	for _, f := range files {
		ext := strings.ToLower(path.Ext(f.Filename))
		groups[ext] = append(groups[ext], f.Filename)
	}
	exts := make([]string, 0, len(groups))
	for e := range groups {
		exts = append(exts, e)
	}
	sort.Slice(exts, func(i, j int) bool {
		if len(groups[exts[i]]) != len(groups[exts[j]]) {
			return len(groups[exts[i]]) > len(groups[exts[j]])
		}
		return exts[i] < exts[j]
	})
	if len(exts) > n {
		exts = exts[:n]
	}
	// Largest remainder allocation with a floor of one.
	quota := make(map[string]int, len(exts))
	total := 0
	for _, e := range exts {
		total += len(groups[e])
	}
	left := n
	type rem struct {
		ext string
		r   float64
	}
	var rems []rem
	for _, e := range exts {
		share := float64(n) * float64(len(groups[e])) / float64(total)
		q := max(int(share), 1)
		q = min(q, len(groups[e]))
		quota[e] = q
		left -= q
		rems = append(rems, rem{e, share - float64(q)})
	}
	sort.SliceStable(rems, func(i, j int) bool { return rems[i].r > rems[j].r })
	for left > 0 {
		moved := false
		for _, r := range rems {
			if left > 0 && quota[r.ext] < len(groups[r.ext]) {
				quota[r.ext]++
				left--
				moved = true
			}
		}
		if !moved {
			break
		}
	}
	for left < 0 { // the floor of one overshot: take back from the biggest quotas
		best := ""
		for _, e := range exts {
			if quota[e] > 1 && (best == "" || quota[e] > quota[best]) {
				best = e
			}
		}
		if best == "" {
			break
		}
		quota[best]--
		left++
	}
	var out []string
	for _, e := range exts {
		names := groups[e]
		q := quota[e]
		for i := 0; i < q; i++ {
			out = append(out, clip(names[(2*i+1)*len(names)/(2*q)], 80))
		}
	}
	sort.Strings(out)
	return out
}

func clip(s string, n int) string {
	if r := []rune(s); len(r) > n {
		return string(r[:n-1]) + "…"
	}
	return s
}

// Builder builds summaries.
type Builder struct {
	DB    *db.DB
	Namer *Namer
	Cfg   aiconfig.Classify
}

// Build assembles the summary of a folder. Vocabulary and Examples are left to
// the caller (they depend on the embedder and on the taxonomy).
func (b *Builder) Build(ctx context.Context, f *db.Folder) (*Summary, error) {
	cfg := b.Cfg.Summary
	s := &Summary{Version: SummaryVersion, Source: f.SourceCode, Path: b.Namer.Segments(f.Path)}
	if s.Path == nil {
		s.Path = []Segment{}
	}
	uses, err := b.DB.DependencyUses(ctx, f)
	if err != nil {
		return nil, err
	}
	// The dependency directories are named and counted, and taken out of the figures.
	total, size, mimes := f.FileCount, f.TotalSize, f.MimeCounts
	if len(uses) > 0 {
		mimes = make(map[string]int64, len(f.MimeCounts))
		for m, n := range f.MimeCounts {
			mimes[m] = n
		}
		for _, u := range uses {
			total, size = total-u.Files, size-u.Size
			for m, n := range u.Mimes {
				if mimes[m] -= n; mimes[m] <= 0 {
					delete(mimes, m)
				}
			}
			s.DependencyDirs = append(s.DependencyDirs, DependencyInfo{Name: u.Name, Directories: u.Dirs, Files: u.Files})
		}
	}
	st := Stats{FilesHere: f.DirectFileCount, FilesTotal: total, Subfolders: f.FolderCount, SizeMB: size >> 20}
	st.Types = topTypes(mimes, 8)
	if f.MinMtime != nil {
		st.OldestFile = day(*f.MinMtime)
	}
	if f.MaxMtime != nil {
		st.NewestFile = day(*f.MaxMtime)
	}
	s.Stats = st

	files, err := b.DB.FolderFileList(ctx, f, 20000)
	if err != nil {
		return nil, err
	}
	s.FileNames = SampleNames(files, cfg.SampleNames)

	if f.FolderCount > 0 {
		kids, err := b.Children(ctx, f, cfg.Children)
		if err != nil {
			return nil, err
		}
		sub := &Subfolders{}
		for _, k := range kids {
			e := SubEntry{Name: k.Folder.Name, Informative: !b.Namer.Generic(k.Folder.Name), Files: k.Folder.FileCount, DependencyDir: k.Folder.DependencyDir != nil}
			if d := k.Decision; d != nil {
				e.Decision = &Known{Kind: d.Kind, Theme: d.Theme, Confidence: round2(d.Confidence), Source: d.Source}
			}
			sub.Items = append(sub.Items, e)
		}
		sub.Shown = len(sub.Items)
		s.Subfolders = sub
	}

	if cfg.Excerpts > 0 && f.DirectFileCount > 0 {
		ex, err := b.DB.FolderExcerpts(ctx, f, cfg.Excerpts, cfg.ExcerptChars)
		if err != nil {
			return nil, err
		}
		for _, e := range ex {
			s.Excerpts = append(s.Excerpts, ExcerptEntry{File: clip(e.Filename, 80), Text: e.Text})
		}
	}

	switch {
	case f.Project != nil && f.Project.Role == "root":
		p := &ProjectInfo{Detected: true, Markers: f.Project.Markers, Subprojects: f.Project.SubprojectCount}
		p.Type, p.Category, p.Confidence = deref(f.Project.Type), deref(f.Project.Category), deref(f.Project.Confidence)
		p.ReviewReason = deref(f.Project.ReviewReason)
		s.Project = p
	default:
		s.Project = &ProjectInfo{}
	}
	return s, nil
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func day(unix int64) string { return time.Unix(unix, 0).UTC().Format("2006-01-02") }

func round2(f float64) float64 { return float64(int(f*100+0.5)) / 100 }

func topTypes(m map[string]int64, n int) []string {
	type kv struct {
		k string
		v int64
	}
	var l []kv
	for k, v := range m {
		l = append(l, kv{k, v})
	}
	sort.Slice(l, func(i, j int) bool {
		if l[i].v != l[j].v {
			return l[i].v > l[j].v
		}
		return l[i].k < l[j].k
	})
	if len(l) > n {
		l = l[:n]
	}
	out := make([]string, len(l))
	for i, e := range l {
		out[i] = fmt.Sprintf("%s: %d", e.k, e.v)
	}
	return out
}

// ChildInfo is a direct sub-folder with the decision taken on it, if any.
type ChildInfo struct {
	Folder   db.Folder
	Decision *db.Decision
}

// Children lists the biggest direct sub-folders (up to limit) with their
// decisions.
func (b *Builder) Children(ctx context.Context, f *db.Folder, limit int) ([]ChildInfo, error) {
	kids, err := b.DB.ListChildFoldersUnscoped(ctx, f.ID, "-file_count", limit, 0)
	if err != nil {
		return nil, err
	}
	decisions, err := b.DB.ChildDecisions(ctx, f, limit*2+50)
	if err != nil {
		return nil, err
	}
	byPath := make(map[string]*db.Decision, len(decisions))
	for i := range decisions {
		byPath[decisions[i].Path] = &decisions[i]
	}
	out := make([]ChildInfo, len(kids))
	for i, k := range kids {
		out[i] = ChildInfo{Folder: k, Decision: byPath[k.Path]}
	}
	return out, nil
}
