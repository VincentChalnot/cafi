// Package markers is the declarative table of project markers: the file names,
// extensions and directory names whose presence in a folder says it is the root
// of a project (an ecosystem manifest, a creative tool's project file, a
// version-control directory…), with the rules that turn them into a verdict:
// priorities when a folder matches several types, weak markers, and markers
// that only count in company ("a .blend with assets", "a .tex with a .bib").
//
// The default table is embedded (default.yaml) and extended by a configuration
// file (CAFI_MARKERS_FILE, same format). Everything here works on names alone:
// detection never reads file contents.
package markers

import (
	"bytes"
	_ "embed"
	"fmt"
	"os"
	"path"
	"sort"
	"strings"

	"gopkg.in/yaml.v3"
)

//go:embed default.yaml
var defaultYAML []byte

// Categories of a project.
const (
	CategoryCode     = "code"
	CategoryCreative = "creative"
	CategoryOther    = "other"
)

// Confidence levels of a verdict.
const (
	ConfidenceHigh = "high"
	// ConfidenceLow: only weak markers: the folder goes to review.
	ConfidenceLow = "low"
)

// Requires lists what a rule needs, besides its own marker, to apply: any one
// of the listed files (by name or extension), directories (by name), or any
// sub-directory at all.
type Requires struct {
	Names     []string `yaml:"names" json:"names,omitempty"`
	Exts      []string `yaml:"exts" json:"exts,omitempty"`
	Dirs      []string `yaml:"dirs" json:"dirs,omitempty"`
	AnySubdir bool     `yaml:"any_subdir" json:"any_subdir,omitempty"`
}

// Rule is one entry of the table.
type Rule struct {
	ID       string `yaml:"id" json:"id"`
	Type     string `yaml:"type" json:"type"`
	Category string `yaml:"category" json:"category"`
	Priority int    `yaml:"priority" json:"priority"`
	Weak     bool   `yaml:"weak" json:"weak,omitempty"`
	// Names are exact file names, Exts file extensions (with the dot), Dirs
	// directory names, DirExts directory extensions. All case-insensitive.
	Names    []string  `yaml:"names" json:"names,omitempty"`
	Exts     []string  `yaml:"exts" json:"exts,omitempty"`
	Dirs     []string  `yaml:"dirs" json:"dirs,omitempty"`
	DirExts  []string  `yaml:"dir_exts" json:"dir_exts,omitempty"`
	Requires *Requires `yaml:"requires" json:"requires,omitempty"`
}

// DependencyDir is the name of a directory that holds installed or vendored
// dependencies, not the user's own work (vendor, node_modules…). A project
// marker found at or below one never makes a project of its own.
//
// Some names are too common to be taken on faith ("vendor" is also a folder of
// supplier invoices, "packages" of a JavaScript monorepo's own packages): such
// a directory is a dependency directory only when one of the conditions holds.
// With no condition, the name is enough.
type DependencyDir struct {
	// Name is the directory name, case-insensitive, no slash.
	Name string `yaml:"name" json:"name"`
	// Type is the project type this directory suggests for its parent when no
	// marker below says better ("node" for node_modules).
	Type string `yaml:"type" json:"type,omitempty"`
	// NextTo: the directory counts when its parent folder is itself marked as a
	// project of one of these types (php, go, dotnet…).
	NextTo []string `yaml:"next_to" json:"next_to,omitempty"`
	// ContainsProjects: the directory counts when a project marker (a strong
	// one) lies somewhere below it, as in a vendor tree of packages.
	ContainsProjects bool `yaml:"contains_projects" json:"contains_projects,omitempty"`
}

// Conditional reports whether the name alone is not enough.
func (d DependencyDir) Conditional() bool { return len(d.NextTo) > 0 || d.ContainsProjects }

// UnmarshalYAML accepts a bare name ("node_modules") or a mapping.
func (d *DependencyDir) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind == yaml.ScalarNode {
		*d = DependencyDir{Name: n.Value}
		return nil
	}
	if n.Kind != yaml.MappingNode {
		return fmt.Errorf("line %d: a dependency directory is a name or a mapping", n.Line)
	}
	for i := 0; i+1 < len(n.Content); i += 2 {
		switch k := n.Content[i].Value; k {
		case "name", "type", "next_to", "contains_projects":
		default:
			return fmt.Errorf("line %d: dependency directory field %q not known (name, type, next_to, contains_projects)", n.Content[i].Line, k)
		}
	}
	type plain DependencyDir
	var v plain
	if err := n.Decode(&v); err != nil {
		return err
	}
	*d = DependencyDir(v)
	return nil
}

func (d *DependencyDir) validate() error {
	if strings.TrimSpace(d.Name) == "" || strings.ContainsAny(d.Name, "/\\") {
		return fmt.Errorf("dependency directory %q: give a directory name, without a slash", d.Name)
	}
	for _, t := range d.NextTo {
		if strings.TrimSpace(t) == "" {
			return fmt.Errorf("dependency directory %q: empty project type in next_to", d.Name)
		}
	}
	return nil
}

func (d *DependencyDir) normalize() {
	d.Name, d.Type = strings.ToLower(strings.TrimSpace(d.Name)), strings.ToLower(strings.TrimSpace(d.Type))
	d.NextTo = lowerAll(d.NextTo)
}

type fileFormat struct {
	Version  int      `yaml:"version"`
	SkipDirs []string `yaml:"skip_dirs"`
	Disable  []string `yaml:"disable"`
	Markers  []Rule   `yaml:"markers"`
	// DependencyDirs adds dependency directories (a name already in the table
	// is replaced); DisableDependencyDirs removes some by name.
	DependencyDirs        []DependencyDir `yaml:"dependency_dirs"`
	DisableDependencyDirs []string        `yaml:"disable_dependency_dirs"`
}

// Set is a loaded table.
type Set struct {
	rules []Rule
	skip  map[string]bool
	deps  map[string]DependencyDir // by lower-case name
}

var defaultSet = mustParse(defaultYAML, "default.yaml")

// Default returns the embedded table.
func Default() *Set { return defaultSet }

func mustParse(data []byte, name string) *Set {
	f, err := parse(data, name)
	if err != nil {
		panic(err)
	}
	s, err := build(nil, f)
	if err != nil {
		panic(err)
	}
	return s
}

func parse(data []byte, name string) (*fileFormat, error) {
	var f fileFormat
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&f); err != nil {
		return nil, fmt.Errorf("markers file %s: %w", name, err)
	}
	if f.Version != 1 {
		return nil, fmt.Errorf("markers file %s: unsupported version %d (want 1)", name, f.Version)
	}
	return &f, nil
}

// Load returns the default table extended by the file at path: its rules are
// added (a rule with the id of a default replaces it), `disable` removes rules
// by id, `skip_dirs` adds directory names. An empty path returns the default.
func Load(filePath string) (*Set, error) {
	if filePath == "" {
		return Default(), nil
	}
	data, err := os.ReadFile(filePath)
	if err != nil {
		return nil, fmt.Errorf("reading markers file: %w", err)
	}
	f, err := parse(data, filePath)
	if err != nil {
		return nil, err
	}
	s, err := build(Default(), f)
	if err != nil {
		return nil, fmt.Errorf("markers file %s: %w", filePath, err)
	}
	return s, nil
}

func lowerAll(in []string) []string {
	out := make([]string, len(in))
	for i, v := range in {
		out[i] = strings.ToLower(v)
	}
	return out
}

func build(base *Set, f *fileFormat) (*Set, error) {
	s := &Set{skip: map[string]bool{}, deps: map[string]DependencyDir{}}
	byID := map[string]int{}
	if base != nil {
		for k, v := range base.deps {
			s.deps[k] = v
		}
		s.rules = append(s.rules, base.rules...)
		for k := range base.skip {
			s.skip[k] = true
		}
		for i, r := range s.rules {
			byID[r.ID] = i
		}
	}
	for _, id := range f.Disable {
		i, ok := byID[id]
		if !ok {
			return nil, fmt.Errorf("disable: no rule with id %q", id)
		}
		s.rules[i].ID = "" // tombstone, compacted below
		delete(byID, id)
	}
	seen := map[string]bool{}
	for _, r := range f.Markers {
		if err := r.validate(); err != nil {
			return nil, err
		}
		if seen[r.ID] {
			return nil, fmt.Errorf("rule id %q appears twice in the file", r.ID)
		}
		seen[r.ID] = true
		r.normalize()
		if i, ok := byID[r.ID]; ok {
			s.rules[i] = r
		} else {
			byID[r.ID] = len(s.rules)
			s.rules = append(s.rules, r)
		}
	}
	live := s.rules[:0]
	for _, r := range s.rules {
		if r.ID != "" {
			live = append(live, r)
		}
	}
	s.rules = live
	for _, d := range f.SkipDirs {
		s.skip[strings.ToLower(d)] = true
	}
	for _, name := range f.DisableDependencyDirs {
		key := strings.ToLower(strings.TrimSpace(name))
		if _, ok := s.deps[key]; !ok {
			return nil, fmt.Errorf("disable_dependency_dirs: no dependency directory named %q", name)
		}
		delete(s.deps, key)
	}
	seenDeps := map[string]bool{}
	for _, d := range f.DependencyDirs {
		if err := d.validate(); err != nil {
			return nil, err
		}
		d.normalize()
		if seenDeps[d.Name] {
			return nil, fmt.Errorf("dependency directory %q appears twice in the file", d.Name)
		}
		seenDeps[d.Name] = true
		s.deps[d.Name] = d
	}
	return s, nil
}

func (r *Rule) validate() error {
	if r.ID == "" {
		return fmt.Errorf("a rule has no id")
	}
	if r.Type == "" {
		return fmt.Errorf("rule %q has no type", r.ID)
	}
	switch r.Category {
	case CategoryCode, CategoryCreative, CategoryOther:
	default:
		return fmt.Errorf("rule %q: category %q must be code, creative or other", r.ID, r.Category)
	}
	if len(r.Names)+len(r.Exts)+len(r.Dirs)+len(r.DirExts) == 0 {
		return fmt.Errorf("rule %q matches nothing: give names, exts, dirs or dir_exts", r.ID)
	}
	for _, e := range append(append([]string{}, r.Exts...), r.DirExts...) {
		if !strings.HasPrefix(e, ".") || len(e) < 2 {
			return fmt.Errorf("rule %q: extension %q must start with a dot", r.ID, e)
		}
	}
	if q := r.Requires; q != nil {
		if len(q.Names)+len(q.Exts)+len(q.Dirs) == 0 && !q.AnySubdir {
			return fmt.Errorf("rule %q: empty requires", r.ID)
		}
		for _, e := range q.Exts {
			if !strings.HasPrefix(e, ".") || len(e) < 2 {
				return fmt.Errorf("rule %q: required extension %q must start with a dot", r.ID, e)
			}
		}
	}
	return nil
}

func (r *Rule) normalize() {
	r.Names, r.Exts, r.Dirs, r.DirExts = lowerAll(r.Names), lowerAll(r.Exts), lowerAll(r.Dirs), lowerAll(r.DirExts)
	if r.Requires != nil {
		q := *r.Requires
		q.Names, q.Exts, q.Dirs = lowerAll(q.Names), lowerAll(q.Exts), lowerAll(q.Dirs)
		r.Requires = &q
	}
}

// Rules returns a copy of the table's rules, in table order.
func (s *Set) Rules() []Rule { return append([]Rule(nil), s.rules...) }

// SkipDirs returns the directory names that are never searched for projects.
func (s *Set) SkipDirs() []string {
	out := make([]string, 0, len(s.skip))
	for k := range s.skip {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// SkipPath reports whether a folder path has a segment that is a skipped
// directory: nothing at or below it is a project.
func (s *Set) SkipPath(p string) bool {
	for _, seg := range strings.Split(p, "/") {
		if s.skip[strings.ToLower(seg)] {
			return true
		}
	}
	return false
}

// DependencyDirs returns the dependency directories of the table, by name.
func (s *Set) DependencyDirs() []DependencyDir {
	out := make([]DependencyDir, 0, len(s.deps))
	for _, d := range s.deps {
		out = append(out, d)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// dependencyDir returns the entry for a directory name, if it is one.
func (s *Set) dependencyDir(name string) (DependencyDir, bool) {
	d, ok := s.deps[strings.ToLower(name)]
	return d, ok
}

func contains(list []string, v string) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}

// matches reports whether the rule's own marker matches a file or directory name.
func (r *Rule) matches(name string, isDir bool) bool {
	lower := strings.ToLower(name)
	ext := strings.ToLower(path.Ext(name))
	if isDir {
		return contains(r.Dirs, lower) || (ext != "" && contains(r.DirExts, ext))
	}
	return contains(r.Names, lower) || (ext != "" && contains(r.Exts, ext))
}

func (q *Requires) satisfied(files, subdirs []string) bool {
	if q == nil {
		return true
	}
	if q.AnySubdir && len(subdirs) > 0 {
		return true
	}
	for _, f := range files {
		lower := strings.ToLower(f)
		if contains(q.Names, lower) || contains(q.Exts, strings.ToLower(path.Ext(f))) {
			return true
		}
	}
	for _, d := range subdirs {
		if contains(q.Dirs, strings.ToLower(d)) {
			return true
		}
	}
	return false
}

// Key is how a matched marker is stored: the real name of the file, or of the
// directory followed by "/".
func Key(name string, isDir bool) string {
	if isDir {
		return name + "/"
	}
	return name
}

// Hit is a marker found in a folder.
type Hit struct {
	Rule Rule
	Key  string
}

// Evaluate returns the markers of a folder given the names of its direct files
// and sub-directories: the entries matching a rule whose requirements the
// folder satisfies. files may be restricted to the names returned by
// PrefilterNames and PrefilterExts; subdirs must be complete.
func (s *Set) Evaluate(files, subdirs []string) []Hit {
	var hits []Hit
	seen := map[string]bool{}
	add := func(r Rule, name string, isDir bool) {
		k := Key(name, isDir)
		if !seen[k] {
			seen[k] = true
			hits = append(hits, Hit{Rule: r, Key: k})
		}
	}
	for _, r := range s.rules {
		if !r.Requires.satisfied(files, subdirs) {
			continue
		}
		for _, f := range files {
			if r.matches(f, false) {
				add(r, f, false)
			}
		}
		for _, d := range subdirs {
			if r.matches(d, true) {
				add(r, d, true)
			}
		}
	}
	sort.Slice(hits, func(i, j int) bool { return hits[i].Key < hits[j].Key })
	return hits
}

// Keys returns the keys of hits.
func Keys(hits []Hit) []string {
	out := make([]string, len(hits))
	for i, h := range hits {
		out[i] = h.Key
	}
	return out
}

// Match resolves a stored key (see Key) to the rule it matches, ignoring
// requirements (a stored key already satisfied them). With several matching
// rules the highest priority wins.
func (s *Set) Match(key string) (Rule, bool) {
	isDir := strings.HasSuffix(key, "/")
	name := strings.TrimSuffix(key, "/")
	var best Rule
	found := false
	for _, r := range s.rules {
		if r.matches(name, isDir) && (!found || r.Priority > best.Priority) {
			best, found = r, true
		}
	}
	return best, found
}

// Verdict is the project type of a folder, from its markers.
type Verdict struct {
	Type       string
	Category   string
	Confidence string
	// Markers are the keys that support the winning type.
	Markers []string
}

// Classify turns the markers of a folder (stored keys) into a verdict: the
// strong marker type with the highest priority wins; a folder with weak
// markers only is a low-confidence project. ok is false without markers.
func (s *Set) Classify(keys []string) (v Verdict, ok bool) {
	type cand struct {
		rule Rule
		keys []string
	}
	byType := map[string]*cand{}
	for _, k := range keys {
		r, found := s.Match(k)
		if !found {
			continue
		}
		c := byType[r.Type]
		if c == nil {
			c = &cand{rule: r}
			byType[r.Type] = c
		}
		if r.Priority > c.rule.Priority {
			c.rule = r
		}
		c.keys = append(c.keys, k)
	}
	var best *cand
	better := func(a, b *cand) bool { // a beats b
		if a.rule.Weak != b.rule.Weak {
			return !a.rule.Weak
		}
		if a.rule.Priority != b.rule.Priority {
			return a.rule.Priority > b.rule.Priority
		}
		return a.rule.Type < b.rule.Type
	}
	for _, c := range byType {
		if best == nil || better(c, best) {
			best = c
		}
	}
	if best == nil {
		return Verdict{}, false
	}
	conf := ConfidenceHigh
	if best.rule.Weak {
		conf = ConfidenceLow
	}
	sort.Strings(best.keys)
	return Verdict{Type: best.rule.Type, Category: best.rule.Category, Confidence: conf, Markers: best.keys}, true
}

// The prefilters let the folder rebuild fetch only the rows that can matter:
// names and extensions of files (own markers and requirements) and of
// directories, lower-cased.

// PrefilterNames returns the file names any rule may match or require.
func (s *Set) PrefilterNames() []string {
	return s.collect(func(r Rule) []string {
		out := r.Names
		if r.Requires != nil {
			out = append(append([]string{}, out...), r.Requires.Names...)
		}
		return out
	})
}

// PrefilterExts returns the file extensions any rule may match or require.
func (s *Set) PrefilterExts() []string {
	return s.collect(func(r Rule) []string {
		out := r.Exts
		if r.Requires != nil {
			out = append(append([]string{}, out...), r.Requires.Exts...)
		}
		return out
	})
}

func (s *Set) collect(f func(Rule) []string) []string {
	set := map[string]bool{}
	for _, r := range s.rules {
		for _, v := range f(r) {
			set[v] = true
		}
	}
	out := make([]string, 0, len(set))
	for v := range set {
		out = append(out, v)
	}
	sort.Strings(out)
	return out
}
