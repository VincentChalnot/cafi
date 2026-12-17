// Package tidy proposes, reviews and approves plans to tidy a tree (docs/specs/09-tidy-plan.md).
//
// A plan is data: it reads the index and the verdicts and writes only Cafi's database (invariants
// I1 and I2). Nothing in this package touches a file.
package tidy

import (
	"bytes"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

//go:embed default.yaml
var defaultYAML []byte

// Operation kinds.
const (
	KindMoveFolder     = "move_folder"
	KindMoveFile       = "move_file"
	KindMergeFolders   = "merge_folders"
	KindArchiveProject = "archive_project"
	KindDeleteCopy     = "delete_copy"
	KindCopyPaperless  = "copy_to_paperless"
)

// Collision policies.
const (
	CollisionSuffix = "suffix"
	CollisionMerge  = "merge"
	CollisionAsk    = "ask"
)

// Match says which verdicts a rule is for. Empty fields match anything.
type Match struct {
	Kind            string   `yaml:"kind" json:"kind,omitempty"`
	Theme           string   `yaml:"theme" json:"theme,omitempty"`
	Category        string   `yaml:"category" json:"category,omitempty"`
	ProjectType     string   `yaml:"project_type" json:"project_type,omitempty"`
	ProjectCategory string   `yaml:"project_category" json:"project_category,omitempty"`
	MinConfidence   *float64 `yaml:"min_confidence" json:"min_confidence,omitempty"`
	PathPrefix      string   `yaml:"path_prefix" json:"path_prefix,omitempty"`
	Source          string   `yaml:"source" json:"source,omitempty"`
	Op              string   `yaml:"op" json:"op,omitempty"`
}

// Rule maps matching verdicts to a target.
type Rule struct {
	ID     string `yaml:"id" json:"id"`
	Match  Match  `yaml:"match" json:"match"`
	Target string `yaml:"target" json:"target"`
}

// Layout is the target tree: an ordered list of rules and the limits that go with them.
type Layout struct {
	MinConfidence float64
	// ArchiveAfter is the idle time after which the project catalogue suggests archiving a project (a badge: only a person's
	// "archived" produces an operation).
	ArchiveAfter  Duration
	MaxPathLength int
	OnCollision   string
	// Protected are "<source or *>:<folder>" entries.
	Protected []string
	Rules     []Rule
}

// Duration is a span of days, months or years ("18m").
type Duration struct{ Days int }

var durationRe = regexp.MustCompile(`^(\d+)([dmy])$`)

// ParseDuration reads 90d, 18m (months of 30 days) or 2y.
func ParseDuration(s string) (Duration, error) {
	m := durationRe.FindStringSubmatch(s)
	if m == nil {
		return Duration{}, fmt.Errorf("%q is not a duration such as 90d, 18m or 2y", s)
	}
	n, _ := strconv.Atoi(m[1])
	switch m[2] {
	case "m":
		n *= 30
	case "y":
		n *= 365
	}
	return Duration{Days: n}, nil
}

// Before is the cut-off date n days before now.
func (d Duration) Before(now time.Time) time.Time { return now.AddDate(0, 0, -d.Days) }

type fileFormat struct {
	Version       int      `yaml:"version"`
	MinConfidence *float64 `yaml:"min_confidence"`
	ArchiveAfter  *string  `yaml:"archive_after"`
	MaxPathLength *int     `yaml:"max_path_length"`
	OnCollision   *string  `yaml:"on_collision"`
	Protected     []string `yaml:"protected"`
	Disable       []string `yaml:"disable"`
	Rules         []Rule   `yaml:"rules"`
}

var templateVars = map[string]bool{"theme": true, "category": true, "name": true, "year": true, "project_type": true, "source": true}
var varRe = regexp.MustCompile(`\{([a-z_]+)\}`)

func parseFile(data []byte, name string) (*fileFormat, error) {
	var f fileFormat
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&f); err != nil {
		return nil, fmt.Errorf("tidy layout %s: %w", name, err)
	}
	if f.Version != 1 {
		return nil, fmt.Errorf("tidy layout %s: unsupported version %d (want 1)", name, f.Version)
	}
	return &f, nil
}

func build(base *Layout, f *fileFormat, name string) (*Layout, error) {
	l := &Layout{}
	if base != nil {
		*l = *base
		l.Protected = append([]string(nil), base.Protected...)
		l.Rules = append([]Rule(nil), base.Rules...)
	}
	if f.MinConfidence != nil {
		l.MinConfidence = *f.MinConfidence
	}
	if f.ArchiveAfter != nil {
		d, err := ParseDuration(*f.ArchiveAfter)
		if err != nil {
			return nil, fmt.Errorf("tidy layout %s: archive_after: %w", name, err)
		}
		l.ArchiveAfter = d
	}
	if f.MaxPathLength != nil {
		l.MaxPathLength = *f.MaxPathLength
	}
	if f.OnCollision != nil {
		l.OnCollision = *f.OnCollision
	}
	l.Protected = append(l.Protected, f.Protected...)
	if len(f.Disable) > 0 {
		off := map[string]bool{}
		for _, id := range f.Disable {
			off[id] = true
		}
		var kept []Rule
		for _, r := range l.Rules {
			if !off[r.ID] {
				kept = append(kept, r)
			}
		}
		l.Rules = kept
	}
	// The file's rules go first (they are the person's), a rule with the id of an earlier one replaces it in place.
	var first []Rule
	for _, r := range f.Rules {
		replaced := false
		for i := range l.Rules {
			if l.Rules[i].ID == r.ID {
				l.Rules[i], replaced = r, true
			}
		}
		if !replaced {
			first = append(first, r)
		}
	}
	l.Rules = append(first, l.Rules...)
	return l, l.validate(name)
}

func (l *Layout) validate(name string) error {
	bad := func(format string, a ...any) error {
		return fmt.Errorf("tidy layout %s: "+format, append([]any{name}, a...)...)
	}
	if l.MinConfidence <= 0 || l.MinConfidence > 1 {
		return bad("min_confidence must be in ]0, 1]")
	}
	if l.MaxPathLength < 32 {
		return bad("max_path_length must be at least 32")
	}
	switch l.OnCollision {
	case CollisionSuffix, CollisionMerge, CollisionAsk:
	default:
		return bad("on_collision must be suffix, merge or ask")
	}
	for _, p := range l.Protected {
		if src, pfx, ok := strings.Cut(p, ":"); !ok || src == "" || strings.Trim(pfx, "/") == "" {
			return bad("protected entry %q must be \"<source or *>:<folder>\"", p)
		}
	}
	seen := map[string]bool{}
	for i, r := range l.Rules {
		switch {
		case r.ID == "":
			return bad("rule %d has no id", i+1)
		case seen[r.ID]:
			return bad("rule id %q is used twice", r.ID)
		case r.Target == "":
			return bad("rule %q has no target", r.ID)
		}
		seen[r.ID] = true
		if r.Match.Kind != "" && r.Match.Kind != "project" && r.Match.Kind != "thematic_block" {
			return bad("rule %q: kind must be project or thematic_block (a mixed folder is never moved)", r.ID)
		}
		if r.Match.Op != "" && r.Match.Op != KindArchiveProject {
			return bad("rule %q: op must be archive_project", r.ID)
		}
		if r.Match.MinConfidence != nil && (*r.Match.MinConfidence <= 0 || *r.Match.MinConfidence > 1) {
			return bad("rule %q: min_confidence must be in ]0, 1]", r.ID)
		}
		for _, v := range varRe.FindAllStringSubmatch(r.Target, -1) {
			if !templateVars[v[1]] {
				return bad("rule %q: unknown variable {%s} in the target", r.ID, v[1])
			}
		}
		if strings.Contains(strings.ReplaceAll(varRe.ReplaceAllString(r.Target, ""), "{", ""), "}") || strings.Count(r.Target, "{") != strings.Count(r.Target, "}") {
			return bad("rule %q: unbalanced braces in the target", r.ID)
		}
		if strings.HasPrefix(r.Target, "/") || strings.HasSuffix(r.Target, "/") || strings.Contains(r.Target, "//") {
			return bad("rule %q: the target must be a relative path without empty segments", r.ID)
		}
		for _, seg := range strings.Split(r.Target, "/") {
			if seg == ".." || seg == "." {
				return bad("rule %q: the target must not contain . or ..", r.ID)
			}
		}
	}
	return nil
}

var defaultLayout = func() *Layout {
	f, err := parseFile(defaultYAML, "default.yaml")
	if err != nil {
		panic(err)
	}
	l, err := build(nil, f, "default.yaml")
	if err != nil {
		panic(err)
	}
	return l
}()

// DefaultLayout returns the embedded layout.
func DefaultLayout() *Layout { return defaultLayout }

// LoadLayout returns the default layout extended by the file at path (empty: the default).
func LoadLayout(path string) (*Layout, error) {
	if path == "" {
		return DefaultLayout(), nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading the tidy layout: %w", err)
	}
	f, err := parseFile(data, path)
	if err != nil {
		return nil, err
	}
	return build(DefaultLayout(), f, path)
}

// Fingerprint identifies the layout: it is part of the basis of every operation, so a change of
// layout makes operations stale.
func (l *Layout) Fingerprint() string {
	b, _ := json.Marshal(struct {
		Min       float64
		Archive   int
		MaxPath   int
		Collision string
		Protected []string
		Rules     []Rule
	}{l.MinConfidence, l.ArchiveAfter.Days, l.MaxPathLength, l.OnCollision, l.Protected, l.Rules})
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:8])
}
