package tidy

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/VincentChalnot/cafi/internal/classify"
	"github.com/VincentChalnot/cafi/internal/db"
)

// Why the proposer leaves a folder alone: every folder considered is counted under one reason.
const (
	SkipRoot           = "source_root"
	SkipEmpty          = "empty"
	SkipDependencyDir  = "dependency_dir"
	SkipProtected      = "protected"
	SkipCovered        = "covered_by_an_ancestor"
	SkipInsideProject  = "inside_project"
	SkipNoDecision     = "no_decision"
	SkipMixed          = "mixed"
	SkipUnknown        = "unknown"
	SkipNeedsReview    = "needs_review"
	SkipLowConfidence  = "low_confidence"
	SkipThemeNotValid  = "theme_not_validated"
	SkipNoRule         = "no_rule"
	SkipAlreadyPlaced  = "already_placed"
	SkipEmptyTarget    = "empty_target"
	SkipKindNotInScope = "kind_not_in_scope"
	SkipNotProjectRoot = "project_verdict_without_project_root"
)

// Basis is what an operation was proposed for (spec 09 §7). The facts say what the index and the
// verdicts looked like; Layout and Taxonomy say which rules produced the target.
type Basis struct {
	FolderSig      string   `json:"folder_sig"`
	FileCount      int64    `json:"file_count"`
	TotalSize      int64    `json:"total_size"`
	MaxMtime       *int64   `json:"max_mtime"`
	DecisionID     int64    `json:"decision_id"`
	DecisionSource string   `json:"decision_source"`
	Confidence     float64  `json:"confidence"`
	ProjectRole    string   `json:"project_role,omitempty"`
	Layout         string   `json:"layout"`
	Taxonomy       string   `json:"taxonomy"`
	Rule           string   `json:"rule"`
	Target         string   `json:"target"`
	Blake3         string   `json:"blake3,omitempty"`
	Kept           []string `json:"kept,omitempty"`
}

// SameFacts reports whether two bases describe the same index and verdicts (the rules aside).
func (b Basis) SameFacts(o Basis) bool {
	eq := func(x, y *int64) bool { return (x == nil) == (y == nil) && (x == nil || *x == *y) }
	return b.FolderSig == o.FolderSig && b.FileCount == o.FileCount && b.TotalSize == o.TotalSize && eq(b.MaxMtime, o.MaxMtime) &&
		b.DecisionID == o.DecisionID && b.ProjectRole == o.ProjectRole && b.Blake3 == o.Blake3
}

// Proposal is an operation the proposer wants in the plan.
type Proposal struct {
	Kind       string
	NodeType   string
	SourceID   int
	SourceCode string
	SrcPath    string
	DstPath    string
	Basis      Basis
	Rationale  map[string]any
	Bytes      int64
	Files      int
	Uncertain  float64
	Name       string
	Depth      int
}

// Input is everything the proposer reads. Nothing in it changes during a run.
type Input struct {
	Layout   *Layout
	Nodes    []db.TidyNode // sorted by source, depth, path
	Taxonomy map[string]db.TidyCategory
	// TaxonomyVer is the version of the validated taxonomy, recorded in every basis.
	TaxonomyVer string
	// Protected says whether a folder is Immich's or declared protected.
	Protected func(sourceCode, path string) bool
	// Kinds restricts the verdict kinds that may produce an operation (empty: all).
	Kinds []string
	// Archived are the projects a person marked archived, by "source:path" (spec 10 §C).
	Archived map[string]bool
	Now      time.Time
}

// Result is the outcome of a run.
type Result struct {
	Proposals []Proposal
	// Skipped counts the folders left alone, by reason.
	Skipped map[string]int
	// Waiting are the folders whose verdict names a theme that no validated category has yet:
	// consolidating the themes is what unlocks their proposals (spec 09 §3.2).
	Waiting int
}

func key(source, path string) string { return source + ":" + path }

// Propose is the proposer: a pure function of the index, the verdicts, the taxonomy and the layout.
// The same input gives the same proposals in the same order.
func Propose(in Input) Result {
	res := Result{Skipped: map[string]int{}}
	skip := func(reason string) { res.Skipped[reason]++ }
	var taken []string // "source:path" of the folders an operation moves, topmost first
	covered := func(n db.TidyNode) bool {
		for _, t := range taken {
			if src, p, _ := strings.Cut(t, ":"); src == n.SourceCode && strictlyUnder(p, n.Path) {
				return true
			}
		}
		return false
	}
	kinds := map[string]bool{}
	for _, k := range in.Kinds {
		kinds[k] = true
	}
	for _, n := range in.Nodes {
		switch {
		case n.Path == "":
			skip(SkipRoot)
			continue
		case n.FileCount == 0:
			skip(SkipEmpty)
			continue
		case n.DependencyDir:
			skip(SkipDependencyDir)
			continue
		case in.Protected != nil && in.Protected(n.SourceCode, n.Path):
			skip(SkipProtected)
			continue
		case covered(n):
			skip(SkipCovered)
			continue
		case n.ProjectRole == "inside" || n.ProjectRole == "subproject":
			skip(SkipInsideProject)
			continue
		case n.DecisionID == 0:
			skip(SkipNoDecision)
			continue
		case n.Kind == db.KindMixed:
			skip(SkipMixed)
			continue
		case n.Kind != db.KindProject && n.Kind != db.KindBlock:
			skip(SkipUnknown)
			continue
		}
		human := n.DecisionSource == db.SrcHuman
		switch {
		case n.NeedsReview:
			skip(SkipNeedsReview)
			continue
		// A human decision is never overridden nor ignored for its confidence (I9); a model's is
		// only proposed when it is sure enough.
		case !human && n.Confidence < in.Layout.MinConfidence:
			skip(SkipLowConfidence)
			continue
		case len(kinds) > 0 && !kinds[n.Kind]:
			skip(SkipKindNotInScope)
			continue
		}
		var category string
		if n.Kind == db.KindBlock {
			c, ok := resolveCategory(in.Taxonomy, n.Theme)
			if !ok || !c.Validated {
				skip(SkipThemeNotValid)
				res.Waiting++
				continue
			}
			category = c.Canonical
		} else if n.ProjectRole != "root" {
			skip(SkipNotProjectRoot)
			continue
		}

		op, rule := KindMoveFolder, (*Rule)(nil)
		// Archived is a person's word, whatever the folder's age: the layout's archive_after only makes the catalogue suggest.
		if n.Kind == db.KindProject && in.Archived[key(n.SourceCode, n.Path)] {
			if r := firstRule(in.Layout, n, category, true); r != nil {
				op, rule = KindArchiveProject, r
			}
		}
		if rule == nil {
			rule = firstRule(in.Layout, n, category, false)
		}
		if rule == nil {
			skip(SkipNoRule)
			continue
		}
		dst, err := expand(rule.Target, n, category)
		if err != nil {
			skip(SkipEmptyTarget)
			continue
		}
		if dst == n.Path || strictlyUnder(dst, n.Path) {
			skip(SkipAlreadyPlaced)
			continue
		}
		taken = append(taken, key(n.SourceCode, n.Path))
		rat := map[string]any{"rule": rule.ID, "decision_id": n.DecisionID, "decision_source": n.DecisionSource, "kind": n.Kind, "confidence": n.Confidence}
		if n.Kind == db.KindBlock {
			rat["theme"], rat["category"] = n.Theme, category
		} else {
			rat["project_type"], rat["project_category"] = n.ProjectType, n.ProjectCategory
		}
		if human {
			rat["human"] = true
		}
		unc := 1 - n.Confidence
		if human {
			unc = 0
		}
		res.Proposals = append(res.Proposals, Proposal{
			Kind: op, NodeType: "folder", SourceID: n.SourceID, SourceCode: n.SourceCode, SrcPath: n.Path, DstPath: dst,
			Basis: Basis{FolderSig: n.DirectSig, FileCount: n.FileCount, TotalSize: n.TotalSize, MaxMtime: n.MaxMtime, DecisionID: n.DecisionID,
				DecisionSource: n.DecisionSource, Confidence: n.Confidence, ProjectRole: n.ProjectRole, Layout: in.Layout.Fingerprint(),
				Taxonomy: in.TaxonomyVer, Rule: rule.ID, Target: dst},
			Rationale: rat, Bytes: n.TotalSize, Files: int(n.FileCount), Uncertain: unc, Name: n.Name, Depth: n.Depth,
		})
	}
	sort.SliceStable(res.Proposals, func(i, j int) bool {
		a, b := res.Proposals[i], res.Proposals[j]
		if a.SourceCode != b.SourceCode {
			return a.SourceCode < b.SourceCode
		}
		if a.Depth != b.Depth {
			return a.Depth < b.Depth
		}
		return a.SrcPath < b.SrcPath
	})
	return res
}

// resolveCategory finds the taxonomy category of a theme as written by the model or a person.
func resolveCategory(tax map[string]db.TidyCategory, theme string) (db.TidyCategory, bool) {
	key := classify.Normalize(theme)
	if c, ok := tax[key]; ok {
		return c, true
	}
	for _, c := range tax {
		if classify.Normalize(c.Canonical) == key {
			return c, true
		}
	}
	return db.TidyCategory{}, false
}

func firstRule(l *Layout, n db.TidyNode, category string, archive bool) *Rule {
	for i := range l.Rules {
		r := &l.Rules[i]
		if (r.Match.Op == KindArchiveProject) != archive {
			continue
		}
		if matches(r.Match, n, category) {
			return r
		}
	}
	return nil
}

func matches(m Match, n db.TidyNode, category string) bool {
	switch {
	case m.Kind != "" && m.Kind != n.Kind:
		return false
	case m.Theme != "" && classify.Normalize(m.Theme) != classify.Normalize(n.Theme) && classify.Normalize(m.Theme) != classify.Normalize(category):
		return false
	case m.Category != "" && classify.Normalize(m.Category) != classify.Normalize(category):
		return false
	case m.ProjectType != "" && !strings.EqualFold(m.ProjectType, n.ProjectType):
		return false
	case m.ProjectCategory != "" && !strings.EqualFold(m.ProjectCategory, n.ProjectCategory):
		return false
	case m.MinConfidence != nil && n.Confidence < *m.MinConfidence:
		return false
	case m.PathPrefix != "" && !under(strings.Trim(m.PathPrefix, "/"), n.Path):
		return false
	case m.Source != "" && m.Source != n.SourceCode:
		return false
	}
	return true
}

// expand fills a target template; a variable that yields nothing usable is an error.
func expand(target string, n db.TidyNode, category string) (string, error) {
	var bad error
	out := varRe.ReplaceAllStringFunc(target, func(v string) string {
		var val string
		switch v[1 : len(v)-1] {
		case "theme", "category":
			val = category
		case "name":
			val = n.Name
		case "year":
			if n.MaxMtime != nil {
				val = fmt.Sprint(time.Unix(*n.MaxMtime, 0).UTC().Year())
			}
		case "project_type":
			val = n.ProjectType
		case "source":
			val = n.SourceCode
		}
		val = SanitizeSegment(val)
		if val == "" {
			bad = fmt.Errorf("{%s} is empty", v[1:len(v)-1])
		}
		return val
	})
	if bad != nil {
		return "", bad
	}
	return out, nil
}
