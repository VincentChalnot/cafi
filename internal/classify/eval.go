package classify

import (
	"context"
	"io"
	"strings"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/fixtures"
)

// EvalReport scores the effective decisions of a source against a manifest of
// expected labels (the fixtures tree, or any labelled tree).
type EvalReport struct {
	// Nodes are the labelled directories that have an expected kind.
	Nodes int
	// Confusion[expected][got]; got is "none" for an undecided directory.
	Confusion map[string]map[string]int
	// KindCorrect counts directories whose kind is the expected one.
	KindCorrect int
	// ThemeNodes are the directories whose expected theme is known and whose
	// decision names a theme; ThemeAgree those where the two agree (same label,
	// an accepted alias, or the same category).
	ThemeNodes int
	ThemeAgree int
	// Misses lists the wrong kinds and themes.
	Misses []EvalMiss
	// Coherence: how the score computed without the model compares with the
	// expected blocks (a candidate should be a thematic_block).
	CandidateTP, CandidateFP, CandidateFN int
	// Disagreements counts the folders where score and model disagree.
	Disagreements int
	// ToReview counts decisions marked to review.
	ToReview int
}

// EvalMiss is one wrong answer.
type EvalMiss struct {
	Path                    string
	ExpectKind, ExpectTheme string
	GotKind, GotTheme       string
	Confidence              float64
}

// KindAccuracy is the share of correct kinds.
func (r *EvalReport) KindAccuracy() float64 { return ratio(r.KindCorrect, r.Nodes) }

// ThemeAgreement is the share of agreeing themes among those evaluated.
func (r *EvalReport) ThemeAgreement() float64 { return ratio(r.ThemeAgree, r.ThemeNodes) }

func ratio(n, d int) float64 {
	if d == 0 {
		return 0
	}
	return float64(n) / float64(d)
}

// Evaluate scores a source. Directories without an expected kind (inside a
// project, excluded) are not part of it. The tree must be rooted at the source
// root.
func Evaluate(ctx context.Context, d *db.DB, sourceID int, m *fixtures.Manifest, res *ThemeResolver) (*EvalReport, error) {
	r := &EvalReport{Confusion: map[string]map[string]int{}}
	for _, dir := range m.Dirs {
		if dir.Kind == "" || dir.Excluded {
			continue
		}
		r.Nodes++
		got := "none"
		var cur *db.Decision
		cur, err := d.CurrentDecision(ctx, sourceID, db.NodeFolder, dir.Path)
		if err != nil {
			return nil, err
		}
		if cur != nil {
			got = cur.Kind
			if cur.NeedsReview {
				r.ToReview++
			}
		}
		if r.Confusion[dir.Kind] == nil {
			r.Confusion[dir.Kind] = map[string]int{}
		}
		r.Confusion[dir.Kind][got]++
		miss := EvalMiss{Path: dir.Path, ExpectKind: dir.Kind, ExpectTheme: dir.Theme, GotKind: got}
		wrong := got != dir.Kind
		if !wrong {
			r.KindCorrect++
		}
		if cur != nil {
			miss.GotTheme, miss.Confidence = cur.Theme, cur.Confidence
			if dir.Theme != "" && cur.Theme != "" {
				r.ThemeNodes++
				if themeAgrees(dir, cur.Theme, res) {
					r.ThemeAgree++
				} else {
					wrong = true
				}
			}
		}
		if wrong {
			r.Misses = append(r.Misses, miss)
		}
		if co, err := d.GetCoherence(ctx, sourceID, dir.Path); err != nil {
			return nil, err
		} else if co != nil {
			isBlock := dir.Kind == db.KindBlock
			switch {
			case co.Candidate && isBlock:
				r.CandidateTP++
			case co.Candidate && !isBlock && dir.Kind == db.KindMixed:
				r.CandidateFP++
			case !co.Candidate && isBlock:
				r.CandidateFN++
			}
			if co.Disagreement != nil {
				r.Disagreements++
			}
		}
	}
	return r, nil
}

func themeAgrees(dir *fixtures.DirLabel, got string, res *ThemeResolver) bool {
	g := res.Canonical(got)
	for _, want := range append([]string{dir.Theme}, dir.ThemeAliases...) {
		if res.Canonical(want) == g || singular(Normalize(want)) == singular(Normalize(got)) {
			return true
		}
	}
	return false
}

// singular folds the plural of each word ("Jeux vidéo" and "Jeu vidéo", "Sites
// web" and "Site web" are one theme).
func singular(s string) string {
	words := strings.Fields(s)
	for i, w := range words {
		if len(w) > 3 && (strings.HasSuffix(w, "s") || strings.HasSuffix(w, "x")) {
			words[i] = w[:len(w)-1]
		}
	}
	return strings.Join(words, " ")
}

// Print writes the report.
func (r *EvalReport) Print(w io.Writer, maxMisses int) {
	pf(w, "directories evaluated: %d\n", r.Nodes)
	pf(w, "kind accuracy: %d/%d (%.0f%%)\n", r.KindCorrect, r.Nodes, 100*r.KindAccuracy())
	pf(w, "theme agreement: %d/%d (%.0f%%)\n", r.ThemeAgree, r.ThemeNodes, 100*r.ThemeAgreement())
	pf(w, "coherence candidates: %d true, %d false (mixed), %d missed; score/model disagreements: %d; to review: %d\n",
		r.CandidateTP, r.CandidateFP, r.CandidateFN, r.Disagreements, r.ToReview)
	printMatrix(w, "confusion on kind (rows: expected, columns: got)", r.Confusion)
	for i, m := range r.Misses {
		if i == maxMisses {
			pf(w, "… and %d more\n", len(r.Misses)-maxMisses)
			break
		}
		pf(w, "  %-40s expected %s %q, got %s %q (%.2f)\n", pathOrRoot(m.Path), m.ExpectKind, m.ExpectTheme, m.GotKind, m.GotTheme, m.Confidence)
	}
}
