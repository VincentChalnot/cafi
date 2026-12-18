package classify

import (
	"context"
	"fmt"
	"io"
	"sort"

	"github.com/VincentChalnot/cafi/internal/db"
)

// Reclassify puts the folders at or under prefix back in the queue to be
// classified again (children first), whatever decisions they already have. The
// decisions made so far stay on record: with a new prompt (another version) the
// new verdicts sit beside the old ones, and Compare lines them up. It returns the
// number of folders queued.
func (s *Service) Reclassify(ctx context.Context, sourceID int, prefix string) (int64, error) {
	n, err := s.DB.EnqueueClassification(ctx, sourceID, prefix, true)
	if err == nil {
		s.Wake()
	}
	return n, err
}

// Diff is a folder whose two prompt versions disagree.
type Diff struct {
	Path string
	A, B db.Decision
}

// Comparison lines up the verdicts of two prompt versions on the same folders.
type Comparison struct {
	A, B      string
	Common    int
	OnlyA     int
	OnlyB     int
	KindSame  int
	ThemeSame int
	Confusion map[string]map[string]int // kind under A -> kind under B
	Different []Diff
	MeanConfA float64
	MeanConfB float64
	ReviewA   int
	ReviewB   int
}

// Compare compares the latest verdicts of the model under prompt versions a and
// b on the folders at or under prefix. Themes agree when they are the same label
// or belong to the same category.
func (s *Service) Compare(ctx context.Context, sourceID int, prefix, a, b string) (*Comparison, error) {
	da, err := s.DB.LatestByPrompt(ctx, sourceID, prefix, a)
	if err != nil {
		return nil, err
	}
	dbm, err := s.DB.LatestByPrompt(ctx, sourceID, prefix, b)
	if err != nil {
		return nil, err
	}
	ownerID, err := s.DB.SourceOwner(ctx, sourceID)
	if err != nil {
		return nil, err
	}
	res, err := LoadResolver(ctx, s.DB, ownerID)
	if err != nil {
		return nil, err
	}
	return compare(a, b, da, dbm, res), nil
}

func compare(a, b string, da, dbm map[string]db.Decision, res *ThemeResolver) *Comparison {
	c := &Comparison{A: a, B: b, Confusion: map[string]map[string]int{}}
	var paths []string
	for p := range da {
		if _, ok := dbm[p]; ok {
			paths = append(paths, p)
		} else {
			c.OnlyA++
		}
	}
	for p := range dbm {
		if _, ok := da[p]; !ok {
			c.OnlyB++
		}
	}
	sort.Strings(paths)
	for _, p := range paths {
		x, y := da[p], dbm[p]
		c.Common++
		if c.Confusion[x.Kind] == nil {
			c.Confusion[x.Kind] = map[string]int{}
		}
		c.Confusion[x.Kind][y.Kind]++
		kindSame := x.Kind == y.Kind
		themeSame := res.Canonical(x.Theme) == res.Canonical(y.Theme)
		if kindSame {
			c.KindSame++
		}
		if themeSame {
			c.ThemeSame++
		}
		if !kindSame || !themeSame {
			c.Different = append(c.Different, Diff{Path: p, A: x, B: y})
		}
		c.MeanConfA += x.Confidence
		c.MeanConfB += y.Confidence
		if x.NeedsReview {
			c.ReviewA++
		}
		if y.NeedsReview {
			c.ReviewB++
		}
	}
	if c.Common > 0 {
		c.MeanConfA /= float64(c.Common)
		c.MeanConfB /= float64(c.Common)
	}
	return c
}

// Print writes the comparison for a human.
func (c *Comparison) Print(w io.Writer, maxDiffs int) {
	pf(w, "prompt %s  vs  %s\n", c.A, c.B)
	pf(w, "folders in both: %d   only under %s: %d   only under %s: %d\n", c.Common, c.A, c.OnlyA, c.B, c.OnlyB)
	if c.Common == 0 {
		return
	}
	pf(w, "same kind: %d (%.0f%%)   same theme: %d (%.0f%%)\n", c.KindSame, pct(c.KindSame, c.Common), c.ThemeSame, pct(c.ThemeSame, c.Common))
	pf(w, "mean confidence: %.2f → %.2f   to review: %d → %d\n", c.MeanConfA, c.MeanConfB, c.ReviewA, c.ReviewB)
	printMatrix(w, "kind under "+c.A+" (rows) → under "+c.B+" (columns)", c.Confusion)
	for i, d := range c.Different {
		if i == maxDiffs {
			pf(w, "… and %d more\n", len(c.Different)-maxDiffs)
			break
		}
		pf(w, "  %s\n      %s: %s %q (%.2f)\n      %s: %s %q (%.2f)\n", pathOrRoot(d.Path), c.A, d.A.Kind, d.A.Theme, d.A.Confidence, c.B, d.B.Kind, d.B.Theme, d.B.Confidence)
	}
}

func pathOrRoot(p string) string {
	if p == "" {
		return "(root)"
	}
	return p
}

func pct(n, d int) float64 {
	if d == 0 {
		return 0
	}
	return 100 * float64(n) / float64(d)
}

func printMatrix(w io.Writer, title string, m map[string]map[string]int) {
	kinds := []string{db.KindProject, db.KindBlock, db.KindMixed, db.KindUnknown, "none"}
	pf(w, "%s\n%-16s", title, "")
	for _, k := range kinds {
		pf(w, "%15s", k)
	}
	pf(w, "\n")
	for _, r := range kinds {
		if len(m[r]) == 0 {
			continue
		}
		pf(w, "%-16s", r)
		for _, k := range kinds {
			pf(w, "%15d", m[r][k])
		}
		pf(w, "\n")
	}
}

func pf(w io.Writer, format string, args ...any) { _, _ = fmt.Fprintf(w, format, args...) }
