package classify

import (
	"math"
	"sort"
	"strings"
	"unicode"

	"github.com/VincentChalnot/cafi/internal/aiconfig"
	"github.com/VincentChalnot/cafi/internal/db"
)

// The coherence score is computed without the model, from what the folder
// looks like: how much of its content shares one theme (labels grouped by the
// meaning of their embeddings), how narrow the dates are, how many names start
// alike. Above the threshold the folder is a candidate thematic_block. It sits
// next to the verdict of the model; when they disagree both are kept.

// ChildTheme is a decided sub-folder as the score sees it.
type ChildTheme struct {
	Theme  string
	Kind   string
	Weight float64
}

// ThemeResult is the outcome of grouping the themes of the children.
type ThemeResult struct {
	// Share is the weight of the dominant theme over the weight of all children.
	Share    float64
	Dominant string
	// AllBlocks: every child is a block (or a project) of that one theme.
	AllBlocks bool
}

// GroupThemes groups the themes of the children: two themes belong together
// when sim says they are at least threshold similar. Children without a theme
// (mixed or undecided) weigh against the share.
func GroupThemes(children []ChildTheme, sim func(a, b string) float64, threshold float64) ThemeResult {
	var total float64
	for _, c := range children {
		total += c.Weight
	}
	if total == 0 {
		return ThemeResult{}
	}
	type cluster struct {
		seed   string
		weight float64
		blocks int
		count  int
	}
	var clusters []*cluster
	sorted := append([]ChildTheme(nil), children...)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].Weight > sorted[j].Weight })
	for _, c := range sorted {
		if c.Theme == "" {
			continue
		}
		var home *cluster
		for _, cl := range clusters {
			if Normalize(cl.seed) == Normalize(c.Theme) || sim(cl.seed, c.Theme) >= threshold {
				home = cl
				break
			}
		}
		if home == nil {
			home = &cluster{seed: c.Theme}
			clusters = append(clusters, home)
		}
		home.weight += c.Weight
		home.count++
		if c.Kind == db.KindBlock || c.Kind == db.KindProject {
			home.blocks++
		}
	}
	var best *cluster
	for _, cl := range clusters {
		if best == nil || cl.weight > best.weight {
			best = cl
		}
	}
	if best == nil {
		return ThemeResult{}
	}
	return ThemeResult{Share: best.weight / total, Dominant: best.seed, AllBlocks: len(clusters) == 1 && best.blocks == len(children) && len(children) >= 2}
}

// DateScore is 1 for a folder whose files were all written at once and decays
// with the span of their dates: exp(-span/scale).
func DateScore(minMtime, maxMtime *int64, scaleDays float64) *float64 {
	if minMtime == nil || maxMtime == nil || scaleDays <= 0 {
		return nil
	}
	span := float64(*maxMtime-*minMtime) / 86400
	s := math.Exp(-math.Max(span, 0) / scaleDays)
	return &s
}

// PrefixScore is the share of names that start with the same words (the first
// two alphabetic words of the name, without extension), ignoring the names
// whose start is generic ("IMG_", "Nouveau"...). Nil below three names.
func PrefixScore(names []string, namer *Namer) *float64 {
	if len(names) < 3 {
		return nil
	}
	count := map[string]int{}
	for _, n := range names {
		if k := prefixKey(n); k != "" && !namer.Generic(k) {
			count[k]++
		}
	}
	best := 0
	for _, c := range count {
		best = max(best, c)
	}
	s := float64(best) / float64(len(names))
	if best < 2 {
		s = 0
	}
	return &s
}

func prefixKey(name string) string {
	if i := strings.LastIndexByte(name, '.'); i > 0 && len(name)-i <= 6 {
		name = name[:i]
	}
	words := strings.FieldsFunc(fold(name), func(r rune) bool { return !unicode.IsLetter(r) })
	var keep []string
	for _, w := range words {
		if len([]rune(w)) >= 2 {
			keep = append(keep, w)
		}
		if len(keep) == 2 {
			break
		}
	}
	return strings.Join(keep, " ")
}

// Combine weights the available components (a missing one does not count).
func Combine(w aiconfig.Coherence, theme, date, prefix *float64) float64 {
	var sum, wsum float64
	for _, c := range []struct {
		v *float64
		w float64
	}{{theme, w.WeightTheme}, {date, w.WeightDates}, {prefix, w.WeightPrefix}} {
		if c.v != nil {
			sum += *c.v * c.w
			wsum += c.w
		}
	}
	if wsum == 0 {
		return 0
	}
	return sum / wsum
}

// Disagreement compares the score with the verdict, or returns "" when they
// agree or the verdict is a project (a score says nothing about those).
func Disagreement(c aiconfig.Coherence, score float64, candidate bool, kind string) string {
	switch {
	case candidate && kind == db.KindMixed:
		return "candidate_vs_llm"
	case kind == db.KindBlock && score < c.LowThreshold:
		return "low_vs_block"
	}
	return ""
}
