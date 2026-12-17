package classify

import (
	"context"
	"math"

	"github.com/VincentChalnot/cafi/internal/db"
)

// scoreCoherence computes and stores the coherence of a folder next to its
// effective decision.
func (s *Service) scoreCoherence(ctx context.Context, ownerID int, f *db.Folder, cur *db.Decision) error {
	co := s.Cfg.Coherence
	kids, err := s.builder.Children(ctx, f, 500)
	if err != nil {
		return err
	}
	var children []ChildTheme
	for _, k := range kids {
		ct := ChildTheme{Weight: float64(k.Folder.FileCount)}
		if k.Decision != nil && k.Decision.Kind != db.KindUnknown {
			ct.Theme, ct.Kind = k.Decision.Theme, k.Decision.Kind
		}
		children = append(children, ct)
	}
	var theme *float64
	var res ThemeResult
	if len(children) > 0 {
		res = GroupThemes(children, s.similarity(ctx, ownerID, children), co.ThemeSimilarity)
		theme = &res.Share
	}
	files, err := s.DB.FolderFileList(ctx, f, 5000)
	if err != nil {
		return err
	}
	var names []string
	for _, x := range files {
		names = append(names, x.Filename)
	}
	for _, k := range kids {
		names = append(names, k.Folder.Name)
	}
	date := DateScore(f.MinMtime, f.MaxMtime, co.DateScaleDays)
	prefix := PrefixScore(names, s.Namer)
	score := Combine(co, theme, date, prefix)
	candidate := score >= co.Threshold || res.AllBlocks
	row := db.Coherence{
		SourceID: f.SourceID, Path: f.Path, Score: score, ThemeShare: theme, DateScore: date, PrefixScore: prefix,
		ChildrenDecided: len(children), Candidate: candidate, SameThemeChildren: res.AllBlocks,
	}
	if d := Disagreement(co, score, candidate, cur.Kind); d != "" {
		row.Disagreement = &d
	}
	return s.DB.UpsertCoherence(ctx, row)
}

// similarity returns the cosine similarity of two theme labels by the
// embeddings of the labels, or 0 when there is no embedder (labels are then
// grouped by exact equality only).
func (s *Service) similarity(ctx context.Context, ownerID int, children []ChildTheme) func(a, b string) float64 {
	if s.Embed == nil || s.Embed.ActiveModel() == nil {
		return func(a, b string) float64 { return 0 }
	}
	seen := map[string]bool{}
	var labels []string
	for _, c := range children {
		if c.Theme != "" && !seen[c.Theme] {
			seen[c.Theme] = true
			labels = append(labels, c.Theme)
		}
	}
	vecs, err := s.Embed.LabelVectors(ctx, ownerID, labels)
	if err != nil {
		s.Log.Warn("classification: themes grouped by exact label (embedder unavailable)", "error", err)
		return func(a, b string) float64 { return 0 }
	}
	return func(a, b string) float64 { return Cosine(vecs[a], vecs[b]) }
}

// Cosine is the cosine similarity of two vectors (0 when either is missing).
func Cosine(a, b []float32) float64 {
	if len(a) == 0 || len(a) != len(b) {
		return 0
	}
	var dot, na, nb float64
	for i := range a {
		dot += float64(a[i]) * float64(b[i])
		na += float64(a[i]) * float64(a[i])
		nb += float64(b[i]) * float64(b[i])
	}
	if na == 0 || nb == 0 {
		return 0
	}
	return dot / math.Sqrt(na*nb)
}
