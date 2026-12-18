package classify

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/VincentChalnot/cafi/internal/db"
)

// Signature is the text that stands for a folder when looking for the human
// corrections that resemble it: its path, the kinds of file it holds and a few
// names. It is what is embedded for a correction and for the folder to classify.
func Signature(sum *Summary) string {
	var parts []string
	var segs []string
	for _, p := range sum.Path {
		segs = append(segs, p.Name)
	}
	parts = append(parts, strings.Join(segs, "/"))
	if len(sum.Stats.Types) > 0 {
		parts = append(parts, "types: "+strings.Join(sum.Stats.Types[:min(3, len(sum.Stats.Types))], ", "))
	}
	if len(sum.FileNames) > 0 {
		parts = append(parts, "files: "+strings.Join(sum.FileNames[:min(10, len(sum.FileNames))], ", "))
	}
	return clip(strings.Join(parts, "\n"), 1000)
}

// examples returns the few-shot examples of a folder: the human decisions on the
// most similar folders. Similarity is the embedding of the folder signature when
// an embedder is there; the proximity in the tree (shared leading path
// segments, then the most recent) completes or replaces it.
func (s *Curator) examples(ctx context.Context, f *db.Folder, sum *Summary) ([]Example, error) {
	n := s.Cfg.Summary.FewShot
	if n <= 0 {
		return nil, nil
	}
	var picked []db.Decision
	seen := map[int64]bool{}
	if s.Embed != nil && s.Embed.ActiveModel() != nil {
		if vec, err := s.Embed.QueryVector(ctx, Signature(sum)); err == nil {
			ds, _, err := s.DB.NearestHumanDecisions(ctx, s.Embed.ActiveModel(), vec, f.SourceID, f.Path, n)
			if err != nil {
				return nil, err
			}
			for _, d := range ds {
				picked = append(picked, d)
				seen[d.ID] = true
			}
		}
		// An embedder that does not answer only costs the nearest-by-meaning
		// examples; the tree still provides some.
	}
	if len(picked) < n {
		hs, err := s.DB.HumanDecisions(ctx, f.SourceID, f.Path, 200)
		if err != nil {
			return nil, err
		}
		share := func(p string) int {
			a, b := strings.Split(f.Path, "/"), strings.Split(p, "/")
			k := 0
			for k < len(a) && k < len(b) && a[k] == b[k] {
				k++
			}
			return k
		}
		sort.SliceStable(hs, func(i, j int) bool {
			si, sj := 0, 0
			if hs[i].SourceID == f.SourceID {
				si = share(hs[i].Path) + 1
			}
			if hs[j].SourceID == f.SourceID {
				sj = share(hs[j].Path) + 1
			}
			return si > sj
		})
		for _, d := range hs {
			if len(picked) == n {
				break
			}
			if !seen[d.ID] {
				picked = append(picked, d)
			}
		}
	}
	out := make([]Example, len(picked))
	for i, d := range picked {
		why := d.Reasons
		if len(why) == 0 && d.Note != "" {
			why = []string{d.Note}
		}
		out[i] = Example{Folder: clip(d.Path, 120), Kind: d.Kind, Theme: d.Theme, Why: why}
	}
	return out, nil
}

// Correct records a human decision of user by (0: unattributed) on a node: it beats every other decision from
// now on and, for a folder, feeds the few-shot examples of similar folders. An
// empty kind for a file node defaults to "file".
func (s *Curator) Correct(ctx context.Context, by int, sourceID int, nodeType, p, kind, theme, note string) (int64, error) {
	c, err := s.PrepareCorrection(ctx, by, sourceID, nodeType, p, kind, theme, note)
	if err != nil {
		return 0, err
	}
	return c.Record(ctx, s.DB.Queries, nil)
}

// Correction holds a validated human decision and its optional few-shot example.
type Correction struct {
	decision  db.Decision
	modelID   int
	signature string
	vector    []float32
}

// PrepareCorrection does the expensive work (including any embedding request)
// before the decision transaction begins.
func (s *Curator) PrepareCorrection(ctx context.Context, by int, sourceID int, nodeType, p, kind, theme, note string) (*Correction, error) {
	if nodeType == db.NodeFileNode {
		kind = db.KindFile
	}
	switch kind {
	case db.KindProject, db.KindBlock, db.KindMixed, db.KindFile:
	default:
		return nil, fmt.Errorf("kind %q is not one of project, thematic_block, mixed", kind)
	}
	theme = strings.TrimSpace(theme)
	if kind == db.KindMixed {
		theme = "" // a mixed folder has no theme
	}
	if kind != db.KindMixed && theme == "" {
		return nil, fmt.Errorf("a %s needs a theme", kind)
	}
	c := &Correction{decision: db.Decision{
		SourceID: sourceID, NodeType: nodeType, Path: p, Kind: kind, Theme: theme, Confidence: 1, Source: db.SrcHuman, Note: note,
		Reasons: nonEmpty(note), DecidedBy: authorOf(by),
	}}
	if nodeType != db.NodeFolder || s.Embed == nil || s.Embed.ActiveModel() == nil {
		return c, nil
	}
	f, err := s.DB.FolderOf(ctx, sourceID, p)
	if err != nil {
		return c, nil
	}
	sum, err := s.builder.Build(ctx, f)
	if err != nil {
		return nil, err
	}
	sig := Signature(sum)
	vec, err := s.Embed.QueryVector(ctx, sig)
	if err != nil {
		s.Log.Warn("classification: no signature stored for a correction (embedder unavailable)", "path", p, "error", err)
		return c, nil
	}
	c.modelID, c.signature, c.vector = s.Embed.ActiveModel().ID, sig, vec
	return c, nil
}

// Record stores the correction, baseline and example on the caller's connection.
func (c *Correction) Record(ctx context.Context, q db.Queries, batch *int64) (int64, error) {
	d := c.decision
	d.BatchID = batch
	id, _, err := q.InsertDecision(ctx, d)
	if err != nil || d.NodeType != db.NodeFolder {
		return id, err
	}
	if err := q.SnapshotFolder(ctx, d.SourceID, d.Path); err != nil {
		return id, err
	}
	if c.vector != nil {
		err = q.SaveSignature(ctx, id, c.modelID, c.signature, c.vector)
	}
	return id, err
}

// authorOf is the author column of a decision: nil when nobody (0) took it.
func authorOf(by int) *int {
	if by == 0 {
		return nil
	}
	return &by
}

func nonEmpty(s string) []string {
	if s == "" {
		return nil
	}
	return []string{s}
}

// Preview returns what the model would be sent for a folder: the prompt
// versions and the summary, built exactly as for a request (no request is made).
func (s *Service) Preview(ctx context.Context, sourceID int, folder string) (string, error) {
	f, err := s.DB.FolderOf(ctx, sourceID, folder)
	if err != nil {
		return "", fmt.Errorf("folder %q: %w", folder, err)
	}
	sum, err := s.builder.Build(ctx, f)
	if err != nil {
		return "", err
	}
	ownerID, err := s.DB.SourceOwner(ctx, sourceID)
	if err != nil {
		return "", err
	}
	if sum.Vocabulary, err = s.vocabulary(ctx, ownerID); err != nil {
		return "", err
	}
	if sum.Examples, err = s.examples(ctx, f, sum); err != nil {
		return "", err
	}
	sum.Fit(s.Cfg.Summary.MaxChars)
	return fmt.Sprintf("prompt %s\nsummary %s (hash %s, %d chars)\n%s", s.Prompts.Folder.Version, "v"+fmt.Sprint(SummaryVersion), sum.Hash(), len(sum.Render()), sum.Render()), nil
}

// Summarize is the summary the model would see for a folder: names, types, dates and the rest, as the
// card of the triage queue shows them.
func (s *Curator) Summarize(ctx context.Context, f *db.Folder) (*Summary, error) {
	return s.builder.Build(ctx, f)
}

// SignatureVector embeds the signature of a folder. It returns nil, nil when no embedding service
// is configured: callers then do without similarity by meaning.
func (s *Curator) SignatureVector(ctx context.Context, f *db.Folder) ([]float32, *db.EmbedModel, error) {
	if s.Embed == nil || s.Embed.ActiveModel() == nil {
		return nil, nil, nil
	}
	sum, err := s.builder.Build(ctx, f)
	if err != nil {
		return nil, nil, err
	}
	vec, err := s.Embed.QueryVector(ctx, Signature(sum))
	if err != nil {
		return nil, nil, err
	}
	return vec, s.Embed.ActiveModel(), nil
}
