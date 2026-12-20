package classify

import (
	"context"
	"errors"
	"sort"
	"strings"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
)

// TaxPreview is what a merge or a move would change, as the scope sees it: only the labels used under folders it can
// browse are listed, and the folder counts are those of such folders.
type TaxPreview struct {
	Moves   []TaxMove
	Folders int64
	Removed *CategoryRef // the category that disappears (a merge)
}

// visibleUses counts, by normalised label, the folders the scope sees that carry it.
func (c *Curator) visibleUses(ctx context.Context, sc authz.Scope) (map[string]int64, error) {
	all, err := c.DB.VisibleThemeUses(ctx, sc)
	if err != nil {
		return nil, err
	}
	uses := map[string]int64{}
	for _, u := range all {
		uses[Normalize(u.Display)] += u.Uses
	}
	return uses, nil
}

func findCategory(cvs []CategoryView, id int) *CategoryView {
	for i := range cvs {
		if cvs[i].ID == id {
			return &cvs[i]
		}
	}
	return nil
}

// PreviewMerge says what merging category from into category into would move. A category the scope does not see is
// db.ErrNotFound.
func (c *Curator) PreviewMerge(ctx context.Context, sc authz.Scope, from, into int) (*TaxPreview, error) {
	cvs, _, err := c.TaxonomyView(ctx, sc)
	if err != nil {
		return nil, err
	}
	src, dst := findCategory(cvs, from), findCategory(cvs, into)
	if src == nil || dst == nil {
		return nil, db.ErrNotFound
	}
	uses, err := c.visibleUses(ctx, sc)
	if err != nil {
		return nil, err
	}
	p := &TaxPreview{Moves: []TaxMove{}, Removed: &CategoryRef{ID: src.ID, Canonical: src.Canonical}}
	fromRef, toRef := *p.Removed, CategoryRef{ID: dst.ID, Canonical: dst.Canonical}
	for _, l := range src.Labels {
		p.Moves = append(p.Moves, TaxMove{Label: l.Label, Display: l.Display, Folders: uses[l.Label], From: &fromRef, To: &toRef})
		p.Folders += uses[l.Label]
	}
	sortMoves(p.Moves)
	return p, nil
}

// PreviewMove says what putting a label in a category (0: in none) would change.
func (c *Curator) PreviewMove(ctx context.Context, sc authz.Scope, label string, categoryID int) (*TaxPreview, error) {
	key, display, err := c.labelForMove(ctx, sc.UserID, label, categoryID)
	if err != nil {
		return nil, err
	}
	cvs, _, err := c.TaxonomyView(ctx, sc)
	if err != nil {
		return nil, err
	}
	uses, err := c.visibleUses(ctx, sc)
	if err != nil {
		return nil, err
	}
	m := TaxMove{Label: key, Display: display, Folders: uses[key]}
	for i := range cvs {
		for _, l := range cvs[i].Labels {
			if l.Label == key {
				m.From = &CategoryRef{ID: cvs[i].ID, Canonical: cvs[i].Canonical}
			}
		}
	}
	if categoryID != 0 {
		dst := findCategory(cvs, categoryID)
		if dst == nil {
			return nil, db.ErrNotFound
		}
		m.To = &CategoryRef{ID: dst.ID, Canonical: dst.Canonical}
	}
	return &TaxPreview{Moves: []TaxMove{m}, Folders: m.Folders}, nil
}

func sortMoves(m []TaxMove) {
	sort.SliceStable(m, func(i, j int) bool {
		if m[i].Folders != m[j].Folders {
			return m[i].Folders > m[j].Folders
		}
		return m[i].Label < m[j].Label
	})
}

// SimilarCategory is a category whose name means about the same as another's.
type SimilarCategory struct {
	ID         int
	Canonical  string
	Similarity float64
}

// SimilarCategories lists, for each of the categories, the n others whose names are the closest by the cosine of
// their embeddings, closest first. It needs the embedder; without it, or when it does not answer, it returns an
// error and the caller leaves the lists out.
func (c *Curator) SimilarCategories(ctx context.Context, ownerID int, cats []CategoryView, n int) (map[int][]SimilarCategory, error) {
	if c.Embed == nil || c.Embed.ActiveModel() == nil {
		return nil, errNoEmbedder
	}
	key := func(t string) string { return strings.ToLower(strings.TrimSpace(t)) }
	var texts []string
	for _, cat := range cats {
		texts = append(texts, key(cat.Canonical))
	}
	vecs, err := c.Embed.LabelVectors(ctx, ownerID, texts)
	if err != nil {
		return nil, err
	}
	out := make(map[int][]SimilarCategory, len(cats))
	for _, a := range cats {
		var near []SimilarCategory
		for _, b := range cats {
			if a.ID == b.ID {
				continue
			}
			near = append(near, SimilarCategory{ID: b.ID, Canonical: b.Canonical, Similarity: Cosine(vecs[key(a.Canonical)], vecs[key(b.Canonical)])})
		}
		sort.SliceStable(near, func(i, j int) bool {
			if near[i].Similarity != near[j].Similarity {
				return near[i].Similarity > near[j].Similarity
			}
			return near[i].ID < near[j].ID
		})
		if len(near) > n {
			near = near[:n]
		}
		out[a.ID] = near
	}
	return out, nil
}

var errNoEmbedder = errors.New("the embedding service is not configured")
