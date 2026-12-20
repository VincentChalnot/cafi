package classify

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/VincentChalnot/cafi/internal/db"
)

// Consolidation groups the free-form theme labels the model wrote ("Factures",
// "Facture EDF", "Documents de facturation") into categories by the meaning of
// their embeddings: a canonical name and its synonyms. The proposals are
// pending until a human validates them (or renames, merges, rejects); only
// validated categories are offered to the model as the vocabulary to reuse.
// Labels a human placed stay where they are.

// ConsolidateReport says what a consolidation did.
type ConsolidateReport struct {
	Labels        int
	Attached      int // labels attached to an existing category
	NewCategories int
	Unchanged     int
	// Moves is what a preview proposes, label by label; an applied consolidation leaves it empty.
	Moves []TaxMove
}

// CategoryRef names a category in a preview. ID 0 is a category the operation would create.
type CategoryRef struct {
	ID        int
	Canonical string
}

// TaxMove is one label going from one category (nil: none) to another (nil: none), with the folders that carry it.
type TaxMove struct {
	Label      string
	Display    string
	Folders    int64
	From, To   *CategoryRef
	Similarity *float64
}

type taxLabel struct {
	key, display string
	uses         int64
	vec          []float32
}

type taxCategory struct {
	id        int
	canonical string
	vecs      [][]float32
	status    string
}

// Consolidate groups the themes of the current decisions. It needs the
// embedder.
func (s *Curator) Consolidate(ctx context.Context, ownerID int) (*ConsolidateReport, error) {
	return s.consolidate(ctx, ownerID, false)
}

// ConsolidatePreview says what Consolidate would do, label by label, and changes nothing but the cache of label
// vectors (the same one Consolidate fills).
func (s *Curator) ConsolidatePreview(ctx context.Context, ownerID int) (*ConsolidateReport, error) {
	return s.consolidate(ctx, ownerID, true)
}

func (s *Curator) consolidate(ctx context.Context, ownerID int, dry bool) (*ConsolidateReport, error) {
	if s.Embed == nil || s.Embed.ActiveModel() == nil {
		return nil, fmt.Errorf("theme consolidation needs the embedder: configure [embedder]")
	}
	uses, err := s.DB.ThemeUses(ctx, ownerID)
	if err != nil {
		return nil, err
	}
	byKey := map[string]*taxLabel{}
	spell := map[string]map[string]int64{}
	for _, u := range uses {
		k := Normalize(u.Display)
		if k == "" {
			continue
		}
		if byKey[k] == nil {
			byKey[k] = &taxLabel{key: k}
			spell[k] = map[string]int64{}
		}
		byKey[k].uses += u.Uses
		spell[k][u.Display] += u.Uses
	}
	var labels []*taxLabel
	for k, l := range byKey {
		best, bn := "", int64(-1)
		for d, n := range spell[k] {
			if n > bn || (n == bn && d < best) {
				best, bn = d, n
			}
		}
		l.display = best
		labels = append(labels, l)
	}
	sort.Slice(labels, func(i, j int) bool {
		if labels[i].uses != labels[j].uses {
			return labels[i].uses > labels[j].uses
		}
		return labels[i].key < labels[j].key
	})

	cats, _, err := s.DB.Taxonomy(ctx, ownerID)
	if err != nil {
		return nil, err
	}
	assigned := map[string]bool{}
	for _, c := range cats {
		for _, l := range c.Labels {
			assigned[l.Label] = true
		}
	}
	// Everything must be embedded: the labels in use and the members of the
	// categories they may join.
	var texts []string
	seen := map[string]bool{}
	add := func(t string) {
		t = strings.ToLower(strings.TrimSpace(t))
		if t != "" && !seen[t] {
			seen[t] = true
			texts = append(texts, t)
		}
	}
	for _, l := range labels {
		add(l.display)
	}
	for _, c := range cats {
		add(c.Canonical)
		for _, l := range c.Labels {
			add(l.Display)
		}
	}
	vecs, err := s.Embed.LabelVectors(ctx, ownerID, texts)
	if err != nil {
		return nil, err
	}
	vec := func(t string) []float32 { return vecs[strings.ToLower(strings.TrimSpace(t))] }

	var tcs []*taxCategory
	for _, c := range cats {
		if c.Status == db.CategoryRejected {
			continue
		}
		tc := &taxCategory{id: c.ID, canonical: c.Canonical, status: c.Status, vecs: [][]float32{vec(c.Canonical)}}
		for _, l := range c.Labels {
			tc.vecs = append(tc.vecs, vec(l.Display))
		}
		tcs = append(tcs, tc)
	}
	rejected := map[string]bool{}
	for _, c := range cats {
		if c.Status == db.CategoryRejected {
			for _, l := range c.Labels {
				rejected[l.Label] = true
			}
		}
	}

	rep := &ConsolidateReport{Labels: len(labels)}
	thr := s.Cfg.Taxonomy.Similarity
	for _, l := range labels {
		if assigned[l.key] || rejected[l.key] {
			rep.Unchanged++
			continue
		}
		l.vec = vec(l.display)
		var best *taxCategory
		bestSim := 0.0
		for _, c := range tcs {
			sim := 0.0
			for _, v := range c.vecs {
				sim = max(sim, Cosine(l.vec, v))
			}
			if Normalize(c.canonical) == l.key {
				sim = 1
			}
			if sim > bestSim {
				best, bestSim = c, sim
			}
		}
		if best != nil && bestSim >= thr {
			sim := bestSim
			if dry {
				rep.Moves = append(rep.Moves, TaxMove{Label: l.key, Display: l.display, Folders: l.uses, To: &CategoryRef{ID: best.id, Canonical: best.canonical}, Similarity: &sim})
			} else if err := s.DB.AssignLabel(ctx, ownerID, l.key, l.display, &best.id, &sim, false); err != nil {
				return nil, err
			}
			best.vecs = append(best.vecs, l.vec)
			rep.Attached++
			continue
		}
		id := 0
		one := 1.0
		if dry {
			rep.Moves = append(rep.Moves, TaxMove{Label: l.key, Display: l.display, Folders: l.uses, To: &CategoryRef{Canonical: l.display}, Similarity: &one})
		} else {
			var err error
			if id, err = s.DB.CreateCategory(ctx, ownerID, l.display); err != nil {
				return nil, err
			}
			if err := s.DB.AssignLabel(ctx, ownerID, l.key, l.display, &id, &one, false); err != nil {
				return nil, err
			}
		}
		tcs = append(tcs, &taxCategory{id: id, canonical: l.display, status: db.CategoryPending, vecs: [][]float32{l.vec}})
		rep.NewCategories++
	}
	return rep, nil
}

// ThemeResolver maps a theme label to its category.
type ThemeResolver struct {
	byLabel map[string]string // normalised label -> canonical
}

// LoadResolver reads the taxonomy: labels of pending and validated categories
// resolve to the canonical name.
func LoadResolver(ctx context.Context, d *db.DB, ownerID int) (*ThemeResolver, error) {
	cats, _, err := d.Taxonomy(ctx, ownerID)
	if err != nil {
		return nil, err
	}
	r := &ThemeResolver{byLabel: map[string]string{}}
	for _, c := range cats {
		if c.Status == db.CategoryRejected {
			continue
		}
		r.byLabel[Normalize(c.Canonical)] = c.Canonical
		for _, l := range c.Labels {
			r.byLabel[l.Label] = c.Canonical
		}
	}
	return r, nil
}

// Canonical returns the canonical theme of a label (the label itself, folded,
// when it belongs to no category).
func (r *ThemeResolver) Canonical(theme string) string {
	if r != nil {
		if c, ok := r.byLabel[Normalize(theme)]; ok {
			return Normalize(c)
		}
	}
	return Normalize(theme)
}
