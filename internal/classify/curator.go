package classify

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"

	"github.com/VincentChalnot/cafi/internal/aiconfig"
	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
)

// Curator is what a human does to classifications, which needs no model:
// correcting or validating a decision, looking for the examples that resemble a
// folder, curating the theme taxonomy. The HTTP API and the CLI use it without an
// LLM configured; Service adds the model on top.
type Curator struct {
	DB    *db.DB
	Embed Embedder
	Log   *slog.Logger
	Cfg   aiconfig.Classify
	Namer *Namer

	builder *Builder
}

// NewCurator builds a Curator; emb may be nil.
func NewCurator(database *db.DB, emb Embedder, cfg aiconfig.Classify, log *slog.Logger) (*Curator, error) {
	namer, err := NewNamer(cfg.GenericNames, cfg.GenericPatterns)
	if err != nil {
		return nil, fmt.Errorf("[classify] generic_patterns: %w", err)
	}
	if log == nil {
		log = slog.Default()
	}
	return &Curator{DB: database, Embed: emb, Log: log, Cfg: cfg, Namer: namer, builder: &Builder{DB: database, Namer: namer, Cfg: cfg}}, nil
}

// ErrNothingToValidate: the folder has no model or marker verdict to confirm.
var ErrNothingToValidate = errors.New("the folder has no verdict to validate")

// Validate confirms the current verdict of a folder as a human decision: it
// stops being a guess, is never sent to the model again, and becomes a few-shot
// example. It returns the new decision.
func (c *Curator) Validate(ctx context.Context, by int, sourceID int, folder, note string) (int64, error) {
	cur, err := c.DB.CurrentDecision(ctx, sourceID, db.NodeFolder, folder)
	if err != nil {
		return 0, err
	}
	if cur == nil || cur.Kind == db.KindUnknown {
		return 0, ErrNothingToValidate
	}
	if cur.Source == db.SrcHuman {
		// Only a decision flagged after the folder changed a lot can be confirmed again.
		open, err := c.DB.HasOpenFlag(ctx, sourceID, folder)
		if err != nil {
			return 0, err
		}
		if !open {
			return 0, ErrNothingToValidate
		}
		if note == "" {
			note = "still right after the content changed"
		}
	}
	if note == "" {
		note = "validated"
	}
	return c.Correct(ctx, by, sourceID, db.NodeFolder, folder, cur.Kind, cur.Theme, note)
}

// Prioritize queues the folders at or under prefix that are not decided yet (or
// all of them with force) and puts them ahead of the rest. It returns how many
// folders were queued and how many carry the new priority.
func (c *Curator) Prioritize(ctx context.Context, sc authz.Scope, sourceID int, prefix string, priority int, force bool) (queued, prioritized int64, err error) {
	if queued, err = c.DB.EnqueueClassificationFor(ctx, sc, sourceID, prefix, force); err != nil {
		return 0, 0, err
	}
	prioritized, err = c.DB.PrioritizeSubtreeFor(ctx, sc, sourceID, prefix, priority)
	return queued, prioritized, err
}

// CategoryView is a category with its synonyms and how many folders use them.
type CategoryView struct {
	db.ThemeCategory
	Uses int64
}

// LabelView is a theme label with the folders that carry it.
type LabelView struct {
	db.ThemeLabel
	Uses int64
}

// TaxonomyView returns the scope user's categories with their labels and the number of
// folders using each, and the labels in use that belong to no category yet, as the
// scope sees them: counts are those of visible folders, and a label used only
// below hidden folders is not shown, nor a category whose labels all are.
// ThemesOf returns the spellings of the themes, as the effective decisions of the folders the scope shows write
// them, that belong to a category of the caller (every label it holds) or, when categoryID is 0, that fold to the
// label: the same match the taxonomy counts uses with. db.ErrNotFound when the category is not the caller's.
func (c *Curator) ThemesOf(ctx context.Context, sc authz.Scope, categoryID int, label string) ([]string, error) {
	keys := map[string]bool{}
	if categoryID != 0 {
		cats, _, err := c.DB.Taxonomy(ctx, sc.UserID)
		if err != nil {
			return nil, err
		}
		found := false
		for _, cat := range cats {
			if cat.ID != categoryID {
				continue
			}
			found = true
			for _, l := range cat.Labels {
				keys[l.Label] = true
			}
		}
		if !found {
			return nil, db.ErrNotFound
		}
	} else {
		keys[Normalize(label)] = true
	}
	uses, err := c.DB.VisibleThemeUses(ctx, sc)
	if err != nil {
		return nil, err
	}
	out := []string{}
	for _, u := range uses {
		if keys[Normalize(u.Display)] {
			out = append(out, u.Display)
		}
	}
	return out, nil
}

func (c *Curator) TaxonomyView(ctx context.Context, sc authz.Scope) ([]CategoryView, []LabelView, error) {
	cats, _, err := c.DB.Taxonomy(ctx, sc.UserID)
	if err != nil {
		return nil, nil, err
	}
	uses, err := c.DB.VisibleThemeUses(ctx, sc)
	if err != nil {
		return nil, nil, err
	}
	all, err := c.DB.ThemeUses(ctx, sc.UserID)
	if err != nil {
		return nil, nil, err
	}
	total := map[string]int64{}
	for _, u := range all {
		total[Normalize(u.Display)] += u.Uses
	}
	byKey := map[string]int64{}
	display := map[string]string{}
	for _, u := range uses {
		k := Normalize(u.Display)
		byKey[k] += u.Uses
		if _, ok := display[k]; !ok {
			display[k] = u.Display
		}
	}
	hidden := func(label string) bool { return total[label] > 0 && byKey[label] == 0 }
	assigned := map[string]bool{}
	var cvs []CategoryView
	for _, cat := range cats {
		cv := CategoryView{ThemeCategory: cat}
		cv.Labels = nil
		for _, l := range cat.Labels {
			assigned[l.Label] = true
			if hidden(l.Label) {
				continue
			}
			cv.Labels = append(cv.Labels, l)
			cv.Uses += byKey[l.Label]
		}
		if len(cat.Labels) > 0 && len(cv.Labels) == 0 {
			continue
		}
		cvs = append(cvs, cv)
	}
	sort.SliceStable(cvs, func(i, j int) bool { return cvs[i].Uses > cvs[j].Uses })
	var loose []LabelView
	for k, n := range byKey {
		if !assigned[k] {
			loose = append(loose, LabelView{ThemeLabel: db.ThemeLabel{Label: k, Display: display[k]}, Uses: n})
		}
	}
	sort.Slice(loose, func(i, j int) bool {
		if loose[i].Uses != loose[j].Uses {
			return loose[i].Uses > loose[j].Uses
		}
		return loose[i].Label < loose[j].Label
	})
	return cvs, loose, nil
}

// MoveLabel puts a theme label (normalised or as written) of an owner's taxonomy
// in one of their categories, or in none (categoryID 0). The label is pinned
// there: consolidation leaves it alone. It returns the id of the recorded change,
// which UndoTaxonomyChange puts back.
func (c *Curator) MoveLabel(ctx context.Context, ownerID int, label string, categoryID int) (int64, error) {
	key, display, err := c.labelForMove(ctx, ownerID, label, categoryID)
	if err != nil {
		return 0, err
	}
	var to *int
	if categoryID != 0 {
		to = &categoryID
	}
	return c.DB.MoveLabelRecorded(ctx, ownerID, ownerID, key, display, to)
}

// labelForMove checks the destination of a move and returns the label's key and how it is spelled.
func (c *Curator) labelForMove(ctx context.Context, ownerID int, label string, categoryID int) (key, display string, err error) {
	key = Normalize(label)
	if key == "" {
		return "", "", fmt.Errorf("empty label")
	}
	display = label
	cats, _, err := c.DB.Taxonomy(ctx, ownerID)
	if err != nil {
		return "", "", err
	}
	found := categoryID == 0
	for _, cat := range cats {
		if cat.ID == categoryID {
			found = true
		}
		for _, l := range cat.Labels {
			if l.Label == key {
				display = l.Display
			}
		}
	}
	if !found {
		return "", "", db.ErrNotFound
	}
	return key, display, nil
}

func (s *Curator) vocabulary(ctx context.Context, ownerID int) ([]string, error) {
	v, err := s.DB.Vocabulary(ctx, ownerID)
	if err != nil {
		return nil, err
	}
	if len(v) > s.Cfg.VocabularySize {
		v = v[:s.Cfg.VocabularySize]
	}
	return v, nil
}

// Rescan runs after the folders of a source were recomputed: the folders whose
// files changed since they were classified, and their ancestors, go back in the
// queue; human decisions are not touched, and flagged when their folder changed
// a lot. It does nothing for a source never classified.
func (c *Curator) Rescan(ctx context.Context, sourceID int) (*db.RescanReport, error) {
	if !c.Cfg.Rescan.On() {
		return &db.RescanReport{Skipped: true}, nil
	}
	return c.DB.Rescan(ctx, sourceID, c.Cfg.Rescan.HumanChange)
}
