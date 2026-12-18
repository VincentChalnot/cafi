package triage

import (
	"context"
	"errors"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/classify"
	"github.com/VincentChalnot/cafi/internal/db"
)

// Verdict is a decision as the card shows it.
type Verdict struct {
	DecisionID    int64    `json:"decision_id"`
	Kind          string   `json:"kind"`
	Theme         string   `json:"theme"`
	Confidence    float64  `json:"confidence"`
	Source        string   `json:"source"`
	Reasons       []string `json:"reasons"`
	PromptVersion string   `json:"prompt_version"`
	Model         string   `json:"model"`
	Note          string   `json:"note"`
	DecidedAt     string   `json:"decided_at"`
	// Disagreement: the coherence score and the model disagree (candidate_vs_llm, low_vs_block).
	Disagreement *string `json:"disagreement"`
	NeedsReview  bool    `json:"needs_review"`
	ReviewReason *string `json:"review_reason"`
}

// MimeShare is a bar of the type distribution.
type MimeShare struct {
	Type  string  `json:"type"`
	Files int64   `json:"files"`
	Share float64 `json:"share"`
}

// PreviewRef names a file whose preview illustrates the card; the route that serves it is the previews one.
type PreviewRef struct {
	Blake3 string `json:"blake3"`
	Name   string `json:"name"`
	Mime   string `json:"mime"`
	// Kind is the preview kind that suits the file: thumb, page or poster.
	Kind string `json:"kind"`
	// URL is the signed link of the preview (a few minutes, bound to the caller), when previews are enabled.
	URL string `json:"preview_url,omitempty"`
}

// ThemeCount is a theme and how many siblings carry it.
type ThemeCount struct {
	Theme string `json:"theme"`
	Count int    `json:"count"`
}

// Siblings summarises the decisions taken on the folders next to this one.
type Siblings struct {
	Total   int          `json:"total"`
	Decided int          `json:"decided"`
	Themes  []ThemeCount `json:"themes"`
}

// ParentVerdict is the verdict of the enclosing folder.
type ParentVerdict struct {
	Path       string  `json:"path"`
	Kind       string  `json:"kind"`
	Theme      string  `json:"theme"`
	Confidence float64 `json:"confidence"`
	Source     string  `json:"source"`
}

// Destination is where the tidy plan would move the folder.
type Destination struct {
	PlanID int64  `json:"plan_id"`
	Path   string `json:"dst_path"`
	Rule   string `json:"rule"`
	State  string `json:"state"`
}

// Alternative is a validated theme near the folder by meaning.
type Alternative struct {
	Theme  string  `json:"theme"`
	Cosine float64 `json:"cosine"`
}

// Previous is what a person decided on the node before (a re-check).
type Previous struct {
	Kind  string `json:"kind"`
	Theme string `json:"theme"`
	By    string `json:"by"`
	At    string `json:"at"`
	Note  string `json:"note"`
}

// Card is a folder with the evidence to decide it.
type Card struct {
	FolderID        int64          `json:"folder_id"`
	Source          string         `json:"source"`
	Path            string         `json:"path"`
	Breadcrumb      []string       `json:"breadcrumb"`
	Bytes           int64          `json:"bytes"`
	Files           int64          `json:"files"`
	MinMtime        *int64         `json:"min_mtime"`
	MaxMtime        *int64         `json:"max_mtime"`
	DependencyBytes int64          `json:"dependency_bytes"`
	DependencyDirs  int            `json:"dependency_dirs"`
	Verdict         *Verdict       `json:"verdict"`
	Types           []MimeShare    `json:"types"`
	Samples         []string       `json:"samples"`
	Previews        []PreviewRef   `json:"previews"`
	Siblings        Siblings       `json:"siblings"`
	Parent          *ParentVerdict `json:"parent"`
	Proposed        *Destination   `json:"proposed"`
	Alternatives    []Alternative  `json:"alternatives"`
	SimilarCount    int            `json:"similar_count"`
	Previous        *Previous      `json:"previous_decision"`
	Project         *string        `json:"project_type"`
	InQueue         bool           `json:"in_queue"`
}

const maxSamples, maxPreviews = 12, 6

var previewKinds = map[string]string{
	"image/jpeg": "thumb", "image/png": "thumb", "image/gif": "thumb", "image/webp": "thumb", "image/bmp": "thumb", "image/tiff": "thumb", "image/heic": "thumb",
	"application/pdf": "page",
}

func previewKind(mime string) string {
	mime = strings.ToLower(strings.TrimSpace(strings.SplitN(mime, ";", 2)[0]))
	if k, ok := previewKinds[mime]; ok {
		return k
	}
	if strings.HasPrefix(mime, "video/") {
		return "poster"
	}
	return ""
}

func hasHoleBelow(sc authz.Scope, f *db.Folder) bool {
	for _, h := range sc.Holes(authz.Browse, f.SourceID) {
		if h != f.Path && under(f.Path, h) {
			return true
		}
	}
	return false
}

// Card builds the card of a folder the caller may see (f comes from a scoped read, its figures already
// leave out what the caller cannot see).
func (s *Store) Card(ctx context.Context, sc authz.Scope, userID int, f *db.Folder) (*Card, error) {
	c := &Card{FolderID: f.ID, Source: f.SourceCode, Path: f.Path, Files: f.FileCount, Bytes: f.TotalSize, MinMtime: f.MinMtime, MaxMtime: f.MaxMtime,
		Breadcrumb: []string{}, Types: []MimeShare{}, Samples: []string{}, Previews: []PreviewRef{}, Alternatives: []Alternative{}, Siblings: Siblings{Themes: []ThemeCount{}}}
	if f.Path != "" {
		c.Breadcrumb = strings.Split(f.Path, "/")
	}
	if f.Project != nil && f.Project.Type != nil {
		c.Project = f.Project.Type
	}
	// Dependency directories are nobody's work: out of the figures, mentioned with their weight.
	uses, err := s.DB.VisibleDependencyUses(ctx, sc, f)
	if err != nil {
		return nil, err
	}
	mimes := map[string]int64{}
	for m, n := range f.MimeCounts {
		mimes[m] = n
	}
	for _, u := range uses {
		c.Files -= u.Files
		c.Bytes -= u.Size
		c.DependencyBytes += u.Size
		c.DependencyDirs += u.Dirs
		for m, n := range u.Mimes {
			if mimes[m] -= n; mimes[m] <= 0 {
				delete(mimes, m)
			}
		}
	}
	var totalFiles int64
	for _, n := range mimes {
		totalFiles += n
	}
	for m, n := range mimes {
		c.Types = append(c.Types, MimeShare{Type: m, Files: n, Share: round3(float64(n) / float64(max(totalFiles, 1)))})
	}
	sort.Slice(c.Types, func(i, j int) bool {
		if c.Types[i].Files != c.Types[j].Files {
			return c.Types[i].Files > c.Types[j].Files
		}
		return c.Types[i].Type < c.Types[j].Type
	})
	if len(c.Types) > 8 {
		c.Types = c.Types[:8]
	}

	if f.Class != nil {
		d, err := s.DB.CurrentDecision(ctx, f.SourceID, db.NodeFolder, f.Path)
		if err != nil {
			return nil, err
		}
		v := &Verdict{DecisionID: f.Class.DecisionID, Kind: f.Class.Kind, Theme: f.Class.Theme, Confidence: round3(f.Class.Confidence), Source: f.Class.Source, Reasons: []string{},
			NeedsReview: f.Class.NeedsReview, ReviewReason: f.Class.ReviewReason, Disagreement: f.Class.Disagreement, DecidedAt: f.Class.DecidedAt.UTC().Format(time.RFC3339)}
		if d != nil && d.ID == v.DecisionID {
			v.Reasons, v.PromptVersion, v.Model, v.Note = append(v.Reasons, d.Reasons...), d.PromptVersion, d.Model, d.Note
			if d.Source == db.SrcHuman {
				c.Previous = s.previous(ctx, d)
			}
		}
		c.Verdict = v
	}

	if err := s.fillFiles(ctx, sc, userID, f, c); err != nil {
		return nil, err
	}
	if err := s.fillContext(ctx, sc, f, c); err != nil {
		return nil, err
	}
	if c.Proposed, err = s.proposed(ctx, sc.UserID, f); err != nil {
		return nil, err
	}
	if !hasHoleBelow(sc, f) {
		if c.Alternatives, err = s.alternatives(ctx, sc, f); err != nil {
			return nil, err
		}
	}
	sim, err := s.Similar(ctx, sc, userID, f)
	if err != nil {
		return nil, err
	}
	c.SimilarCount = len(sim)
	var inq int
	if inq, err = s.inQueue(ctx, sc, f.SourceID, f.Path); err == nil {
		c.InQueue = inq > 0
	}
	return c, nil
}

func round3(x float64) float64 { return float64(int(x*1000+0.5)) / 1000 }

func (s *Store) previous(ctx context.Context, d *db.Decision) *Previous {
	p := &Previous{Kind: d.Kind, Theme: d.Theme, Note: d.Note, At: d.CreatedAt.UTC().Format(time.RFC3339)}
	if d.DecidedBy != nil {
		if names, err := s.DB.UserNames(ctx, []int{*d.DecidedBy}); err == nil {
			p.By = names[*d.DecidedBy]
		}
	}
	return p
}

// fillFiles reads the file names under the folder the caller may see: a spread of names as samples, and a few
// files whose previews illustrate the card (only for those who may read content).
func (s *Store) fillFiles(ctx context.Context, sc authz.Scope, userID int, f *db.Folder, c *Card) error {
	var a sqlArgs
	q := `SELECT fp.filename, fp.folder, b.blake3, coalesce(b.mime_type, '')
	        FROM file_paths fp JOIN blobs b ON b.id = fp.blob_id
	       WHERE fp.source_id = ` + a.add(f.SourceID) + ` AND fp.deleted_at IS NULL AND ` + sc.Cond(authz.Browse, a.add, "fp.source_id", "fp.folder") + `
	         AND NOT EXISTS (SELECT 1 FROM folders d WHERE d.source_id = fp.source_id AND d.path = fp.folder AND d.dependency_dir IS NOT NULL)`
	if f.Path != "" {
		q += ` AND ` + authz.PrefixCond(a.add, "fp.folder", f.Path)
	}
	rows, err := s.Pool.Query(ctx, q+` ORDER BY fp.folder COLLATE "C", fp.filename COLLATE "C" LIMIT 3000`, a.vals...)
	if err != nil {
		return err
	}
	defer rows.Close()
	type file struct{ name, folder, hash, mime string }
	var files []file
	for rows.Next() {
		var x file
		if err := rows.Scan(&x.name, &x.folder, &x.hash, &x.mime); err != nil {
			return err
		}
		files = append(files, x)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if n := len(files); n > 0 {
		step := max(n/maxSamples, 1)
		for i := 0; i < n && len(c.Samples) < maxSamples; i += step {
			c.Samples = append(c.Samples, files[i].name)
		}
	}
	seen := map[string]bool{}
	for _, x := range files {
		if len(c.Previews) == maxPreviews {
			break
		}
		k := previewKind(x.mime)
		if k == "" || seen[x.hash] || !sc.Can(authz.Content, f.SourceID, x.folder) {
			continue
		}
		seen[x.hash] = true
		ref := PreviewRef{Blake3: x.hash, Name: x.name, Mime: x.mime, Kind: k}
		if s.PreviewURL != nil {
			ref.URL = s.PreviewURL(x.hash, k, userID)
		}
		c.Previews = append(c.Previews, ref)
	}
	return nil
}

// fillContext adds the siblings' decisions and the parent's verdict.
func (s *Store) fillContext(ctx context.Context, sc authz.Scope, f *db.Folder, c *Card) error {
	if f.ParentID == nil {
		return nil
	}
	var a sqlArgs
	rows, err := s.Pool.Query(ctx, `
		SELECT f.id, f.path, cd.kind, cd.theme, cd.confidence, cd.source
		  FROM folders f JOIN sources s ON s.id = f.source_id `+db.FolderDecisionLateral+`
		 WHERE f.parent_id = `+a.add(*f.ParentID)+` AND f.id <> `+a.add(f.ID)+` AND `+sc.Cond(authz.Browse, a.add, "f.source_id", "f.path"), a.vals...)
	if err != nil {
		return err
	}
	defer rows.Close()
	themes := map[string]int{}
	for rows.Next() {
		var id int64
		var path string
		var kind, theme, source *string
		var conf *float64
		if err := rows.Scan(&id, &path, &kind, &theme, &conf, &source); err != nil {
			return err
		}
		c.Siblings.Total++
		if kind != nil && *kind != db.KindUnknown {
			c.Siblings.Decided++
			if theme != nil && *theme != "" {
				themes[*theme]++
			}
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for t, n := range themes {
		c.Siblings.Themes = append(c.Siblings.Themes, ThemeCount{Theme: t, Count: n})
	}
	sort.Slice(c.Siblings.Themes, func(i, j int) bool {
		if c.Siblings.Themes[i].Count != c.Siblings.Themes[j].Count {
			return c.Siblings.Themes[i].Count > c.Siblings.Themes[j].Count
		}
		return c.Siblings.Themes[i].Theme < c.Siblings.Themes[j].Theme
	})
	if len(c.Siblings.Themes) > 5 {
		c.Siblings.Themes = c.Siblings.Themes[:5]
	}
	pp := parentOf(f.Path)
	if !sc.Can(authz.Browse, f.SourceID, pp) {
		return nil
	}
	d, err := s.DB.CurrentDecision(ctx, f.SourceID, db.NodeFolder, pp)
	if err != nil || d == nil {
		return err
	}
	c.Parent = &ParentVerdict{Path: pp, Kind: d.Kind, Theme: d.Theme, Confidence: round3(d.Confidence), Source: d.Source}
	return nil
}

// proposed is where an active plan would put the folder.
func (s *Store) proposed(ctx context.Context, owner int, f *db.Folder) (*Destination, error) {
	var d Destination
	err := s.Pool.QueryRow(ctx, `
		SELECT o.plan_id, o.dst_path, coalesce(o.basis->>'rule', ''), o.state
		  FROM tidy_ops o JOIN tidy_plans p ON p.id = o.plan_id
		 WHERE p.status <> 'archived' AND p.created_by = $3 AND NOT p.quarantined AND o.src_source_id = $1 AND o.src_path = $2 AND o.node_type = 'folder'
		   AND o.kind IN ('move_folder', 'archive_project', 'merge_folders') AND o.state IN ('proposed', 'accepted', 'edited') AND o.dst_path IS NOT NULL
		 ORDER BY o.id DESC LIMIT 1`, f.SourceID, f.Path, owner).Scan(&d.PlanID, &d.Path, &d.Rule, &d.State)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &d, nil
}

// alternatives are the validated themes nearest to the folder's signature, by the corrections people made on
// similar folders; none when no embedding service is configured.
func (s *Store) alternatives(ctx context.Context, sc authz.Scope, f *db.Folder) ([]Alternative, error) {
	vec, model, err := s.Curator.SignatureVector(ctx, f)
	if err != nil || vec == nil {
		return []Alternative{}, nil // the card stands without them
	}
	tax, _, err := s.DB.TidyTaxonomy(ctx, sc.UserID)
	if err != nil {
		return nil, err
	}
	var a sqlArgs
	cast := db.VectorCast(model.Dimension)
	rows, err := s.Pool.Query(ctx, `
		SELECT c.theme, c.source_id, c.path, 1 - (s.embedding::`+cast+` OPERATOR(public.<=>) `+a.add(db.VecText(vec))+`::text::`+cast+`)
		  FROM current_decisions c JOIN decision_signatures s ON s.decision_id = c.id
		 WHERE c.source = 'human' AND s.model_id = `+a.add(model.ID)+` AND c.node_type = 'folder' AND c.kind = 'thematic_block'
		   AND NOT (c.source_id = `+a.add(f.SourceID)+` AND c.path = `+a.add(f.Path)+`) AND `+sc.Cond(authz.Browse, a.add, "c.source_id", "c.path")+`
		 ORDER BY s.embedding::`+cast+` OPERATOR(public.<=>) `+a.add(db.VecText(vec))+`::text::`+cast+` LIMIT 30`, a.vals...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	best := map[string]float64{}
	for rows.Next() {
		var theme, path string
		var src int
		var cos float64
		if err := rows.Scan(&theme, &src, &path, &cos); err != nil {
			return nil, err
		}
		cat, ok := tax[classify.Normalize(theme)]
		if !ok || !cat.Validated {
			continue
		}
		if prev, seen := best[cat.Canonical]; !seen || cos > prev {
			best[cat.Canonical] = cos
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := []Alternative{}
	for t, cos := range best {
		out = append(out, Alternative{Theme: t, Cosine: round3(cos)})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Cosine != out[j].Cosine {
			return out[i].Cosine > out[j].Cosine
		}
		return out[i].Theme < out[j].Theme
	})
	if len(out) > 3 {
		out = out[:3]
	}
	return out, nil
}
