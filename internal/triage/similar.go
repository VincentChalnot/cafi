package triage

import (
	"context"
	"math"
	"regexp"
	"sort"
	"strings"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/classify"
	"github.com/VincentChalnot/cafi/internal/db"
)

// maxSimilar caps the sibling list of a card.
const maxSimilar = 50

// Sibling is a folder that looks like a card and may receive the same verdict.
type Sibling struct {
	FolderID   int64    `json:"folder_id"`
	Path       string   `json:"path"`
	Name       string   `json:"name"`
	Bytes      int64    `json:"bytes"`
	Files      int64    `json:"files"`
	Kind       *string  `json:"kind"`
	Theme      *string  `json:"theme"`
	Confidence *float64 `json:"confidence"`
	// Why says what makes it similar: same_verdict, similar_signature, name_pattern.
	Why []string `json:"why"`
	// Cosine of the folder signatures, when that is what matched.
	Cosine float64 `json:"cosine,omitempty"`
}

var (
	digitsRe  = regexp.MustCompile(`\d+`)
	counterRe = regexp.MustCompile(`\s*\(\d+\)\s*$|[\s_-]+(copy|copie)(\s*\d+)?$`)
)

// namePattern folds a folder name to its pattern: case and accents out, a trailing copy counter out, numbers
// as #. "Nouveau dossier (2)" and "Nouveau dossier" share one, so do "IMG_2041" and "IMG_2042", "2021-03" and "2019-11".
func namePattern(name string) string {
	n := classify.Normalize(name)
	n = counterRe.ReplaceAllString(n, "")
	n = digitsRe.ReplaceAllString(n, "#")
	return strings.TrimSpace(n)
}

// informative reports whether a pattern says something: a pattern of only numbers and separators would
// match every dated folder.
func informative(p string) bool {
	letters := 0
	for _, r := range p {
		if r >= 'a' && r <= 'z' || r > 127 {
			letters++
		}
	}
	return letters >= 3
}

func cosine(a, b []float32) float64 {
	var dot, na, nb float64
	for i := range a {
		if i >= len(b) {
			break
		}
		dot += float64(a[i]) * float64(b[i])
		na += float64(a[i]) * float64(a[i])
		nb += float64(b[i]) * float64(b[i])
	}
	if na == 0 || nb == 0 {
		return 0
	}
	return dot / (math.Sqrt(na) * math.Sqrt(nb))
}

// Similar lists the siblings of a card that could take its verdict (spec 10 §A.4): same parent, not decided by a
// person, never under a protected or Immich path, never into a project, and one of: the same verdict, a
// folder signature close by meaning, a shared name pattern. At most 50, the biggest first.
func (s *Store) Similar(ctx context.Context, sc authz.Scope, userID int, f *db.Folder) ([]Sibling, error) {
	if f.ParentID == nil || f.Path == "" {
		return []Sibling{}, nil
	}
	isProject := f.Project != nil && f.Project.Role == "root"
	var a sqlArgs
	extra := ` AND f.parent_id = ` + a.add(*f.ParentID) + ` AND f.id <> ` + a.add(f.ID) + ` AND cd.source IS DISTINCT FROM 'human'`
	if !isProject {
		extra += ` AND f.project_role IS NULL`
	} else {
		extra += ` AND f.project_role = 'root'`
	}
	with := s.candidateSQL(&a, sc, userID, []int{f.SourceID}, QueueFilter{}, extra)
	rows, err := s.Pool.Query(ctx, with+` SELECT id, path, bytes, file_count, kind, theme, confidence FROM cand ORDER BY bytes DESC, path COLLATE "C" LIMIT 300`, a.vals...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var cands []Sibling
	for rows.Next() {
		var x Sibling
		if err := rows.Scan(&x.FolderID, &x.Path, &x.Bytes, &x.Files, &x.Kind, &x.Theme, &x.Confidence); err != nil {
			return nil, err
		}
		x.Name = x.Path[strings.LastIndex(x.Path, "/")+1:]
		x.Why = []string{}
		cands = append(cands, x)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	var kind, theme string
	if f.Class != nil && f.Class.Kind != db.KindUnknown {
		kind, theme = f.Class.Kind, classify.Normalize(f.Class.Theme)
	}
	pat := namePattern(f.Name)
	var vec []float32
	if !hasHoleBelow(sc, f) {
		vec, _, _ = s.Curator.SignatureVector(ctx, f)
	}
	embedded := 0
	var out []Sibling
	for _, x := range cands {
		if kind != "" && x.Kind != nil && *x.Kind == kind && x.Theme != nil && classify.Normalize(*x.Theme) == theme {
			x.Why = append(x.Why, "same_verdict")
		}
		if p := namePattern(x.Name); informative(p) && p == pat {
			x.Why = append(x.Why, "name_pattern")
		}
		if vec != nil && len(x.Why) == 0 && embedded < maxSimilar {
			if sib, err := s.DB.GetFolderByID(ctx, sc, x.FolderID); err == nil && !hasHoleBelow(sc, sib) {
				embedded++
				if v, _, err := s.Curator.SignatureVector(ctx, sib); err == nil && v != nil {
					if c := cosine(vec, v); c >= s.SimilarThreshold {
						x.Why, x.Cosine = append(x.Why, "similar_signature"), round3(c)
					}
				}
			}
		}
		if len(x.Why) > 0 {
			out = append(out, x)
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Bytes > out[j].Bytes })
	if len(out) > maxSimilar {
		out = out[:maxSimilar]
	}
	if out == nil {
		out = []Sibling{}
	}
	return out, nil
}
