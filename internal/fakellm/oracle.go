package fakellm

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"path"
	"slices"
	"sort"
	"strings"
	"unicode"

	"github.com/VincentChalnot/cafi/internal/fixtures"
)

// Oracle answers the classification requests of cafi-server (folders, then the
// files of a mixed folder) from a fixtures manifest, like a model that has read
// the answer key and is not always right or sure of itself: a share of the
// verdicts is wrong, a share of the right ones comes with a low confidence, a
// share of the themes is worded as a synonym, a share of the first answers is
// unusable. The noise is a pure function of the seed, the folder and the kind of
// noise, so two runs, and a request and its retry, are reproducible: an instance
// built from the same corpus shows the same states every time.
type Oracle struct {
	opts   OracleOptions
	dirs   map[string]*fixtures.DirLabel
	themes []string // every theme of the manifest, sorted: where wrong themes come from
}

// OracleOptions set how imperfect the Oracle is. Rates are in [0, 1]; the zero
// value is a perfect, constantly confident model.
type OracleOptions struct {
	Seed uint64
	// DisagreeRate is the share of folders answered wrongly: another kind (a
	// project taken for a block, a block for a mixed folder...) or another theme,
	// with a confidence that is not low.
	DisagreeRate float64
	// LowConfidenceRate is the share of right answers given with a confidence
	// under 0.6.
	LowConfidenceRate float64
	// AliasRate is the share of right themes written as one of the label's
	// aliases ("Voyages" for "Voyage au Japon"): labels for the taxonomy to
	// consolidate.
	AliasRate float64
	// InvalidRate is the share of requests whose first answer is cut off, as a
	// model that ran out of tokens produces; the retry is usually fine.
	InvalidRate float64
	// Confidence, when above zero, replaces the varying confidence of right
	// answers (a perfect model that is also constantly sure).
	Confidence float64
	// WrongKinds makes the model answer another kind for a folder (by path),
	// whatever the rates.
	WrongKinds map[string]string
}

// NewOracle builds an Oracle for the manifest.
func NewOracle(m *fixtures.Manifest, o OracleOptions) *Oracle {
	or := &Oracle{opts: o, dirs: make(map[string]*fixtures.DirLabel, len(m.Dirs))}
	seen := map[string]bool{}
	for _, d := range m.Dirs {
		or.dirs[d.Path] = d
		if d.Kind != "" && d.Theme != "" && !seen[d.Theme] {
			seen[d.Theme] = true
			or.themes = append(or.themes, d.Theme)
		}
	}
	sort.Strings(or.themes)
	return or
}

// ConceptMap tells the embedding service of a server that uses this Oracle what every label of the manifest means:
// it maps each label (a theme's name or one of its aliases, as a normalized phrase, see EmbedWith) to the tokens it
// stands for, so that
//
//   - all the labels that only one theme carries ("Voyage au Japon", "Japon", "Séjour au Japon") get the same vector
//     (cosine 1), and the taxonomy puts them in one category;
//   - the themes of one family, those that share a label (every "Voyage à ...", "Week-end à ..." and "Voyages" have the
//     alias "Voyages" or "Vacances"; "Impôts" and "Impôts locaux" share "Impôts"), get a vector that is half theirs
//     and half the family's, so two of them have a cosine of 0.5: close enough to be proposed as similar, not
//     close enough to be merged;
//   - themes of different families have nothing in common.
//
// A label that more than one theme claims as an alias is the family's: it means the family's head, the theme that is
// named like the label ("Vacances", an alias of every trip, means "Voyages"). Words that are not labels hash as before.
func (o *Oracle) ConceptMap() map[string]string {
	aliases := map[string]map[string]bool{} // theme -> aliases
	for _, d := range o.dirs {
		if d.Kind == "" || d.Theme == "" {
			continue
		}
		if aliases[d.Theme] == nil {
			aliases[d.Theme] = map[string]bool{}
		}
		for _, a := range d.ThemeAliases {
			aliases[d.Theme][a] = true
		}
	}
	names := make([]string, 0, len(aliases))
	for n := range aliases {
		names = append(names, n)
	}
	sort.Strings(names)
	phrase := func(label string) string { return strings.Join(wordsOf(label), " ") }

	// Who carries which label, and who is named so.
	carriers := map[string][]string{}
	named := map[string]string{}
	for _, n := range names {
		if p := phrase(n); p != "" {
			named[p] = n
			carriers[p] = append(carriers[p], n)
		}
		for a := range aliases[n] {
			if p := phrase(a); p != "" && !slices.Contains(carriers[p], n) {
				carriers[p] = append(carriers[p], n)
			}
		}
	}

	// Families: themes that share a label.
	parent := map[string]string{}
	var find func(string) string
	find = func(x string) string {
		if parent[x] == "" || parent[x] == x {
			parent[x] = x
			return x
		}
		parent[x] = find(parent[x])
		return parent[x]
	}
	for _, c := range carriers {
		for _, t := range c[1:] {
			if a, b := find(c[0]), find(t); a != b {
				parent[max(a, b)] = min(a, b)
			}
		}
	}
	members := map[string][]string{}
	for _, n := range names {
		r := find(n)
		members[r] = append(members[r], n)
	}
	// The head of a family: the theme most other members use as a label.
	head := map[string]string{}
	for r, ms := range members {
		best, bestN := ms[0], -1
		for _, m := range ms {
			n := 0
			for _, c := range carriers[phrase(m)] {
				if c != m {
					n++
				}
			}
			if n > bestN {
				best, bestN = m, n
			}
		}
		head[r] = best
	}

	out := map[string]string{}
	for p, c := range carriers {
		t := named[p]
		if t == "" {
			t = c[0]
			if len(c) > 1 {
				t = head[find(c[0])]
			}
		}
		slug := func(s string) string { return strings.Join(strings.Fields(s), "_") } // one token each
		theme, family := "theme:"+slug(t), "theme:"+slug(t)
		if len(members[find(t)]) > 1 {
			family = "family:" + slug(head[find(t)])
		}
		out[p] = theme + " " + family
	}
	return out
}

// wordsOf splits like EmbedWith does, so concepts line up with the tokens it hashes.
func wordsOf(s string) []string {
	return strings.FieldsFunc(strings.ToLower(s), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) })
}

// UseOracle makes o answer the chat requests that no queued reply or rule
// takes, and gives the embeddings its concepts (unless some were set).
func (s *Server) UseOracle(o *Oracle) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fallback = func(r *ChatRequest) Reply {
		if rep, ok := o.Reply(r); ok {
			return rep
		}
		return defaultReply(r)
	}
	if s.concepts == nil {
		s.concepts = o.ConceptMap()
	}
}

// unit returns a number in [0, 1) that depends only on the seed, the folder
// and what the number is for.
func (o *Oracle) unit(folder, purpose string) float64 {
	h := sha256.New()
	var seed [8]byte
	binary.BigEndian.PutUint64(seed[:], o.opts.Seed)
	h.Write(seed[:])
	h.Write([]byte(purpose + "\x00" + folder))
	return float64(binary.BigEndian.Uint64(h.Sum(nil)[:8])>>11) / float64(1<<53)
}

func round2(f float64) float64 { return math.Round(f*100) / 100 }

// Reply answers a classification request; ok is false for any other request.
func (o *Oracle) Reply(r *ChatRequest) (Reply, bool) {
	if r.ResponseFormat == nil || r.ResponseFormat.JSONSchema == nil {
		return Reply{}, false
	}
	props, _ := r.ResponseFormat.JSONSchema.Schema["properties"].(map[string]any)
	var user string
	for _, m := range r.Messages {
		if m.Role == "user" {
			user = m.Content
		}
	}
	retry := false
	if i := strings.Index(user, "\n\nYour previous answer"); i >= 0 {
		user, retry = user[:i], true
	}
	switch {
	case props["files"] != nil:
		var in struct {
			Folder struct {
				Path []struct {
					Name string `json:"name"`
				} `json:"path"`
			} `json:"folder"`
			Files []struct {
				Index int    `json:"index"`
				Name  string `json:"name"`
				Type  string `json:"type"`
			} `json:"files"`
		}
		if json.Unmarshal([]byte(user), &in) != nil {
			return Invalid(), true
		}
		var parts []string
		for _, s := range in.Folder.Path {
			parts = append(parts, s.Name)
		}
		folder := strings.Join(parts, "/")
		if rep, bad := o.invalid(folder, retry); bad {
			return rep, true
		}
		files := []map[string]any{}
		for _, f := range in.Files {
			key := path.Join(folder, f.Name)
			conf := 0.5 + 0.45*o.unit(key, "fconf")
			if o.unit(key, "flow") < o.opts.LowConfidenceRate {
				conf = 0.25 + 0.2*o.unit(key, "flowconf")
			}
			theme, why := fileTheme(f.Name, f.Type)
			files = append(files, map[string]any{"index": f.Index, "theme": theme, "confidence": round2(conf), "reason": why})
		}
		return Reply{JSON: map[string]any{"files": files}}, true
	case props["kind"] != nil && props["theme"] != nil:
		var in struct {
			Path []struct {
				Name string `json:"name"`
			} `json:"path"`
		}
		if json.Unmarshal([]byte(user), &in) != nil {
			return Invalid(), true
		}
		var parts []string
		for _, s := range in.Path {
			parts = append(parts, s.Name)
		}
		folder := strings.Join(parts, "/")
		if rep, bad := o.invalid(folder, retry); bad {
			return rep, true
		}
		return o.folder(folder), true
	}
	return Reply{}, false
}

// invalid decides whether this answer is cut off: some first answers are, and a
// few retries too (the folder then goes to review).
func (o *Oracle) invalid(folder string, retry bool) (Reply, bool) {
	if o.opts.InvalidRate <= 0 || o.unit(folder, "invalid") >= o.opts.InvalidRate {
		return Reply{}, false
	}
	if retry && o.unit(folder, "stay") >= 0.3 {
		return Reply{}, false
	}
	return Invalid(), true
}

func (o *Oracle) folder(folder string) Reply {
	d := o.dirs[folder]
	if d == nil || d.Kind == "" {
		return Reply{JSON: map[string]any{"kind": "mixed", "theme": "", "confidence": 0.3, "reasons": []string{"Ce dossier n'est pas dans le corpus de référence."}}}
	}
	kind, theme := d.Kind, d.Theme
	reasons := o.reasons(d)
	conf := 0.78 + 0.2*o.unit(folder, "conf")
	if o.opts.Confidence > 0 {
		conf = o.opts.Confidence
	}
	if w, ok := o.opts.WrongKinds[folder]; ok {
		kind = w
		if kind != fixtures.KindMixed && theme == "" {
			theme = "Divers"
		}
	} else if o.unit(folder, "wrong") < o.opts.DisagreeRate {
		kind, theme = o.wrong(d)
		conf = 0.55 + 0.35*o.unit(folder, "wrongconf")
		reasons = []string{fmt.Sprintf("Plusieurs noms de fichiers font penser à « %s ».", theme)}
		if kind == fixtures.KindMixed {
			reasons = []string{"Les contenus du dossier semblent sans rapport entre eux."}
		}
	} else {
		if kind != fixtures.KindMixed && len(d.ThemeAliases) > 0 && o.unit(folder, "alias") < o.opts.AliasRate {
			theme = d.ThemeAliases[int(o.unit(folder, "aliaspick")*float64(len(d.ThemeAliases)))%len(d.ThemeAliases)]
		}
		if o.unit(folder, "low") < o.opts.LowConfidenceRate {
			conf = 0.3 + 0.28*o.unit(folder, "lowconf")
			reasons = append(reasons[:1:1], "Les indices sont partiels : le nom du dossier ne suffit pas.")
		}
	}
	if kind == fixtures.KindMixed {
		theme = ""
	}
	return Reply{JSON: map[string]any{"kind": kind, "theme": theme, "confidence": round2(conf), "reasons": reasons}}
}

// wrong picks a verdict that disagrees with the label.
func (o *Oracle) wrong(d *fixtures.DirLabel) (kind, theme string) {
	pick := func(purpose string) string {
		if len(o.themes) == 0 {
			return "Divers"
		}
		return o.themes[int(o.unit(d.Path, purpose)*float64(len(o.themes)))%len(o.themes)]
	}
	switch d.Kind {
	case fixtures.KindProject:
		return fixtures.KindThematicBlock, cmpOr(d.Theme, pick("wt"))
	case fixtures.KindThematicBlock:
		if o.unit(d.Path, "wk") < 0.5 {
			return fixtures.KindMixed, ""
		}
		t := pick("wt")
		if t == d.Theme {
			t = pick("wt2")
		}
		return fixtures.KindThematicBlock, t
	}
	return fixtures.KindThematicBlock, pick("wt")
}

func cmpOr(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

func (o *Oracle) reasons(d *fixtures.DirLabel) []string {
	switch d.Kind {
	case fixtures.KindProject:
		r := []string{"Le dossier est une unité de travail à garder ensemble."}
		if d.Project != nil && len(d.Project.Markers) > 0 {
			r = append(r, fmt.Sprintf("Marqueurs de projet %s détectés : %s.", d.Project.Type, strings.Join(d.Project.Markers, ", ")))
		}
		return r
	case fixtures.KindThematicBlock:
		return []string{fmt.Sprintf("Les fichiers du dossier relèvent tous du thème « %s ».", d.Theme), "Les dates de modification sont groupées et les noms cohérents."}
	}
	return []string{"Le dossier regroupe des contenus de natures différentes."}
}

// fileTheme is what a model guesses about one file of a mixed folder from its
// name and type.
func fileTheme(name, mime string) (theme, reason string) {
	ext := strings.ToLower(path.Ext(name))
	switch {
	case strings.HasPrefix(mime, "image/") || slices.Contains([]string{".jpg", ".jpeg", ".png", ".gif", ".webp"}, ext):
		return "Photos", "Le fichier est une image."
	case strings.HasPrefix(mime, "audio/") || strings.HasPrefix(mime, "video/") || slices.Contains([]string{".mp3", ".mp4", ".mkv", ".wav"}, ext):
		return "Médias", "Le fichier est un enregistrement audio ou vidéo."
	case mime == "application/pdf" || slices.Contains([]string{".pdf", ".doc", ".docx", ".odt"}, ext):
		return "Documents administratifs", "Le fichier est un document à lire."
	case slices.Contains([]string{".zip", ".gz", ".tar", ".7z"}, ext) || strings.Contains(mime, "zip"):
		return "Archives", "Le fichier est une archive."
	case slices.Contains([]string{".exe", ".msi", ".dmg", ".deb"}, ext):
		return "Logiciels et installateurs", "Le fichier est un programme à installer."
	case strings.HasPrefix(mime, "text/") || slices.Contains([]string{".txt", ".md", ".csv"}, ext):
		return "Notes et textes", "Le fichier est un texte."
	}
	return "Divers", "Rien dans le nom ni dans le type n'indique son usage."
}
