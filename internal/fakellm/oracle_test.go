package fakellm

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/fixtures"
)

var oracleFolderSchema = map[string]any{
	"type": "object", "additionalProperties": false,
	"required": []any{"kind", "theme", "confidence", "reasons"},
	"properties": map[string]any{
		"kind":       map[string]any{"type": "string", "enum": []any{"project", "thematic_block", "mixed"}},
		"theme":      map[string]any{"type": "string", "maxLength": float64(80)},
		"confidence": map[string]any{"type": "number", "minimum": float64(0), "maximum": float64(1)},
		"reasons":    map[string]any{"type": "array", "maxItems": float64(5), "items": map[string]any{"type": "string", "maxLength": float64(300)}},
	},
}

var oracleFilesSchema = map[string]any{
	"type": "object", "additionalProperties": false, "required": []any{"files"},
	"properties": map[string]any{"files": map[string]any{"type": "array", "items": map[string]any{
		"type": "object", "additionalProperties": false,
		"required": []any{"index", "theme", "confidence", "reason"},
		"properties": map[string]any{
			"index":      map[string]any{"type": "integer", "minimum": float64(0)},
			"theme":      map[string]any{"type": "string", "maxLength": float64(80)},
			"confidence": map[string]any{"type": "number", "minimum": float64(0), "maximum": float64(1)},
			"reason":     map[string]any{"type": "string", "maxLength": float64(300)},
		},
	}}},
}

// oracleManifest is a hand-made manifest with a few folders of each kind and, for the rates, many
// blocks and mixed folders.
func oracleManifest(extra int) *fixtures.Manifest {
	m := &fixtures.Manifest{Version: 1}
	add := func(d fixtures.DirLabel) { m.Dirs = append(m.Dirs, &d) }
	add(fixtures.DirLabel{Path: "", Kind: fixtures.KindMixed})
	add(fixtures.DirLabel{Path: "Voyages/Japon", Kind: fixtures.KindThematicBlock, Theme: "Voyage au Japon", ThemeAliases: []string{"Voyages", "Vacances", "Séjour au Japon"}})
	add(fixtures.DirLabel{Path: "Projets/api", Kind: fixtures.KindProject, Theme: "Développement logiciel", Project: &fixtures.ProjectLabel{Type: "go", Markers: []string{"go.mod"}}})
	add(fixtures.DirLabel{Path: "Divers", Kind: fixtures.KindMixed})
	add(fixtures.DirLabel{Path: "Projets/api/internal", InsideProject: "Projets/api"})
	for i := range extra {
		if i%3 == 0 {
			add(fixtures.DirLabel{Path: fmt.Sprintf("Mixte/%03d", i), Kind: fixtures.KindMixed})
			continue
		}
		add(fixtures.DirLabel{Path: fmt.Sprintf("Blocs/%03d", i), Kind: fixtures.KindThematicBlock, Theme: fmt.Sprintf("Thème %d", i%7), ThemeAliases: []string{fmt.Sprintf("Alias%d", i%7), "Autre"}})
	}
	sort.Slice(m.Dirs, func(i, j int) bool { return m.Dirs[i].Path < m.Dirs[j].Path })
	return m
}

func folderUser(path string) string {
	segs := []map[string]any{}
	for _, p := range strings.Split(path, "/") {
		if p != "" {
			segs = append(segs, map[string]any{"name": p, "informative": true})
		}
	}
	b, _ := json.Marshal(map[string]any{"summary_version": 1, "source": "home", "path": segs, "stats": map[string]any{"files_here": 3}})
	return string(b)
}

type verdict struct {
	Kind       string   `json:"kind"`
	Theme      string   `json:"theme"`
	Confidence float64  `json:"confidence"`
	Reasons    []string `json:"reasons"`
}

func askFolder(t *testing.T, url, path string) verdict {
	t.Helper()
	resp, data, err := post(t, url+"/v1/chat/completions", chatBody(folderUser(path), oracleFolderSchema))
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("%s: status %v err %v: %s", path, resp.StatusCode, err, data)
	}
	var v verdict
	if err := json.Unmarshal([]byte(content(t, data)), &v); err != nil {
		t.Fatalf("%s: %v: %s", path, err, content(t, data))
	}
	return v
}

func oracleServer(t *testing.T, m *fixtures.Manifest, o OracleOptions) string {
	t.Helper()
	s := New()
	s.UseOracle(NewOracle(m, o))
	return newServer(t, s)
}

func TestAPerfectOracleAnswersFromTheManifest(t *testing.T) {
	m := oracleManifest(0)
	url := oracleServer(t, m, OracleOptions{Seed: 1, Confidence: 0.9})
	for _, d := range m.Dirs {
		if d.Kind == "" {
			continue
		}
		v := askFolder(t, url, d.Path)
		if v.Kind != d.Kind || v.Theme != d.Theme || v.Confidence != 0.9 || len(v.Reasons) == 0 {
			t.Errorf("%q: answered %+v, label %s %q", d.Path, v, d.Kind, d.Theme)
		}
	}
	if v := askFolder(t, url, "Projets/api"); !strings.Contains(strings.Join(v.Reasons, " "), "go.mod") {
		t.Errorf("a project's reasons should name its markers: %v", v.Reasons)
	}
	if v := askFolder(t, url, "Inconnu"); v.Kind != "mixed" || v.Confidence >= 0.5 {
		t.Errorf("a folder the manifest does not know should be a doubtful mixed one: %+v", v)
	}
}

func TestOracleNoiseHasTheRequestedShapeAndIsReproducible(t *testing.T) {
	m := oracleManifest(600)
	opts := OracleOptions{Seed: 7, DisagreeRate: 0.2, LowConfidenceRate: 0.3}
	a, b := oracleServer(t, m, opts), oracleServer(t, m, opts)
	other := opts
	other.Seed = 8
	c := oracleServer(t, m, other)

	var total, wrong, low, right, differs int
	for _, d := range m.Dirs {
		if d.Kind == "" || d.Kind == fixtures.KindProject {
			continue
		}
		total++
		va, vb, vc := askFolder(t, a, d.Path), askFolder(t, b, d.Path), askFolder(t, c, d.Path)
		if fmt.Sprint(va) != fmt.Sprint(vb) {
			t.Fatalf("%q: two oracles with one seed disagree: %+v and %+v", d.Path, va, vb)
		}
		if fmt.Sprint(va) != fmt.Sprint(vc) {
			differs++
		}
		if va.Kind != d.Kind || va.Theme != d.Theme {
			wrong++
			if va.Confidence < 0.55 {
				t.Errorf("%q: a wrong answer with a low confidence: %+v", d.Path, va)
			}
			continue
		}
		right++
		if va.Confidence < 0.6 {
			low++
		} else if va.Confidence < 0.78 {
			t.Errorf("%q: a right answer with confidence %v is in neither band", d.Path, va.Confidence)
		}
	}
	near := func(got int, of int, want float64) bool { return math.Abs(float64(got)/float64(of)-want) < 0.07 }
	if !near(wrong, total, 0.2) || !near(low, right, 0.3) {
		t.Errorf("of %d folders %d were wrong (want about 20%%); of %d right ones %d were unsure (want about 30%%)", total, wrong, right, low)
	}
	if differs < total/10 {
		t.Errorf("another seed changed only %d of %d answers", differs, total)
	}
}

func TestOracleThemesAreWordedAsAliases(t *testing.T) {
	m := oracleManifest(0)
	url := oracleServer(t, m, OracleOptions{Seed: 3, AliasRate: 1})
	d := m.Dir("Voyages/Japon")
	v := askFolder(t, url, d.Path)
	found := false
	for _, a := range d.ThemeAliases {
		found = found || v.Theme == a
	}
	if !found {
		t.Errorf("theme %q is not one of %v", v.Theme, d.ThemeAliases)
	}
	if v := askFolder(t, url, "Divers"); v.Theme != "" || v.Kind != "mixed" {
		t.Errorf("a mixed folder has no theme: %+v", v)
	}
}

func TestOracleAnswersEveryFileOfABatch(t *testing.T) {
	m := oracleManifest(0)
	url := oracleServer(t, m, OracleOptions{Seed: 1, LowConfidenceRate: 1})
	user, _ := json.Marshal(map[string]any{
		"folder": map[string]any{"path": []map[string]any{{"name": "Divers", "informative": false}}},
		"files": []map[string]any{
			{"index": 0, "name": "IMG_1.jpg", "type": "image/jpeg"},
			{"index": 1, "name": "facture.pdf", "type": "application/pdf"},
			{"index": 2, "name": "sauvegarde.zip"},
			{"index": 3, "name": "inconnu"},
		},
	})
	resp, data, err := post(t, url+"/v1/chat/completions", chatBody(string(user), oracleFilesSchema))
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("status %v err %v: %s", resp.StatusCode, err, data)
	}
	var out struct {
		Files []struct {
			Index      int     `json:"index"`
			Theme      string  `json:"theme"`
			Confidence float64 `json:"confidence"`
		} `json:"files"`
	}
	if err := json.Unmarshal([]byte(content(t, data)), &out); err != nil || len(out.Files) != 4 {
		t.Fatalf("%v: %s", err, content(t, data))
	}
	want := []string{"Photos", "Documents administratifs", "Archives", "Divers"}
	for i, f := range out.Files {
		if f.Index != i || f.Theme != want[i] || f.Confidence >= 0.5 {
			t.Errorf("file %d: %+v, want theme %s and a low confidence", i, f, want[i])
		}
	}
}

func TestOracleCutsFirstAnswersAndMostRetriesAreFine(t *testing.T) {
	m := oracleManifest(200)
	url := oracleServer(t, m, OracleOptions{Seed: 5, InvalidRate: 1})
	var fine, stuck int
	for _, d := range m.Dirs {
		if d.Kind == "" {
			continue
		}
		resp, data, err := post(t, url+"/v1/chat/completions", chatBody(folderUser(d.Path), oracleFolderSchema))
		if err != nil || resp.StatusCode != 200 {
			t.Fatalf("%v %v", err, data)
		}
		var v verdict
		if json.Unmarshal([]byte(content(t, data)), &v) == nil {
			t.Fatalf("%q: the first answer of an oracle that always cuts is valid JSON: %s", d.Path, content(t, data))
		}
		retry := folderUser(d.Path) + "\n\nYour previous answer was rejected: not JSON. Answer again with a valid JSON object only."
		_, data, _ = post(t, url+"/v1/chat/completions", chatBody(retry, oracleFolderSchema))
		if json.Unmarshal([]byte(content(t, data)), &v) == nil {
			fine++
		} else {
			stuck++
		}
	}
	if fine == 0 || stuck == 0 || stuck > fine {
		t.Errorf("retries: %d fine, %d still cut (want most fine, some not)", fine, stuck)
	}
}

func TestOracleLeavesOtherRequestsToTheDefaultAnswer(t *testing.T) {
	url := oracleServer(t, oracleManifest(0), OracleOptions{Seed: 1})
	schema := map[string]any{"type": "object", "required": []any{"answer"}, "properties": map[string]any{"answer": map[string]any{"type": "string"}}}
	_, data, err := post(t, url+"/v1/chat/completions", chatBody("anything", schema))
	if err != nil {
		t.Fatal(err)
	}
	if got := content(t, data); got != `{"answer":"exemple"}` {
		t.Errorf("a schema that is not a classification gets the generated answer: %s", got)
	}
}

func TestOracleThemesAndSynonymsAreCloseForTheEmbeddings(t *testing.T) {
	m := oracleManifest(0)
	o := NewOracle(m, OracleOptions{})
	s := New()
	s.UseOracle(o)
	url := newServer(t, s)
	vec := func(text string) []float64 {
		resp, data, err := post(t, url+"/v1/embeddings", []byte(fmt.Sprintf(`{"input": %q}`, text)))
		if err != nil || resp.StatusCode != 200 {
			t.Fatalf("%v %s", err, data)
		}
		var out struct {
			Data []struct {
				Embedding []float64 `json:"embedding"`
			} `json:"data"`
		}
		if err := json.Unmarshal(data, &out); err != nil || len(out.Data) != 1 {
			t.Fatalf("%v %s", err, data)
		}
		return out.Data[0].Embedding
	}
	cos := func(a, b []float64) float64 {
		var s float64
		for i := range a {
			s += a[i] * b[i]
		}
		return s
	}
	if c := cos(vec("Voyages"), vec("Vacances")); c < 0.999 {
		t.Errorf("two aliases of one theme have similarity %v", c)
	}
	if c := cos(vec("Voyages"), vec("Factures")); c > 0.5 {
		t.Errorf("unrelated labels have similarity %v", c)
	}
	// Concepts given by the script are not overridden by the oracle.
	scripted, err := FromScript([]byte(`{"embedding_concepts": [["alpha", "beta"]]}`))
	if err != nil {
		t.Fatal(err)
	}
	scripted.UseOracle(o)
	if got := scripted.concepts["beta"]; got != "alpha" || scripted.concepts["vacances"] != "" {
		t.Errorf("scripted concepts: %v", scripted.concepts)
	}
}

// The embeddings of a server that uses the Oracle know the labels of the manifest: the labels of one theme are one
// vector, the themes of a family (they share a label) are half alike, other themes are unrelated, and none of it
// depends on the order of anything.
func TestTheOracleGivesRelatedLabelsCloseVectors(t *testing.T) {
	m := &fixtures.Manifest{Version: 1}
	add := func(theme string, aliases ...string) {
		m.Dirs = append(m.Dirs, &fixtures.DirLabel{Path: "d/" + theme, Kind: fixtures.KindThematicBlock, Theme: theme, ThemeAliases: aliases})
	}
	add("Voyages", "Séjours", "Voyages et vacances")
	add("Voyage au Japon", "Voyages", "Japon", "Vacances", "Séjour au Japon")
	add("Voyage en Corse", "Voyages", "Corse", "Vacances")
	add("Week-end à Rome", "Voyages", "Week-ends", "Vacances")
	add("Impôts", "Fiscalité", "Impôts sur le revenu")
	add("Impôts locaux", "Impôts", "Taxes", "Fiscalité")
	add("Cuisine", "Recettes", "Cuisine et recettes")
	cm := NewOracle(m, OracleOptions{}).ConceptMap()
	vec := func(s string) []float64 { return EmbedWith(s, 64, cm) }
	cos := func(a, b string) float64 {
		var d float64
		for i, x := range vec(a) {
			d += x * vec(b)[i]
		}
		return d
	}
	for _, c := range []struct {
		a, b string
		want float64
	}{
		{"Voyage au Japon", "Japon", 1}, // labels that only one theme carries
		{"Voyage au Japon", "Séjour au Japon", 1},
		{"Voyages", "Vacances", 1}, // a label shared by the trips means the family's head
		{"Voyages", "Voyages et vacances", 1},
		{"Impôts", "Fiscalité", 1},
		{"Impôts sur le revenu", "Impôts", 1},
		{"Taxes", "Impôts locaux", 1},
		{"Voyage au Japon", "Voyage en Corse", 0.5}, // two themes of a family
		{"Week-end à Rome", "Voyages", 0.5},
		{"Impôts", "Impôts locaux", 0.5},
		{"Cuisine", "Recettes", 1},
		{"Cuisine", "Voyages", 0}, // other families
		{"Impôts locaux", "Voyage au Japon", 0},
	} {
		if got := cos(c.a, c.b); math.Abs(got-c.want) > 1e-9 {
			t.Errorf("cosine(%q, %q) = %.4f, want %v", c.a, c.b, got, c.want)
		}
	}
	// Words of a longer text that are labels still count; words that are not hash as before.
	if got := cos("Voyages 2019", "Vacances 2019"); math.Abs(got-1) > 1e-9 {
		t.Errorf("a label inside a text: %v", got)
	}
	again := NewOracle(m, OracleOptions{}).ConceptMap()
	for k, v := range cm {
		if again[k] != v {
			t.Fatalf("the concepts changed between two builds: %q -> %q then %q", k, v, again[k])
		}
	}
}
