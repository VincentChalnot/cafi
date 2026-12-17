package classify

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/aiconfig"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/fakellm"
	"github.com/VincentChalnot/cafi/internal/llm"
)

func TestSampleNamesIsBoundedRepresentativeAndDeterministic(t *testing.T) {
	var files []db.SampleFile
	for i := range 500 {
		files = append(files, db.SampleFile{Filename: fmt.Sprintf("IMG_%04d.jpg", i)})
	}
	for i := range 40 {
		files = append(files, db.SampleFile{Filename: fmt.Sprintf("facture-%02d.pdf", i)})
	}
	files = append(files, db.SampleFile{Filename: "notes.txt"}, db.SampleFile{Filename: "plan.dwg"})
	got := SampleNames(files, 30)
	if len(got) != 30 {
		t.Fatalf("%d names", len(got))
	}
	count := map[string]int{}
	for _, n := range got {
		count[n[strings.LastIndex(n, "."):]]++
	}
	if count[".txt"] != 1 || count[".dwg"] != 1 || count[".pdf"] < 2 || count[".jpg"] < count[".pdf"] {
		t.Errorf("shares by extension: %v", count)
	}
	// Spread over the range, not the first names only.
	var maxJPG string
	for _, n := range got {
		if strings.HasPrefix(n, "IMG_") && n > maxJPG {
			maxJPG = n
		}
	}
	if maxJPG < "IMG_0400" {
		t.Errorf("the sample stops at %s", maxJPG)
	}
	again := SampleNames(files, 30)
	for i := range got {
		if got[i] != again[i] {
			t.Fatal("not deterministic")
		}
	}
	if len(SampleNames(files[:3], 30)) != 3 || SampleNames(nil, 5) != nil || SampleNames(files, 0) != nil {
		t.Error("edge cases")
	}
	// More extensions than places.
	var many []db.SampleFile
	for i := range 50 {
		many = append(many, db.SampleFile{Filename: fmt.Sprintf("f.e%02d", i)})
	}
	if len(SampleNames(many, 10)) != 10 {
		t.Error("too many extensions overflow the sample")
	}
}

func TestSummaryStaysWithinItsBound(t *testing.T) {
	sum := &Summary{Version: 1, Source: "home", Path: []Segment{{"A", true}}, Stats: Stats{FilesHere: 9}}
	for i := range 40 {
		sum.FileNames = append(sum.FileNames, strings.Repeat("n", 70)+fmt.Sprint(i))
		sum.Excerpts = append(sum.Excerpts, ExcerptEntry{File: "f", Text: strings.Repeat("lorem ipsum ", 100)})
		sum.Examples = append(sum.Examples, Example{Folder: "x/y", Kind: "mixed", Why: []string{strings.Repeat("because ", 30)}})
	}
	sum.Subfolders = &Subfolders{}
	for i := range 40 {
		sum.Subfolders.Items = append(sum.Subfolders.Items, SubEntry{Name: strings.Repeat("d", 50) + fmt.Sprint(i), Files: 3})
	}
	for _, limit := range []int{12000, 3000, 1000} {
		c := *sum
		c.Fit(limit)
		if got := len(c.Render()); got > limit {
			t.Errorf("limit %d: %d chars", limit, got)
		}
		if c.Path[0].Name != "A" || c.Stats.FilesHere != 9 {
			t.Error("the path and the stats must survive")
		}
	}
	small := &Summary{Version: 1}
	before := small.Render()
	small.Fit(12000)
	if small.Render() != before || small.Hash() != (&Summary{Version: 1}).Hash() {
		t.Error("a small summary must be left alone")
	}
	if (&Summary{Version: 1, Source: "a"}).Hash() == (&Summary{Version: 1, Source: "b"}).Hash() {
		t.Error("the hash must depend on the content")
	}
}

func res(content string) *llm.Result { return &llm.Result{Content: content, FinishReason: "stop"} }

func TestAnswersAreValidated(t *testing.T) {
	ok, err := ParseFolderAnswer(res(`{"kind":"thematic_block","theme":" Factures ","confidence":0.8,"reasons":["names","  "]}`))
	if err != nil || ok.Theme != "Factures" || len(ok.Reasons) != 1 {
		t.Fatalf("%+v %v", ok, err)
	}
	mixed, err := ParseFolderAnswer(res(`{"kind":"mixed","theme":"Quelque chose","confidence":0.5,"reasons":["a"]}`))
	if err != nil || mixed.Theme != "" {
		t.Errorf("a mixed folder has no theme: %+v %v", mixed, err)
	}
	for name, bad := range map[string]string{
		"not json":      `{"kind": "pro`,
		"unknown field": `{"kind":"mixed","theme":"","confidence":0.5,"reasons":["a"],"extra":1}`,
		"bad kind":      `{"kind":"folder","theme":"x","confidence":0.5,"reasons":["a"]}`,
		"confidence":    `{"kind":"mixed","theme":"","confidence":1.5,"reasons":["a"]}`,
		"no theme":      `{"kind":"project","theme":"","confidence":0.5,"reasons":["a"]}`,
		"no reasons":    `{"kind":"mixed","theme":"","confidence":0.5,"reasons":[]}`,
		"trailing":      `{"kind":"mixed","theme":"","confidence":0.5,"reasons":["a"]} {}`,
		"long theme":    fmt.Sprintf(`{"kind":"project","theme":%q,"confidence":0.5,"reasons":["a"]}`, strings.Repeat("é", 81)),
	} {
		if _, err := ParseFolderAnswer(res(bad)); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
	if _, err := ParseFolderAnswer(&llm.Result{Content: `{"kind":"mixed","theme":"","confidence":0.5,"reasons":["a"]}`, FinishReason: "length"}); err == nil {
		t.Error("a truncated answer was accepted")
	}
	files := `{"files":[{"index":1,"theme":"B","confidence":0.5,"reason":"r"},{"index":0,"theme":"A","confidence":0.9,"reason":"r"}]}`
	if got, err := ParseFilesAnswer(res(files), 2); err != nil || got[0].Theme != "A" || got[1].Theme != "B" {
		t.Errorf("%+v %v", got, err)
	}
	for name, bad := range map[string]string{
		"missing":   `{"files":[{"index":0,"theme":"A","confidence":0.9,"reason":"r"}]}`,
		"duplicate": `{"files":[{"index":0,"theme":"A","confidence":0.9,"reason":"r"},{"index":0,"theme":"A","confidence":0.9,"reason":"r"}]}`,
		"range":     `{"files":[{"index":5,"theme":"A","confidence":0.9,"reason":"r"},{"index":1,"theme":"A","confidence":0.9,"reason":"r"}]}`,
		"no theme":  `{"files":[{"index":0,"theme":"","confidence":0.9,"reason":"r"},{"index":1,"theme":"A","confidence":0.9,"reason":"r"}]}`,
	} {
		if _, err := ParseFilesAnswer(res(bad), 2); err == nil {
			t.Errorf("files answer %s was accepted", name)
		}
	}
}

func TestPromptsAreVersionedAndOverridable(t *testing.T) {
	p, err := LoadPrompts("")
	if err != nil {
		t.Fatal(err)
	}
	// Editing a prompt requires a new version: the decisions say which text made
	// them. To change a prompt, bump the version on its first line and update the
	// pin here.
	pins := map[string]string{"folder.4": "cd59876b602e", "files.1": "c3987843814f"}
	for _, pr := range []Prompt{p.Folder, p.Files} {
		sum := sha256.Sum256([]byte(pr.Text))
		if got := hex.EncodeToString(sum[:6]); pins[pr.Version] != got || pr.Override != "" {
			t.Errorf("prompt %s: version %q has text hash %s (pinned %q): bump the version if you edited the text", pr.Name, pr.Version, got, pins[pr.Version])
		}
	}
	dir := t.TempDir()
	writeFile(t, dir+"/files.md", "version: files.7\n---\nOnly files.\n")
	o, err := LoadPrompts(dir)
	if err != nil {
		t.Fatal(err)
	}
	if o.Folder != p.Folder || !strings.HasPrefix(o.Files.Version, "files.7+local.") || o.Files.Text != "Only files." || o.Files.Override == "" {
		t.Errorf("override: %+v", o.Files)
	}
	writeFile(t, dir+"/files.md", "version: files.7\n---\nOther text.\n")
	o2, _ := LoadPrompts(dir)
	if o2.Files.Version == o.Files.Version {
		t.Error("a local edit must change the version")
	}
	writeFile(t, dir+"/folder.md", "no header\n")
	if _, err := LoadPrompts(dir); err == nil {
		t.Error("a prompt without a version line was accepted")
	}
}

func TestCoherenceComponents(t *testing.T) {
	namer, _ := NewNamer(nil, nil)
	sim := func(a, b string) float64 {
		if (a == "Factures" && b == "Factures EDF") || (a == "Factures EDF" && b == "Factures") {
			return 0.9
		}
		return 0.1
	}
	r := GroupThemes([]ChildTheme{{"Factures", db.KindBlock, 30}, {"Factures EDF", db.KindBlock, 20}, {"Voyages", db.KindBlock, 50}}, sim, 0.85)
	if math.Abs(r.Share-0.5) > 1e-9 || r.AllBlocks || r.Dominant != "Factures" && r.Dominant != "Voyages" {
		t.Errorf("two themes: %+v", r)
	}
	r = GroupThemes([]ChildTheme{{"Factures", db.KindBlock, 30}, {"Factures EDF", db.KindProject, 20}}, sim, 0.85)
	if r.Share != 1 || !r.AllBlocks {
		t.Errorf("same theme by meaning: %+v", r)
	}
	r = GroupThemes([]ChildTheme{{"Factures", db.KindBlock, 30}, {"factures", db.KindBlock, 10}, {"", db.KindMixed, 10}}, func(a, b string) float64 { return 0 }, 0.85)
	if math.Abs(r.Share-0.8) > 1e-9 || r.AllBlocks {
		t.Errorf("spelling variants group without embeddings; a mixed child weighs against: %+v", r)
	}
	if (GroupThemes(nil, sim, 0.85) != ThemeResult{}) || GroupThemes([]ChildTheme{{"A", db.KindBlock, 1}}, sim, 0.85).AllBlocks {
		t.Error("no children, a single child: not a promotion")
	}

	day := int64(86400)
	zero, year, decade := int64(0), 365*day, 3650*day
	if d := DateScore(&zero, &zero, 365); *d != 1 {
		t.Error("same day")
	}
	a, b := *DateScore(&zero, &year, 365), *DateScore(&zero, &decade, 365)
	if !(a > 0.3 && a < 0.4 && b < 0.001) || DateScore(nil, &zero, 365) != nil {
		t.Errorf("date scores %v %v", a, b)
	}

	names := []string{"facture-edf-2021-01.pdf", "facture-edf-2021-02.pdf", "facture-edf-2021-03.pdf", "facture-eau.pdf", "notes.txt"}
	if p := PrefixScore(names, namer); p == nil || math.Abs(*p-0.6) > 1e-9 {
		t.Errorf("prefix: %v", p)
	}
	if p := PrefixScore([]string{"IMG_0001.jpg", "IMG_0002.jpg", "IMG_0003.jpg"}, namer); *p != 0 {
		t.Errorf("camera names are not a theme: %v", *p)
	}
	if PrefixScore([]string{"a", "b"}, namer) != nil {
		t.Error("too few names")
	}

	cfg := aiconfig.Coherence{WeightTheme: 0.5, WeightDates: 0.2, WeightPrefix: 0.3}
	one, half := 1.0, 0.5
	if got := Combine(cfg, &one, &half, nil); math.Abs(got-(0.5+0.1)/0.7) > 1e-9 {
		t.Errorf("a missing component is left out: %v", got)
	}
	if Combine(cfg, nil, nil, nil) != 0 {
		t.Error("no components")
	}
	co := aiconfig.Coherence{LowThreshold: 0.35}
	if Disagreement(co, 0.9, true, db.KindMixed) != "candidate_vs_llm" || Disagreement(co, 0.1, false, db.KindBlock) != "low_vs_block" ||
		Disagreement(co, 0.9, true, db.KindBlock) != "" || Disagreement(co, 0.9, true, db.KindProject) != "" {
		t.Error("disagreements")
	}
}

// ---- coherence and summaries on a real tree -----------------------------------

func TestCoherencePromotesAParentOfBlocksOfOneTheme(t *testing.T) {
	s := newEmpty(t, "", true, fakellm.WithEmbeddingConcepts([]string{"factures", "facture", "invoice", "billing"}))
	s.add(
		seed{"Compta/2021", "facture-edf-01.pdf", 1609459200, 100, "application/pdf"},
		seed{"Compta/2021", "facture-edf-02.pdf", 1609545600, 100, "application/pdf"},
		seed{"Compta/2021", "facture-edf-03.pdf", 1609632000, 100, "application/pdf"},
		seed{"Compta/2022", "facture-edf-01.pdf", 1641081600, 100, "application/pdf"},
		seed{"Compta/2022", "facture-edf-02.pdf", 1641168000, 100, "application/pdf"},
		seed{"Compta/2022", "facture-edf-03.pdf", 1641254400, 100, "application/pdf"},
		seed{"Fourre-tout", "a.txt", 1100000000, 10, ""},
		seed{"Fourre-tout/x", "p.jpg", 1300000000, 10, "image/jpeg"},
		seed{"Fourre-tout/y", "q.mp3", 1500000000, 10, "audio/mpeg"},
	)
	s.fake.SetDefault(folderOnly(func(req *fakellm.ChatRequest) fakellm.Reply {
		p, _ := folderPathOf(req)
		switch p {
		case "Compta/2021":
			return answer("thematic_block", "Factures", 0.9)
		case "Compta/2022":
			return answer("thematic_block", "Billing invoice", 0.9) // the same theme, other words
		case "Compta":
			return answer("mixed", "", 0.6) // the model is unsure about the parent
		case "Fourre-tout/x":
			return answer("thematic_block", "Photos", 0.9)
		case "Fourre-tout/y":
			return answer("thematic_block", "Musique", 0.9)
		}
		return answer("thematic_block", "Divers", 0.3) // a thematic block with a low score
	}))
	s.enqueue("", false)
	s.drain()
	ctx := context.Background()

	co, _ := s.d.GetCoherence(ctx, s.src, "Compta")
	if co == nil || !co.SameThemeChildren || !co.Candidate || co.Disagreement == nil || *co.Disagreement != "candidate_vs_llm" || *co.ThemeShare != 1 {
		t.Fatalf("Compta: %+v", co)
	}
	// The model's verdict is kept, not overruled.
	if d := s.current("Compta"); d.Kind != db.KindMixed {
		t.Errorf("verdict: %+v", d)
	}
	co, _ = s.d.GetCoherence(ctx, s.src, "Fourre-tout")
	if co == nil || co.SameThemeChildren || *co.ThemeShare >= 0.75 {
		t.Errorf("a container of unrelated blocks: %+v", co)
	}
	co, _ = s.d.GetCoherence(ctx, s.src, "Compta/2021")
	if co == nil || !co.Candidate || co.PrefixScore == nil || *co.PrefixScore != 1 {
		t.Errorf("a folder of similarly named files: %+v", co)
	}

	// The parent's summary carried the decisions on its children, bottom-up.
	var parent string
	for _, r := range s.fake.ChatRequests() {
		if p, _ := folderPathOf(r); p == "Compta" && isFolderRequest(r) {
			parent = r.Messages[1].Content
		}
	}
	if !strings.Contains(parent, `{"name":"2021"`) || !strings.Contains(parent, `"decision":{"kind":"thematic_block","theme":"Factures"`) ||
		!strings.Contains(parent, `"informative_name":true`) || !strings.Contains(parent, `"project_detection":{"detected":false}`) {
		t.Errorf("the parent's summary:\n%s", parent)
	}
}

func TestSummaryMarksGenericPathSegmentsAndGivesTheProjectEvidence(t *testing.T) {
	s := newEmpty(t, "[classify]\ngeneric_names = [\"Chantier\"]\n", false)
	s.add(
		seed{"Nouveau dossier (2)/Chantier/app", "package.json", 1600000000, 100, "application/json"},
		seed{"Nouveau dossier (2)/Chantier/app", "index.js", 1600000000, 100, "text/plain"},
	)
	f, err := s.d.FolderOf(context.Background(), s.src, "Nouveau dossier (2)/Chantier/app")
	if err != nil {
		t.Fatal(err)
	}
	sum, err := s.svc.builder.Build(context.Background(), f)
	if err != nil {
		t.Fatal(err)
	}
	want := []Segment{{"Nouveau dossier (2)", false}, {"Chantier", false}, {"app", true}}
	if fmt.Sprint(sum.Path) != fmt.Sprint(want) {
		t.Errorf("path: %v", sum.Path)
	}
	if sum.Project == nil || !sum.Project.Detected || sum.Project.Type != "node" || sum.Project.Confidence != "high" || sum.Project.Markers[0] != "package.json" {
		t.Errorf("project evidence: %+v", sum.Project)
	}
	if sum.Stats.FilesHere != 2 || sum.Stats.OldestFile != "2020-09-13" || len(sum.FileNames) != 2 {
		t.Errorf("stats: %+v", sum.Stats)
	}
	// A project root gets a baseline marker decision before any model answers.
	s.fake.SetAvailable(false)
	s.enqueue("", false)
	s.drain0()
	d := s.current("Nouveau dossier (2)/Chantier/app")
	if d == nil || d.Source != db.SrcMarker || d.Kind != db.KindProject || d.Theme != "Développement logiciel" || d.NeedsReview {
		t.Errorf("marker decision: %+v", d)
	}
}

// drain0 runs the queue once and tolerates an absent endpoint.
func (s *stack) drain0() {
	s.t.Helper()
	if _, err := s.svc.Drain(context.Background(), false); err != nil && !strings.Contains(err.Error(), "unavailable") {
		s.t.Fatal(err)
	}
}

// ---- taxonomy -------------------------------------------------------------------

func TestConsolidationGroupsThemesByMeaningAndWaitsForValidation(t *testing.T) {
	s := newEmpty(t, "", true, fakellm.WithEmbeddingConcepts(
		[]string{"factures", "facture", "edf", "billing", "invoices"},
		[]string{"voyages", "voyage", "vacances", "trip"},
	))
	ctx := context.Background()
	owner, err := s.d.SourceOwner(ctx, s.src)
	if err != nil {
		t.Fatal(err)
	}
	themes := map[string][]string{
		"Factures": {"a1", "a2", "a3"}, "Facture EDF": {"b1"}, "Billing invoices": {"c1"}, "Voyages": {"d1", "d2"}, "Vacances": {"e1"}, "Musique": {"f1"},
	}
	for theme, dirs := range themes {
		for _, d := range dirs {
			s.add(seed{"T/" + d, "f.txt", 1, 10, ""})
			if _, _, err := s.d.InsertDecision(ctx, db.Decision{SourceID: s.src, NodeType: db.NodeFolder, Path: "T/" + d, Kind: db.KindBlock, Theme: theme, Confidence: 0.9, Source: db.SrcLLM, InputHash: d}); err != nil {
				t.Fatal(err)
			}
		}
	}
	rep, err := s.svc.Consolidate(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Labels != 6 || rep.NewCategories != 3 || rep.Attached != 3 {
		t.Errorf("report: %+v", rep)
	}
	cats, _, _ := s.d.Taxonomy(ctx, owner)
	got := map[string][]string{}
	for _, c := range cats {
		if c.Status != db.CategoryPending {
			t.Errorf("%s is %s: proposals wait for validation", c.Canonical, c.Status)
		}
		for _, l := range c.Labels {
			got[c.Canonical] = append(got[c.Canonical], l.Label)
		}
	}
	if len(got["Factures"]) != 3 || len(got["Voyages"]) != 2 || len(got["Musique"]) != 1 {
		t.Errorf("categories: %v", got)
	}
	// Pending categories are not offered to the model; validated ones are.
	if v, _ := s.d.Vocabulary(ctx, owner); len(v) != 0 {
		t.Errorf("vocabulary before validation: %v", v)
	}
	id, _ := s.d.CategoryByName(ctx, owner, "Factures")
	if err := s.d.SetCategoryStatus(ctx, owner, id, db.CategoryValidated); err != nil {
		t.Fatal(err)
	}
	if v, _ := s.d.Vocabulary(ctx, owner); len(v) != 1 || v[0] != "Factures" {
		t.Errorf("vocabulary: %v", v)
	}
	// Running again changes nothing, and a new label joins the right category.
	s.add(seed{"T/g1", "f.txt", 1, 10, ""})
	_, _, _ = s.d.InsertDecision(ctx, db.Decision{SourceID: s.src, NodeType: db.NodeFolder, Path: "T/g1", Kind: db.KindBlock, Theme: "Invoices", Confidence: 0.9, Source: db.SrcLLM, InputHash: "g"})
	rep, _ = s.svc.Consolidate(ctx, owner)
	if rep.NewCategories != 0 || rep.Attached != 1 || rep.Unchanged != 6 {
		t.Errorf("second report: %+v", rep)
	}
	res, _ := LoadResolver(ctx, s.d, owner)
	if res.Canonical("billing INVOICES") != res.Canonical("Factures") || res.Canonical("Musique") == res.Canonical("Factures") {
		t.Error("resolver")
	}
	// Merge and rename by a human.
	mus, _ := s.d.CategoryByName(ctx, owner, "Musique")
	voy, _ := s.d.CategoryByName(ctx, owner, "Voyages")
	if err := s.d.MergeCategories(ctx, owner, mus, voy); err != nil {
		t.Fatal(err)
	}
	if err := s.d.RenameCategory(ctx, owner, voy, "Loisirs"); err != nil {
		t.Fatal(err)
	}
	cats, _, _ = s.d.Taxonomy(ctx, owner)
	for _, c := range cats {
		if c.Canonical == "Loisirs" && (len(c.Labels) != 3 || !c.Labels[0].Pinned && !c.Labels[1].Pinned) {
			t.Errorf("merged: %+v", c)
		}
	}
	if _, err := (&Curator{}).Consolidate(ctx, owner); err == nil {
		t.Error("consolidation without an embedder must say so")
	}
}

func TestAFilesBatchGetsAnAnswerBudgetThatFitsIt(t *testing.T) {
	if filesTokens(20, 1024) < 1700 || filesTokens(1, 1024) != 1024 || filesTokens(20, 4096) != 4096 {
		t.Errorf("budgets: %d %d %d", filesTokens(20, 1024), filesTokens(1, 1024), filesTokens(20, 4096))
	}
}
