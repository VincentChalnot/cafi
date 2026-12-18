package markers

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func keysOf(hits []Hit) string { return strings.Join(Keys(hits), ",") }

func TestDefaultTableIsValidAndBroad(t *testing.T) {
	s := Default()
	types := map[string]bool{}
	codeStrong := 0
	ids := map[string]bool{}
	for _, r := range s.Rules() {
		if ids[r.ID] {
			t.Errorf("duplicate id %s", r.ID)
		}
		ids[r.ID] = true
		types[r.Type] = true
		if r.Category == CategoryCode && !r.Weak && !strings.Contains("git mercurial subversion hugo jekyll astro mkdocs", r.Type) {
			codeStrong++
		}
	}
	// The plan asks for the 32 ecosystems of the project-detect crate, plus VCS
	// directories and the creative tools.
	if codeStrong < 32 {
		t.Errorf("only %d code ecosystems", codeStrong)
	}
	for _, want := range []string{"git", "mercurial", "subversion", "premiere", "davinci", "kdenlive", "aftereffects", "blender", "unity", "unreal",
		"godot", "lightroom", "ableton", "reaper", "flstudio", "logic", "kicad", "latex", "hugo", "jekyll", "astro", "obsidian", "calibre"} {
		if !types[want] {
			t.Errorf("no rule of type %s", want)
		}
	}
	if len(s.SkipDirs()) == 0 {
		t.Error("no skipped directories")
	}
}

func TestEvaluate(t *testing.T) {
	s := Default()
	cases := []struct {
		name           string
		files, subdirs []string
		want           string
	}{
		{"go", []string{"go.mod", "main.go"}, nil, "go.mod"},
		{"case-insensitive", []string{"GO.MOD"}, nil, "GO.MOD"},
		{"extension", []string{"Vacances Corse 2021.prproj"}, nil, "Vacances Corse 2021.prproj"},
		{"dotnet", []string{"Lib.csproj", "Lib.sln"}, nil, "Lib.csproj,Lib.sln"},
		{"dir markers", []string{"README.md"}, []string{".git", "src"}, ".git/"},
		{"dir extension", nil, []string{"Morceau.logicx"}, "Morceau.logicx/"},
		{"lone tex is nothing", []string{"lettre.tex"}, nil, ""},
		{"tex with bib", []string{"main.tex", "refs.bib"}, nil, "main.tex"},
		{"tex with cls", []string{"main.tex", "thesis.cls"}, nil, "main.tex"},
		{"bib alone is nothing", []string{"refs.bib"}, nil, ""},
		{"lone blend is nothing", []string{"model.blend", "notes.txt"}, nil, ""},
		{"blend with assets", []string{"scene.blend"}, []string{"textures"}, "scene.blend"},
		{"weak makefile", []string{"Makefile", "a.sh"}, nil, "Makefile"},
		{"calibre needs a library", []string{"metadata.db"}, nil, ""},
		{"calibre library", []string{"metadata.db"}, []string{"Asimov"}, "metadata.db"},
		{"R package needs R/", []string{"DESCRIPTION"}, nil, ""},
		{"not a marker", []string{"photo.jpg", "notes.txt", "main.go"}, []string{"docs"}, ""},
	}
	for _, c := range cases {
		if got := keysOf(s.Evaluate(c.files, c.subdirs)); got != c.want {
			t.Errorf("%s: markers %q, want %q", c.name, got, c.want)
		}
	}
}

func TestClassify(t *testing.T) {
	s := Default()
	cases := []struct {
		name  string
		keys  []string
		typ   string
		conf  string
		count int
	}{
		{"node beats git and docker", []string{"package.json", ".git/", "Dockerfile"}, "node", ConfidenceHigh, 1},
		{"hugo beats node", []string{"hugo.toml", "package.json"}, "hugo", ConfidenceHigh, 1},
		{"git alone", []string{".git/"}, "git", ConfidenceHigh, 1},
		{"strong beats weak whatever the priority", []string{"Makefile", ".git/"}, "git", ConfidenceHigh, 1},
		{"weak only is low", []string{"Makefile"}, "make", ConfidenceLow, 1},
		{"python requirements is weak", []string{"requirements.txt"}, "python-requirements", ConfidenceLow, 1},
		{"weak: highest priority weak wins", []string{"Makefile", "requirements.txt"}, "python-requirements", ConfidenceLow, 1},
		{"two markers of one type", []string{"Lib.csproj", "Lib.sln"}, "dotnet", ConfidenceHigh, 2},
		{"obsidian beats git", []string{".obsidian/", ".git/"}, "obsidian", ConfidenceHigh, 1},
	}
	for _, c := range cases {
		v, ok := s.Classify(c.keys)
		if !ok || v.Type != c.typ || v.Confidence != c.conf || len(v.Markers) != c.count {
			t.Errorf("%s: %+v (ok=%v), want %s/%s/%d markers", c.name, v, ok, c.typ, c.conf, c.count)
		}
	}
	if _, ok := s.Classify(nil); ok {
		t.Error("a folder without markers has a verdict")
	}
	if _, ok := s.Classify([]string{"unknown.thing"}); ok {
		t.Error("an unknown key has a verdict")
	}
}

func TestSkipPath(t *testing.T) {
	s := Default()
	for p, want := range map[string]bool{
		"": false, "Projets/app": false, "Projets/app/node_modules": true, "a/node_modules/b/c": true,
		"x/.git/refs": true, "x/Node_Modules": true, "target": true, "Projets/targets": false,
	} {
		if got := s.SkipPath(p); got != want {
			t.Errorf("SkipPath(%q) = %v, want %v", p, got, want)
		}
	}
}

func TestPrefiltersCoverTheTable(t *testing.T) {
	s := Default()
	in := func(list []string, v string) bool {
		for _, x := range list {
			if x == v {
				return true
			}
		}
		return false
	}
	for _, r := range s.Rules() {
		for _, n := range r.Names {
			if !in(s.PrefilterNames(), n) {
				t.Errorf("%s: name %s not prefiltered", r.ID, n)
			}
		}
		for _, e := range r.Exts {
			if !in(s.PrefilterExts(), e) {
				t.Errorf("%s: ext %s not prefiltered", r.ID, e)
			}
		}
		if r.Requires != nil {
			for _, n := range r.Requires.Names {
				if !in(s.PrefilterNames(), n) {
					t.Errorf("%s: required name %s not prefiltered", r.ID, n)
				}
			}
			for _, e := range r.Requires.Exts {
				if !in(s.PrefilterExts(), e) {
					t.Errorf("%s: required ext %s not prefiltered", r.ID, e)
				}
			}
		}
	}
}

func write(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "markers.yaml")
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLoadExtendsTheDefaults(t *testing.T) {
	s, err := Load(write(t, `
version: 1
skip_dirs: [Sauvegardes]
disable: [make]
markers:
  - { id: mytool, type: mytool, category: creative, priority: 60, exts: [.MTP] }
  - { id: go, type: golang, category: code, priority: 99, names: [go.mod, go.work] }
`))
	if err != nil {
		t.Fatal(err)
	}
	if got := keysOf(s.Evaluate([]string{"Song.mtp", "go.work", "Makefile"}, nil)); got != "Song.mtp,go.work" {
		t.Errorf("markers %q (Makefile was disabled, .mtp added, go replaced)", got)
	}
	if v, _ := s.Classify([]string{"go.work"}); v.Type != "golang" {
		t.Errorf("replaced rule: %+v", v)
	}
	if !s.SkipPath("a/Sauvegardes/b") || !s.SkipPath("a/node_modules") {
		t.Error("skip_dirs must add to the defaults")
	}
	// The default table is untouched.
	if got := keysOf(Default().Evaluate([]string{"Makefile"}, nil)); got != "Makefile" {
		t.Errorf("default table modified: %q", got)
	}
	if def, err := Load(""); err != nil || !reflect.DeepEqual(def.Rules(), Default().Rules()) {
		t.Error("an empty path must give the default table")
	}
}

func TestLoadRejectsMistakes(t *testing.T) {
	for name, content := range map[string]string{
		"unknown field":   "version: 1\nmarkers:\n  - {id: a, type: a, category: code, nmaes: [x]}\n",
		"no version":      "markers: []\n",
		"bad version":     "version: 2\n",
		"no matcher":      "version: 1\nmarkers:\n  - {id: a, type: a, category: code}\n",
		"bad category":    "version: 1\nmarkers:\n  - {id: a, type: a, category: music, names: [x]}\n",
		"ext without dot": "version: 1\nmarkers:\n  - {id: a, type: a, category: code, exts: [mtp]}\n",
		"duplicate id":    "version: 1\nmarkers:\n  - {id: a, type: a, category: code, names: [x]}\n  - {id: a, type: b, category: code, names: [y]}\n",
		"disable unknown": "version: 1\ndisable: [nope]\n",
		"empty requires":  "version: 1\nmarkers:\n  - {id: a, type: a, category: code, names: [x], requires: {}}\n",
		"not yaml":        "version: 1\nmarkers: [[[\n",
	} {
		if _, err := Load(write(t, content)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := Load(filepath.Join(t.TempDir(), "missing.yaml")); err == nil {
		t.Error("missing file accepted")
	}
}

func nodes(spec map[string]string) []Node {
	// spec: folder path -> comma-separated marker keys. Parents are added.
	all := map[string][]string{}
	for p, k := range spec {
		for a := p; a != ""; a = parentOf(a) {
			if _, ok := all[a]; !ok {
				all[a] = nil
			}
		}
		if k != "" {
			all[p] = strings.Split(k, ",")
		}
	}
	all[""] = nil
	var out []Node
	for p, k := range all {
		out = append(out, Node{Path: p, Keys: k})
	}
	return out
}

func TestDetectProjects(t *testing.T) {
	s := Default()
	d := s.DetectProjects(nodes(map[string]string{
		"Projets/app":                "go.mod,Makefile",
		"Projets/app/internal/pkg":   "",
		"Projets/mono":               ".git/",
		"Projets/mono/services/auth": "go.mod",
		"Projets/mono/services/web":  "package.json",
		"Projets/mono/tools/make":    "Makefile", // weak nested: inside, not a subproject
		"Projets/scripts":            "Makefile",
		"Projets/wrapper":            "Makefile", // weak above a strong one: not a project
		"Projets/wrapper/lib":        "Cargo.toml",
		"Documents/letters":          "",
		"Projets/app/node_modules/x": "package.json", // skipped
		"Notes/vault":                ".obsidian/",
		"Notes/vault/Journal":        "",
	}))
	type want struct {
		role, typ, conf string
		root            string
		subs            int
		review          bool
	}
	cases := map[string]want{
		"Projets/app":                {role: RoleRoot, typ: "go", conf: ConfidenceHigh},
		"Projets/app/internal":       {role: RoleInside, root: "Projets/app"},
		"Projets/app/internal/pkg":   {role: RoleInside, root: "Projets/app"},
		"Projets/mono":               {role: RoleRoot, typ: "git", conf: ConfidenceHigh, subs: 2},
		"Projets/mono/services":      {role: RoleInside, root: "Projets/mono"},
		"Projets/mono/services/auth": {role: RoleSubproject, typ: "go", conf: ConfidenceHigh, root: "Projets/mono"},
		"Projets/mono/services/web":  {role: RoleSubproject, typ: "node", conf: ConfidenceHigh, root: "Projets/mono"},
		"Projets/mono/tools/make":    {role: RoleInside, root: "Projets/mono"},
		"Projets/scripts":            {role: RoleRoot, typ: "make", conf: ConfidenceLow, review: true},
		"Projets/wrapper/lib":        {role: RoleRoot, typ: "rust", conf: ConfidenceHigh},
		"Projets/app/node_modules":   {role: RoleInside, root: "Projets/app"},
		"Projets/app/node_modules/x": {role: RoleInside, root: "Projets/app"}, // skipped: not a subproject
		"Notes/vault":                {role: RoleRoot, typ: "obsidian", conf: ConfidenceHigh},
		"Notes/vault/Journal":        {role: RoleInside, root: "Notes/vault"},
	}
	for path, w := range cases {
		got := d[path]
		if got == nil || got.Role != w.role || got.RootPath != w.root || got.Subprojects != w.subs || got.NeedsReview != w.review {
			t.Errorf("%s: %+v, want %+v", path, got, w)
			continue
		}
		if w.typ != "" && (got.Verdict == nil || got.Verdict.Type != w.typ || got.Verdict.Confidence != w.conf) {
			t.Errorf("%s: verdict %+v, want %s/%s", path, got.Verdict, w.typ, w.conf)
		}
		if w.typ == "" && got.Verdict != nil {
			t.Errorf("%s: unexpected verdict %+v", path, got.Verdict)
		}
	}
	for _, p := range []string{"", "Projets", "Projets/wrapper", "Documents", "Documents/letters"} {
		if d[p] != nil {
			t.Errorf("%q must not be in or above a project: %+v", p, d[p])
		}
	}
	// The source root is never a project, even with a marker.
	if r := s.DetectProjects([]Node{{Path: "", Keys: []string{"package.json"}}, {Path: "a"}}); len(r) != 0 {
		t.Errorf("source root detected: %v", r)
	}
}

func TestHashTracksTheTable(t *testing.T) {
	a := Default().Hash()
	if a != Default().Hash() || len(a) != 32 {
		t.Fatalf("unstable hash %q", a)
	}
	b, err := Load(write(t, "version: 1\nmarkers:\n  - {id: x, type: x, category: code, names: [x.cfg]}\n"))
	if err != nil {
		t.Fatal(err)
	}
	if b.Hash() == a {
		t.Error("a different table has the same hash")
	}
	c, _ := Load(write(t, "version: 1\nskip_dirs: [zzz]\n"))
	if c.Hash() == a {
		t.Error("skip_dirs must change the hash")
	}
}
