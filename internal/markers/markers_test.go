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
		"": false, "Projets/app": false, "Projets/app/node_modules": false, "a/__pycache__/b/c": true,
		"x/.git/refs": true, "x/.GIT": true, "target": true, "Projets/targets": false,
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
	if !s.SkipPath("a/Sauvegardes/b") || !s.SkipPath("a/.git") {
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
	d, err := Load(write(t, "version: 1\ndependency_dirs: [zzz]\n"))
	if err != nil || d.Hash() == a {
		t.Errorf("dependency_dirs must change the hash (%v)", err)
	}
	e, err := Load(write(t, "version: 1\ndisable_dependency_dirs: [vendor]\n"))
	if err != nil || e.Hash() == a {
		t.Errorf("disable_dependency_dirs must change the hash (%v)", err)
	}
}

func TestDefaultDependencyDirs(t *testing.T) {
	by := map[string]DependencyDir{}
	for _, d := range Default().DependencyDirs() {
		by[d.Name] = d
	}
	// The names of the plan, each with its reason in default.yaml.
	for _, name := range []string{"vendor", "node_modules", "bower_components", "jspm_packages", "pods", "carthage", "site-packages",
		"dist-packages", ".venv", "venv", "third_party", "deps", "_deps", "packages"} {
		if _, ok := by[name]; !ok {
			t.Errorf("%s is not a default dependency directory", name)
		}
	}
	// What is too common to be taken on its name alone is conditional.
	for _, name := range []string{"vendor", "pods", "third_party", "_deps", "deps", "packages"} {
		if !by[name].Conditional() {
			t.Errorf("%s must be conditional", name)
		}
	}
	for _, name := range []string{"node_modules", "bower_components", "jspm_packages", "carthage", "site-packages", "dist-packages", ".venv", "venv"} {
		if by[name].Conditional() {
			t.Errorf("%s needs no condition", name)
		}
	}
	// "packages" is scoped: a JavaScript monorepo's own packages are not dependencies.
	if got := by["packages"].NextTo; !reflect.DeepEqual(got, []string{"dotnet"}) || by["packages"].ContainsProjects {
		t.Errorf("packages: %+v", by["packages"])
	}
}

func TestLoadExtendsDependencyDirs(t *testing.T) {
	s, err := Load(write(t, `
version: 1
disable_dependency_dirs: [Venv]
dependency_dirs:
  - ext-libs
  - { name: Vendor, contains_projects: true }
  - { name: lib, next_to: [Go], type: go }
`))
	if err != nil {
		t.Fatal(err)
	}
	by := map[string]DependencyDir{}
	for _, d := range s.DependencyDirs() {
		by[d.Name] = d
	}
	if _, ok := by["venv"]; ok {
		t.Error("venv was disabled")
	}
	if d, ok := by["ext-libs"]; !ok || d.Conditional() {
		t.Errorf("a bare name is an unconditional dependency directory: %+v", d)
	}
	if d := by["vendor"]; !d.ContainsProjects || len(d.NextTo) != 0 {
		t.Errorf("vendor must be replaced, not merged: %+v", d)
	}
	if d := by["lib"]; !reflect.DeepEqual(d.NextTo, []string{"go"}) || d.Type != "go" {
		t.Errorf("lower-cased and kept: %+v", d)
	}
	if _, ok := by["node_modules"]; !ok {
		t.Error("the defaults stay")
	}
	if _, ok := Default().dependencyDir("ext-libs"); ok {
		t.Error("the default table was modified")
	}
	for name, content := range map[string]string{
		"unknown field":   "version: 1\ndependency_dirs:\n  - {name: a, contain_projects: true}\n",
		"no name":         "version: 1\ndependency_dirs:\n  - {type: go}\n",
		"slash":           "version: 1\ndependency_dirs: [a/b]\n",
		"twice":           "version: 1\ndependency_dirs: [a, A]\n",
		"disable unknown": "version: 1\ndisable_dependency_dirs: [nope]\n",
		"a list":          "version: 1\ndependency_dirs:\n  - [a]\n",
		"empty next_to":   "version: 1\ndependency_dirs:\n  - {name: a, next_to: ['']}\n",
	} {
		if _, err := Load(write(t, content)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestDependencyDirsAreNeverProjects(t *testing.T) {
	s := Default()
	d := s.DetectProjects(nodes(map[string]string{
		// A Symfony app: its vendor/ holds hundreds of packages with their own composer.json.
		"Sites/app":                         "composer.json",
		"Sites/app/vendor/acme/lib":         "composer.json",
		"Sites/app/vendor/acme/other/tests": "composer.json",
		"Sites/app/vendor/bin":              "",
		// The same vendor tree with nothing above it.
		"Archives/ancien-site/vendor/acme/lib":           "composer.json",
		"Archives/ancien-site/vendor/acme/other":         "composer.json",
		"Archives/ancien-site/vendor/zzz/node_modules/x": "package.json",
		"Archives/ancien-site/web":                       "",
		// Two ecosystems under one parent, the majority wins.
		"Divers/mixte/vendor/a":       "composer.json",
		"Divers/mixte/vendor/b":       "composer.json",
		"Divers/mixte/node_modules/x": "package.json",
		// A node project with bower_components.
		"Sites/vitrine":                             "package.json",
		"Sites/vitrine/bower_components/jquery":     "package.json",
		"Sites/vitrine/bower_components/jquery/src": "",
	}))
	// Inside an app that has a manifest: inside it, never a subproject.
	if got := d["Sites/app"]; got == nil || got.Role != RoleRoot || got.Subprojects != 0 || got.NeedsReview {
		t.Errorf("Sites/app: %+v (the vendor packages are not subprojects)", got)
	}
	for _, p := range []string{"Sites/app/vendor", "Sites/app/vendor/acme", "Sites/app/vendor/acme/lib", "Sites/app/vendor/acme/other/tests", "Sites/app/vendor/bin"} {
		if got := d[p]; got == nil || got.Role != RoleInside || got.RootPath != "Sites/app" || got.DependencyDir != "vendor" || got.Verdict != nil {
			t.Errorf("%s: %+v, want inside Sites/app in vendor", p, got)
		}
	}
	// No manifest above: the parent is a low-confidence candidate, flagged, named after what is below.
	got := d["Archives/ancien-site"]
	if got == nil || got.Role != RoleRoot || !got.NeedsReview || got.ReviewReason != ReasonDependencyDirWithoutManifest || got.Subprojects != 0 ||
		got.Verdict == nil || got.Verdict.Confidence != ConfidenceLow || got.Verdict.Type != "php" || !reflect.DeepEqual(got.Verdict.Markers, []string{"vendor/"}) {
		t.Errorf("Archives/ancien-site: %+v %+v", got, got.Verdict)
	}
	for _, p := range []string{"Archives/ancien-site/vendor", "Archives/ancien-site/vendor/acme/lib", "Archives/ancien-site/vendor/zzz/node_modules/x"} {
		if got := d[p]; got == nil || got.Role != RoleInside || got.RootPath != "Archives/ancien-site" || got.DependencyDir != "vendor" {
			t.Errorf("%s: %+v", p, got)
		}
	}
	if got := d["Archives/ancien-site/web"]; got == nil || got.Role != RoleInside || got.DependencyDir != "" {
		t.Errorf("a folder next to vendor: %+v", got)
	}
	for _, p := range []string{"Archives/ancien-site/vendor/acme/lib", "Archives/ancien-site/vendor/acme/other"} {
		if d[p].Role == RoleRoot || d[p].Role == RoleSubproject {
			t.Errorf("%s became a project", p)
		}
	}
	// Two dependency directories: both named, the type of the packages that are there.
	if got := d["Divers/mixte"]; got == nil || got.Verdict == nil || got.Verdict.Type != "php" ||
		!reflect.DeepEqual(got.Verdict.Markers, []string{"node_modules/", "vendor/"}) || !got.NeedsReview {
		t.Errorf("Divers/mixte: %+v %+v", got, got.Verdict)
	}
	// A node project with bower_components: inside, its jquery is no subproject.
	if got := d["Sites/vitrine"]; got == nil || got.Role != RoleRoot || got.Subprojects != 0 {
		t.Errorf("Sites/vitrine: %+v", got)
	}
	if got := d["Sites/vitrine/bower_components/jquery/src"]; got == nil || got.Role != RoleInside || got.DependencyDir != "bower_components" {
		t.Errorf("below bower_components: %+v", got)
	}
}

func TestDependencyDirNamesAreScoped(t *testing.T) {
	s := Default()
	for name, spec := range map[string]struct {
		tree map[string]string
		want bool // is the directory a dependency directory?
		why  string
	}{
		"vendor with no project below is a folder of suppliers": {map[string]string{"Compta/Vendor/factures": ""}, false, ""},
		"vendor with packages is a dependency directory":        {map[string]string{"Old/vendor/a": "composer.json"}, true, ""},
		"vendor next to a manifest, nothing below":              {map[string]string{"Sites/app": "composer.json", "Sites/app/vendor/x": ""}, true, ""},
		"packages in a JS monorepo are its own":                 {map[string]string{"Sites/mono": "package.json", "Sites/mono/packages/ui": "package.json"}, false, ""},
		"packages next to a solution are NuGet's":               {map[string]string{"Dev/app": "app.sln", "Dev/app/packages/x": ""}, true, ""},
		"deps with documents is a thematic folder":              {map[string]string{"Docs/deps/rapport": ""}, false, ""},
		"deps next to a mix.exs":                                {map[string]string{"Dev/ex": "mix.exs", "Dev/ex/deps/x": ""}, true, ""},
		"third_party with a project below":                      {map[string]string{"Dev/lib/third_party/zlib": "CMakeLists.txt"}, true, ""},
		"third_party with only documents":                       {map[string]string{"Docs/third_party/contrats": ""}, false, ""},
		"node_modules needs nothing":                            {map[string]string{"Dev/x/node_modules/y": ""}, true, ""},
		"a case-insensitive match":                              {map[string]string{"Dev/x/NODE_MODULES/y": ""}, true, ""},
	} {
		d := s.DetectProjects(nodes(spec.tree))
		found := false
		for _, det := range d {
			if det.DependencyDir != "" {
				found = true
			}
		}
		if found != spec.want {
			t.Errorf("%s: dependency directory found = %v", name, found)
		}
	}
	// A thematic folder called "packages" or "deps" holding documents is not a project either.
	d := s.DetectProjects(nodes(map[string]string{"Docs/packages/offre": "", "Docs/deps/rapport": ""}))
	if len(d) != 0 {
		t.Errorf("thematic folders produced detections: %v", d)
	}
}

func TestDependencyParentIsNotACandidateWhenAProjectLiesElsewhere(t *testing.T) {
	// A strong project beside the vendor tree is the real project: no candidate on the parent.
	d := Default().DetectProjects(nodes(map[string]string{
		"Old/site/vendor/a": "composer.json",
		"Old/site/app":      "package.json",
	}))
	if got := d["Old/site"]; got != nil {
		t.Errorf("the parent must not be a candidate: %+v", got)
	}
	if got := d["Old/site/app"]; got == nil || got.Role != RoleRoot {
		t.Errorf("Old/site/app: %+v", got)
	}
	if got := d["Old/site/vendor/a"]; got == nil || got.Role != "" || got.DependencyDir != "vendor" {
		t.Errorf("vendor beside a project is still a dependency directory, without a role: %+v", got)
	}
	// At the root of the source there is no parent folder to propose.
	d = Default().DetectProjects(nodes(map[string]string{"vendor/a": "composer.json"}))
	for p, det := range d {
		if det.Role != "" {
			t.Errorf("%s: %+v", p, det)
		}
	}
	if d["vendor"] == nil || d["vendor"].DependencyDir != "vendor" {
		t.Errorf("vendor at the source root: %+v", d["vendor"])
	}
	// A weak marker above does not turn into a dependency candidate: it stays what it was.
	d = Default().DetectProjects(nodes(map[string]string{"Old/s": "Makefile", "Old/s/vendor/a": "composer.json"}))
	if got := d["Old/s"]; got == nil || got.ReviewReason != "" || got.Verdict.Type != "make" {
		t.Errorf("Old/s: %+v", got)
	}
	// Disabling a name in a file turns the rule off.
	s, err := Load(write(t, "version: 1\ndisable_dependency_dirs: [vendor]\n"))
	if err != nil {
		t.Fatal(err)
	}
	d = s.DetectProjects(nodes(map[string]string{"Old/site/vendor/a": "composer.json"}))
	if got := d["Old/site/vendor/a"]; got == nil || got.Role != RoleRoot {
		t.Errorf("with vendor disabled, its package is a project again: %+v", got)
	}
}
