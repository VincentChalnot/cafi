package markers

import "testing"

func TestMatch(t *testing.T) {
	cases := []struct {
		name string
		dir  bool
		typ  string // "" = no match
		weak bool
	}{
		{"go.mod", false, "go", false},
		{"GO.MOD", false, "go", false}, // case-insensitive
		{"Cargo.toml", false, "rust", false},
		{"Lib.csproj", false, "dotnet", false},
		{"Vacances Corse 2021.prproj", false, "premiere", false},
		{"Catalogue 2022.LRCAT", false, "lightroom", false},
		{"refs.bib", false, "latex", false},
		{"Makefile", false, "make", true},
		{"requirements.txt", false, "python-requirements", true},
		{".git", true, "git", false},
		{".obsidian", true, "obsidian", false},
		{"ProjectSettings", true, "unity", false},
		{".git", false, "", false},     // a file named .git is not the directory marker
		{"go.mod", true, "", false},    // nor is a directory a file marker
		{"main.tex", false, "", false}, // a lone .tex is not a marker
		{"notes.txt", false, "", false},
		{"README.md", false, "", false},
		{"photo.jpg", false, "", false},
	}
	for _, c := range cases {
		m, ok := Match(c.name, c.dir)
		if c.typ == "" {
			if ok {
				t.Errorf("Match(%q, dir=%v) = %+v, want no match", c.name, c.dir, m)
			}
			continue
		}
		if !ok || m.Type != c.typ || m.Weak != c.weak {
			t.Errorf("Match(%q, dir=%v) = %+v, %v; want type %s weak %v", c.name, c.dir, m, ok, c.typ, c.weak)
		}
	}
}

func TestKeyAndLookup(t *testing.T) {
	for _, c := range []struct {
		name string
		dir  bool
		key  string
	}{{"go.mod", false, "go.mod"}, {".git", true, ".git/"}, {"Album.als", false, "Album.als"}} {
		key := Key(c.name, c.dir)
		if key != c.key {
			t.Errorf("Key = %q, want %q", key, c.key)
		}
		if _, ok := Lookup(key); !ok {
			t.Errorf("Lookup(%q) failed", key)
		}
	}
	if _, ok := Lookup("nothing.here"); ok {
		t.Error("Lookup found a marker for an unknown name")
	}
}

// The SQL prefilter of the folder rebuild uses these lists: every table entry
// must be reachable through exactly one of them.
func TestPrefilterListsCoverTheTable(t *testing.T) {
	in := func(list []string, v string) bool {
		for _, x := range list {
			if x == v {
				return true
			}
		}
		return false
	}
	for _, m := range Default() {
		switch {
		case m.Ext != "" && !in(FileExts(), m.Ext):
			t.Errorf("extension %s missing from FileExts", m.Ext)
		case m.Name != "" && m.Dir && !in(DirNames(), toLower(m.Name)):
			t.Errorf("directory %s missing from DirNames", m.Name)
		case m.Name != "" && !m.Dir && !in(FileNames(), toLower(m.Name)):
			t.Errorf("file %s missing from FileNames", m.Name)
		}
	}
}

func toLower(s string) string {
	b := []byte(s)
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			b[i] = c + 32
		}
	}
	return string(b)
}
