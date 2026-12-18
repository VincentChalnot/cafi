// Package markers holds the default table of project markers: file names,
// file extensions and directory names whose presence in a folder hints that it
// is a project root (an ecosystem manifest, a creative tool's project file, a
// version-control directory…).
//
// C1 only records which markers are present in each folder (folders.markers).
// Turning markers into a verdict — priorities, nesting, weak markers, rules
// that need several markers such as "Blender file with assets" — is the
// project-detection milestone, which extends this table.
package markers

import (
	"path"
	"sort"
	"strings"
)

// Marker is one entry of the table.
type Marker struct {
	// Name is the exact file or directory name (case-insensitive), e.g.
	// "go.mod" or ".git". Empty when Ext is set.
	Name string `json:"name,omitempty"`
	// Ext is a file extension including the dot (case-insensitive), e.g.
	// ".prproj". Empty when Name is set.
	Ext string `json:"ext,omitempty"`
	// Dir is true for a directory marker (".git", ".obsidian").
	Dir bool `json:"dir,omitempty"`
	// Type is the ecosystem or tool: "go", "node", "premiere"…
	Type string `json:"type"`
	// Category is "code", "creative" or "other".
	Category string `json:"category"`
	// Weak is true when the marker alone is a poor hint (a lone Makefile).
	Weak bool `json:"weak,omitempty"`
}

func file(name, typ, cat string) Marker { return Marker{Name: name, Type: typ, Category: cat} }
func ext(e, typ, cat string) Marker     { return Marker{Ext: e, Type: typ, Category: cat} }
func dir(name, typ, cat string) Marker {
	return Marker{Name: name, Dir: true, Type: typ, Category: cat}
}

const (
	code     = "code"
	creative = "creative"
	other    = "other"
)

var table = []Marker{
	// Code: ecosystem manifests.
	file("go.mod", "go", code),
	file("package.json", "node", code),
	file("deno.json", "deno", code),
	file("Cargo.toml", "rust", code),
	file("pyproject.toml", "python", code),
	file("setup.py", "python", code),
	file("Pipfile", "python", code),
	file("composer.json", "php", code),
	file("pom.xml", "java", code),
	file("build.gradle", "gradle", code),
	file("build.gradle.kts", "gradle", code),
	file("build.sbt", "scala", code),
	ext(".csproj", "dotnet", code),
	ext(".fsproj", "dotnet", code),
	ext(".sln", "dotnet", code),
	file("Gemfile", "ruby", code),
	file("mix.exs", "elixir", code),
	file("pubspec.yaml", "dart", code),
	file("Package.swift", "swift", code),
	file("CMakeLists.txt", "cmake", code),
	file("meson.build", "meson", code),
	file("stack.yaml", "haskell", code),
	ext(".cabal", "haskell", code),
	file("project.clj", "clojure", code),
	file("DESCRIPTION", "r", code),
	file("Dockerfile", "docker", code),
	file("docker-compose.yml", "docker", code),
	file("compose.yaml", "docker", code),
	file("flake.nix", "nix", code),
	file("Makefile", "make", code).weak(),
	file("requirements.txt", "python-requirements", code).weak(),
	// Version control.
	dir(".git", "git", code),
	dir(".hg", "mercurial", code),
	dir(".svn", "subversion", code),
	// Sites and documents.
	file("hugo.toml", "hugo", code),
	file("hugo.yaml", "hugo", code),
	file("_config.yml", "jekyll", code),
	file("astro.config.mjs", "astro", code),
	ext(".bib", "latex", creative),
	ext(".cls", "latex", creative),
	// Creative tools.
	ext(".prproj", "premiere", creative),
	ext(".drp", "davinci", creative),
	ext(".kdenlive", "kdenlive", creative),
	ext(".aep", "aftereffects", creative),
	ext(".blend", "blender", creative),
	ext(".lrcat", "lightroom", creative),
	ext(".als", "ableton", creative),
	ext(".rpp", "reaper", creative),
	ext(".flp", "flstudio", creative),
	// Games, electronics, knowledge bases.
	file("project.godot", "godot", other),
	ext(".uproject", "unreal", other),
	dir("ProjectSettings", "unity", other),
	ext(".kicad_pro", "kicad", other),
	dir(".obsidian", "obsidian", other),
	file("metadata.db", "calibre", other).weak(),
}

func (m Marker) weak() Marker { m.Weak = true; return m }

// Default returns a copy of the default table.
func Default() []Marker { return append([]Marker(nil), table...) }

// Key is how a matched entry is stored: the real name of the file, or of the
// directory followed by "/".
func Key(name string, isDir bool) string {
	if isDir {
		return name + "/"
	}
	return name
}

// Match reports the table entry matching a file or directory name, if any.
func Match(name string, isDir bool) (Marker, bool) {
	lower := strings.ToLower(name)
	e := strings.ToLower(path.Ext(name))
	for _, m := range table {
		if m.Dir != isDir {
			continue
		}
		if m.Name != "" && strings.ToLower(m.Name) == lower {
			return m, true
		}
		if m.Ext != "" && e == m.Ext {
			return m, true
		}
	}
	return Marker{}, false
}

// Lookup resolves a stored key (see Key) to its table entry.
func Lookup(key string) (Marker, bool) {
	if strings.HasSuffix(key, "/") {
		return Match(strings.TrimSuffix(key, "/"), true)
	}
	return Match(key, false)
}

// FileNames returns the lower-cased exact file names of the table.
func FileNames() []string { return names(false) }

// DirNames returns the lower-cased directory names of the table.
func DirNames() []string { return names(true) }

func names(dirs bool) []string {
	var out []string
	for _, m := range table {
		if m.Name != "" && m.Dir == dirs {
			out = append(out, strings.ToLower(m.Name))
		}
	}
	sort.Strings(out)
	return out
}

// FileExts returns the lower-cased file extensions of the table.
func FileExts() []string {
	var out []string
	for _, m := range table {
		if m.Ext != "" && !m.Dir {
			out = append(out, m.Ext)
		}
	}
	sort.Strings(out)
	return out
}
