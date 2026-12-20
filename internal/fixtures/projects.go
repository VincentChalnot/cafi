package fixtures

import (
	"fmt"
	"path"
	"sort"
	"strings"
)

// projSpec declares a project root: its marker(s) and the files it contains.
// Marker paths ending in "/" are directories; the project must contain at
// least one file below them (listed in files).
type projSpec struct {
	path     string
	typ      string
	category string
	theme    string
	aliases  []string
	markers  []string
	files    []string
	// conf defaults to ConfidenceHigh.
	conf string
	// noMarker declares a project no marker can detect.
	noMarker bool
	// reason is the review reason of a low-confidence project.
	reason string
}

// project creates the project root, its marker files and its content.
func (b *builder) project(s projSpec) {
	conf := s.conf
	if conf == "" {
		conf = ConfidenceHigh
	}
	if s.noMarker {
		conf = ConfidenceNone
	}
	markers := append([]string{}, s.markers...)
	if markers == nil {
		markers = []string{}
	}
	pl := &ProjectLabel{
		Type:             s.typ,
		Category:         s.category,
		Markers:          markers,
		MarkerDetectable: !s.noMarker,
		Confidence:       conf,
		ReviewReason:     s.reason,
	}
	b.projects[s.path] = pl
	b.dir(s.path, DirLabel{Kind: KindProject, Theme: s.theme, ThemeAliases: s.aliases})

	seen := map[string]bool{}
	all := []string{}
	for _, m := range s.markers {
		if !strings.HasSuffix(m, "/") {
			all = append(all, m)
		}
	}
	all = append(all, s.files...)
	sort.Strings(all)
	for _, f := range all {
		if seen[f] {
			continue
		}
		seen[f] = true
		b.projectFile(s.path, f)
	}
}

// projectFile writes one file of a project with type-appropriate content.
func (b *builder) projectFile(root, rel string) {
	full := root + "/" + rel
	name := path.Base(root)
	base := path.Base(rel)
	ext := strings.ToLower(path.Ext(rel))
	switch {
	case ext == ".mp4":
		b.put(full, b.fakeBinary(full, hdrMP4, 6000))
	case ext == ".mkv":
		b.put(full, b.fakeBinary(full, hdrMKV, 6000))
	case ext == ".mp3":
		b.put(full, b.fakeBinary(full, hdrMP3, 4000))
	case ext == ".wav":
		b.put(full, wav(180+float64(len(full)%40)*10))
	case ext == ".blend":
		b.put(full, b.fakeBinary(full, hdrBlen, 3000))
	case ext == ".lrcat":
		b.put(full, b.fakeBinary(full, hdrSQL, 4000))
	case ext == ".flp":
		b.put(full, b.fakeBinary(full, hdrFLP, 1500))
	case ext == ".als" || ext == ".prproj":
		b.put(full, gzipOf(fmt.Sprintf("<?xml version=\"1.0\"?>\n<Project name=%q file=%q/>\n", name, full)))
	case ext == ".png":
		b.smallPNG(full, "asset:"+full).ImageID = "asset:" + full
	case ext == ".jpg":
		l := b.put(full, encodeJPEG(b.renderScene("asset:"+full, 160, 120), 80))
		l.ImageID = "asset:" + full
	case base == "LICENSE":
		b.text(full, "MIT License\n\nPermission is hereby granted, free of charge, to any person obtaining a copy of this software.\n")
	case base == "go.mod":
		b.text(full, "module example.com/"+name+"\n\ngo 1.22\n")
	case base == "package.json":
		b.text(full, fmt.Sprintf("{\n  \"name\": %q,\n  \"version\": \"1.0.0\",\n  \"private\": true\n}\n", name+"-"+strings.ReplaceAll(root+"/"+rel, "/", "-")))
	case base == "Cargo.toml":
		b.text(full, fmt.Sprintf("[package]\nname = %q\nversion = \"0.1.0\"\nedition = \"2021\"\n", name))
	case base == "pyproject.toml":
		b.text(full, fmt.Sprintf("[project]\nname = %q\nversion = \"0.1.0\"\n", name))
	case base == "composer.json" && rel == "composer.json":
		b.text(full, fmt.Sprintf("{\n  \"name\": \"vincent/%s\",\n  \"require\": {\"php\": \">=7.4\"}\n}\n", name))
	case base == "composer.json": // a package of a vendor/ tree: its own name
		b.text(full, fmt.Sprintf("{\n  \"name\": %q,\n  \"require\": {\"php\": \">=7.4\"}\n}\n", strings.TrimSuffix(strings.TrimPrefix(rel, "vendor/"), "/composer.json")))
	case base == "pom.xml":
		b.text(full, fmt.Sprintf("<project>\n  <modelVersion>4.0.0</modelVersion>\n  <artifactId>%s</artifactId>\n  <version>1.0</version>\n</project>\n", name))
	case base == "Gemfile":
		b.text(full, "source 'https://rubygems.org'\ngem 'thor'\n# "+name+"\n")
	case base == "project.godot":
		b.text(full, "config_version=5\n\n[application]\nconfig/name=\""+name+"\"\n")
	case base == "hugo.toml":
		b.text(full, "baseURL = 'https://example.org/'\nlanguageCode = 'fr-fr'\ntitle = '"+name+"'\n")
	case base == "HEAD" && path.Base(path.Dir(full)) == ".git":
		b.text(full, "ref: refs/heads/main\n")
	case base == "Makefile":
		b.text(full, "all:\n\t@echo "+name+"\n")
	case base == "requirements.txt":
		b.text(full, "numpy==1.26.4\npandas==2.2.1\n# "+name+"\n")
	case base == "main.tex":
		b.text(full, "\\documentclass[12pt]{report}\n\\usepackage[french]{babel}\n\\begin{document}\n\\input{chapters/intro}\n\\input{chapters/methodes}\n\\bibliography{refs}\n\\end{document}\n")
	case ext == ".tex":
		b.text(full, "\\chapter{"+strings.TrimSuffix(base, ".tex")+"}\n% "+full+"\nTexte du chapitre.\n")
	case ext == ".bib":
		b.text(full, "@book{knuth1984,\n  author = {Donald Knuth},\n  title = {The TeXbook},\n  year = {1984}\n}\n% "+full+"\n")
	case ext == ".md":
		b.text(full, "# "+strings.TrimSuffix(base, ".md")+"\n\n"+noteBody(b, full))
	case ext == ".json":
		b.text(full, fmt.Sprintf("{\n  \"file\": %q\n}\n", full))
	case ext == ".go":
		b.text(full, "package main\n\n// "+full+"\nfunc main() {}\n")
	case ext == ".py":
		b.text(full, "# "+full+"\ndef main():\n    return 42\n")
	case ext == ".js" || ext == ".ts" || ext == ".rs" || ext == ".java" || ext == ".cs" || ext == ".php" || ext == ".rb":
		b.text(full, "// "+full+"\n")
	case ext == ".sh":
		b.text(full, "#!/bin/sh\n# "+full+"\necho ok\n")
	default:
		b.text(full, name+": "+full+"\n")
	}
}

// noteBody returns a few deterministic French sentences.
func noteBody(b *builder, key string) string {
	r := b.rng("note:" + key)
	subjects := []string{"La réunion", "Le projet", "Cette idée", "Le plan", "Mon avis"}
	verbs := []string{"avance bien", "demande réflexion", "doit être revu", "reste à valider", "mérite un suivi"}
	var sb strings.Builder
	for range 3 {
		fmt.Fprintf(&sb, "%s %s.\n", subjects[r.IntN(len(subjects))], verbs[r.IntN(len(verbs))])
	}
	fmt.Fprintf(&sb, "\nRéférence : %s\n", key)
	return sb.String()
}
