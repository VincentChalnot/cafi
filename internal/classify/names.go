// Package classify decides what the folders of a source are: a project, a
// block of one theme, or a mixed container (plan decisions 8, 9, 13, 14). It
// builds a bounded, versioned summary of a folder, asks the model for a
// constrained verdict, keeps every decision (append-only, with the prompt and
// model that made it), scores coherence without the model, and consolidates
// the free-form theme labels into a taxonomy.
package classify

import (
	"regexp"
	"strings"
	"unicode"
)

// fold lower-cases, removes accents of the Latin letters used in French and
// neighbouring languages, and collapses whitespace: the key of a name or label.
func fold(s string) string {
	var b strings.Builder
	space := false
	for _, r := range strings.ToLower(strings.TrimSpace(s)) {
		if unicode.IsSpace(r) || r == '_' {
			space = true
			continue
		}
		if space && b.Len() > 0 {
			b.WriteByte(' ')
		}
		space = false
		b.WriteRune(foldRune(r))
	}
	return b.String()
}

var accents = map[rune]rune{
	'à': 'a', 'â': 'a', 'ä': 'a', 'á': 'a', 'ã': 'a', 'å': 'a', 'ç': 'c', 'é': 'e', 'è': 'e', 'ê': 'e', 'ë': 'e',
	'í': 'i', 'î': 'i', 'ï': 'i', 'ì': 'i', 'ñ': 'n', 'ó': 'o', 'ô': 'o', 'ö': 'o', 'ò': 'o', 'õ': 'o', 'œ': 'o',
	'ú': 'u', 'ù': 'u', 'û': 'u', 'ü': 'u', 'ý': 'y', 'ÿ': 'y',
}

func foldRune(r rune) rune {
	if f, ok := accents[r]; ok {
		return f
	}
	return r
}

// Normalize is the key under which a theme label or folder name is compared.
func Normalize(s string) string { return fold(s) }

// builtinGeneric are folder names that say nothing about their content, in
// French and English, by their folded form. Extend the list in configuration
// (generic_names).
var builtinGeneric = []string{
	"nouveau dossier", "new folder", "untitled folder", "sans titre", "untitled", "nouveau", "new",
	"tmp", "temp", "temporaire", "temporary", "divers", "misc", "miscellaneous", "various", "autre", "autres", "other", "others",
	"stuff", "truc", "trucs", "bazar", "vrac", "fourre-tout", "a trier", "to sort", "tri", "tosort",
	"downloads", "download", "telechargements", "telechargement", "bureau", "desktop",
	"documents", "mes documents", "my documents", "docs", "doc", "files", "fichiers", "fichier", "data", "donnees", "dossier", "folder",
	"backup", "backups", "sauvegarde", "sauvegardes", "save", "old", "ancien", "anciens", "vieux", "archive", "archives",
	"copie", "copy", "export", "exports", "import", "imports", "out", "output", "in", "input", "res", "resources", "assets",
	"images", "image", "pictures", "videos", "music", "musique", "src", "lib", "bin", "dist", "build",
	"img", "dsc", "dscn", "dscf", "pxl", "mvi", "vid", "pic", "screenshot", "screenshots", "capture", "captures", "scan", "scans", "document",
}

// builtinPatterns catch the generic names that cannot be listed: the numbered
// copies, camera and phone file names, hashes, bare short numbers.
var builtinPatterns = []*regexp.Regexp{
	regexp.MustCompile(`^(nouveau dossier|new folder|sans titre|untitled|nouveau|copie de .*|copy of .*)( \(?\d+\)?)?$`),
	regexp.MustCompile(`^(img|dsc|dscn|dscf|pxl|mvi|vid|mov|p|pic|photo|screenshot|capture|scan)[ -]?\d{3,}.*$`),
	regexp.MustCompile(`^[0-9a-f]{12,}$`),
	regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`),
	regexp.MustCompile(`^\d{1,2}$`),
	regexp.MustCompile(`^.$`),
	regexp.MustCompile(`^(tmp|temp|misc|divers|backup|old|new|test|tests|essai|essais)[ -]?\d*$`),
}

var trailingCounter = regexp.MustCompile(`( \(\d+\)| - copie| - copy| \d{1,2})$`)

// Namer says whether a folder name is informative or generic.
type Namer struct {
	exact    map[string]bool
	patterns []*regexp.Regexp
}

// NewNamer returns a Namer with the built-in list, extended by extra names and
// regular expressions (matched against the folded name).
func NewNamer(extraNames, extraPatterns []string) (*Namer, error) {
	n := &Namer{exact: map[string]bool{}, patterns: append([]*regexp.Regexp(nil), builtinPatterns...)}
	for _, g := range builtinGeneric {
		n.exact[g] = true
	}
	for _, g := range extraNames {
		n.exact[fold(g)] = true
	}
	for _, p := range extraPatterns {
		re, err := regexp.Compile(p)
		if err != nil {
			return nil, err
		}
		n.patterns = append(n.patterns, re)
	}
	return n, nil
}

// Generic reports whether the name carries no information about what the
// folder holds ("Nouveau dossier (2)", "tmp", "Téléchargements", "IMG_2041",
// a hash, "7"). A year or a date is informative.
func (n *Namer) Generic(name string) bool {
	f := fold(name)
	if f == "" {
		return true
	}
	if n.exact[f] {
		return true
	}
	// "Nouveau dossier 2", "Divers (3)": the counter does not make it informative.
	if stripped := strings.TrimSpace(trailingCounter.ReplaceAllString(f, "")); stripped != f && n.exact[stripped] {
		return true
	}
	for _, re := range n.patterns {
		if re.MatchString(f) {
			return true
		}
	}
	return false
}

// Segment is one component of a path and what the namer says about it.
type Segment struct {
	Name        string `json:"name"`
	Informative bool   `json:"informative"`
}

// Segments annotates every segment of a folder path.
func (n *Namer) Segments(path string) []Segment {
	if path == "" {
		return nil
	}
	parts := strings.Split(path, "/")
	out := make([]Segment, len(parts))
	for i, p := range parts {
		out[i] = Segment{Name: p, Informative: !n.Generic(p)}
	}
	return out
}
