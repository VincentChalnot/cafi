package tidy

import (
	"fmt"
	"strings"
	"unicode"

	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
)

var reserved = map[string]bool{
	"con": true, "prn": true, "aux": true, "nul": true,
	"com1": true, "com2": true, "com3": true, "com4": true, "com5": true, "com6": true, "com7": true, "com8": true, "com9": true,
	"lpt1": true, "lpt2": true, "lpt3": true, "lpt4": true, "lpt5": true, "lpt6": true, "lpt7": true, "lpt8": true, "lpt9": true,
}

// SanitizeSegment makes one path element safe on every volume a source may live on: no separator,
// NUL or control character, no trailing dot or space, no reserved name, NFC normalised. The empty
// result means "nothing usable".
func SanitizeSegment(s string) string {
	s = norm.NFC.String(s)
	var b strings.Builder
	for _, r := range s {
		switch {
		case r == '/' || r == '\\' || r == 0 || unicode.IsControl(r):
			b.WriteRune(' ')
		case strings.ContainsRune(`<>:"|?*`, r):
			b.WriteRune(' ')
		default:
			b.WriteRune(r)
		}
	}
	out := strings.Join(strings.Fields(b.String()), " ")
	out = strings.TrimRight(out, ". ")
	out = strings.TrimLeft(out, " ")
	if out == "" || out == "." || out == ".." {
		return ""
	}
	if reserved[strings.ToLower(strings.SplitN(out, ".", 2)[0])] {
		out = "_" + out
	}
	return out
}

var folder = cases.Fold()

// FoldKey is the form in which two names are compared for collisions: Unicode-normalised and
// case-folded, because the volumes behind a NAS are often case-insensitive and normalise names.
func FoldKey(s string) string { return folder.String(norm.NFC.String(s)) }

// ValidateTarget checks a path typed by a person: relative, no empty segment, no . or .., no
// control character. It returns the cleaned path (NFC, no surrounding slashes).
func ValidateTarget(p string) (string, error) {
	p = norm.NFC.String(strings.Trim(strings.TrimSpace(p), "/"))
	if p == "" {
		return "", fmt.Errorf("the target is empty")
	}
	for _, seg := range strings.Split(p, "/") {
		switch {
		case seg == "" || seg == "." || seg == "..":
			return "", fmt.Errorf("the target %q has an empty, . or .. element", p)
		case strings.ContainsFunc(seg, func(r rune) bool { return r == 0 || r == '\\' || unicode.IsControl(r) }):
			return "", fmt.Errorf("the target %q has a control character or a backslash", p)
		}
	}
	return p, nil
}

func base(p string) string {
	if i := strings.LastIndex(p, "/"); i >= 0 {
		return p[i+1:]
	}
	return p
}

func parent(p string) string {
	if i := strings.LastIndex(p, "/"); i >= 0 {
		return p[:i]
	}
	return ""
}

func join(dir, name string) string {
	if dir == "" {
		return name
	}
	return dir + "/" + name
}

// under reports whether path is prefix or below it (whole path elements); "" is everything.
func under(prefix, path string) bool {
	return prefix == "" || path == prefix || strings.HasPrefix(path, prefix+"/")
}

// strictlyUnder reports whether path is below prefix, not equal to it.
func strictlyUnder(prefix, path string) bool { return path != prefix && under(prefix, path) }
