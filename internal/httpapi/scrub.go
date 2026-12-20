package httpapi

import (
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

// serverPath is what a scrubbed path becomes.
const serverPath = "<server path>"

// newPathScrubber returns a function that replaces every path under one of dirs (the server's own working
// directories: staging, previews, temporary files) in a text with serverPath. The tools' error text carries these
// paths, which tell a caller about the server's disk and nothing it can act on.
func newPathScrubber(dirs []string) func(string) string {
	var alts []string
	for _, d := range dirs {
		if d = filepath.Clean(d); d != "" && d != "." && d != "/" {
			alts = append(alts, d)
		}
	}
	if len(alts) == 0 {
		return func(s string) string { return s }
	}
	sort.Slice(alts, func(i, j int) bool { return len(alts[i]) > len(alts[j]) })
	for i, d := range alts {
		alts[i] = regexp.QuoteMeta(d)
	}
	re := regexp.MustCompile(`(?:` + strings.Join(alts, "|") + `)(?:/[^\s:;,'"()<>]*)?`)
	return func(s string) string { return re.ReplaceAllLiteralString(s, serverPath) }
}

func ptr[T any](v T) *T { return &v }

// truncateRunes cuts s to at most n characters.
func truncateRunes(s string, n int) string {
	if r := []rune(s); len(r) > n {
		return string(r[:n])
	}
	return s
}
