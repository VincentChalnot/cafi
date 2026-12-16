package scanner

import (
	"fmt"
	"sort"
	"strings"
)

// A scope restricts a scan to some sub-trees of a source: the walk lists only
// them, and only the state rows below them are compared with what was found.
// Everything else (files on disk, rows in the state) is neither read nor
// touched, and no event is produced for it.

// NormalizePrefixes validates and canonicalises scope prefixes: relative to
// the root of the source, "/" separated, no "." or ".." element, no empty
// element (a leading or trailing "/" is tolerated). A prefix below another one
// is dropped, duplicates are merged, and the result is sorted. The empty
// scope (no prefix) means the whole source and is returned as nil.
func NormalizePrefixes(in []string) ([]string, error) {
	var out []string
	for _, raw := range in {
		p := strings.Trim(strings.TrimSpace(raw), "/")
		if p == "" {
			return nil, fmt.Errorf("empty scope prefix %q (to scan the whole source, give no prefix)", raw)
		}
		for _, el := range strings.Split(p, "/") {
			switch el {
			case "", ".", "..":
				return nil, fmt.Errorf("invalid scope prefix %q: no empty, %q or %q element", raw, ".", "..")
			}
		}
		out = append(out, p)
	}
	sort.Strings(out)
	kept := out[:0]
	for _, p := range out {
		// Not only the previous one: a sibling such as "A-b" sorts between "A"
		// and "A/x" ('-' < '/').
		if len(kept) > 0 && InScope(p, kept) {
			continue // the same prefix, or below one already kept
		}
		kept = append(kept, p)
	}
	if len(kept) == 0 {
		return nil, nil
	}
	return kept, nil
}

// InScope reports whether the path is one of the prefixes or below one. With
// no prefix at all, everything is in scope. Prefixes are whole path elements:
// "Photos" does not cover "Photos2".
func InScope(path string, prefixes []string) bool {
	if len(prefixes) == 0 {
		return true
	}
	for _, p := range prefixes {
		if path == p || (len(path) > len(p) && path[len(p)] == '/' && strings.HasPrefix(path, p)) {
			return true
		}
	}
	return false
}

// ScopeState keeps the state rows that are in scope. With no prefix the map is
// returned as it is.
func ScopeState(entries map[string]*StateEntry, prefixes []string) map[string]*StateEntry {
	if len(prefixes) == 0 {
		return entries
	}
	out := make(map[string]*StateEntry)
	for p, e := range entries {
		if InScope(p, prefixes) {
			out[p] = e
		}
	}
	return out
}

// EmptiedPrefix is a scope prefix where the walk found no file although the
// state lists some.
type EmptiedPrefix struct {
	Prefix  string
	Deleted int
}

// EmptiedPrefixes returns the prefixes under which the walk found no file at
// all while some of the deletions (as left after FilterDeleted) are below
// them: a subtree that is not mounted, not there, or entirely ignored looks
// exactly like one that was emptied on purpose. It is the scoped form of the
// empty-source guard.
func EmptiedPrefixes(prefixes []string, files map[string]FileStat, deleted []string) []EmptiedPrefix {
	var out []EmptiedPrefix
	for _, p := range prefixes {
		n := 0
		for _, d := range deleted {
			if InScope(d, []string{p}) {
				n++
			}
		}
		if n == 0 {
			continue
		}
		found := false
		for f := range files {
			if InScope(f, []string{p}) {
				found = true
				break
			}
		}
		if !found {
			out = append(out, EmptiedPrefix{Prefix: p, Deleted: n})
		}
	}
	return out
}
