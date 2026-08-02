// Package paths defines the canonical source-relative path representation
// shared by the client and server.
//
// Canonical form (foundations §3):
//
//   - folder: source-relative directory, no leading slash, no trailing slash,
//     "" for the source root. Separator is always '/'.
//   - filename: final path component, never empty for stored rows.
//
// The full path is folder == "" ? filename : folder + "/" + filename.
//
// Both sides use SplitPath/JoinPath so a path produced on Windows (with '\')
// and consumed on Linux round-trips identically.
package paths

import "strings"

// SplitPath splits a source-relative path into canonical (folder, filename).
// Path separators are normalised to '/', and any leading slash is dropped
func SplitPath(rel string) (folder, filename string) {
	rel = strings.ReplaceAll(rel, "\\", "/")
	rel = strings.TrimPrefix(rel, "/")
	// A trailing slash would otherwise leave filename empty; drop it so the
	// final component is recovered. (This is the exact class of bug the
	// path-normalisation migration fixes on existing data.)
	rel = strings.TrimSuffix(rel, "/")
	if idx := strings.LastIndex(rel, "/"); idx >= 0 {
		folder = strings.Trim(rel[:idx], "/")
		filename = rel[idx+1:]
		return folder, filename
	}
	return "", rel
}

// JoinPath reconstructs the full source-relative path from canonical parts.
func JoinPath(folder, filename string) string {
	if folder == "" {
		return filename
	}
	return folder + "/" + filename
}

// Normalize returns the canonical full path for a (possibly messy) relative
// path: forward slashes only, no leading slash. It is the round-trip of
// SplitPath followed by JoinPath.
func Normalize(rel string) string {
	folder, filename := SplitPath(rel)
	return JoinPath(folder, filename)
}
