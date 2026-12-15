package scanner

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"syscall"
)

// Unreadable is something the scan could not read: a directory that could not
// be listed, an entry that could not be stat'ed, or a file that could not be
// hashed.
type Unreadable struct {
	// Path is relative to the source root, slash-separated.
	Path string
	// Code is the error code: an errno name (EACCES, EIO, ESTALE…), or ERR.
	Code string
	// IsDir is true when a directory could not be listed.
	IsDir bool
}

var errnoNames = map[syscall.Errno]string{
	syscall.EACCES:       "EACCES",
	syscall.EPERM:        "EPERM",
	syscall.EIO:          "EIO",
	syscall.ENOENT:       "ENOENT",
	syscall.ENOTDIR:      "ENOTDIR",
	syscall.ESTALE:       "ESTALE",
	syscall.ETIMEDOUT:    "ETIMEDOUT",
	syscall.ELOOP:        "ELOOP",
	syscall.EMFILE:       "EMFILE",
	syscall.ENFILE:       "ENFILE",
	syscall.ENAMETOOLONG: "ENAMETOOLONG",
	syscall.EISDIR:       "EISDIR",
	syscall.EBUSY:        "EBUSY",
	syscall.EINTR:        "EINTR",
	syscall.ENOMEM:       "ENOMEM",
}

// ErrCode returns a short, path-free code for an error: the errno name when the
// error wraps one, "ERR" otherwise.
func ErrCode(err error) string {
	var errno syscall.Errno
	if errors.As(err, &errno) {
		if name, ok := errnoNames[errno]; ok {
			return name
		}
		return fmt.Sprintf("errno%d", int(errno))
	}
	return "ERR"
}

// FilterDeleted drops from deleted the paths that are at or under an
// unreadable path: they were not seen because they could not be read, not
// because they are gone. It returns the remaining deletions and how many paths
// were shielded.
func FilterDeleted(deleted []string, unreadable []Unreadable) (kept []string, shielded int) {
	if len(unreadable) == 0 {
		return deleted, 0
	}
	set := make(map[string]struct{}, len(unreadable))
	for _, u := range unreadable {
		set[u.Path] = struct{}{}
	}
	for _, p := range deleted {
		if underAny(p, set) {
			shielded++
			continue
		}
		kept = append(kept, p)
	}
	return kept, shielded
}

// CountShielded returns how many of the given paths are at or under an
// unreadable path.
func CountShielded(paths []string, unreadable []Unreadable) int {
	if len(unreadable) == 0 {
		return 0
	}
	set := make(map[string]struct{}, len(unreadable))
	for _, u := range unreadable {
		set[u.Path] = struct{}{}
	}
	n := 0
	for _, p := range paths {
		if underAny(p, set) {
			n++
		}
	}
	return n
}

func underAny(p string, set map[string]struct{}) bool {
	for {
		if _, ok := set[p]; ok {
			return true
		}
		i := strings.LastIndexByte(p, '/')
		if i < 0 {
			return false
		}
		p = p[:i]
	}
}

// SummarizeCodes renders counts per error code, e.g. "EACCES 3, EIO 1",
// without any path.
func SummarizeCodes(items []Unreadable) string {
	counts := map[string]int{}
	for _, u := range items {
		counts[u.Code]++
	}
	codes := make([]string, 0, len(counts))
	for c := range counts {
		codes = append(codes, c)
	}
	sort.Strings(codes)
	parts := make([]string, 0, len(codes))
	for _, c := range codes {
		parts = append(parts, fmt.Sprintf("%s %d", c, counts[c]))
	}
	return strings.Join(parts, ", ")
}
