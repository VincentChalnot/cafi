package indexer

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

var (
	// errSourceOffline: the root of a local source is not there (an unmounted
	// disk): not the blob's fault, retried later without counting an attempt.
	errSourceOffline = errors.New("source root not available")
	// errEscapes: the path leaves the source root once symlinks are resolved.
	errEscapes = errors.New("path escapes the source root")
)

// resolveLocal returns the file of a blob on a local source, read-only, after
// checking that it still lies inside the source root once symlinks are
// resolved: a source holding a symlink to /etc must not let a processor read
// it (spec 04 §3).
func resolveLocal(root, folder, filename string) (string, os.FileInfo, error) {
	realRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return "", nil, fmt.Errorf("%w: %s", errSourceOffline, root)
		}
		return "", nil, err
	}
	p := filepath.Join(realRoot, filepath.FromSlash(folder), filename)
	real, err := filepath.EvalSymlinks(p)
	if err != nil {
		return "", nil, err
	}
	if real != realRoot && !strings.HasPrefix(real, realRoot+string(filepath.Separator)) {
		return "", nil, fmt.Errorf("%w: %s/%s", errEscapes, folder, filename)
	}
	info, err := os.Stat(real)
	if err != nil {
		return "", nil, err
	}
	if !info.Mode().IsRegular() {
		return "", nil, fmt.Errorf("%s/%s is not a regular file", folder, filename)
	}
	return real, info, nil
}
