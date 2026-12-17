package scanner

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"

	ignore "github.com/sabhiram/go-gitignore"
	"github.com/zeebo/blake3"
)

// FileStat holds the stat information for a file.
type FileStat struct {
	Path  string
	Mtime int64
	Size  int64
}

// CandidateType describes why a file is a candidate for syncing.
type CandidateType int

const (
	// CandidateNew indicates a file not in scan_state.
	CandidateNew CandidateType = iota
	// CandidateModified indicates a file whose mtime or size changed.
	CandidateModified
	// CandidatePendingRetry indicates a file computed but never ACKed.
	CandidatePendingRetry
)

// Candidate represents a file that needs to be sent to the server.
type Candidate struct {
	Type     CandidateType
	Path     string
	Mtime    int64
	Size     int64
	Blake3   string
	MimeType string
}

// ScanResult holds the results of a complete scan.
type ScanResult struct {
	TotalFiles int
	Candidates []Candidate
	Deleted    []string
}

// WalkResult is the outcome of a walk.
type WalkResult struct {
	// Files maps relative paths to their stat information.
	Files map[string]FileStat
	// Unreadable lists the directories (or entries) that could not be read.
	// Whatever was indexed under them is neither seen nor deleted: callers
	// must leave its state untouched (see FilterDeleted).
	Unreadable []Unreadable
}

// WalkDirectory performs Step 1: recursive stat pass.
//
// A root that cannot be read (missing, not a directory, dangling symlink,
// not listable) is an error: silently returning no files would make every
// indexed file look deleted. A root that is a symlink to a directory is
// followed. A sub-directory that cannot be listed, or an entry that cannot be
// stat'ed, does not fail the walk: it is reported in WalkResult.Unreadable
// with its error code, so the caller can shield what is indexed below it.
func WalkDirectory(sourceName, root string, gitIgnore *ignore.GitIgnore, verbose bool) (*WalkResult, error) {
	return Walk(context.Background(), sourceName, root, gitIgnore, verbose, nil)
}

// Walk is WalkDirectory with a scope and a context. With only (prefixes as
// returned by NormalizePrefixes) the walk lists nothing but those sub-trees:
// the rest of the source is not even stat'ed. The ignore rules keep their
// meaning: a prefix that is ignored, or below an ignored directory, yields no
// file. A prefix that does not exist yields no file either (the caller decides
// whether that is a deletion, see the empty-scope guard), and one that is not
// a directory is an error. Cancelling ctx stops the walk with ctx's error.
func Walk(ctx context.Context, sourceName, root string, gitIgnore *ignore.GitIgnore, verbose bool, only []string) (*WalkResult, error) {
	resolved, err := filepath.EvalSymlinks(root)
	if err != nil {
		return nil, fmt.Errorf("source root %s: %w", root, err)
	}
	root = resolved
	if info, err := os.Stat(root); err != nil {
		return nil, fmt.Errorf("source root %s: %w", root, err)
	} else if !info.IsDir() {
		return nil, fmt.Errorf("source root %s is not a directory", root)
	}
	// The root itself must be listable: an unlistable root fails the scan.
	if f, err := os.Open(root); err != nil {
		return nil, fmt.Errorf("source root %s: %w", root, err)
	} else {
		_, err := f.ReadDir(1)
		f.Close()
		if err != nil && err != io.EOF {
			return nil, fmt.Errorf("source root %s: %w", root, err)
		}
	}

	w := &walker{
		ctx: ctx, root: root, sourceName: sourceName, gitIgnore: gitIgnore, verbose: verbose,
		files: make(map[string]FileStat),
	}
	w.cond = sync.NewCond(&w.mu)
	if len(only) == 0 {
		w.stack = []string{""}
	} else {
		for _, p := range only {
			start, err := w.scopeStart(p)
			if err != nil {
				return nil, err
			}
			if start {
				w.stack = append(w.stack, p)
			}
		}
	}
	w.pending = len(w.stack)
	var wg sync.WaitGroup
	for i := 0; i < walkWorkers; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); w.work() }()
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sort.Slice(w.unreadable, func(i, j int) bool { return w.unreadable[i].Path < w.unreadable[j].Path })
	return &WalkResult{Files: w.files, Unreadable: w.unreadable}, nil
}

// walkWorkers is the number of directories listed concurrently. Listing and
// stat'ing are latency-bound on a network filesystem, where a sequential walk
// (filepath.Walk) manages a few hundred entries per second.
const walkWorkers = 16

// walker is the shared state of a parallel directory walk. Directories are
// kept on a stack and handed to the workers; pending counts the directories
// queued or being listed, so the walk is over when it reaches zero.
type walker struct {
	ctx        context.Context
	root       string
	sourceName string
	gitIgnore  *ignore.GitIgnore
	verbose    bool

	mu         sync.Mutex
	cond       *sync.Cond
	stack      []string // relative directory paths ("" is the root)
	pending    int
	files      map[string]FileStat
	unreadable []Unreadable
}

// scopeStart says whether the walk of a scope prefix starts: not when the
// prefix, or a directory above it, is ignored, nor when it does not exist
// (both mean "no file there"). Something that cannot be examined is recorded as
// unreadable, so what is indexed below it is left alone. A prefix that goes
// through a file or a symlink is an error: a full walk never follows
// symlinks, so the scope must not either.
func (w *walker) scopeStart(prefix string) (bool, error) {
	parts := strings.Split(prefix, "/")
	for i := range parts {
		sub := strings.Join(parts[:i+1], "/")
		if w.gitIgnore != nil && w.gitIgnore.MatchesPath(sub) {
			return false, nil
		}
		info, err := os.Lstat(filepath.Join(w.root, filepath.FromSlash(sub)))
		switch {
		case errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR):
			return false, nil
		case err != nil:
			w.unreadable = append(w.unreadable, Unreadable{Path: prefix, Code: ErrCode(err), IsDir: true})
			return false, nil
		case !info.IsDir():
			return false, fmt.Errorf("scope %q: %q is not a directory (symlinks are not followed)", prefix, sub)
		}
	}
	return true, nil
}

func (w *walker) work() {
	for {
		w.mu.Lock()
		for len(w.stack) == 0 && w.pending > 0 {
			w.cond.Wait()
		}
		if len(w.stack) == 0 { // pending == 0: nothing left anywhere
			w.mu.Unlock()
			w.cond.Broadcast()
			return
		}
		dir := w.stack[len(w.stack)-1]
		w.stack = w.stack[:len(w.stack)-1]
		w.mu.Unlock()

		w.visit(dir)

		w.mu.Lock()
		w.pending--
		done := w.pending == 0
		w.mu.Unlock()
		if done {
			w.cond.Broadcast()
		}
	}
}

// visit lists one directory: files are recorded, sub-directories queued.
// Ignored entries are skipped without being stat'ed; whatever cannot be listed
// or stat'ed is reported in unreadable (the same cases as the former
// filepath.Walk based implementation).
func (w *walker) visit(relDir string) {
	if w.ctx.Err() != nil {
		return
	}
	entries, err := os.ReadDir(filepath.Join(w.root, filepath.FromSlash(relDir)))
	var subdirs []string
	var files []FileStat
	var unreadable []Unreadable
	if err != nil {
		// An ignored directory is never queued, so this one is not ignored. As
		// with filepath.Walk, a directory that fails to list is not descended
		// into, even for the entries that were read before the error.
		unreadable = append(unreadable, Unreadable{Path: relDir, Code: ErrCode(err), IsDir: true})
		entries = nil
	}
	for _, e := range entries {
		rel := e.Name()
		if relDir != "" {
			rel = relDir + "/" + rel
		}
		if w.gitIgnore != nil && w.gitIgnore.MatchesPath(rel) {
			continue
		}
		if e.IsDir() {
			subdirs = append(subdirs, rel)
			continue
		}
		info, err := e.Info()
		if err != nil {
			unreadable = append(unreadable, Unreadable{Path: rel, Code: ErrCode(err)})
			continue
		}
		if w.verbose {
			fmt.Printf("%s:/%s\n", w.sourceName, rel)
		}
		if !info.Mode().IsRegular() {
			continue
		}
		files = append(files, FileStat{Path: rel, Mtime: info.ModTime().Unix(), Size: info.Size()})
	}

	w.mu.Lock()
	for _, f := range files {
		w.files[f.Path] = f
	}
	w.unreadable = append(w.unreadable, unreadable...)
	w.stack = append(w.stack, subdirs...)
	w.pending += len(subdirs)
	w.mu.Unlock()
	if len(subdirs) > 0 {
		w.cond.Broadcast()
	}
}

// DetectChanges performs Step 2: compare current files against scan_state.
func DetectChanges(currentFiles map[string]FileStat, stateEntries map[string]*StateEntry) (candidates []Candidate, deleted []string) {
	// Check current files against state
	for path, stat := range currentFiles {
		entry, exists := stateEntries[path]
		if !exists {
			// New file
			candidates = append(candidates, Candidate{
				Type:  CandidateNew,
				Path:  path,
				Mtime: stat.Mtime,
				Size:  stat.Size,
			})
			continue
		}
		// A file restored while a deletion was awaiting ACK is a fresh upsert,
		// even when the size and timestamp match the old file exactly.
		if entry.Blake3 == nil || entry.Mtime != stat.Mtime || entry.Size != stat.Size {
			// Modified file
			candidates = append(candidates, Candidate{
				Type:  CandidateModified,
				Path:  path,
				Mtime: stat.Mtime,
				Size:  stat.Size,
			})
			continue
		}
		// Same mtime and size
		if entry.SentAt != nil {
			// Already indexed, skip
			continue
		}
		// Pending retry: blake3 already computed but never ACKed
		candidates = append(candidates, Candidate{
			Type:   CandidatePendingRetry,
			Path:   path,
			Mtime:  stat.Mtime,
			Size:   stat.Size,
			Blake3: *entry.Blake3,
		})
	}

	// Check for deleted files
	for path := range stateEntries {
		if _, exists := currentFiles[path]; !exists {
			deleted = append(deleted, path)
		}
	}

	return candidates, deleted
}

// ComputeBLAKE3 performs Step 3: streaming BLAKE3 hash computation.
func ComputeBLAKE3(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("opening file %s: %w", path, err)
	}
	defer f.Close()

	hasher := blake3.New()
	if _, err := io.Copy(hasher, f); err != nil {
		return "", fmt.Errorf("hashing file %s: %w", path, err)
	}
	return fmt.Sprintf("%x", hasher.Sum(nil)), nil
}

// DetectMIME performs Step 4: detect MIME type from magic bytes.
func DetectMIME(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("opening file %s: %w", path, err)
	}
	defer f.Close()

	buf := make([]byte, 512)
	n, err := f.Read(buf)
	if err != nil && err != io.EOF {
		return "", fmt.Errorf("reading file %s: %w", path, err)
	}
	return http.DetectContentType(buf[:n]), nil
}

// ProcessCandidates performs Steps 3-4: compute BLAKE3 and detect MIME for
// candidates. root is the base directory to use for opening the files.
//
// It returns the candidates that were processed. A file that cannot be read
// (permissions, I/O error, vanished since the walk) is not an error of the
// scan: it is returned in failed, and its state must be left as it is, so
// that the next scan tries again and nothing is reported deleted.
func ProcessCandidates(root string, candidates []Candidate) (ok []Candidate, failed []Unreadable) {
	ok = candidates[:0:0]
	// One worker: results come back in input order.
	failed = ProcessCandidatesStream(context.Background(), root, candidates, 1, nil, func(c Candidate) { ok = append(ok, c) })
	return ok, failed
}
