package fixtures

import (
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/zeebo/blake3"
)

// Generate writes the fixture tree under root (which must be empty or not
// exist) and returns its manifest. The output is a pure function of seed (and
// of the Go toolchain's image/compress encoders, which only affects file
// hashes and sizes, never labels).
func Generate(root string, seed uint64) (*Manifest, error) {
	return GenerateWith(root, Options{Seed: seed})
}

// GenerateWith is Generate with a corpus profile and the optional broken
// files: see Options. The zero Options give exactly what Generate gives.
func GenerateWith(root string, opts Options) (*Manifest, error) {
	sc, err := opts.Profile.scale()
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	if len(entries) != 0 {
		return nil, fmt.Errorf("fixtures: %s is not empty", root)
	}
	b := &builder{
		root:     root,
		seed:     opts.Seed,
		keep:     true,
		files:    map[string]*FileLabel{},
		dirs:     map[string]*DirLabel{},
		projects: map[string]*ProjectLabel{}, depDirs: map[string]string{},
		sources: map[string][]byte{},
	}
	if sc != nil {
		b.profile = string(opts.Profile)
	}
	b.windows = append(b.windows, window{prefix: "", start: day(2018, 1, 1), span: 7 * 365 * 24 * time.Hour})
	b.dir("", DirLabel{Kind: KindMixed})
	b.buildAll()
	if sc != nil {
		b.keep = false // the bulk areas hold what they need to copy themselves
		b.buildBulk(*sc)
	}
	if opts.Broken || sc != nil {
		b.buildBroken()
	}
	if b.err != nil {
		return nil, b.err
	}
	return b.finalize()
}

type window struct {
	prefix string
	start  time.Time
	span   time.Duration
}

type builder struct {
	root     string
	seed     uint64
	files    map[string]*FileLabel
	dirs     map[string]*DirLabel
	projects map[string]*ProjectLabel
	// depDirs are the dependency directories (path -> name): see dependencyDir.
	depDirs map[string]string
	windows []window
	// sources caches the bytes of files that are later copied (copyFile). It is
	// switched off for the bulk areas, which would otherwise hold the whole corpus.
	sources map[string][]byte
	keep    bool
	err     error
	// profile is the name of the corpus profile, "" for the historical tree.
	profile string
	// corsePhoto is shared between the photo library and the downloads.
	corsePhoto *photo
}

func day(y int, m time.Month, d int) time.Time {
	return time.Date(y, m, d, 12, 0, 0, 0, time.UTC)
}

// rng returns a PRNG derived from the seed and key, so that adding a file
// never shifts the content of the others.
func (b *builder) rng(key string) *rand.Rand {
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))
	return rand.New(rand.NewPCG(b.seed, h.Sum64()))
}

func (b *builder) fail(err error) {
	if b.err == nil && err != nil {
		b.err = err
	}
}

// setWindow makes files below prefix get modification times in
// [start, start+days).
func (b *builder) setWindow(prefix string, start time.Time, days int) {
	b.windows = append(b.windows, window{prefix: prefix, start: start, span: time.Duration(days) * 24 * time.Hour})
}

func (b *builder) mtimeFor(rel string) time.Time {
	best := b.windows[0]
	for _, w := range b.windows {
		if w.prefix != "" && (rel == w.prefix || strings.HasPrefix(rel, w.prefix+"/")) && len(w.prefix) >= len(best.prefix) {
			best = w
		}
	}
	secs := b.rng("mtime:" + rel).Int64N(int64(best.span / time.Second))
	return best.start.Add(time.Duration(secs) * time.Second)
}

// dir registers the label of a directory (creating it on disk).
func (b *builder) dir(rel string, l DirLabel) *DirLabel {
	l.Path = rel
	if err := os.MkdirAll(filepath.Join(b.root, filepath.FromSlash(rel)), 0o755); err != nil {
		b.fail(err)
	}
	d := l
	b.dirs[rel] = &d
	return &d
}

func (b *builder) block(rel, theme string, aliases ...string) *DirLabel {
	return b.dir(rel, DirLabel{Kind: KindThematicBlock, Theme: theme, ThemeAliases: aliases})
}

func (b *builder) mixed(rel string) *DirLabel {
	return b.dir(rel, DirLabel{Kind: KindMixed})
}

// put writes a file and records its label. at overrides the derived mtime
// when non-zero.
func (b *builder) put(rel string, data []byte, at ...time.Time) *FileLabel {
	abs := filepath.Join(b.root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		b.fail(err)
	}
	if err := os.WriteFile(abs, data, 0o644); err != nil {
		b.fail(err)
	}
	var mt time.Time
	if len(at) > 0 {
		mt = at[0]
	} else {
		mt = b.mtimeFor(rel)
	}
	if err := os.Chtimes(abs, mt, mt); err != nil {
		b.fail(err)
	}
	sum := blake3.Sum256(data)
	head := data
	if len(head) > 512 {
		head = head[:512]
	}
	l := &FileLabel{
		Path:        rel,
		Size:        int64(len(data)),
		Mtime:       mt.Unix(),
		Blake3:      fmt.Sprintf("%x", sum[:]),
		MimeSniffed: http.DetectContentType(head),
	}
	if _, dup := b.files[rel]; dup {
		b.fail(fmt.Errorf("fixtures: duplicate path %s", rel))
	}
	b.files[rel] = l
	if b.keep {
		b.sources[rel] = data
	}
	return l
}

func (b *builder) text(rel, content string, at ...time.Time) *FileLabel {
	return b.put(rel, []byte(content), at...)
}

// copyFile duplicates an already generated file byte for byte, optionally with
// a different mtime (a downloaded copy is newer than the original).
func (b *builder) copyFile(src, dst string, at ...time.Time) *FileLabel {
	data, ok := b.sources[src]
	if !ok {
		b.fail(fmt.Errorf("fixtures: copy source %s not generated yet", src))
		return &FileLabel{}
	}
	l := b.put(dst, data, at...)
	if s := b.files[src]; s != nil {
		l.ImageID, l.Variant = s.ImageID, "exact copy"
		l.PDF = s.PDF
		l.MisleadingExtension, l.TrueType = s.MisleadingExtension, s.TrueType
	}
	return l
}

// misleading marks a file whose extension lies about its format.
func misleading(l *FileLabel, trueType string) *FileLabel {
	l.MisleadingExtension = true
	l.TrueType = trueType
	return l
}

func (b *builder) finalize() (*Manifest, error) {
	// Propagate exclusion and resolve project nesting.
	for p, d := range b.dirs {
		if d.Excluded {
			continue
		}
		for anc := parent(p); ; anc = parent(anc) {
			if a, ok := b.dirs[anc]; ok && a.Excluded {
				d.Excluded = true
				break
			}
			if anc == "" {
				break
			}
		}
	}
	for p, f := range b.files {
		for anc := parent(p); ; anc = parent(anc) {
			if a, ok := b.dirs[anc]; ok && a.Excluded {
				f.Excluded = true
				break
			}
			if anc == "" {
				break
			}
		}
	}

	roots := make([]string, 0, len(b.projects))
	for r := range b.projects {
		roots = append(roots, r)
	}
	sort.Strings(roots)
	top := map[string]string{} // project root -> topmost enclosing project root
	for _, r := range roots {
		t := r
		for anc := parent(r); ; anc = parent(anc) {
			if _, ok := b.projects[anc]; ok {
				t = anc // keep climbing: the topmost wins
			}
			if anc == "" {
				break
			}
		}
		top[r] = t
	}
	for _, r := range roots {
		d := b.dirs[r]
		if d == nil {
			return nil, fmt.Errorf("fixtures: project root %s has no directory label", r)
		}
		if top[r] == r {
			d.Kind = KindProject
			d.Project = b.projects[r]
			continue
		}
		d.Kind = ""
		d.Theme, d.ThemeAliases = "", nil
		d.Subproject = b.projects[r]
		d.InsideProject = top[r]
		tp := b.projects[top[r]]
		tp.Subprojects = append(tp.Subprojects, r)
	}
	// Every directory below a top project is "inside" it; every other
	// directory must have been labelled explicitly.
	allDirs := map[string]bool{}
	for p := range b.dirs {
		allDirs[p] = true
	}
	for p := range b.files {
		for d := parent(p); ; d = parent(d) {
			allDirs[d] = true
			if d == "" {
				break
			}
		}
	}
	for p := range allDirs {
		if p == "" {
			continue
		}
		var enclosing string
		for anc := parent(p); ; anc = parent(anc) {
			if t, ok := top[anc]; ok && t == anc {
				enclosing = anc
			}
			if anc == "" {
				break
			}
		}
		d := b.dirs[p]
		switch {
		case d == nil && (enclosing != "" || b.excludedAncestor(p)):
			b.dirs[p] = &DirLabel{Path: p, InsideProject: enclosing, Excluded: b.excludedAncestor(p)}
		case d == nil:
			return nil, fmt.Errorf("fixtures: directory %s has no label", p)
		case enclosing != "" && d.InsideProject == "":
			d.InsideProject = enclosing
			d.Kind, d.Theme, d.ThemeAliases = "", "", nil
		}
	}

	// Dependency directories: the directory and everything below it.
	for p, d := range b.dirs {
		for a := p; ; a = parent(a) {
			if name, ok := b.depDirs[a]; ok {
				d.DependencyDir = name
				break
			}
			if a == "" {
				break
			}
		}
	}

	// Statistics.
	for p, f := range b.files {
		if f.Excluded {
			continue
		}
		b.dirs[parent(p)].DirectFileCount++
		for d := parent(p); ; d = parent(d) {
			dl := b.dirs[d]
			dl.FileCount++
			dl.TotalSize += f.Size
			if d == "" {
				break
			}
		}
	}

	m := &Manifest{Version: ManifestVersion, Seed: b.seed, Profile: b.profile}
	for _, d := range b.dirs {
		m.Dirs = append(m.Dirs, d)
	}
	sort.Slice(m.Dirs, func(i, j int) bool { return m.Dirs[i].Path < m.Dirs[j].Path })
	for _, f := range b.files {
		m.Files = append(m.Files, f)
	}
	sort.Slice(m.Files, func(i, j int) bool { return m.Files[i].Path < m.Files[j].Path })

	// Exact duplicates: same content, among non-excluded files.
	byHash := map[string][]string{}
	for _, f := range m.Files {
		if !f.Excluded {
			byHash[f.Blake3] = append(byHash[f.Blake3], f.Path)
		}
	}
	var exact [][]string
	for _, members := range byHash {
		if len(members) > 1 {
			exact = append(exact, members)
		}
	}
	sort.Slice(exact, func(i, j int) bool { return exact[i][0] < exact[j][0] })
	for i, members := range exact {
		g := &Group{ID: fmt.Sprintf("exact-%03d", i+1), Kind: GroupExact, Members: members}
		m.Groups = append(m.Groups, g)
		for _, p := range members {
			b.files[p].ExactGroup = g.ID
		}
	}
	// Near duplicates: same picture, at least two distinct files.
	byImage := map[string][]string{}
	for _, f := range m.Files {
		if f.ImageID != "" && !f.Excluded {
			byImage[f.ImageID] = append(byImage[f.ImageID], f.Path)
		}
	}
	var near []string
	for id, members := range byImage {
		if len(members) > 1 {
			near = append(near, id)
		}
	}
	sort.Strings(near)
	for i, id := range near {
		g := &Group{ID: fmt.Sprintf("near-%03d", i+1), Kind: GroupNear, Members: byImage[id]}
		m.Groups = append(m.Groups, g)
		for _, p := range g.Members {
			b.files[p].NearGroup = g.ID
		}
	}
	return m, nil
}

func (b *builder) excludedAncestor(p string) bool {
	for anc := parent(p); ; anc = parent(anc) {
		if a, ok := b.dirs[anc]; ok && a.Excluded {
			return true
		}
		if anc == "" {
			return false
		}
	}
}

// parent returns the parent directory of a slash path ("" for top level).
func parent(p string) string {
	d := path.Dir(p)
	if d == "." {
		return ""
	}
	return d
}
