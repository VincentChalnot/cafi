package fixtures

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"
)

// The huge profile: about a million files, to see what a browser, a search and the duplicate and
// triage screens do at the size of a real archive. It is not a labelled corpus. The bulk profiles
// (bulk.go) keep a manifest entry per file and per directory, which is the test oracle but does not
// fit in memory at this size, and real content (pictures, PDFs) would cost days and tens of GB.
// Instead the files are tiny (a few dozen bytes to a few KiB of text, some empty), the tree has the
// shapes that hurt (see hugeScale), and the manifest is a summary of what was written
// (HugeSummary). Content extraction, embedding and classification of a million blobs are out of
// scope: run it metadata only (docs/fixtures.md).
//
// The output is a pure function of (Seed, Scale): the planner is single-threaded and draws
// everything from seeded generators; the writers only differ in the order they finish.

// HugeOptions configure GenerateHuge.
type HugeOptions struct {
	Seed uint64
	// Scale multiplies every count: 1 is about a million files, 0.01 is for tests and a quick look.
	Scale float64
	// DryRun plans the tree and counts it without writing anything.
	DryRun bool
}

// HugeSummary describes a generated huge tree.
type HugeSummary struct {
	Version int     `json:"version"`
	Profile string  `json:"profile"`
	Seed    uint64  `json:"seed"`
	Scale   float64 `json:"scale"`
	Files   int64   `json:"files"`
	// EmptyFiles are zero-byte files (all the same content).
	EmptyFiles int64 `json:"empty_files"`
	Dirs       int64 `json:"dirs"`
	Bytes      int64 `json:"bytes"`
	// UniqueContents counts distinct contents, the empty one included.
	UniqueContents int64 `json:"unique_contents"`
	// DuplicateClusters are the contents that more than one file has; FilesInClusters the files that
	// have one of them.
	DuplicateClusters int64 `json:"duplicate_clusters"`
	FilesInClusters   int64 `json:"files_in_clusters"`
	LargestCluster    int64 `json:"largest_cluster"`
	MaxDepth          int   `json:"max_depth"`
	// LargestDirs are the directories with the most direct children (files and directories).
	LargestDirs []HugeDir `json:"largest_dirs"`
	// DirsOver10k is how many directories have more than 10,000 direct children.
	DirsOver10k int `json:"dirs_over_10k"`
	// NonASCIINames and LongNames count the files whose name is international or longer than 200 bytes.
	NonASCIINames int64            `json:"non_ascii_names"`
	LongNames     int64            `json:"long_names"`
	Areas         map[string]int64 `json:"files_by_area"`
}

// HugeDir is a directory and its direct children.
type HugeDir struct {
	Path     string `json:"path"`
	Children int    `json:"children"`
}

// Write saves the summary as JSON.
func (s *HugeSummary) Write(path string) error {
	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o644)
}

// hugeEntry is a file to write.
type hugeEntry struct {
	rel     string
	content uint32 // 0 is the empty content
	at      time.Time
}

type hugePlanner struct {
	seed  uint64
	scale float64
	root  string
	write bool
	out   chan hugeEntry

	dirs     map[string]int // directory -> direct children
	uses     []uint32       // uses[content] is how many files have it; uses[0] counts the empty ones
	nextID   uint32
	sum      HugeSummary
	area     string
	err      error
	maxDepth int
}

func (p *hugePlanner) rng(key string) *rand.Rand {
	var h uint64 = 14695981039346656037
	for _, c := range []byte(key) {
		h = (h ^ uint64(c)) * 1099511628211
	}
	return rand.New(rand.NewPCG(p.seed, h))
}

func (p *hugePlanner) n(base int) int { return max(1, int(float64(base)*p.scale+0.5)) }

// newContent returns a content that no file has yet.
func (p *hugePlanner) newContent() uint32 {
	p.nextID++
	p.uses = append(p.uses, 0)
	return p.nextID
}

// mkdir registers a directory and its ancestors, creating them on disk.
func (p *hugePlanner) mkdir(dir string) {
	if dir == "." || dir == "" {
		return
	}
	if _, ok := p.dirs[dir]; ok {
		return
	}
	parent := path.Dir(dir)
	p.mkdir(parent)
	if parent != "." {
		p.dirs[parent]++
	}
	p.dirs[dir] = 0
	if d := strings.Count(dir, "/") + 1; d > p.maxDepth {
		p.maxDepth = d
	}
	if p.write && p.err == nil {
		if err := os.Mkdir(filepath.Join(p.root, filepath.FromSlash(dir)), 0o755); err != nil && !os.IsExist(err) {
			p.err = err
		}
	}
}

// file plans a file in dir (relative, slash-separated).
func (p *hugePlanner) file(dir, name string, content uint32, at time.Time) {
	p.mkdir(dir)
	rel := path.Join(dir, name)
	p.dirs[dir]++
	p.uses[content]++
	p.sum.Files++
	p.sum.Areas[p.area]++
	if content == 0 {
		p.sum.EmptyFiles++
	}
	if len(name) > 200 {
		p.sum.LongNames++
	}
	for i := 0; i < len(name); i++ {
		if name[i] >= 0x80 {
			p.sum.NonASCIINames++
			break
		}
	}
	if p.write {
		p.out <- hugeEntry{rel: rel, content: content, at: at}
	}
}

func hash64(a, b uint64) uint64 {
	x := a ^ (b+0x9e3779b97f4a7c15)*0xbf58476d1ce4e5b9
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	return x ^ x>>31
}

// hugeContent is the bytes of a content: a pure function of (seed, id). Sizes are small and skewed: most files are a
// few hundred bytes, a few are a few KiB.
func hugeContent(seed uint64, id uint32) []byte {
	if id == 0 {
		return nil
	}
	h := hash64(seed, uint64(id))
	var size int
	switch r := h % 100; {
	case r < 70:
		size = 48 + int(h>>8%208)
	case r < 95:
		size = 256 + int(h>>8%1792)
	default:
		size = 2048 + int(h>>8%14336)
	}
	buf := make([]byte, 0, size+64)
	buf = fmt.Appendf(buf, "cafi huge fixture seed=%d content=%d\n", seed, id)
	x := h
	for len(buf) < size {
		x = hash64(x, 1)
		buf = fmt.Appendf(buf, "%016x ", x)
		if len(buf)%72 < 17 {
			buf = append(buf, '\n')
		}
	}
	return buf[:size]
}

var hugeScripts = []string{
	"日本語のファイル名", "ドキュメント", "写真とメモ", "Договор аренды", "Отчёт за год", "Фотографии", "Παραστατικά", "Φωτογραφίες διακοπών",
	"ملف مهم", "فواتير", "מסמכים", "תמונות", "文件夹", "照片备份", "한국어 문서", "ไฟล์งาน", "Dokümanlar şubat", "Zażółć gęślą jaźń",
}

var hugeExt = []string{".pdf", ".docx", ".xlsx", ".txt", ".jpg", ".png", ".md", ".odt", ".csv", ".json", ".zip", ".mp4", ".eml", ".html"}

// oddName makes some names international (about 2%) and a few very long (about 0.2%), whatever the base name.
func oddName(r *rand.Rand, base, ext string) string {
	switch k := r.IntN(1000); {
	case k < 20:
		return pick(r, hugeScripts) + " " + base + ext
	case k < 22:
		var sb strings.Builder
		for sb.Len() < 210 {
			sb.WriteString(pick(r, nouns) + "-" + pick(r, adjectives) + "_")
		}
		return sb.String() + base + ext
	}
	return base + ext
}

func (p *hugePlanner) when(r *rand.Rand, fromYear, years int) time.Time {
	return time.Date(fromYear+r.IntN(years), time.Month(1+r.IntN(12)), 1+r.IntN(28), r.IntN(24), r.IntN(60), r.IntN(60), 0, time.UTC)
}

// pool draws contents that earlier files of an area had, which is what makes exact duplicates.
type hugePool struct{ ids []uint32 }

// take returns a content: with probability dup an earlier one of the pool, else a new one.
func (p *hugePlanner) take(r *rand.Rand, pool *hugePool, dup float64) uint32 {
	if len(pool.ids) > 0 && r.Float64() < dup {
		return pool.ids[r.IntN(len(pool.ids))]
	}
	id := p.newContent()
	pool.ids = append(pool.ids, id)
	return id
}

func (p *hugePlanner) planPhotos() {
	p.area = "photos"
	r := p.rng("photos")
	var pool hugePool
	events := p.n(320)
	for year := 2004; year < 2024; year++ {
		for e := range events {
			kind := eventKinds[r.IntN(len(eventKinds))]
			folder := fmt.Sprintf("Photos/%d/%02d %s", year, 1+e%12, kind.folder(r, year))
			if e >= 12 {
				folder += fmt.Sprintf(" (%d)", e/12+1)
			}
			n := 30 + r.IntN(60)
			type pf struct {
				name string
				id   uint32
				at   time.Time
			}
			var files []pf
			start := p.when(r, year, 1)
			for i := range n {
				id := p.take(r, &pool, 0.2)
				name := oddName(r, fmt.Sprintf("IMG_%04d", 1000+i*3+r.IntN(3)), ".jpg")
				at := start.Add(time.Duration(i) * 41 * time.Second)
				files = append(files, pf{name, id, at})
				p.file(folder, name, id, at)
			}
			// One event in twelve is also backed up, copied whole to another place.
			if r.IntN(12) == 0 {
				for _, f := range files {
					p.file(fmt.Sprintf("Sauvegardes/Photos %d/%s", year, path.Base(folder)), f.name, f.id, f.at)
				}
			}
		}
	}
}

func (p *hugePlanner) planClients() {
	p.area = "clients"
	r := p.rng("clients")
	var pool, terms hugePool
	for range 40 {
		terms.ids = append(terms.ids, p.newContent()) // the general conditions every customer got
	}
	for i := range p.n(44000) {
		dir := fmt.Sprintf("Dossiers clients/%s %s %07d", strings.ToUpper(pick(r, nouns)), pick(r, firstNames), i)
		at := p.when(r, 2008, 15)
		p.file(dir, "Conditions générales.pdf", terms.ids[r.IntN(len(terms.ids))], at)
		p.file(dir, oddName(r, "Contrat", ".pdf"), p.take(r, &pool, 0.06), at.Add(time.Hour))
		for y := range r.IntN(3) + 1 {
			p.file(dir, oddName(r, fmt.Sprintf("Facture %d-%02d", at.Year()+y, 1+r.IntN(12)), ".pdf"), p.take(r, &pool, 0.06), at.AddDate(y, 0, 0))
		}
		if r.IntN(10) == 0 {
			p.file(dir, "Correspondance.eml", p.take(r, &pool, 0.1), at.AddDate(0, 2, 0))
		}
	}
}

// planDumps makes the flat folders: tens of thousands of direct children, many of them copies.
func (p *hugePlanner) planDumps() {
	p.area = "dumps"
	r := p.rng("dumps")
	dumps := []struct {
		dir  string
		n    int
		dup  float64
		name func(i int) (string, string)
	}{
		{"Téléphone/DCIM/Camera", 65000, 0.45, func(i int) (string, string) {
			return fmt.Sprintf("IMG_%s_%06d", time.Date(2012+i/9000, 1, 1, 0, 0, 0, 0, time.UTC).Format("20060102"), i), ".jpg"
		}},
		{"Téléchargements", 25000, 0.55, func(i int) (string, string) {
			return fmt.Sprintf("%s %s (%d)", capitalize(pick(r, words)), pick(r, nouns), i), pick(r, hugeExt)
		}},
		{"Scans", 40000, 0.2, func(i int) (string, string) { return fmt.Sprintf("scan%06d", i), ".pdf" }},
		{"Mail/export", 80000, 0.5, func(i int) (string, string) { return fmt.Sprintf("%08d", i), ".eml" }},
		{"Logs", 15000, 0.05, func(i int) (string, string) { return fmt.Sprintf("app-%05d", i), ".log" }},
	}
	for _, d := range dumps {
		var pool hugePool
		at := p.when(r, 2010, 10)
		for i := range p.n(d.n) {
			base, ext := d.name(i)
			id := p.take(r, &pool, d.dup)
			if r.IntN(40) == 0 {
				id = 0 // an empty placeholder
			}
			p.file(d.dir, oddName(r, base, ext), id, at.Add(time.Duration(i)*7*time.Minute))
		}
	}
}

func (p *hugePlanner) planPapers() {
	p.area = "papers"
	r := p.rng("papers")
	var pool hugePool
	for s := range p.n(120) {
		supplier := fmt.Sprintf("%s %s", capitalize(pick(r, nouns)), pick(r, []string{"SARL", "SA", "Assurances", "Énergie", "Télécom", "Mutuelle"}))
		for year := 2010; year < 2022; year++ {
			for month := 1; month <= 12; month++ {
				dir := fmt.Sprintf("Administratif/%03d %s/%d/%02d", s, supplier, year, month)
				at := time.Date(year, time.Month(month), 1+r.IntN(27), 9, 0, 0, 0, time.UTC)
				p.file(dir, fmt.Sprintf("facture-%d%02d.pdf", year, month), p.take(r, &pool, 0.04), at)
				p.file(dir, fmt.Sprintf("relevé-%d%02d.pdf", year, month), p.take(r, &pool, 0.04), at.Add(48*time.Hour))
			}
		}
	}
}

var hugeProjectFiles = []string{"main.go", "util.go", "index.ts", "app.py", "models.py", "README.md", "Makefile", "config.toml", "schema.sql", "handler.go", "test_main.py", "style.css", "index.html"}

func (p *hugePlanner) planProjects() {
	p.area = "projects"
	r := p.rng("projects")
	var pool hugePool
	license, gitignore := p.newContent(), p.newContent() // shared by every project: two very large clusters
	for i := range p.n(1500) {
		group := fmt.Sprintf("Projets/%s", capitalize(pick(r, nouns)))
		proj := fmt.Sprintf("%s/%s-%s-%d", group, pick(r, nouns), pick(r, adjectives), i)
		at := p.when(r, 2012, 12)
		p.file(proj, "LICENSE", license, at)
		p.file(proj, ".gitignore", gitignore, at)
		p.file(proj, "go.mod", p.take(r, &pool, 0.05), at)
		pkgs := []string{"src", "src/core", "src/util", "tests", "docs", "scripts", ".github/workflows", "internal/store", "internal/api"}
		for _, pkg := range pkgs[:3+r.IntN(len(pkgs)-2)] {
			for k := range 4 + r.IntN(10) {
				name := pick(r, hugeProjectFiles)
				if k > 0 {
					name = fmt.Sprintf("%s_%d%s", strings.TrimSuffix(name, path.Ext(name)), k, path.Ext(name))
				}
				id := p.take(r, &pool, 0.3)
				if r.IntN(25) == 0 {
					id = 0 // __init__.py, .keep
				}
				p.file(proj+"/"+pkg, name, id, at.Add(time.Duration(k)*time.Hour))
			}
		}
	}
}

var hugeGeneric = []string{"Documents", "Mes documents", "Nouveau dossier", "Bureau", "Données", "Ancien", "Divers", "Copie de Documents", "Archives", "Travail"}

func (p *hugePlanner) planChains() {
	p.area = "chains"
	r := p.rng("chains")
	var pool hugePool
	for c := range p.n(1500) {
		depth := 6 + r.IntN(27)
		dir := fmt.Sprintf("Sauvegardes/Ancien PC %d", c%40)
		at := p.when(r, 2006, 8)
		for d := range depth {
			dir += "/" + pick(r, hugeGeneric)
			if d%4 == 0 {
				dir += fmt.Sprintf(" %d", c)
			}
			for k := range 1 + r.IntN(3) {
				p.file(dir, oddName(r, fmt.Sprintf("%s %d", pick(r, words), k), pick(r, hugeExt)), p.take(r, &pool, 0.5), at.Add(time.Duration(d*k)*time.Hour))
			}
		}
	}
}

// planOdd adds a folder of names in several scripts.
func (p *hugePlanner) planOdd() {
	p.area = "odd"
	r := p.rng("odd")
	for i, s := range hugeScripts {
		for k := range 6 {
			p.file("Divers/Noms étranges/"+s, fmt.Sprintf("%s %d%s", s, k, hugeExt[(i+k)%len(hugeExt)]), p.newContent(), p.when(r, 2015, 8))
		}
	}
}

// GenerateHuge writes the huge tree under root (which must be empty or absent) and returns its summary.
func GenerateHuge(root string, opts HugeOptions) (*HugeSummary, error) {
	if opts.Scale <= 0 {
		return nil, fmt.Errorf("fixtures: the scale of the huge profile must be positive")
	}
	p := &hugePlanner{seed: opts.Seed, scale: opts.Scale, root: root, write: !opts.DryRun, dirs: map[string]int{}, uses: []uint32{0}}
	p.sum = HugeSummary{Version: 1, Profile: "huge", Seed: opts.Seed, Scale: opts.Scale, Areas: map[string]int64{}}
	var wg sync.WaitGroup
	var werr error
	var werrOnce sync.Once
	var bytes int64
	var bmu sync.Mutex
	if p.write {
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
		p.out = make(chan hugeEntry, 4096)
		for range 2 * runtime.GOMAXPROCS(0) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				var local int64
				for e := range p.out {
					data := hugeContent(opts.Seed, e.content)
					full := filepath.Join(root, filepath.FromSlash(e.rel))
					err := os.WriteFile(full, data, 0o644)
					if err == nil {
						err = os.Chtimes(full, e.at, e.at)
					}
					if err != nil {
						werrOnce.Do(func() { werr = err })
					}
					local += int64(len(data))
				}
				bmu.Lock()
				bytes += local
				bmu.Unlock()
			}()
		}
	}
	for _, plan := range []func(){p.planPhotos, p.planClients, p.planDumps, p.planPapers, p.planProjects, p.planChains, p.planOdd} {
		plan()
		if p.err != nil {
			break
		}
	}
	if p.write {
		close(p.out)
		wg.Wait()
	}
	if p.err != nil {
		return nil, p.err
	}
	if werr != nil {
		return nil, werr
	}
	s := &p.sum
	s.Dirs = int64(len(p.dirs))
	s.MaxDepth = p.maxDepth
	if p.write {
		s.Bytes = bytes
	} else {
		for id, n := range p.uses {
			if n > 0 {
				s.Bytes += int64(len(hugeContent(opts.Seed, uint32(id)))) * int64(n)
			}
		}
	}
	for _, n := range p.uses {
		if n == 0 {
			continue
		}
		s.UniqueContents++
		if n > 1 {
			s.DuplicateClusters++
			s.FilesInClusters += int64(n)
			s.LargestCluster = max(s.LargestCluster, int64(n))
		}
	}
	for d, n := range p.dirs {
		if n > 10000 {
			s.DirsOver10k++
		}
		s.LargestDirs = append(s.LargestDirs, HugeDir{d, n})
	}
	sort.Slice(s.LargestDirs, func(i, j int) bool {
		if s.LargestDirs[i].Children != s.LargestDirs[j].Children {
			return s.LargestDirs[i].Children > s.LargestDirs[j].Children
		}
		return s.LargestDirs[i].Path < s.LargestDirs[j].Path
	})
	if len(s.LargestDirs) > 10 {
		s.LargestDirs = s.LargestDirs[:10]
	}
	return s, nil
}
