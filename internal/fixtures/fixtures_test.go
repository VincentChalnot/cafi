package fixtures

import (
	"bytes"
	"encoding/json"
	"fmt"
	"image"
	"image/jpeg"
	"image/png"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/scanner"
)

func generate(t *testing.T, seed uint64) (string, *Manifest) {
	t.Helper()
	root := filepath.Join(t.TempDir(), "home")
	m, err := Generate(root, seed)
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	return root, m
}

// The manifest must describe exactly what is on disk: same files, same
// content hash, size, mtime, sniffed MIME type, and every directory labelled.
func TestManifestMatchesDisk(t *testing.T) {
	root, m := generate(t, 42)

	onDiskFiles := map[string]bool{}
	onDiskDirs := map[string]bool{"": true}
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, p)
		rel = filepath.ToSlash(rel)
		if rel == "." {
			return nil
		}
		if d.IsDir() {
			onDiskDirs[rel] = true
		} else {
			onDiskFiles[rel] = true
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	for _, f := range m.Files {
		if !onDiskFiles[f.Path] {
			t.Errorf("manifest file %s not on disk", f.Path)
			continue
		}
		delete(onDiskFiles, f.Path)
		abs := filepath.Join(root, filepath.FromSlash(f.Path))
		info, err := os.Stat(abs)
		if err != nil {
			t.Fatal(err)
		}
		if info.Size() != f.Size || info.ModTime().Unix() != f.Mtime {
			t.Errorf("%s: disk size/mtime %d/%d, manifest %d/%d", f.Path, info.Size(), info.ModTime().Unix(), f.Size, f.Mtime)
		}
		hash, err := scanner.ComputeBLAKE3(abs)
		if err != nil {
			t.Fatal(err)
		}
		if hash != f.Blake3 {
			t.Errorf("%s: blake3 %s, manifest %s", f.Path, hash, f.Blake3)
		}
		mime, err := scanner.DetectMIME(abs)
		if err != nil {
			t.Fatal(err)
		}
		if mime != f.MimeSniffed {
			t.Errorf("%s: sniffed %q, manifest %q", f.Path, mime, f.MimeSniffed)
		}
	}
	for p := range onDiskFiles {
		t.Errorf("file %s on disk but not in manifest", p)
	}
	for _, d := range m.Dirs {
		if !onDiskDirs[d.Path] {
			t.Errorf("manifest dir %q not on disk", d.Path)
		}
		delete(onDiskDirs, d.Path)
	}
	for p := range onDiskDirs {
		t.Errorf("dir %q on disk but not in manifest", p)
	}
	if !sort.SliceIsSorted(m.Files, func(i, j int) bool { return m.Files[i].Path < m.Files[j].Path }) {
		t.Error("manifest files are not sorted")
	}
}

func TestDeterministic(t *testing.T) {
	_, a := generate(t, 7)
	_, b := generate(t, 7)
	_, c := generate(t, 8)
	ja, _ := json.Marshal(a)
	jb, _ := json.Marshal(b)
	jc, _ := json.Marshal(c)
	if !bytes.Equal(ja, jb) {
		t.Fatal("same seed produced different manifests")
	}
	if bytes.Equal(ja, jc) {
		t.Fatal("different seeds produced the same manifest")
	}
	// A different seed changes content, never the labelled structure.
	if len(a.Files) != len(c.Files) || len(a.Dirs) != len(c.Dirs) {
		t.Fatalf("structure depends on the seed: %d/%d files, %d/%d dirs", len(a.Files), len(c.Files), len(a.Dirs), len(c.Dirs))
	}
}

func TestManifestRoundTrip(t *testing.T) {
	_, m := generate(t, 42)
	p := filepath.Join(t.TempDir(), "m.json")
	if err := m.Write(p); err != nil {
		t.Fatal(err)
	}
	back, err := LoadManifest(p)
	if err != nil {
		t.Fatal(err)
	}
	ja, _ := json.Marshal(m)
	jb, _ := json.Marshal(back)
	if !bytes.Equal(ja, jb) {
		t.Fatal("manifest changed through Write/Load")
	}
	if m.Dir("") == nil || m.Dir("Projets/api-factures") == nil || m.File("Notes/todo.txt") == nil {
		t.Fatal("lookup helpers failed")
	}
}

// Project roots: markers present on disk, nesting resolved (topmost wins),
// no thematic block contains a project marker at its own level.
func TestProjects(t *testing.T) {
	root, m := generate(t, 42)
	types := map[string]bool{}
	categories := map[string]bool{}
	for _, d := range m.Dirs {
		pl := d.Project
		if pl == nil {
			pl = d.Subproject
		}
		if pl == nil {
			continue
		}
		types[pl.Type] = true
		categories[pl.Category] = true
		for _, mk := range pl.Markers {
			if _, err := os.Stat(filepath.Join(root, filepath.FromSlash(d.Path), filepath.FromSlash(mk))); err != nil {
				t.Errorf("project %s: marker %s missing: %v", d.Path, mk, err)
			}
		}
		if d.Project != nil && d.Kind != KindProject {
			t.Errorf("%s: top project without kind=project", d.Path)
		}
		if d.Subproject != nil {
			if d.Kind != "" || d.InsideProject == "" {
				t.Errorf("%s: nested project must have no kind and an inside_project", d.Path)
			}
			top := m.Dir(d.InsideProject)
			if top == nil || top.Project == nil || !contains(top.Project.Subprojects, d.Path) {
				t.Errorf("%s: not listed in the subprojects of %s", d.Path, d.InsideProject)
			}
		}
	}
	for _, want := range []string{"go", "node", "rust", "python", "php", "java", "dotnet", "ruby", "hugo", "git", "unity", "godot",
		"premiere", "davinci", "kdenlive", "blender", "lightroom", "ableton", "reaper", "flstudio", "latex", "obsidian"} {
		if !types[want] {
			t.Errorf("no project of type %s", want)
		}
	}
	if !categories[CategoryCode] || !categories[CategoryCreative] || !categories[CategoryOther] {
		t.Errorf("categories covered: %v", categories)
	}

	mono := m.Dir("Projets/monorepo-entreprise")
	if mono == nil || mono.Project == nil || len(mono.Project.Subprojects) != 3 {
		t.Fatalf("monorepo should note 3 subprojects: %+v", mono)
	}
	site := m.Dir("Projets/site-vitrine")
	if site == nil || len(site.Project.Subprojects) != 2 {
		t.Fatalf("site-vitrine should note 2 subprojects: %+v", site)
	}
	// Weak and absent markers.
	if p := m.Dir("Projets/scripts-utilitaires").Project; p.Confidence != ConfidenceLow || !p.MarkerDetectable {
		t.Errorf("Makefile-only project: %+v", p)
	}
	if p := m.Dir("Projets/prototype-sans-marqueur").Project; p.Confidence != ConfidenceNone || p.MarkerDetectable || len(p.Markers) != 0 {
		t.Errorf("marker-less project: %+v", p)
	}
	// A lone .tex is not a project; nor is any thematic folder.
	if d := m.Dir("Documents/Lettre de motivation"); d.Kind != KindThematicBlock || d.Project != nil {
		t.Errorf("lone .tex folder: %+v", d)
	}
	for _, d := range m.Dirs {
		if d.Kind == KindThematicBlock && d.Project != nil {
			t.Errorf("%s: thematic block carries a project", d.Path)
		}
		if d.Kind != "" && d.InsideProject != "" {
			t.Errorf("%s: has a kind and sits inside a project", d.Path)
		}
	}
}

func contains(ss []string, s string) bool {
	for _, x := range ss {
		if x == s {
			return true
		}
	}
	return false
}

func TestKindsAndGenericNames(t *testing.T) {
	_, m := generate(t, 42)
	kinds := map[string]int{}
	generic := 0
	for _, d := range m.Dirs {
		if d.Kind != "" {
			kinds[d.Kind]++
			if d.Kind == KindThematicBlock && d.Theme == "" {
				t.Errorf("%s: thematic block without theme", d.Path)
			}
			if d.Kind == KindMixed && d.Theme != "" {
				t.Errorf("%s: mixed with a theme", d.Path)
			}
		}
		if d.GenericName {
			generic++
		}
	}
	for _, k := range []string{KindProject, KindThematicBlock, KindMixed} {
		if kinds[k] == 0 {
			t.Errorf("no directory of kind %s", k)
		}
	}
	if generic < 5 {
		t.Errorf("only %d generic-named directories", generic)
	}
	// Generic names with a coherent content.
	if d := m.Dir("Documents/Nouveau dossier"); d.Kind != KindThematicBlock || d.Theme != "Logement" || !d.GenericName {
		t.Errorf("Nouveau dossier: %+v", d)
	}
	if d := m.Dir("Téléchargements"); d.Kind != KindMixed || !d.GenericName {
		t.Errorf("Téléchargements: %+v", d)
	}
	if d := m.Dir("Photos"); !d.Protected {
		t.Error("Photos must be protected")
	}
	// Directory statistics add up.
	for _, d := range m.Dirs {
		n := 0
		var size int64
		for _, f := range m.Files {
			if !f.Excluded && (d.Path == "" || strings.HasPrefix(f.Path, d.Path+"/")) {
				n++
				size += f.Size
			}
		}
		if d.Excluded {
			n, size = 0, 0
		}
		if d.FileCount != n || d.TotalSize != size {
			t.Errorf("%q: stats %d/%d, recomputed %d/%d", d.Path, d.FileCount, d.TotalSize, n, size)
		}
	}
	for _, p := range []string{"@eaDir", "#recycle", "Projets/site-vitrine/node_modules", "Projets/site-vitrine/.git/refs", "Projets/moteur-rust/target"} {
		if d := m.Dir(p); d == nil || !d.Excluded {
			t.Errorf("%s should be excluded", p)
		}
	}
	// Git internals: only HEAD stays indexed.
	if f := m.File("Projets/site-vitrine/.git/HEAD"); f == nil || f.Excluded {
		t.Errorf(".git/HEAD must be indexed: %+v", f)
	}
	if f := m.File("Projets/site-vitrine/.git/config"); f == nil || !f.Excluded {
		t.Errorf(".git/config must be excluded: %+v", f)
	}
	if d := m.Dir("Projets/monorepo-entreprise/.git"); d == nil || d.Excluded || d.FileCount != 1 {
		t.Errorf(".git directory: %+v", d)
	}
	if f := m.File("Projets/site-vitrine/node_modules/left-pad/index.js"); f == nil || !f.Excluded {
		t.Errorf("node_modules files must be excluded: %+v", f)
	}
}

func TestDuplicates(t *testing.T) {
	root, m := generate(t, 42)
	// Exact groups are exactly the sets of equal content.
	byHash := map[string][]string{}
	for _, f := range m.Files {
		if !f.Excluded {
			byHash[f.Blake3] = append(byHash[f.Blake3], f.Path)
		}
	}
	exact := 0
	for _, g := range m.Groups {
		if g.Kind != GroupExact {
			continue
		}
		exact++
		h := m.File(g.Members[0]).Blake3
		if len(byHash[h]) != len(g.Members) {
			t.Errorf("%s: members %v, equal content %v", g.ID, g.Members, byHash[h])
		}
	}
	if exact < 4 {
		t.Errorf("only %d exact groups", exact)
	}
	if f := m.File("Téléchargements/IMG_2041.jpg"); f.ExactGroup == "" || f.NearGroup == "" {
		t.Errorf("download copy of IMG_2041 should be in an exact and a near group: %+v", f)
	}

	// Near duplicates: the near group of a picture holds every variant of it
	// and nothing else; variants are perceptually close, others are far.
	type pic struct {
		path string
		hash uint64
	}
	var pics []pic
	for _, f := range m.Files {
		if f.ImageID == "" || f.Excluded || f.MisleadingExtension {
			continue
		}
		img := decodeImage(t, filepath.Join(root, filepath.FromSlash(f.Path)))
		pics = append(pics, pic{f.Path, phash(img)})
	}
	if len(pics) < 25 {
		t.Fatalf("only %d pictures", len(pics))
	}
	variants := map[string]bool{}
	var maxSame, minDiff = 0, 64
	for i := range pics {
		fi := m.File(pics[i].path)
		variants[fi.Variant] = true
		for j := i + 1; j < len(pics); j++ {
			fj := m.File(pics[j].path)
			d := hamming(pics[i].hash, pics[j].hash)
			if fi.ImageID == fj.ImageID {
				if fi.NearGroup == "" || fi.NearGroup != fj.NearGroup {
					t.Errorf("%s and %s are the same picture but not in one near group", fi.Path, fj.Path)
				}
				maxSame = max(maxSame, d)
			} else {
				if fi.NearGroup != "" && fi.NearGroup == fj.NearGroup {
					t.Errorf("%s and %s are different pictures in one near group", fi.Path, fj.Path)
				}
				minDiff = min(minDiff, d)
			}
		}
	}
	t.Logf("pHash Hamming distance: variants of one picture <= %d, different pictures >= %d", maxSame, minDiff)
	if maxSame > 6 {
		t.Errorf("variants of one picture are up to %d bits apart", maxSame)
	}
	if minDiff < 14 {
		t.Errorf("different pictures are only %d bits apart", minDiff)
	}
	for _, v := range []string{VariantOriginal, VariantSmall, VariantRecompressed, VariantBright, VariantPNG, VariantMessaging, "exact copy"} {
		if !variants[v] {
			t.Errorf("no picture variant %q", v)
		}
	}
}

func TestPDFsAndMisleadingExtensions(t *testing.T) {
	root, m := generate(t, 42)
	text, scan := 0, 0
	for _, f := range m.Files {
		if f.PDF == nil {
			continue
		}
		data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(f.Path)))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.HasPrefix(data, []byte("%PDF-")) || !bytes.HasSuffix(data, []byte("%%EOF\n")) {
			t.Errorf("%s: not a PDF", f.Path)
		}
		if f.MimeSniffed != "application/pdf" {
			t.Errorf("%s: sniffed %q", f.Path, f.MimeSniffed)
		}
		hasText := bytes.Contains(data, []byte(" Tf\n"))
		if hasText != f.PDF.TextLayer {
			t.Errorf("%s: text layer on disk %v, manifest %v", f.Path, hasText, f.PDF.TextLayer)
		}
		if len(f.PDF.ExpectedWords) < 3 {
			t.Errorf("%s: only %d expected words", f.Path, len(f.PDF.ExpectedWords))
		}
		if f.PDF.TextLayer {
			text++
		} else {
			scan++
		}
	}
	if text < 10 || scan < 5 {
		t.Errorf("PDFs with text layer: %d, scans: %d", text, scan)
	}
	// The xref table points at real objects.
	data, _ := os.ReadFile(filepath.Join(root, "Documents/Cours de maths L2/algebre-lineaire.pdf"))
	checkXref(t, data)

	mis := 0
	for _, f := range m.Files {
		if !f.MisleadingExtension {
			continue
		}
		mis++
		ext := strings.ToLower(filepath.Ext(f.Path))
		wantMime := map[string]string{
			"png": "image/png", "text": "text/plain; charset=utf-8", "pdf": "application/pdf", "gzip": "application/x-gzip",
		}[f.TrueType]
		if wantMime == "" || f.MimeSniffed != wantMime {
			t.Errorf("%s: true type %q but sniffed %q", f.Path, f.TrueType, f.MimeSniffed)
		}
		announced := map[string]string{".pdf": "pdf", ".jpg": "jpeg", ".txt": "text", ".docx": "docx", ".zip": "zip"}[ext]
		if announced == f.TrueType {
			t.Errorf("%s: extension is not misleading", f.Path)
		}
	}
	if mis < 5 {
		t.Errorf("only %d misleading extensions", mis)
	}
}

// checkXref verifies that every xref entry points at "<n> 0 obj".
func checkXref(t *testing.T, data []byte) {
	t.Helper()
	i := bytes.LastIndex(data, []byte("startxref\n"))
	var off int
	if _, err := fmt.Sscan(string(data[i+len("startxref\n"):]), &off); err != nil {
		t.Fatalf("startxref: %v", err)
	}
	section := string(data[off:])
	ls := strings.Split(section, "\n")
	var n int
	if _, err := fmt.Sscanf(ls[1], "0 %d", &n); err != nil {
		t.Fatalf("xref header %q: %v", ls[1], err)
	}
	for obj := 1; obj < n; obj++ {
		var o int
		if _, err := fmt.Sscanf(ls[2+obj], "%d 00000 n", &o); err != nil {
			t.Fatalf("xref entry %q: %v", ls[2+obj], err)
		}
		want := []byte(strconv.Itoa(obj) + " 0 obj")
		if !bytes.HasPrefix(data[o:], want) {
			t.Errorf("xref entry %d points at %q", obj, data[o:o+12])
		}
	}
}

func decodeImage(t *testing.T, p string) image.Image {
	t.Helper()
	data, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	var img image.Image
	if bytes.HasPrefix(data, []byte("\x89PNG")) {
		img, err = png.Decode(bytes.NewReader(data))
	} else {
		img, err = jpeg.Decode(bytes.NewReader(data))
	}
	if err != nil {
		t.Fatalf("decoding %s: %v", p, err)
	}
	return img
}

// phash is a 64-bit DCT perceptual hash (32x32 grayscale, 8x8 low
// frequencies), used here only to check that the oracle is meaningful.
func phash(img image.Image) uint64 {
	small := resize(img, 32, 32)
	var g [32][32]float64
	for y := range 32 {
		for x := range 32 {
			c := small.RGBAAt(x, y)
			g[y][x] = 0.299*float64(c.R) + 0.587*float64(c.G) + 0.114*float64(c.B)
		}
	}
	var coef [8][8]float64
	for u := range 8 {
		for v := range 8 {
			var s float64
			for y := range 32 {
				for x := range 32 {
					s += g[y][x] * math.Cos((2*float64(x)+1)*float64(u)*math.Pi/64) * math.Cos((2*float64(y)+1)*float64(v)*math.Pi/64)
				}
			}
			coef[v][u] = s
		}
	}
	var all []float64
	for v := range 8 {
		for u := range 8 {
			if u != 0 || v != 0 {
				all = append(all, coef[v][u])
			}
		}
	}
	sorted := append([]float64{}, all...)
	sort.Float64s(sorted)
	median := sorted[len(sorted)/2]
	var h uint64
	for v := range 8 {
		for u := range 8 {
			h <<= 1
			if coef[v][u] > median {
				h |= 1
			}
		}
	}
	return h
}

func hamming(a, b uint64) int {
	x, n := a^b, 0
	for ; x != 0; x &= x - 1 {
		n++
	}
	return n
}
