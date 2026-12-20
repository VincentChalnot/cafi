package fixtures

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"image/jpeg"
	"image/png"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"

	"github.com/VincentChalnot/cafi/internal/phash"
)

func generateWith(t *testing.T, opts Options) (string, *Manifest) {
	t.Helper()
	root := filepath.Join(t.TempDir(), "home")
	m, err := GenerateWith(root, opts)
	if err != nil {
		t.Fatalf("GenerateWith(%+v): %v", opts, err)
	}
	return root, m
}

func manifestJSON(t *testing.T, m *Manifest) []byte {
	t.Helper()
	j, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

// The small profile is the historical tree, byte for byte: code and tests that
// were written against it keep their expectations, and the options only add.
func TestSmallProfileIsTheHistoricalTree(t *testing.T) {
	_, a := generate(t, 42)
	_, b := generateWith(t, Options{Seed: 42, Profile: ProfileSmall})
	_, c := generateWith(t, Options{Seed: 42})
	if !bytes.Equal(manifestJSON(t, a), manifestJSON(t, b)) || !bytes.Equal(manifestJSON(t, a), manifestJSON(t, c)) {
		t.Fatal("the small profile differs from Generate")
	}
	for _, f := range a.Files {
		if f.Broken != "" {
			t.Errorf("%s: a broken file in the historical tree", f.Path)
		}
	}
	if a.Profile != "" {
		t.Errorf("profile %q on the historical tree", a.Profile)
	}
	if _, err := GenerateWith(filepath.Join(t.TempDir(), "x"), Options{Seed: 1, Profile: "huge"}); err == nil {
		t.Error("an unknown profile was accepted")
	}
}

// Every kind of damage is there, labelled, and is damaged the way it says: a
// decoder or reader that would accept the file would make the fixture useless.
func TestBrokenFiles(t *testing.T) {
	root, m := generateWith(t, Options{Seed: 42, Broken: true})
	checkMatchesDisk(t, root, m)
	read := func(f *FileLabel) []byte {
		data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(f.Path)))
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	seen := map[string]*FileLabel{}
	for _, f := range m.Files {
		if f.Broken != "" {
			seen[f.Broken] = f
		}
	}
	for _, kind := range []string{BrokenTruncatedPDF, BrokenGarbagePDF, BrokenEmptyFile, BrokenEncryptedPDF, BrokenTruncatedImage,
		BrokenCorruptImage, BrokenCorruptArchive, BrokenGarbageVideo, BrokenInvalidText} {
		f := seen[kind]
		if f == nil {
			t.Errorf("no file broken as %s", kind)
			continue
		}
		if f.Excluded || f.PDF != nil || f.ImageID != "" {
			t.Errorf("%s: a broken file must not claim to be a document or a picture: %+v", f.Path, f)
		}
		data := read(f)
		switch kind {
		case BrokenTruncatedPDF:
			if !bytes.HasPrefix(data, []byte("%PDF-")) || bytes.Contains(data, []byte("startxref")) {
				t.Errorf("%s: want a PDF cut before its cross-reference table", f.Path)
			}
		case BrokenGarbagePDF:
			if !bytes.HasPrefix(data, []byte("%PDF-")) || bytes.Contains(data, []byte("xref")) {
				t.Errorf("%s: want a PDF header and noise", f.Path)
			}
		case BrokenEmptyFile:
			if len(data) != 0 {
				t.Errorf("%s: %d bytes", f.Path, len(data))
			}
		case BrokenEncryptedPDF:
			if !bytes.HasPrefix(data, []byte("%PDF-")) || !bytes.Contains(data, []byte("/Encrypt")) || !bytes.Contains(data, []byte("startxref")) {
				t.Errorf("%s: want a complete PDF that asks for a password", f.Path)
			}
			checkXref(t, data)
		case BrokenTruncatedImage:
			if _, err := jpeg.Decode(bytes.NewReader(data)); err == nil {
				t.Errorf("%s: the JPEG decodes", f.Path)
			}
		case BrokenCorruptImage:
			if _, err := png.Decode(bytes.NewReader(data)); err == nil {
				t.Errorf("%s: the PNG decodes", f.Path)
			}
		case BrokenCorruptArchive:
			if _, err := zip.NewReader(bytes.NewReader(data), int64(len(data))); err == nil {
				t.Errorf("%s: the archive opens", f.Path)
			}
		case BrokenGarbageVideo:
			if len(data) < 12 || string(data[4:8]) != "ftyp" {
				t.Errorf("%s: want an MP4 header", f.Path)
			}
		case BrokenInvalidText:
			if utf8.Valid(data) {
				t.Errorf("%s: valid UTF-8", f.Path)
			}
		}
	}
}

// profileShape checks what a profile exists for: scale, shapes that stress a
// browser (folders with thousands of children, depth, long and foreign names)
// and the duplicates a review screen needs, and that the manifest is still an
// oracle for everything it generated.
func profileShape(t *testing.T, root string, m *Manifest, s bulkScale, stride int) {
	t.Helper()
	checkMatchesDisk(t, root, m)

	for _, kind := range []string{BrokenTruncatedPDF, BrokenEmptyFile, BrokenEncryptedPDF} {
		found := false
		for _, f := range m.Files {
			found = found || f.Broken == kind
		}
		if !found {
			t.Errorf("a profile must include the broken file %s", kind)
		}
	}

	if d := m.Dir("Photos/Import téléphone"); d == nil || d.DirectFileCount < s.phoneDump {
		t.Errorf("phone import: %+v, want at least %d direct files", d, s.phoneDump)
	}
	if d := m.Dir("Téléchargements/Anciens téléchargements"); d == nil || d.DirectFileCount < s.downloadsDump/2 {
		t.Errorf("old downloads: %+v", d)
	}
	if d := m.Dir("Documents/Scans vrac"); d == nil || d.DirectFileCount < s.scanDump {
		t.Errorf("scans: %+v", d)
	}
	subdirs := 0
	for _, d := range m.Dirs {
		if path.Dir(d.Path) == "Documents/Dossiers clients" {
			subdirs++
		}
	}
	if subdirs != s.manyDirs {
		t.Errorf("%d customer folders, want %d", subdirs, s.manyDirs)
	}
	depth := 0
	for _, d := range m.Dirs {
		depth = max(depth, strings.Count(d.Path, "/")+1)
	}
	if depth < s.chainDepth {
		t.Errorf("deepest folder is %d levels down, want at least %d", depth, s.chainDepth)
	}

	var longNames, foreign, noExt, projects int
	for _, f := range m.Files {
		name := path.Base(f.Path)
		if !utf8.ValidString(f.Path) && f.Broken == "" {
			t.Errorf("%q is not valid UTF-8", f.Path)
		}
		if len(name) > 255 {
			t.Errorf("%s: a name of %d bytes does not fit a file system", f.Path, len(name))
		}
		longNames += b2i(len(name) > 150)
		foreign += b2i(len(name) != utf8.RuneCountInString(name) && strings.ContainsAny(name, "日письмоرسالةΕπιστολή편지"))
		noExt += b2i(path.Ext(name) == "" && f.Broken == "")
	}
	for _, d := range m.Dirs {
		projects += b2i(d.Project != nil)
	}
	if longNames < 5 || foreign < 4 || noExt < 5 {
		t.Errorf("odd names: %d long, %d foreign scripts, %d without extension", longNames, foreign, noExt)
	}
	if projects < s.projects {
		t.Errorf("%d projects, want at least %d", projects, s.projects)
	}

	exact, near, biggest := 0, 0, 0
	for _, g := range m.Groups {
		if g.Kind == GroupExact {
			exact++
			biggest = max(biggest, len(g.Members))
		} else {
			near++
		}
	}
	if exact < s.phoneDump/50 || near < s.photoYears*s.eventsPerYear || biggest < s.projects {
		t.Errorf("duplicates: %d exact groups (largest %d), %d near groups", exact, biggest, near)
	}
	// Every non-excluded file of an exact group has the content of its group.
	byHash := map[string]int{}
	for _, f := range m.Files {
		if !f.Excluded {
			byHash[f.Blake3]++
		}
	}
	for _, g := range m.Groups {
		if g.Kind == GroupExact && byHash[m.File(g.Members[0]).Blake3] != len(g.Members) {
			t.Fatalf("%s: members %d, files with this content %d", g.ID, len(g.Members), byHash[m.File(g.Members[0]).Blake3])
		}
	}

	nearDistances(t, root, m, stride, 8)
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}

// nearDistances hashes every stride-th picture and checks the property the
// duplicate screens rely on: variants of one picture are close, different
// pictures are not. Among thousands of generated scenes a few unrelated pairs
// come closer than the 20 bits of the small tree, so the bound is the margin over
// the default grouping threshold (6 bits) rather than the small tree's.
func nearDistances(t *testing.T, root string, m *Manifest, stride, wantMinDiff int) {
	t.Helper()
	type pic struct {
		image string
		hash  uint64
	}
	var files []*FileLabel
	for i, f := range m.Files {
		if f.ImageID != "" && !f.Excluded && !f.MisleadingExtension && i%stride == 0 {
			files = append(files, f)
		}
	}
	pics := make([]pic, len(files))
	errs := make([]error, len(files))
	var wg sync.WaitGroup
	sem := make(chan struct{}, 8)
	for i, f := range files {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(f.Path)))
			if err != nil {
				errs[i] = err
				return
			}
			dec := jpeg.Decode
			if bytes.HasPrefix(data, []byte("\x89PNG")) {
				dec = png.Decode
			}
			im, err := dec(bytes.NewReader(data))
			if err != nil {
				errs[i] = err
				return
			}
			pics[i] = pic{f.ImageID, phash.Compute(im).Hash}
		}()
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("%s: %v", files[i].Path, err)
		}
	}
	if len(pics) < 100 {
		t.Fatalf("only %d pictures hashed", len(pics))
	}
	maxSame, minDiff := 0, 64
	for i := range pics {
		for j := i + 1; j < len(pics); j++ {
			d := phash.Distance(pics[i].hash, pics[j].hash)
			if pics[i].image == pics[j].image {
				maxSame = max(maxSame, d)
			} else {
				minDiff = min(minDiff, d)
			}
		}
	}
	t.Logf("%d pictures hashed: variants of one picture <= %d bits apart, different pictures >= %d", len(pics), maxSame, minDiff)
	if maxSame > 6 {
		t.Errorf("variants of one picture are up to %d bits apart", maxSame)
	}
	if minDiff < wantMinDiff {
		t.Errorf("different pictures are only %d bits apart", minDiff)
	}
}

func TestMediumProfile(t *testing.T) {
	root, m := generateWith(t, Options{Seed: 42, Profile: ProfileMedium})
	if m.Profile != "medium" {
		t.Errorf("profile %q", m.Profile)
	}
	profileShape(t, root, m, *scales[ProfileMedium], 1)

	// A pure function of the seed, whatever the scheduling of the workers.
	_, again := generateWith(t, Options{Seed: 42, Profile: ProfileMedium})
	if !bytes.Equal(manifestJSON(t, m), manifestJSON(t, again)) {
		t.Fatal("the medium profile is not deterministic")
	}
	if _, small := generate(t, 42); len(m.Files) < 10*len(small.Files) {
		t.Errorf("%d files against %d in the small tree", len(m.Files), len(small.Files))
	}
}

func TestLargeProfile(t *testing.T) {
	if testing.Short() {
		t.Skip("generates tens of thousands of files")
	}
	root, m := generateWith(t, Options{Seed: 42, Profile: ProfileLarge})
	profileShape(t, root, m, *scales[ProfileLarge], 7)
}
