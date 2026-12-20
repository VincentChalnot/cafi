package fixtures

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

type hugeDisk struct {
	files, dirs, bytes, empty, nonASCII, long int64
	contents                                  map[string]int64 // sha256 -> files
	digest                                    string
}

// scanHuge reads a generated tree back: counts, the files per content, and a digest of paths, sizes, times and bytes.
func scanHuge(t *testing.T, root string) hugeDisk {
	t.Helper()
	d := hugeDisk{contents: map[string]int64{}}
	h := sha256.New()
	err := filepath.WalkDir(root, func(p string, e fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if p == root {
			return nil
		}
		rel, _ := filepath.Rel(root, p)
		if e.IsDir() {
			d.dirs++
			return nil
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		info, _ := e.Info()
		sum := sha256.Sum256(data)
		d.files++
		d.bytes += int64(len(data))
		d.contents[hex.EncodeToString(sum[:])]++
		if len(data) == 0 {
			d.empty++
		}
		name := e.Name()
		if len(name) > 200 {
			d.long++
		}
		if strings.IndexFunc(name, func(r rune) bool { return r >= 0x80 }) >= 0 {
			d.nonASCII++
		}
		h.Write([]byte(rel))
		h.Write([]byte{0})
		h.Write(sum[:])
		h.Write([]byte(info.ModTime().UTC().Format("20060102150405")))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	d.digest = hex.EncodeToString(h.Sum(nil))
	return d
}

// The huge profile is a pure function of (seed, scale), its summary says what is on disk, and the tree has the
// shapes it exists for.
func TestHugeProfile(t *testing.T) {
	const scale = 0.01
	gen := func(seed uint64) (*HugeSummary, hugeDisk) {
		root := filepath.Join(t.TempDir(), "huge")
		s, err := GenerateHuge(root, HugeOptions{Seed: seed, Scale: scale})
		if err != nil {
			t.Fatal(err)
		}
		return s, scanHuge(t, root)
	}
	s1, d1 := gen(7)
	s2, d2 := gen(7)
	if d1.digest != d2.digest || !reflect.DeepEqual(s1, s2) {
		t.Error("the same seed and scale must give the same tree")
	}
	if _, d3 := gen(8); d3.digest == d1.digest {
		t.Error("another seed gave the same tree")
	}

	// The summary is the disk.
	var clusters, inClusters int64
	for _, n := range d1.contents {
		if n > 1 {
			clusters++
			inClusters += n
		}
	}
	if s1.Files != d1.files || s1.Dirs != d1.dirs || s1.Bytes != d1.bytes || s1.EmptyFiles != d1.empty || s1.UniqueContents != int64(len(d1.contents)) ||
		s1.DuplicateClusters != clusters || s1.FilesInClusters != inClusters || s1.NonASCIINames != d1.nonASCII || s1.LongNames != d1.long {
		t.Errorf("summary %+v does not match the disk %+v", s1, d1)
	}

	// Planning without writing counts the same.
	dry, err := GenerateHuge(filepath.Join(t.TempDir(), "never"), HugeOptions{Seed: 7, Scale: scale, DryRun: true})
	if err != nil || !reflect.DeepEqual(dry, s1) {
		t.Errorf("dry run differs: %v", err)
	}

	// The shapes: flat folders, nesting, copies, empty files, international and long names.
	if len(s1.LargestDirs) == 0 || s1.LargestDirs[0].Children < 500 {
		t.Errorf("largest directories: %v", s1.LargestDirs)
	}
	if s1.MaxDepth < 12 || s1.DuplicateClusters < 100 || s1.FilesInClusters < s1.Files/5 || s1.EmptyFiles == 0 || s1.NonASCIINames == 0 {
		t.Errorf("shape: %+v", s1)
	}
	if s1.Files < 5000 || s1.Files > 20000 {
		t.Errorf("a scale of %v should give about 1%% of a million files, got %d", scale, s1.Files)
	}
	var m map[string]any
	raw, _ := json.Marshal(s1)
	if json.Unmarshal(raw, &m) != nil || m["profile"] != "huge" {
		t.Error("summary does not serialise as a huge profile")
	}
}

func TestHugeProfileRefusesANonEmptyDirAndAZeroScale(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "x"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := GenerateHuge(dir, HugeOptions{Seed: 1, Scale: 0.01}); err == nil {
		t.Error("a non-empty directory was accepted")
	}
	if _, err := GenerateHuge(t.TempDir(), HugeOptions{Seed: 1}); err == nil {
		t.Error("a zero scale was accepted")
	}
	if _, err := GenerateWith(t.TempDir(), Options{Profile: ProfileHuge}); err == nil {
		t.Error("GenerateWith must send the huge profile to GenerateHuge")
	}
}
