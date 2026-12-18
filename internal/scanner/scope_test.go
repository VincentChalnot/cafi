package scanner

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	ignore "github.com/sabhiram/go-gitignore"
)

func TestNormalizePrefixes(t *testing.T) {
	ok := []struct {
		in, want []string
	}{
		{nil, nil},
		{[]string{"A"}, []string{"A"}},
		{[]string{"/A/", " B/c "}, []string{"A", "B/c"}},
		{[]string{"A/b", "A", "A/b/c", "A"}, []string{"A"}},
		{[]string{"A", "AB", "A/b"}, []string{"A", "AB"}}, // AB is not below A
		{[]string{"Z", "A"}, []string{"A", "Z"}},
		// '-' and '.' sort before '/': siblings land between a prefix and its children.
		{[]string{"A", "A-b", "A/x"}, []string{"A", "A-b"}},
		{[]string{"A/x", "A-b", "A", "A.c/y", "A.c"}, []string{"A", "A-b", "A.c"}},
	}
	for _, c := range ok {
		got, err := NormalizePrefixes(c.in)
		if err != nil || !reflect.DeepEqual(got, c.want) {
			t.Errorf("%q: %q, %v; want %q", c.in, got, err, c.want)
		}
	}
	for _, bad := range []string{"", "/", "  ", "..", "a/../b", "./a", "a//b", "a/."} {
		if got, err := NormalizePrefixes([]string{bad}); err == nil {
			t.Errorf("%q accepted: %q", bad, got)
		}
	}
}

func TestInScopeIsWholePathElements(t *testing.T) {
	scope := []string{"Photos", "Docs/2023"}
	for p, want := range map[string]bool{
		"Photos": true, "Photos/a.jpg": true, "Photos/x/y": true, "Photos2/a.jpg": false, "Photo": false,
		"Docs/2023/a": true, "Docs/2024/a": false, "Docs/a": false, "Docs": false, "": false,
	} {
		if InScope(p, scope) != want {
			t.Errorf("InScope(%q) = %v, want %v", p, !want, want)
		}
	}
	if !InScope("anything", nil) {
		t.Error("no prefix means the whole source")
	}
}

func scopeFixture(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	for _, f := range []string{"A/a1", "A/sub/a2", "A/sub/deep/a3", "AB/ab", "B/b", "top"} {
		p := filepath.Join(root, filepath.FromSlash(f))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(f), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func walked(t *testing.T, root string, ign *ignore.GitIgnore, only ...string) []string {
	t.Helper()
	res, err := Walk(context.Background(), "t", root, ign, false, only)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for p := range res.Files {
		out = append(out, p)
	}
	sort.Strings(out)
	return out
}

func TestWalkListsOnlyTheScope(t *testing.T) {
	root := scopeFixture(t)
	if got := walked(t, root, nil); len(got) != 6 {
		t.Fatalf("whole walk: %v", got)
	}
	cases := []struct {
		only []string
		want []string
	}{
		{[]string{"A"}, []string{"A/a1", "A/sub/a2", "A/sub/deep/a3"}},
		{[]string{"A/sub"}, []string{"A/sub/a2", "A/sub/deep/a3"}},
		{[]string{"A/sub/deep", "B"}, []string{"A/sub/deep/a3", "B/b"}},
		{[]string{"Nope"}, nil},
		{[]string{"A/Nope/x"}, nil},
	}
	for _, c := range cases {
		if got := walked(t, root, nil, c.only...); !reflect.DeepEqual(got, c.want) {
			t.Errorf("only %v: %v, want %v", c.only, got, c.want)
		}
	}

	// The ignore rules keep their meaning inside the scope, and also above it.
	if got := walked(t, root, ignore.CompileIgnoreLines("a2"), "A"); !reflect.DeepEqual(got, []string{"A/a1", "A/sub/deep/a3"}) {
		t.Errorf("an ignored file inside the scope: %v", got)
	}
	if got := walked(t, root, ignore.CompileIgnoreLines("/A"), "A/sub"); got != nil {
		t.Errorf("a prefix below an ignored directory: %v", got)
	}
	if got := walked(t, root, ignore.CompileIgnoreLines("sub"), "A/sub/deep"); got != nil {
		t.Errorf("a prefix below an ignored sub-directory: %v", got)
	}

	// Mistakes: a file, a symlink.
	if _, err := Walk(context.Background(), "t", root, nil, false, []string{"top"}); err == nil {
		t.Error("a prefix that is a file was accepted")
	}
	if err := os.Symlink(filepath.Join(root, "B"), filepath.Join(root, "link")); err != nil {
		t.Fatal(err)
	}
	if _, err := Walk(context.Background(), "t", root, nil, false, []string{"link"}); err == nil || !strings.Contains(err.Error(), "symlink") {
		t.Errorf("a prefix that is a symlink: %v", err)
	}
	if _, err := Walk(context.Background(), "t", root, nil, false, []string{"link/b"}); err == nil {
		t.Error("a prefix through a symlink was accepted")
	}
}

// A prefix below another one must not make the walk list its files twice, even
// when a sibling sorts between them.
func TestWalkListsNothingTwiceForNestedPrefixes(t *testing.T) {
	root := scopeFixture(t)
	if err := os.MkdirAll(filepath.Join(root, "A-b"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "A-b", "f"), []byte("f"), 0o644); err != nil {
		t.Fatal(err)
	}
	only, err := NormalizePrefixes([]string{"A", "A-b", "A/sub"})
	if err != nil || !reflect.DeepEqual(only, []string{"A", "A-b"}) {
		t.Fatalf("normalised: %v, %v", only, err)
	}
	got := walked(t, root, nil, only...)
	if want := []string{"A-b/f", "A/a1", "A/sub/a2", "A/sub/deep/a3"}; !reflect.DeepEqual(got, want) {
		t.Errorf("%v, want %v", got, want)
	}
	// Even handed unnormalised prefixes, a file is one entry (a map), and the
	// candidates built from it are unique.
	res, err := Walk(context.Background(), "t", root, nil, false, []string{"A", "A-b", "A/sub"})
	if err != nil {
		t.Fatal(err)
	}
	cands, _ := DetectChanges(res.Files, nil)
	seen := map[string]bool{}
	for _, c := range cands {
		if seen[c.Path] {
			t.Errorf("%s is a candidate twice", c.Path)
		}
		seen[c.Path] = true
	}
}

func TestWalkStopsWhenCancelled(t *testing.T) {
	root := scopeFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := Walk(ctx, "t", root, nil, false, nil); err != context.Canceled {
		t.Errorf("a cancelled walk returned %v", err)
	}
}

func TestProcessCandidatesStreamStopsWhenCancelled(t *testing.T) {
	root := t.TempDir()
	var cands []Candidate
	for i := 0; i < 200; i++ {
		name := fmt.Sprintf("f%03d", i)
		if err := os.WriteFile(filepath.Join(root, name), []byte(name), 0o644); err != nil {
			t.Fatal(err)
		}
		cands = append(cands, Candidate{Path: name})
	}
	ctx, cancel := context.WithCancel(context.Background())
	n := 0
	failed := ProcessCandidatesStream(ctx, root, cands, 1, nil, func(Candidate) {
		if n++; n == 5 {
			cancel()
			time.Sleep(10 * time.Millisecond)
		}
	})
	if n < 5 || n > 20 {
		t.Errorf("emitted %d files; the cancellation at the 5th should stop it soon after", n)
	}
	if len(failed) != 0 {
		t.Errorf("files that were never read are not unreadable: %v", failed)
	}
}

func TestEmptiedPrefixes(t *testing.T) {
	files := map[string]FileStat{"A/x": {}, "B/sub/y": {}}
	got := EmptiedPrefixes([]string{"A", "B", "C", "D"}, files, []string{"A/old", "C/1", "C/2"})
	// A has a file; B has no deletion; C is empty with 2 deletions; D is empty with none.
	if want := []EmptiedPrefix{{Prefix: "C", Deleted: 2}}; !reflect.DeepEqual(got, want) {
		t.Errorf("%v, want %v", got, want)
	}
}

func TestDeleteScopeKeepsTheRest(t *testing.T) {
	db, err := OpenStateDB(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, src := range []string{"one", "two"} {
		for _, p := range []string{"A/x", "A/sub/y", "AB/z", "B/w", "top"} {
			if err := db.Upsert(src, p, "h", 1, 1); err != nil {
				t.Fatal(err)
			}
		}
	}
	paths := func(src string) []string {
		m, err := db.GetAll(src)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for p := range m {
			out = append(out, p)
		}
		sort.Strings(out)
		return out
	}
	if err := db.DeleteScope("one", []string{"A", "top"}); err != nil {
		t.Fatal(err)
	}
	if got := paths("one"); !reflect.DeepEqual(got, []string{"AB/z", "B/w"}) {
		t.Errorf("source one: %v", got)
	}
	if got := paths("two"); len(got) != 5 {
		t.Errorf("another source was touched: %v", got)
	}
	if err := db.DeleteScope("one", nil); err != nil || len(paths("one")) != 0 || len(paths("two")) != 5 {
		t.Errorf("a whole source: %v %v", err, paths("one"))
	}
	if err := db.DeleteAll(); err != nil || len(paths("two")) != 0 {
		t.Errorf("everything: %v %v", err, paths("two"))
	}
}
