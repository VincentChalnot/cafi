package tidy

import (
	"strings"
	"testing"
)

// fakeFacts is a tiny index: folders and files by "source:path".
type fakeFacts struct {
	exist     map[string]bool
	projects  map[string]bool // paths at or below which a project lives
	inside    map[string]bool
	protected map[string]bool
	longest   map[string]int
	stale     map[int]bool
	live      map[string][]PathRef
}

func (f *fakeFacts) Exists(s int, p string) bool { return f.exist[key2(s, p)] }
func (f *fakeFacts) Siblings(s int, folder string) []string {
	var out []string
	for k := range f.exist {
		src, p, _ := strings.Cut(k, "|")
		if src == itoa(s) && parent(p) == folder && p != "" {
			out = append(out, base(p))
		}
	}
	return out
}
func (f *fakeFacts) InProject(s int, p string) bool {
	for pp := p; ; pp = parent(pp) {
		if f.projects[key2(s, pp)] {
			return true
		}
		if pp == "" {
			return false
		}
	}
}
func (f *fakeFacts) SrcInsideProject(s int, p string) bool { return f.inside[key2(s, p)] }
func (f *fakeFacts) Protected(s int, p string) bool {
	for pp := p; ; pp = parent(pp) {
		if f.protected[key2(s, pp)] {
			return true
		}
		if pp == "" {
			return false
		}
	}
}
func (f *fakeFacts) MaxRel(s int, p string, file bool) int { return f.longest[key2(s, p)] }
func (f *fakeFacts) StaleVolume(s int) bool                { return f.stale[s] }
func (f *fakeFacts) LivePaths(b string) []PathRef          { return f.live[b] }

func itoa(i int) string           { return string(rune('0' + i)) }
func key2(s int, p string) string { return itoa(s) + "|" + p }

func codes(cs []Conflict) string {
	var out []string
	for _, c := range cs {
		out = append(out, c.Code+"/"+c.Severity[:1])
	}
	return strings.Join(out, ",")
}

func mv(id int64, src, dst string) OpView {
	return OpView{ID: id, Kind: KindMoveFolder, NodeType: "folder", SrcSource: 1, SrcPath: src, DstSource: 1, DstPath: dst}
}

func TestEachConflictCode(t *testing.T) {
	l := DefaultLayout()
	cases := []struct {
		name  string
		facts *fakeFacts
		ops   []OpView
		want  map[int64]string
	}{
		{"clean", &fakeFacts{}, []OpView{mv(1, "A/x", "Docs/x")}, map[int64]string{}},
		{"dst exists", &fakeFacts{exist: map[string]bool{key2(1, "Docs/x"): true}}, []OpView{mv(1, "A/x", "Docs/x")}, map[int64]string{1: "dst_exists/b"}},
		{"dst taken by another op", &fakeFacts{}, []OpView{mv(1, "A/x", "Docs/x"), mv(2, "B/x", "Docs/x")}, map[int64]string{1: "dst_taken_by_op/b", 2: "dst_taken_by_op/b"}},
		{"case collision with an existing sibling", &fakeFacts{exist: map[string]bool{key2(1, "Docs/Impôts"): true}}, []OpView{mv(1, "A/x", "Docs/IMPÔTS")}, map[int64]string{1: "dst_case_collision/b"}},
		{"case collision between two ops", &fakeFacts{}, []OpView{mv(1, "A/x", "Docs/Impôts"), mv(2, "B/x", "Docs/impôts")}, map[int64]string{1: "dst_case_collision/b", 2: "dst_case_collision/b"}},
		{"dst inside src", &fakeFacts{}, []OpView{mv(1, "A/x", "A/x/sub")}, map[int64]string{1: "dst_inside_src/b"}},
		{"dst in a project", &fakeFacts{projects: map[string]bool{key2(1, "Projets/app"): true}}, []OpView{mv(1, "A/x", "Projets/app/x")}, map[int64]string{1: "dst_in_project/b"}},
		{"src inside a project", &fakeFacts{inside: map[string]bool{key2(1, "A/x"): true}}, []OpView{mv(1, "A/x", "Docs/x")}, map[int64]string{1: "src_in_project/b"}},
		{"protected source", &fakeFacts{protected: map[string]bool{key2(1, "A"): true}}, []OpView{mv(1, "A/x", "Docs/x")}, map[int64]string{1: "protected/b"}},
		{"protected target", &fakeFacts{protected: map[string]bool{key2(1, "Photos"): true}}, []OpView{mv(1, "A/x", "Photos/x")}, map[int64]string{1: "protected/b"}},
		{"cross source", &fakeFacts{}, []OpView{{ID: 1, Kind: KindMoveFolder, NodeType: "folder", SrcSource: 1, SrcPath: "A/x", DstSource: 2, DstPath: "Docs/x"}}, map[int64]string{1: "cross_source/b"}},
		{"path too long", &fakeFacts{longest: map[string]int{key2(1, "A/x"): 300}}, []OpView{mv(1, "A/x", "Docs/x")}, map[int64]string{1: "path_too_long/b"}},
		{"disputed decision", &fakeFacts{}, []OpView{{ID: 1, Kind: KindMoveFolder, NodeType: "folder", SrcSource: 1, SrcPath: "A/x", DstSource: 1, DstPath: "Docs/x", Disputed: true}}, map[int64]string{1: "decision_conflict/b"}},
		{"stale volume", &fakeFacts{stale: map[int]bool{1: true}}, []OpView{mv(1, "A/x", "Docs/x")}, map[int64]string{1: "stale_volume/w"}},
		{"case only rename", &fakeFacts{exist: map[string]bool{}}, []OpView{mv(1, "docs/x", "Docs/x")}, map[int64]string{1: "case_only_rename/w"}},
		{"kept is moved", &fakeFacts{live: map[string][]PathRef{"b3": {{1, "A/keep.pdf"}, {1, "B/copy.pdf"}}}},
			[]OpView{mv(1, "A", "Docs/A"), {ID: 2, Kind: KindDeleteCopy, NodeType: "file", SrcSource: 1, SrcPath: "B/copy.pdf", Blake3: "b3", Kept: "A/keep.pdf"}},
			map[int64]string{2: "kept_is_moved/w"}},
		{"kept is the last live path", &fakeFacts{live: map[string][]PathRef{"b3": {{1, "A/one.pdf"}, {1, "B/two.pdf"}}}},
			[]OpView{{ID: 1, Kind: KindDeleteCopy, NodeType: "file", SrcSource: 1, SrcPath: "A/one.pdf", Blake3: "b3", Kept: "B/two.pdf"}, {ID: 2, Kind: KindDeleteCopy, NodeType: "file", SrcSource: 1, SrcPath: "B/two.pdf", Blake3: "b3", Kept: "A/one.pdf"}},
			map[int64]string{1: "kept_is_last_live/b", 2: "kept_is_last_live/b"}},
		{"a near copy may lose all its paths while the kept blob lives", &fakeFacts{live: map[string][]PathRef{"keep": {{1, "A/k.jpg"}}, "other": {{1, "B/o.jpg"}}}},
			[]OpView{{ID: 1, Kind: KindDeleteCopy, NodeType: "file", SrcSource: 1, SrcPath: "B/o.jpg", Blake3: "other", Kept: "A/k.jpg", KeptBlob: "keep"}}, map[int64]string{}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if c.facts.exist == nil {
				c.facts.exist = map[string]bool{}
			}
			got := DetectConflicts(l, c.ops, c.facts)
			for id, want := range c.want {
				if g := codes(got[id]); g != want {
					t.Errorf("op %d: %q, want %q", id, g, want)
				}
			}
			for id, cs := range got {
				if _, ok := c.want[id]; !ok {
					t.Errorf("op %d has unexpected conflicts %s", id, codes(cs))
				}
			}
		})
	}
}

func TestCollisionsCarryTheLayoutsWayOut(t *testing.T) {
	f := &fakeFacts{exist: map[string]bool{key2(1, "Docs/x"): true}}
	cs := DetectConflicts(DefaultLayout(), []OpView{mv(1, "A/x", "Docs/x")}, f)[1]
	if len(cs) != 1 || cs[0].Detail["suggest"] != CollisionSuffix {
		t.Fatalf("%+v", cs)
	}
}

func TestBlockingFirst(t *testing.T) {
	f := &fakeFacts{stale: map[int]bool{1: true}, exist: map[string]bool{key2(1, "Docs/x"): true}}
	cs := DetectConflicts(DefaultLayout(), []OpView{mv(1, "A/x", "Docs/x")}, f)[1]
	if codes(cs) != "dst_exists/b,stale_volume/w" || !Blocking(cs) {
		t.Fatalf("%s", codes(cs))
	}
}
