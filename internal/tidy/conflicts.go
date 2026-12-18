package tidy

import (
	"fmt"
	"sort"
	"strings"
)

// Conflict codes (spec 09 §5).
const (
	CodeDstExists        = "dst_exists"
	CodeDstTakenByOp     = "dst_taken_by_op"
	CodeDstCaseCollision = "dst_case_collision"
	CodeDstInsideSrc     = "dst_inside_src"
	CodeDstInProject     = "dst_in_project"
	CodeSrcInProject     = "src_in_project"
	CodeProtected        = "protected"
	CodeCrossSource      = "cross_source"
	CodePathTooLong      = "path_too_long"
	CodeDecisionConflict = "decision_conflict"
	CodeKeptIsMoved      = "kept_is_moved"
	CodeKeptIsLastLive   = "kept_is_last_live"
	CodeStaleVolume      = "stale_volume"
	CodeUnreadableBelow  = "unreadable_below"
	CodeCaseOnlyRename   = "case_only_rename"
	SeverityBlocking     = "blocking"
	SeverityWarning      = "warning"
)

// Conflict is a coded fact attached to an operation. Blocking conflicts stop it from being
// accepted; warnings are shown and accepted knowingly.
type Conflict struct {
	Code     string         `json:"code"`
	Severity string         `json:"severity"`
	Detail   map[string]any `json:"detail,omitempty"`
}

// Blocking reports whether any of the conflicts blocks.
func Blocking(cs []Conflict) bool {
	for _, c := range cs {
		if c.Severity == SeverityBlocking {
			return true
		}
	}
	return false
}

// PathRef is a path of a source.
type PathRef struct {
	Source int
	Path   string // folder + "/" + filename for a file
}

// Facts is what conflict detection needs to know about the index. It is an interface so that the
// rules can be tested on a few lines of data.
type Facts interface {
	// Exists: a folder or a live file is at the path.
	Exists(source int, path string) bool
	// Siblings are the names of the folders and live files directly in a folder.
	Siblings(source int, folder string) []string
	// InProject: the path is a detected project folder or inside one.
	InProject(source int, path string) bool
	// SrcInsideProject: the folder is inside a project without being its root.
	SrcInsideProject(source int, path string) bool
	// Protected: Immich's or declared protected.
	Protected(source int, path string) bool
	// MaxRel is the length of the longest path below a node, relative to it ("" counts as 0).
	MaxRel(source int, path string, file bool) int
	StaleVolume(source int) bool
	// LivePaths are all the live paths of a blob.
	LivePaths(blake3 string) []PathRef
}

// OpView is an operation as conflict detection sees it.
type OpView struct {
	ID        int64
	Kind      string
	NodeType  string
	SrcSource int
	SrcPath   string
	DstSource int
	DstPath   string // "" when the operation has no target path
	Blake3    string
	Disputed  bool
	Kept      string // delete_copy: the path that stays
	KeptBlob  string // delete_copy: the BLAKE3 of what stays (near clusters keep another blob)
}

func (o OpView) moves() bool {
	return o.Kind == KindMoveFolder || o.Kind == KindArchiveProject || o.Kind == KindMoveFile
}

// DetectConflicts computes the conflicts of every operation of a set (the active operations of a
// plan), against the index and against each other.
func DetectConflicts(l *Layout, ops []OpView, f Facts) map[int64][]Conflict {
	out := map[int64][]Conflict{}
	add := func(id int64, code, sev string, detail map[string]any) {
		// The way out the layout proposes for a target that is taken (on_collision).
		if code == CodeDstExists || code == CodeDstTakenByOp || code == CodeDstCaseCollision {
			if detail == nil {
				detail = map[string]any{}
			}
			detail["suggest"] = l.OnCollision
		}
		out[id] = append(out[id], Conflict{Code: code, Severity: sev, Detail: detail})
	}
	// Who targets what.
	type tkey struct {
		source int
		fold   string
	}
	byTarget := map[tkey][]OpView{}
	for _, o := range ops {
		if o.DstPath != "" {
			k := tkey{o.DstSource, FoldKey(o.DstPath)}
			byTarget[k] = append(byTarget[k], o)
		}
	}
	// delete_copy: the paths a plan removes, by blob.
	removing := map[string][]OpView{}
	for _, o := range ops {
		if o.Kind == KindDeleteCopy {
			removing[o.Blake3] = append(removing[o.Blake3], o)
		}
	}
	for _, o := range ops {
		if f.Protected(o.SrcSource, o.SrcPath) || (o.DstPath != "" && f.Protected(o.DstSource, o.DstPath)) {
			add(o.ID, CodeProtected, SeverityBlocking, nil)
		}
		if o.Disputed {
			add(o.ID, CodeDecisionConflict, SeverityBlocking, nil)
		}
		if f.StaleVolume(o.SrcSource) {
			add(o.ID, CodeStaleVolume, SeverityWarning, map[string]any{"source_id": o.SrcSource})
		}
		if o.NodeType == "folder" && f.SrcInsideProject(o.SrcSource, o.SrcPath) {
			add(o.ID, CodeSrcInProject, SeverityBlocking, nil)
		}
		switch o.Kind {
		case KindDeleteCopy:
			blob := o.KeptBlob
			if blob == "" {
				blob = o.Blake3
			}
			live := f.LivePaths(blob)
			gone := map[PathRef]bool{}
			for _, r := range removing[blob] {
				gone[PathRef{r.SrcSource, r.SrcPath}] = true
			}
			left := 0
			for _, p := range live {
				if !gone[p] {
					left++
				}
			}
			if left == 0 {
				add(o.ID, CodeKeptIsLastLive, SeverityBlocking, map[string]any{"blake3": blob})
			}
			for _, m := range ops {
				if m.moves() && m.ID != o.ID && o.Kept != "" && m.SrcSource == o.SrcSource && under(m.SrcPath, o.Kept) && m.DstPath != "" {
					after := m.DstPath + strings.TrimPrefix(o.Kept, m.SrcPath)
					add(o.ID, CodeKeptIsMoved, SeverityWarning, map[string]any{"by_op": m.ID, "kept_after": after})
					break
				}
			}
			continue
		}
		if o.DstPath == "" {
			continue
		}
		if o.SrcSource != o.DstSource {
			add(o.ID, CodeCrossSource, SeverityBlocking, nil)
		}
		if o.NodeType == "folder" && (o.DstPath == o.SrcPath || strictlyUnder(o.SrcPath, o.DstPath)) && o.SrcSource == o.DstSource {
			add(o.ID, CodeDstInsideSrc, SeverityBlocking, nil)
		}
		if f.InProject(o.DstSource, parent(o.DstPath)) {
			add(o.ID, CodeDstInProject, SeverityBlocking, nil)
		}
		if o.Kind != KindMergeFolders && f.Exists(o.DstSource, o.DstPath) && (o.SrcSource != o.DstSource || o.SrcPath != o.DstPath) {
			add(o.ID, CodeDstExists, SeverityBlocking, map[string]any{"path": o.DstPath})
		}
		name := base(o.DstPath)
		for _, sib := range f.Siblings(o.DstSource, parent(o.DstPath)) {
			if sib != name && FoldKey(sib) == FoldKey(name) {
				add(o.ID, CodeDstCaseCollision, SeverityBlocking, map[string]any{"path": join(parent(o.DstPath), sib)})
				break
			}
		}
		for _, other := range byTarget[tkey{o.DstSource, FoldKey(o.DstPath)}] {
			if other.ID == o.ID {
				continue
			}
			if other.DstPath == o.DstPath {
				add(o.ID, CodeDstTakenByOp, SeverityBlocking, map[string]any{"op_id": other.ID})
			} else {
				add(o.ID, CodeDstCaseCollision, SeverityBlocking, map[string]any{"op_id": other.ID})
			}
		}
		if n := len(o.DstPath) + f.MaxRel(o.SrcSource, o.SrcPath, o.NodeType == "file"); n > l.MaxPathLength {
			add(o.ID, CodePathTooLong, SeverityBlocking, map[string]any{"length": n, "limit": l.MaxPathLength})
		}
		if o.SrcPath != o.DstPath && FoldKey(o.SrcPath) == FoldKey(o.DstPath) {
			add(o.ID, CodeCaseOnlyRename, SeverityWarning, nil)
		}
	}
	for id := range out {
		cs := out[id]
		sort.SliceStable(cs, func(i, j int) bool {
			if cs[i].Severity != cs[j].Severity {
				return cs[i].Severity == SeverityBlocking
			}
			return cs[i].Code < cs[j].Code
		})
		out[id] = dedupe(cs)
	}
	return out
}

func dedupe(cs []Conflict) []Conflict {
	seen := map[string]bool{}
	var out []Conflict
	for _, c := range cs {
		k := fmt.Sprint(c.Code, c.Detail)
		if !seen[k] {
			seen[k] = true
			out = append(out, c)
		}
	}
	return out
}
