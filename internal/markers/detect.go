package markers

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"
	"strings"
)

// Project roles of a folder.
const (
	RoleRoot       = "root"       // topmost project: the unit that is classified
	RoleSubproject = "subproject" // a strong project nested in a root: only noted
	RoleInside     = "inside"     // any other folder below a root
)

// Node is a folder as the detection sees it.
type Node struct {
	Path string // "" is the source root
	// Keys are the markers found directly in the folder (see Evaluate).
	Keys []string
}

// Detection is the outcome for one folder. Folders that are neither in nor
// above a project have no Detection.
type Detection struct {
	Role string
	// Verdict is set for roots and subprojects.
	Verdict *Verdict
	// RootPath is the topmost enclosing root, for subprojects and inside folders.
	RootPath string
	// Subprojects counts the nested projects of a root.
	Subprojects int
	// NeedsReview: a root detected from weak markers only (low confidence).
	NeedsReview bool
}

func parentOf(p string) string {
	if i := strings.LastIndexByte(p, '/'); i >= 0 {
		return p[:i]
	}
	return ""
}

// DetectProjects applies the rules of the plan to the folders of a source:
//
//   - the root of a project is the folder that carries the marker;
//   - with nesting, the topmost project wins; strong projects below it are
//     noted as subprojects, the folders in between are "inside";
//   - a folder with weak markers only (a lone Makefile) is a project of low
//     confidence, flagged for review, and only when no strong project lies
//     below it (a Makefile at the top of a monorepo does not swallow the
//     projects it contains) and none above;
//   - the source root and folders under a skipped directory (caches, build
//     output, .git internals) are never projects.
//
// nodes must contain every folder of the source (the parents of all of them
// included), in any order.
func (s *Set) DetectProjects(nodes []Node) map[string]*Detection {
	type cand struct {
		v      Verdict
		strong bool
	}
	cands := map[string]cand{}
	strongBelow := map[string]bool{}
	for _, n := range nodes {
		if n.Path == "" || len(n.Keys) == 0 || s.SkipPath(n.Path) {
			continue
		}
		v, ok := s.Classify(n.Keys)
		if !ok {
			continue
		}
		cands[n.Path] = cand{v, v.Confidence == ConfidenceHigh}
		if v.Confidence == ConfidenceHigh {
			for a := parentOf(n.Path); a != ""; a = parentOf(a) {
				strongBelow[a] = true
			}
		}
	}

	paths := make([]string, 0, len(nodes))
	for _, n := range nodes {
		paths = append(paths, n.Path)
	}
	// Parents before children.
	sort.Slice(paths, func(i, j int) bool {
		di, dj := strings.Count(paths[i], "/"), strings.Count(paths[j], "/")
		if (paths[i] == "") != (paths[j] == "") {
			return paths[i] == ""
		}
		if di != dj {
			return di < dj
		}
		return paths[i] < paths[j]
	})

	out := map[string]*Detection{}
	rootOf := map[string]string{}
	for _, p := range paths {
		if p == "" {
			continue
		}
		c, isCand := cands[p]
		if isCand && !c.strong && strongBelow[p] {
			isCand = false
		}
		if r, ok := rootOf[parentOf(p)]; ok {
			rootOf[p] = r
			if isCand && c.strong {
				v := c.v
				out[p] = &Detection{Role: RoleSubproject, Verdict: &v, RootPath: r}
				out[r].Subprojects++
			} else {
				out[p] = &Detection{Role: RoleInside, RootPath: r}
			}
			continue
		}
		if isCand {
			v := c.v
			out[p] = &Detection{Role: RoleRoot, Verdict: &v, NeedsReview: v.Confidence == ConfidenceLow}
			rootOf[p] = p
		}
	}
	return out
}

// Hash fingerprints the table (rules and skipped directories): detection
// results are only valid for the table that produced them.
func (s *Set) Hash() string {
	rules := s.Rules()
	sort.Slice(rules, func(i, j int) bool { return rules[i].ID < rules[j].ID })
	b, _ := json.Marshal(struct {
		Rules []Rule   `json:"rules"`
		Skip  []string `json:"skip"`
	}{rules, s.SkipDirs()})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:16])
}
