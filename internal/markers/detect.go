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

// ReasonDependencyDirWithoutManifest is the review reason of a project candidate
// found only because a dependency directory sits in it.
const ReasonDependencyDirWithoutManifest = "dependency dir without manifest"

// Detection is the outcome for one folder. Folders that are neither in nor
// above a project, nor in a dependency directory, have no Detection.
type Detection struct {
	Role string
	// Verdict is set for roots and subprojects.
	Verdict *Verdict
	// RootPath is the topmost enclosing root, for subprojects and inside folders.
	RootPath string
	// Subprojects counts the nested projects of a root.
	Subprojects int
	// NeedsReview: a root detected from weak markers only (low confidence), or
	// from a dependency directory alone.
	NeedsReview bool
	// ReviewReason says why, when it is not the weakness of the markers.
	ReviewReason string
	// DependencyDir is the name of the dependency directory this folder is, or
	// is below (the outermost one); empty elsewhere. A folder in a dependency
	// directory may still have a Role: it is "inside" the project that
	// encloses the directory.
	DependencyDir string
}

func parentOf(p string) string {
	if i := strings.LastIndexByte(p, '/'); i >= 0 {
		return p[:i]
	}
	return ""
}

func baseOf(p string) string {
	if i := strings.LastIndexByte(p, '/'); i >= 0 {
		return p[i+1:]
	}
	return p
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
//     output, .git internals) are never projects;
//   - a marker at or below a dependency directory (vendor, node_modules…) is
//     ignored: it makes neither a root nor a subproject. The directory is
//     inside the project that encloses it; with none, the parent folder
//     becomes a low-confidence candidate flagged for review, unless a strong
//     project lies elsewhere below that parent.
//
// nodes must contain every folder of the source (the parents of all of them
// included), in any order.
func (s *Set) DetectProjects(nodes []Node) map[string]*Detection {
	type cand struct {
		v      Verdict
		strong bool
	}
	cands := map[string]cand{}
	strongBelowAll := map[string]bool{} // a strong marker anywhere below, dependency directories included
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
				strongBelowAll[a] = true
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

	// Dependency directories: depTop maps a folder at or below the outermost one
	// to the path of that directory.
	depTop := map[string]string{}
	for _, p := range paths {
		if p == "" {
			continue
		}
		if top, ok := depTop[parentOf(p)]; ok {
			depTop[p] = top
			continue
		}
		d, ok := s.dependencyDir(baseOf(p))
		if !ok {
			continue
		}
		applies := !d.Conditional() || (d.ContainsProjects && strongBelowAll[p])
		if !applies {
			if pc, ok := cands[parentOf(p)]; ok {
				applies = contains(d.NextTo, strings.ToLower(pc.v.Type))
			}
		}
		if applies {
			depTop[p] = p
		}
	}

	// Candidates outside dependency directories are the only ones that count;
	// those inside tell what kind of packages the directory holds.
	strongBelow := map[string]bool{}
	depTypes := map[string]map[string]int{} // top dependency directory -> verdict types of the packages in it
	for p, c := range cands {
		if top, ok := depTop[p]; ok {
			if c.strong {
				if depTypes[top] == nil {
					depTypes[top] = map[string]int{}
				}
				depTypes[top][c.v.Type]++
			}
			delete(cands, p)
			continue
		}
		if c.strong {
			for a := parentOf(p); a != ""; a = parentOf(a) {
				strongBelow[a] = true
			}
		}
	}
	// The top dependency directories sitting directly in a folder.
	depsIn := map[string][]string{}
	for _, p := range paths {
		if top, ok := depTop[p]; ok && top == p && parentOf(p) != "" {
			depsIn[parentOf(p)] = append(depsIn[parentOf(p)], p)
		}
	}

	out := map[string]*Detection{}
	rootOf := map[string]string{}
	for _, p := range paths {
		if p == "" {
			continue
		}
		depName := ""
		if top, ok := depTop[p]; ok {
			depName = baseOf(top)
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
				out[p] = &Detection{Role: RoleInside, RootPath: r, DependencyDir: depName}
			}
			continue
		}
		switch {
		case isCand:
			v := c.v
			out[p] = &Detection{Role: RoleRoot, Verdict: &v, NeedsReview: v.Confidence == ConfidenceLow}
			rootOf[p] = p
		case len(depsIn[p]) > 0 && !strongBelow[p] && !s.SkipPath(p) && depName == "":
			v := s.dependencyVerdict(depsIn[p], depTypes)
			out[p] = &Detection{Role: RoleRoot, Verdict: &v, NeedsReview: true, ReviewReason: ReasonDependencyDirWithoutManifest}
			rootOf[p] = p
		case depName != "":
			out[p] = &Detection{DependencyDir: depName}
		}
	}
	return out
}

// dependencyVerdict is the low-confidence verdict of a folder known only by the
// dependency directories in it: the kind of packages found below them (the
// most frequent project type), else what the directories suggest, else unknown.
func (s *Set) dependencyVerdict(dirs []string, depTypes map[string]map[string]int) Verdict {
	counts := map[string]int{}
	var keys []string
	for _, d := range dirs {
		keys = append(keys, Key(baseOf(d), true))
		for t, n := range depTypes[d] {
			counts[t] += n
		}
	}
	sort.Strings(keys)
	typ := ""
	best := 0
	for t, n := range counts {
		if n > best || (n == best && t < typ) {
			typ, best = t, n
		}
	}
	if typ == "" {
		for _, d := range dirs {
			if e, ok := s.dependencyDir(baseOf(d)); ok && e.Type != "" && (typ == "" || e.Type < typ) {
				typ = e.Type
			}
		}
	}
	if typ == "" {
		typ = "unknown"
	}
	return Verdict{Type: typ, Category: CategoryCode, Confidence: ConfidenceLow, Markers: keys}
}

// Hash fingerprints the table (rules and skipped directories): detection
// results are only valid for the table that produced them.
func (s *Set) Hash() string {
	rules := s.Rules()
	sort.Slice(rules, func(i, j int) bool { return rules[i].ID < rules[j].ID })
	b, _ := json.Marshal(struct {
		Rules []Rule          `json:"rules"`
		Skip  []string        `json:"skip"`
		Deps  []DependencyDir `json:"dependency_dirs"`
	}{rules, s.SkipDirs(), s.DependencyDirs()})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:16])
}
