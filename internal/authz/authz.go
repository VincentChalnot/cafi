// Package authz decides what a caller may see and do (spec 11 §1, §5).
//
// A Scope is compiled once per request from the caller's grants, the implicit
// admin grant of the owner of a source, and the narrowing of the credential. It
// is a value every data-layer function that returns user-visible rows takes, and
// it is expressed in SQL (Scope.Cond), never as a filter applied to fetched rows:
// pagination, counts and aggregates are right, and a query that forgets the scope
// does not compile.
package authz

import (
	"fmt"
	"slices"
	"sort"
	"strings"
)

// Perm is one permission.
type Perm string

// The whole vocabulary (spec 11 §1).
const (
	Browse  Perm = "browse"  // names, paths, statistics, verdicts, projects, clusters
	Content Perm = "content" // extracted text, excerpts, previews; implies Browse
	Decide  Perm = "decide"  // human decisions, validations, taxonomy edits
	Plan    Perm = "plan"    // tidy plans
	Approve Perm = "approve" // approving a plan revision; implied by nothing
	Admin   Perm = "admin"   // sources, grants, groups, users, tokens, audit
)

// All lists every permission.
var All = []Perm{Browse, Content, Decide, Plan, Approve, Admin}

// ParsePerm validates a permission name.
func ParsePerm(s string) (Perm, error) {
	p := Perm(strings.TrimSpace(s))
	if !slices.Contains(All, p) {
		return "", fmt.Errorf("unknown permission %q (browse, content, decide, plan, approve, admin)", s)
	}
	return p, nil
}

// Roles are presets of permissions (spec 11 §1).
var Roles = map[string][]Perm{
	"viewer":   {Browse},
	"reader":   {Browse, Content},
	"curator":  {Browse, Content, Decide, Plan},
	"approver": {Browse, Content, Decide, Plan, Approve},
	"admin":    All,
}

type permSet uint8

func bit(p Perm) permSet {
	i := slices.Index(All, p)
	if i < 0 {
		return 0
	}
	return 1 << i
}

func setOf(ps []Perm) permSet {
	var s permSet
	for _, p := range ps {
		s |= bit(p)
	}
	return s
}

func (s permSet) has(p Perm) bool { return s&bit(p) != 0 }

// allowSet: content implies browse on the same subtree.
func allowSet(ps []Perm) permSet {
	s := setOf(ps)
	if s.has(Content) {
		s |= bit(Browse)
	}
	return s
}

// denySet: denying browse denies content (there is no content without names).
func denySet(ps []Perm) permSet {
	s := setOf(ps)
	if s.has(Browse) {
		s |= bit(Content)
	}
	return s
}

// Grant is one row of grants, for a user or one of their groups.
type Grant struct {
	SourceID int
	Prefix   string // whole path elements; "" is the whole source
	Deny     bool
	Perms    []Perm
}

// Narrow restricts a credential (a web token) to a part of what its user has.
type Narrow struct {
	SourceID int    `json:"source_id"`
	Prefix   string `json:"prefix"`
	Perms    []Perm `json:"permissions"`
}

type rule struct {
	prefix string
	perms  permSet
}

type srcRules struct {
	allow, deny []rule
}

// Scope is what a caller may reach. The zero value reaches nothing.
type Scope struct {
	UserID int
	srcs   map[int]*srcRules
	narrow []Narrow
}

// Clean normalises a path prefix: no leading or trailing slash.
func Clean(p string) string { return strings.Trim(p, "/") }

func covers(prefix, path string) bool {
	return prefix == "" || path == prefix || strings.HasPrefix(path, prefix+"/")
}

// Compile builds a scope. owned are the sources the user owns (implicit admin on
// the whole source). narrow, when non-nil, intersects the result: a credential can
// only reduce what its user has. readOnly caps the permissions at browse and
// content (a "read" web token).
func Compile(userID int, owned []int, grants []Grant, narrow []Narrow, readOnly bool) Scope {
	s := Scope{UserID: userID, srcs: map[int]*srcRules{}, narrow: narrow}
	get := func(id int) *srcRules {
		if s.srcs[id] == nil {
			s.srcs[id] = &srcRules{}
		}
		return s.srcs[id]
	}
	for _, id := range owned {
		get(id).allow = append(get(id).allow, rule{"", setOf(All)})
	}
	for _, g := range grants {
		r := get(g.SourceID)
		if g.Deny {
			r.deny = append(r.deny, rule{Clean(g.Prefix), denySet(g.Perms)})
		} else {
			r.allow = append(r.allow, rule{Clean(g.Prefix), allowSet(g.Perms)})
		}
	}
	if readOnly {
		cap := bit(Browse) | bit(Content)
		for _, r := range s.srcs {
			for i := range r.allow {
				r.allow[i].perms &= cap
			}
		}
	}
	if narrow != nil {
		for id, r := range s.srcs {
			var kept []rule
			for _, a := range r.allow {
				for _, n := range narrow {
					if n.SourceID != id {
						continue
					}
					np := Clean(n.Prefix)
					var prefix string
					switch {
					case covers(a.prefix, np):
						prefix = np
					case covers(np, a.prefix):
						prefix = a.prefix
					default:
						continue
					}
					if perms := a.perms & allowSet(n.Perms); perms != 0 {
						kept = append(kept, rule{prefix, perms})
					}
				}
			}
			r.allow = kept
		}
	}
	for id, r := range s.srcs {
		if len(r.allow) == 0 {
			delete(s.srcs, id)
		}
	}
	return s
}

// Unrestricted means the authenticated credential is not narrowed by source,
// prefix or permission. The token's read-only ceiling still applies.
func (s Scope) Unrestricted() bool { return s.UserID > 0 && s.narrow == nil }

func (s Scope) ids() []int {
	out := make([]int, 0, len(s.srcs))
	for id := range s.srcs {
		out = append(out, id)
	}
	sort.Ints(out)
	return out
}

func prefixesOf(rs []rule, p Perm) []string {
	var out []string
	for _, r := range rs {
		if r.perms.has(p) {
			out = append(out, r.prefix)
		}
	}
	return out
}

// minimal drops the prefixes another one of the list covers, and duplicates.
func minimal(ps []string) []string {
	var out []string
	for i, p := range ps {
		redundant := false
		for j, q := range ps {
			if i != j && covers(q, p) && (q != p || j < i) {
				redundant = true
				break
			}
		}
		if !redundant {
			out = append(out, p)
		}
	}
	sort.Strings(out)
	return out
}

// Roots are the folders a source's visible tree starts at for p: the allowed
// prefixes, minimal, without those a deny covers. [""] is the whole source.
func (s Scope) Roots(p Perm, source int) []string {
	r := s.srcs[source]
	if r == nil {
		return nil
	}
	denies := minimal(prefixesOf(r.deny, p))
	var roots []string
	for _, a := range minimal(prefixesOf(r.allow, p)) {
		hidden := false
		for _, d := range denies {
			if covers(d, a) {
				hidden = true
			}
		}
		if !hidden {
			roots = append(roots, a)
		}
	}
	return roots
}

// Holes are the hidden subtrees strictly inside what a source shows for p:
// folders above them carry totals that must not count them.
func (s Scope) Holes(p Perm, source int) []string {
	r := s.srcs[source]
	if r == nil {
		return nil
	}
	roots := s.Roots(p, source)
	var holes []string
	for _, d := range minimal(prefixesOf(r.deny, p)) {
		for _, root := range roots {
			if d != root && covers(root, d) {
				holes = append(holes, d)
				break
			}
		}
	}
	return holes
}

// Full reports whether the whole source is visible for p, without any hole.
func (s Scope) Full(p Perm, source int) bool {
	roots := s.Roots(p, source)
	return len(roots) == 1 && roots[0] == "" && len(s.Holes(p, source)) == 0
}

// Sources are the sources with something visible for p, ascending.
func (s Scope) Sources(p Perm) []int {
	var out []int
	for _, id := range s.ids() {
		if len(s.Roots(p, id)) > 0 {
			out = append(out, id)
		}
	}
	return out
}

// FullSources are the sources entirely visible for p (no prefix, no hole).
func (s Scope) FullSources(p Perm) []int {
	var out []int
	for _, id := range s.ids() {
		if s.Full(p, id) {
			out = append(out, id)
		}
	}
	return out
}

// Can reports whether p is allowed on the folder at path of a source. A file is
// judged by its folder.
func (s Scope) Can(p Perm, source int, path string) bool {
	r := s.srcs[source]
	if r == nil {
		return false
	}
	path = Clean(path)
	ok := false
	for _, a := range r.allow {
		if a.perms.has(p) && covers(a.prefix, path) {
			ok = true
			break
		}
	}
	if !ok {
		return false
	}
	for _, d := range r.deny {
		if d.perms.has(p) && covers(d.prefix, path) {
			return false
		}
	}
	return true
}

// CanSomewhere reports whether p is allowed on anything.
func (s Scope) CanSomewhere(p Perm) bool { return len(s.Sources(p)) > 0 }

// IsEmpty reports whether nothing is visible at all.
func (s Scope) IsEmpty() bool { return !s.CanSomewhere(Browse) }

func escapeLike(s string) string {
	return strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(s)
}

// PrefixCond is "pathExpr is prefix or below it" for a non-empty prefix.
func PrefixCond(bind func(any) string, pathExpr, prefix string) string {
	return "(" + pathExpr + " = " + bind(prefix) + " OR " + pathExpr + " LIKE " + bind(escapeLike(prefix)+"/%") + ")"
}

func anyPrefix(bind func(any) string, pathExpr string, prefixes []string) string {
	parts := make([]string, len(prefixes))
	for i, p := range prefixes {
		parts[i] = PrefixCond(bind, pathExpr, p)
	}
	if len(parts) == 1 {
		return parts[0]
	}
	return "(" + strings.Join(parts, " OR ") + ")"
}

// Cond is the SQL condition "this row is visible for p": srcExpr is the source id
// column, pathExpr the folder path (folders.path, file_paths.folder). bind adds a
// parameter and returns its placeholder. Whole sources are one `= ANY($n)`; a
// source with a prefix grant or a hole gets its own clause. With nothing
// visible it is FALSE.
func (s Scope) Cond(p Perm, bind func(any) string, srcExpr, pathExpr string) string {
	var full []int32
	var parts []string
	for _, id := range s.ids() {
		r := s.srcs[id]
		denies := minimal(prefixesOf(r.deny, p))
		if slices.Contains(denies, "") {
			continue
		}
		allows := minimal(prefixesOf(r.allow, p))
		if len(allows) == 0 {
			continue
		}
		wholeAllowed := allows[0] == ""
		if wholeAllowed && len(denies) == 0 {
			full = append(full, int32(id))
			continue
		}
		clause := srcExpr + " = " + bind(int32(id))
		if !wholeAllowed {
			clause += " AND " + anyPrefix(bind, pathExpr, allows)
		}
		if len(denies) > 0 {
			clause += " AND NOT " + anyPrefix(bind, pathExpr, denies)
		}
		parts = append(parts, "("+clause+")")
	}
	if len(full) > 0 {
		parts = append([]string{srcExpr + " = ANY(" + bind(full) + ")"}, parts...)
	}
	switch len(parts) {
	case 0:
		return "FALSE"
	case 1:
		return parts[0]
	}
	return "(" + strings.Join(parts, " OR ") + ")"
}

// SourceCond is the condition "the source has something visible for p".
func (s Scope) SourceCond(p Perm, bind func(any) string, srcExpr string) string {
	ids := make([]int32, 0)
	for _, id := range s.Sources(p) {
		ids = append(ids, int32(id))
	}
	if len(ids) == 0 {
		return "FALSE"
	}
	return srcExpr + " = ANY(" + bind(ids) + ")"
}
