package authz

import (
	"strings"
	"testing"
)

func perms(ps ...Perm) []Perm { return ps }

func TestEvaluation(t *testing.T) {
	// source 1: owned. source 2: group grant on everything, a hole on Perso, content only under Docs.
	s := Compile(7, []int{1}, []Grant{
		{SourceID: 2, Prefix: "", Perms: perms(Browse)},
		{SourceID: 2, Prefix: "Docs", Perms: perms(Content)},
		{SourceID: 2, Prefix: "Perso", Deny: true, Perms: All},
		{SourceID: 2, Prefix: "Docs/Medical", Deny: true, Perms: perms(Content)},
		{SourceID: 3, Prefix: "Shared/Photos", Perms: perms(Browse, Decide)},
	}, nil, false)

	cases := []struct {
		p    Perm
		src  int
		path string
		want bool
	}{
		{Admin, 1, "anything/at/all", true},
		{Browse, 2, "", true},
		{Browse, 2, "Docs/Invoices", true},
		{Browse, 2, "Perso", false},
		{Browse, 2, "Perso/Letters/2020", false},
		{Browse, 2, "Personal", true}, // whole path elements: Perso is not Personal
		{Content, 2, "Docs/Invoices", true},
		{Content, 2, "Docs", true},
		{Browse, 2, "Docs/Medical", true},     // a content-only deny leaves names visible
		{Content, 2, "Docs/Medical/x", false}, // and hides content
		{Content, 2, "Photos", false},
		{Decide, 2, "Docs", false},
		{Browse, 3, "", false}, // an allow under a prefix does not show the root
		{Browse, 3, "Shared", false},
		{Browse, 3, "Shared/Photos/2020", true},
		{Decide, 3, "Shared/Photos", true},
		{Browse, 4, "", false},
	}
	for _, c := range cases {
		if got := s.Can(c.p, c.src, c.path); got != c.want {
			t.Errorf("Can(%s, %d, %q) = %v, want %v", c.p, c.src, c.path, got, c.want)
		}
	}
	if got := s.Roots(Browse, 3); len(got) != 1 || got[0] != "Shared/Photos" {
		t.Errorf("roots of source 3: %v", got)
	}
	if got := s.Holes(Browse, 2); len(got) != 1 || got[0] != "Perso" {
		t.Errorf("holes of source 2 for browse: %v (the content-only deny is not a hole of the tree)", got)
	}
	if got := s.Holes(Content, 2); len(got) != 1 || got[0] != "Docs/Medical" { // Perso is outside the only content root
		t.Errorf("holes of source 2 for content: %v", got)
	}
	if !s.Full(Browse, 1) || s.Full(Browse, 2) || s.Full(Browse, 3) {
		t.Errorf("full: %v %v %v", s.Full(Browse, 1), s.Full(Browse, 2), s.Full(Browse, 3))
	}
	if got := s.Sources(Browse); len(got) != 3 {
		t.Errorf("sources: %v", got)
	}
	if got := s.Sources(Decide); len(got) != 2 {
		t.Errorf("sources with decide: %v", got)
	}
}

func TestDenyWinsOverEveryAllow(t *testing.T) {
	s := Compile(1, nil, []Grant{
		{SourceID: 1, Prefix: "A", Perms: perms(Browse)},
		{SourceID: 1, Prefix: "A/B", Perms: perms(Browse, Content)},
		{SourceID: 1, Prefix: "A/B", Deny: true, Perms: perms(Browse)},
	}, nil, false)
	if s.Can(Browse, 1, "A/B") || s.Can(Content, 1, "A/B/C") || !s.Can(Browse, 1, "A/X") {
		t.Error("a deny must beat the more specific allow")
	}
	// A deny above the only allow hides it: no root remains.
	s = Compile(1, nil, []Grant{
		{SourceID: 1, Prefix: "A/B", Perms: perms(Browse)},
		{SourceID: 1, Prefix: "A", Deny: true, Perms: All},
	}, nil, false)
	if len(s.Roots(Browse, 1)) != 0 || len(s.Sources(Browse)) != 0 || !s.IsEmpty() {
		t.Errorf("roots %v", s.Roots(Browse, 1))
	}
}

func TestNarrowingOnlyReduces(t *testing.T) {
	grants := []Grant{{SourceID: 1, Prefix: "Docs", Perms: perms(Browse, Content, Decide)}}
	owned := []int{9}
	// A token narrowed to a sub-folder and fewer permissions.
	s := Compile(1, owned, grants, []Narrow{{SourceID: 1, Prefix: "Docs/2024", Perms: perms(Browse)}}, false)
	if !s.Can(Browse, 1, "Docs/2024/x") || s.Can(Browse, 1, "Docs/2023") || s.Can(Content, 1, "Docs/2024") || s.Can(Decide, 1, "Docs/2024") {
		t.Error("the narrowing did not reduce")
	}
	// A narrowing cannot widen: asking for the whole source gives what the grant gives.
	s = Compile(1, owned, grants, []Narrow{{SourceID: 1, Prefix: "", Perms: All}}, false)
	if s.Can(Browse, 1, "Other") || !s.Can(Decide, 1, "Docs/x") || s.Can(Admin, 1, "Docs") {
		t.Error("the narrowing widened the grant")
	}
	// Sources the token does not name are gone, owned ones included.
	if s.Can(Browse, 9, "") {
		t.Error("an unnamed source stayed visible to a narrowed token")
	}
	// A narrowed token with no entry at all sees nothing.
	if !Compile(1, owned, grants, []Narrow{}, false).IsEmpty() {
		t.Error("an empty narrowing is not 'no narrowing'")
	}
	// read tokens never get more than browse and content.
	r := Compile(1, owned, grants, nil, true)
	if r.Can(Decide, 1, "Docs") || r.Can(Admin, 9, "") || !r.Can(Content, 9, "x") {
		t.Error("read cap")
	}
}

func TestCond(t *testing.T) {
	var args []any
	bind := func(v any) string { args = append(args, v); return "$" + string(rune('0'+len(args))) }
	if got := (Scope{}).Cond(Browse, bind, "s.id", "f.path"); got != "FALSE" {
		t.Errorf("empty scope: %q", got)
	}
	s := Compile(1, []int{1, 2}, nil, nil, false)
	args = nil
	if got := s.Cond(Browse, bind, "s.id", "f.path"); got != "s.id = ANY($1)" || len(args) != 1 {
		t.Errorf("whole sources: %q %v", got, args)
	}
	s = Compile(1, []int{1}, []Grant{
		{SourceID: 2, Perms: perms(Browse)},
		{SourceID: 2, Prefix: "Perso", Deny: true, Perms: All},
		{SourceID: 2, Prefix: "Per_o", Deny: true, Perms: All},
	}, nil, false)
	args = nil
	got := s.Cond(Browse, bind, "s.id", "f.path")
	if !strings.Contains(got, "s.id = ANY(") || !strings.Contains(got, "NOT") || strings.Count(got, "f.path LIKE") != 2 {
		t.Errorf("hole: %q", got)
	}
	// LIKE metacharacters in a prefix are escaped: Per_o must not match Perso.
	found := false
	for _, a := range args {
		if a == `Per\_o/%` {
			found = true
		}
	}
	if !found {
		t.Errorf("prefix not escaped: %v", args)
	}
}
