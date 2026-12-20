package main

import (
	"strings"
	"testing"
)

func TestParseUser(t *testing.T) {
	u, err := parseUser("alice::alice@example.org:Alice A:team,admins")
	if err != nil || u.Sub != "alice" || u.Username != "alice" || u.Email != "alice@example.org" || u.Name != "Alice A" || strings.Join(u.Groups, "|") != "team|admins" {
		t.Errorf("%+v %v", u, err)
	}
	for _, bad := range []string{"", "alice", "alice:a", ":a:b", "a:b:c:d:e:f"} {
		if _, err := parseUser(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

// It refuses to start without a client secret, an account and a redirect: no default that signs anyone in.
func TestRefusesToStartIncomplete(t *testing.T) {
	for _, args := range [][]string{
		{},
		{"-user", "a:a:a@x"},
		{"-client-secret", "s", "-user", "a:a:a@x"},
		{"-client-secret", "s", "-redirect-uri", "http://x/cb"},
	} {
		if err := run(args); err == nil {
			t.Errorf("%v started", args)
		}
	}
}
