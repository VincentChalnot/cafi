package main

import (
	"testing"

	"github.com/VincentChalnot/cafi/internal/aiconfig"
)

func TestSelectMethods(t *testing.T) {
	all := []aiconfig.EvalMethod{{Name: "a"}, {Name: "b"}, {Name: "c"}}
	if got, err := selectMethods(all, ""); err != nil || len(got) != 3 {
		t.Fatalf("all: %v %v", got, err)
	}
	if got, err := selectMethods(all, "c, a"); err != nil || len(got) != 2 || got[0].Name != "a" || got[1].Name != "c" {
		t.Fatalf("two: %v %v", got, err)
	}
	for _, bad := range []string{"a", "a,zzz", "x,y"} {
		if _, err := selectMethods(all, bad); err == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
}
