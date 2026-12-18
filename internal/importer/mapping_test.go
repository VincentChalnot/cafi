package importer

import "testing"

func TestMapper(t *testing.T) {
	cases := []struct {
		name string
		maps []string
		in   string
		want string
		ok   bool
	}{
		{"no mapping: relative as is", nil, "Docs/a.txt", "Docs/a.txt", true},
		{"no mapping: leading slash dropped", nil, "/Docs/a.txt", "Docs/a.txt", true},
		{"strip a container prefix", []string{"/mnt/media/homes/vincent="}, "/mnt/media/homes/vincent/Photos/a.jpg", "Photos/a.jpg", true},
		{"replace a prefix", []string{"/library=Photos"}, "/library/2020/a.jpg", "Photos/2020/a.jpg", true},
		{"outside every prefix", []string{"/mnt/media/homes/vincent="}, "/usr/src/app/upload/a.jpg", "", false},
		{"whole components only", []string{"/mnt/a="}, "/mnt/ab/x.jpg", "", false},
		{"the prefix itself is not a file", []string{"/mnt/a="}, "/mnt/a", "", false},
		{"longest prefix wins", []string{"/mnt=Other", "/mnt/media/homes/vincent="}, "/mnt/media/homes/vincent/x", "x", true},
		{"trailing slashes in the spec", []string{"/mnt/a/=Photos/"}, "/mnt/a/x", "Photos/x", true},
		{"backslashes", nil, `Docs\a.txt`, "Docs/a.txt", true},
		{"empty path", nil, "", "", false},
	}
	for _, c := range cases {
		maps, err := ParseMaps(c.maps)
		if err != nil {
			t.Fatal(err)
		}
		got, ok := NewMapper(maps).Map(c.in)
		if got != c.want || ok != c.ok {
			t.Errorf("%s: Map(%q) = %q, %v; want %q, %v", c.name, c.in, got, ok, c.want, c.ok)
		}
	}
	if _, err := ParseMaps([]string{"nosign"}); err == nil {
		t.Error("a mapping without '=' must be rejected")
	}
}
