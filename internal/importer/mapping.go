package importer

import (
	"fmt"
	"sort"
	"strings"
)

// PrefixMap rewrites the beginning of an external path. The external tool saw
// the files under one prefix (an Immich container path such as
// /mnt/media/homes/vincent, a sist2 scan root), the Cafi source under another:
// From is replaced by To. Both are compared and written on whole path
// components. To may be empty (the prefix is the source root).
type PrefixMap struct {
	From string `json:"from"`
	To   string `json:"to"`
}

// Mapper turns external paths into source-relative paths.
type Mapper struct {
	maps []PrefixMap // longest From first
}

// ParseMaps parses "FROM=TO" specifications (the --map-prefix flag).
func ParseMaps(specs []string) ([]PrefixMap, error) {
	out := make([]PrefixMap, 0, len(specs))
	for _, s := range specs {
		from, to, ok := strings.Cut(s, "=")
		if !ok {
			return nil, fmt.Errorf("invalid prefix mapping %q: want FROM=TO (TO may be empty)", s)
		}
		out = append(out, PrefixMap{From: from, To: to})
	}
	return out, nil
}

// NewMapper builds a mapper. Without any mapping, paths are only normalised
// (backslashes, leading slash): the external paths are then taken as relative
// to the source root. With mappings, a path outside every From prefix does
// not belong to the source and is not mapped.
func NewMapper(maps []PrefixMap) *Mapper {
	m := &Mapper{maps: make([]PrefixMap, len(maps))}
	for i, pm := range maps {
		m.maps[i] = PrefixMap{From: clean(pm.From), To: clean(pm.To)}
	}
	sort.SliceStable(m.maps, func(i, j int) bool { return len(m.maps[i].From) > len(m.maps[j].From) })
	return m
}

// Maps returns the mappings as configured (for provenance).
func (m *Mapper) Maps() []PrefixMap { return m.maps }

// Map returns the source-relative path of an external path, or ok=false when
// the path is outside every configured prefix or names the root itself.
func (m *Mapper) Map(p string) (rel string, ok bool) {
	p = clean(p)
	if len(m.maps) == 0 {
		return p, p != ""
	}
	for _, pm := range m.maps {
		var rest string
		switch {
		case pm.From == "":
			rest = p
		case p == pm.From:
			rest = ""
		case strings.HasPrefix(p, pm.From+"/"):
			rest = p[len(pm.From)+1:]
		default:
			continue
		}
		switch {
		case pm.To == "":
			rel = rest
		case rest == "":
			rel = pm.To
		default:
			rel = pm.To + "/" + rest
		}
		return rel, rel != ""
	}
	return "", false
}

// clean normalises separators and trims surrounding slashes. It does not
// resolve "." or ".." (paths come from tools that already did).
func clean(p string) string {
	p = strings.ReplaceAll(p, "\\", "/")
	return strings.Trim(p, "/")
}
