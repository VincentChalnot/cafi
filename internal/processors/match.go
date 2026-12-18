package processors

import (
	"path"
	"sort"
	"strings"
)

func sortProcessors(ps []*Processor) {
	sort.SliceStable(ps, func(i, j int) bool {
		if ps[i].Priority != ps[j].Priority {
			return ps[i].Priority < ps[j].Priority
		}
		return ps[i].Code < ps[j].Code
	})
}

// Subject is what matching needs to know about a blob.
type Subject struct {
	MIME     string
	Size     int64
	Filename string
}

func mimeBase(m string) string {
	m = strings.ToLower(strings.TrimSpace(m))
	if i := strings.IndexByte(m, ';'); i >= 0 {
		m = strings.TrimSpace(m[:i])
	}
	return m
}

// Matches reports whether the processor applies to a blob: its MIME type or
// extension is claimed, its extension is not excluded, and it is not above the
// processor's max_size.
func (p *Processor) Matches(s Subject) bool {
	if !p.IsEnabled() {
		return false
	}
	if p.MaxSize > 0 && s.Size > int64(p.MaxSize) {
		return false
	}
	ext := strings.ToLower(path.Ext(s.Filename))
	for _, e := range p.ExcludeExtension {
		if e == ext {
			return false
		}
	}
	mt := mimeBase(s.MIME)
	for _, pat := range p.MatchMIME {
		if strings.HasSuffix(pat, "/*") {
			if strings.HasPrefix(mt, strings.TrimSuffix(pat, "*")) {
				return true
			}
		} else if pat == mt {
			return true
		}
	}
	for _, e := range p.MatchExtension {
		if e == ext {
			return true
		}
	}
	return false
}

// For returns the enabled processors that apply to the subject, in execution
// order.
func (c *Config) For(s Subject) []*Processor {
	var out []*Processor
	for _, p := range c.Enabled() {
		if p.Matches(s) {
			out = append(out, p)
		}
	}
	return out
}

// MaxBlobSize is the largest size any enabled processor accepts (0 when one
// has no limit).
func (c *Config) MaxBlobSize() int64 {
	var max int64
	for _, p := range c.Enabled() {
		if p.MaxSize == 0 {
			return 0
		}
		if int64(p.MaxSize) > max {
			max = int64(p.MaxSize)
		}
	}
	return max
}
