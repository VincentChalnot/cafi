package processors

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Block is a unit of extracted text: a page, a sheet, a segment, or the whole.
type Block struct {
	Index int
	Kind  string
	Label string
	Text  string
}

// cleanText makes extractor output safe for PostgreSQL: valid UTF-8, no NUL,
// no other control character but tab, newline and carriage return.
func cleanText(b []byte) string {
	s := string(bytes.ToValidUTF8(b, []byte("\uFFFD")))
	if !strings.ContainsFunc(s, func(r rune) bool { return r < 0x20 && r != '\n' && r != '\t' && r != '\r' && r != '\f' || r == 0x7f }) {
		return s
	}
	return strings.Map(func(r rune) rune {
		if r < 0x20 && r != '\n' && r != '\t' && r != '\r' && r != '\f' || r == 0x7f {
			return -1
		}
		return r
	}, s)
}

// SplitBlocks cuts extracted text into blocks. Empty blocks are dropped but
// keep their index, so block 6 of a page-split text is always page 7.
func SplitBlocks(text, mode, kind string) []Block {
	var parts []string
	switch {
	case mode == BlockFormfeed:
		parts = strings.Split(text, "\f")
	case strings.HasPrefix(mode, "lines:"):
		n, _ := strconv.Atoi(strings.TrimPrefix(mode, "lines:"))
		lines := strings.Split(text, "\n")
		for len(lines) > 0 {
			k := min(n, len(lines))
			parts = append(parts, strings.Join(lines[:k], "\n"))
			lines = lines[k:]
		}
	default:
		parts = []string{text}
	}
	var out []Block
	for i, p := range parts {
		if strings.TrimSpace(p) == "" {
			continue
		}
		b := Block{Index: i, Kind: kind, Text: strings.TrimSpace(p)}
		if kind == "page" {
			b.Label = fmt.Sprintf("page %d", i+1)
		}
		out = append(out, b)
	}
	return out
}

// Chars counts the characters of the blocks (runes, not bytes).
func Chars(blocks []Block) int {
	n := 0
	for _, b := range blocks {
		n += utf8.RuneCountInString(b.Text)
	}
	return n
}
