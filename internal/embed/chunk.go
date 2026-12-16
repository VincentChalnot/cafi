package embed

// Span is a piece of a block, in characters (runes) from its start.
type Span struct{ Start, End int }

// Chunks cuts text into spans of at most max characters overlapping by overlap,
// preferring to end at a paragraph break, then a line or sentence end, then a
// space, so chunks do not stop in the middle of a word. A text that fits is one
// span. Chunks never extend beyond the text: they never cross blocks, because
// the caller cuts one block at a time.
func Chunks(text string, max, overlap int) []Span {
	r := []rune(text)
	n := len(r)
	if n <= max {
		if n == 0 {
			return nil
		}
		return []Span{{0, n}}
	}
	var out []Span
	for start := 0; start < n; {
		end := min(start+max, n)
		if end < n {
			end = breakPoint(r, start, end, max)
		}
		out = append(out, Span{start, end})
		if end >= n {
			break
		}
		next := end - overlap
		if next <= start {
			next = end
		}
		start = next
	}
	return out
}

// breakPoint looks for a good place to cut in the last quarter of the window.
func breakPoint(r []rune, start, end, max int) int {
	floor := end - max/4
	if floor <= start {
		floor = start + 1
	}
	best := func(match func(i int) bool) int {
		for i := end; i > floor; i-- {
			if match(i) {
				return i
			}
		}
		return -1
	}
	// A cut at i keeps r[:i] and starts the next chunk at r[i-overlap...].
	if i := best(func(i int) bool { return i >= 2 && r[i-1] == '\n' && r[i-2] == '\n' }); i > 0 {
		return i
	}
	if i := best(func(i int) bool {
		return r[i-1] == '\n' || (i >= 2 && (r[i-2] == '.' || r[i-2] == '!' || r[i-2] == '?') && r[i-1] == ' ')
	}); i > 0 {
		return i
	}
	if i := best(func(i int) bool { return r[i-1] == ' ' || r[i-1] == '\t' }); i > 0 {
		return i
	}
	return end
}

// Slice returns the text of a span.
func Slice(text []rune, s Span) string { return string(text[s.Start:s.End]) }
