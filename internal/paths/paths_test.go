package paths

import "testing"

func TestSplitPath(t *testing.T) {
	cases := []struct {
		in               string
		folder, filename string
	}{
		{"invoice.pdf", "", "invoice.pdf"},
		{"documents/invoice.pdf", "documents", "invoice.pdf"},
		{"documents/2024/invoice.pdf", "documents/2024", "invoice.pdf"},
		{"a/b/c/d.txt", "a/b/c", "d.txt"},
		// leading/trailing slashes are normalised away
		{"/documents/invoice.pdf", "documents", "invoice.pdf"},
		{"documents//invoice.pdf", "documents", "invoice.pdf"},
		{"documents/2024/", "documents", "2024"},
		// OS separators (Windows) collapse to '/'
		{"documents\\2024\\invoice.pdf", "documents/2024", "invoice.pdf"},
		{"\\documents\\invoice.pdf", "documents", "invoice.pdf"},
		// root file
		{"file.txt", "", "file.txt"},
		// degenerate: empty input stays empty
		{"", "", ""},
	}
	for _, c := range cases {
		folder, filename := SplitPath(c.in)
		if folder != c.folder || filename != c.filename {
			t.Errorf("SplitPath(%q) = (%q, %q); want (%q, %q)", c.in, folder, filename, c.folder, c.filename)
		}
	}
}

// TestSplitJoinRoundTrip is the acceptance property test from foundations §3:
// for any relative path, join(SplitPath(p)) == p once p is in canonical form,
// and splitting a canonical path is idempotent.
func TestSplitJoinRoundTrip(t *testing.T) {
	cases := []string{
		"invoice.pdf",
		"documents/invoice.pdf",
		"documents/2024/invoice-acme.pdf",
		"a/b/c/d/e/f.txt",
		"file with spaces.pdf",
		"weird_underscore-file.PDF",
	}
	for _, p := range cases {
		folder, filename := SplitPath(p)
		got := JoinPath(folder, filename)
		if got != p {
			t.Errorf("JoinPath(SplitPath(%q)) = %q; want %q", p, got, p)
		}
		// Idempotent: re-splitting the reconstructed path is stable.
		f2, fn2 := SplitPath(got)
		if f2 != folder || fn2 != filename {
			t.Errorf("re-split not idempotent for %q: got (%q,%q); want (%q,%q)", p, f2, fn2, folder, filename)
		}
	}
}

// TestNormalize ensures messy inputs collapse to canonical form, which is what
// the path-normalisation migration (00002) enforces on existing data.
func TestNormalize(t *testing.T) {
	cases := map[string]string{
		"documents/2024/":             "documents/2024",
		"/documents/2024/invoice.pdf": "documents/2024/invoice.pdf",
		"documents\\2024\\file.pdf":   "documents/2024/file.pdf",
	}
	for in, want := range cases {
		if got := Normalize(in); got != want {
			t.Errorf("Normalize(%q) = %q; want %q", in, got, want)
		}
	}
}
