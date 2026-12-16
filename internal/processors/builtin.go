package processors

import (
	"archive/zip"
	"bufio"
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"unicode/utf8"
)

// ErrNotApplicable is returned by a processor that looked at the file and found
// it is not what its name says (a ".docx" that is plain text): recorded as
// skipped, not as a failure.
var ErrNotApplicable = errors.New("not applicable")

// zipMaxEntry bounds the decompressed size of the XML part of a docx/odt:
// a zip bomb must not exhaust memory.
const zipMaxEntry = 64 << 20

func runBuiltin(p *Processor, in Input) (string, error) {
	switch p.Builtin {
	case "text":
		return builtinText(in.Path, int64(p.BuiltinMaxBytes), 0)
	case "head":
		return builtinText(in.Path, int64(p.BuiltinMaxBytes), p.BuiltinLines)
	case "docx":
		return zipXML(in.Path, "word/document.xml", wordText, int64(p.BuiltinMaxBytes))
	case "odt":
		return zipXML(in.Path, "content.xml", odfText, int64(p.BuiltinMaxBytes))
	}
	return "", fmt.Errorf("unknown builtin %q", p.Builtin)
}

// builtinText reads at most maxBytes of a text file (and maxLines lines when
// non-zero), refusing binary content.
func builtinText(file string, maxBytes int64, maxLines int) (string, error) {
	f, err := os.Open(file)
	if err != nil {
		return "", err
	}
	defer f.Close()
	buf, err := io.ReadAll(io.LimitReader(f, maxBytes))
	if err != nil {
		return "", err
	}
	if looksBinary(buf) {
		return "", fmt.Errorf("%w: binary content", ErrNotApplicable)
	}
	if maxLines > 0 {
		sc := bufio.NewScanner(bytes.NewReader(buf))
		sc.Buffer(make([]byte, 64<<10), 1<<20)
		var lines []string
		for sc.Scan() && len(lines) < maxLines {
			lines = append(lines, sc.Text())
		}
		return strings.Join(lines, "\n"), nil
	}
	// Do not cut a UTF-8 sequence at the byte limit.
	if int64(len(buf)) == maxBytes {
		for len(buf) > 0 && !utf8.Valid(buf) && !utf8.FullRune(buf[max(0, len(buf)-4):]) {
			buf = buf[:len(buf)-1]
		}
	}
	return string(buf), nil
}

// looksBinary: a NUL byte, or more than 2 % invalid UTF-8, in the first 8 KiB.
func looksBinary(b []byte) bool {
	if len(b) > 8192 {
		b = b[:8192]
	}
	if bytes.IndexByte(b, 0) >= 0 {
		return true
	}
	bad := 0
	for i := 0; i < len(b); {
		r, n := utf8.DecodeRune(b[i:])
		if r == utf8.RuneError && n == 1 {
			// A multi-byte sequence cut at the window's end is not binary.
			if !utf8.FullRune(b[i:]) {
				break
			}
			bad++
		}
		i += n
	}
	return len(b) > 0 && bad*50 > len(b)
}

func zipXML(file, entry string, extract func(io.Reader) (string, error), maxBytes int64) (string, error) {
	zr, err := zip.OpenReader(file)
	if err != nil {
		return "", fmt.Errorf("%w: not a zip archive", ErrNotApplicable)
	}
	defer zr.Close()
	for _, f := range zr.File {
		if f.Name != entry {
			continue
		}
		rc, err := f.Open()
		if err != nil {
			return "", err
		}
		defer rc.Close()
		text, err := extract(io.LimitReader(rc, zipMaxEntry))
		if err != nil {
			return "", err
		}
		if int64(len(text)) > maxBytes {
			text = strings.ToValidUTF8(text[:maxBytes], "")
		}
		return text, nil
	}
	return "", fmt.Errorf("%w: no %s in the archive", ErrNotApplicable, entry)
}

// wordText extracts the text of a WordprocessingML document.xml: paragraphs
// end with a newline, tabs and breaks are kept.
func wordText(r io.Reader) (string, error) {
	return xmlText(r, map[string]bool{"t": true}, map[string]string{"p": "\n"},
		map[string]string{"tab": "\t", "br": "\n", "cr": "\n"})
}

// odfText extracts the text of an OpenDocument content.xml.
func odfText(r io.Reader) (string, error) {
	return xmlText(r, map[string]bool{"p": true, "h": true}, map[string]string{"p": "\n", "h": "\n"},
		map[string]string{"tab": "\t", "line-break": "\n", "s": " "})
}

// xmlText walks the XML tokens and keeps the character data found inside the
// textElems; elements of "ends" add their string when they end (paragraphs),
// those of "empties" when they start (<w:tab/>).
func xmlText(r io.Reader, textElems map[string]bool, ends, empties map[string]string) (string, error) {
	dec := xml.NewDecoder(r)
	dec.Strict = false
	var sb strings.Builder
	depth := 0
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return "", fmt.Errorf("%w: %v", ErrNotApplicable, err)
		}
		switch t := tok.(type) {
		case xml.StartElement:
			if textElems[t.Name.Local] {
				depth++
			}
			if s, ok := empties[t.Name.Local]; ok {
				sb.WriteString(s)
			}
		case xml.EndElement:
			if textElems[t.Name.Local] {
				depth--
			}
			if s, ok := ends[t.Name.Local]; ok {
				sb.WriteString(s)
			}
		case xml.CharData:
			if depth > 0 {
				sb.Write(t)
			}
		}
	}
	return sb.String(), nil
}
