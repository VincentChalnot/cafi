package fixtures

import (
	"bytes"
	"compress/zlib"
	"fmt"
	"strings"
	"unicode"
)

// pdfBuilder assembles a minimal, valid PDF 1.4 document. Objects are numbered
// in creation order and the cross-reference table is computed from real byte
// offsets.
type pdfBuilder struct {
	objs [][]byte
}

// add appends an object body (without the "n 0 obj" wrapper) and returns its
// number.
func (p *pdfBuilder) add(body []byte) int {
	p.objs = append(p.objs, body)
	return len(p.objs)
}

func (p *pdfBuilder) reserve() int {
	p.objs = append(p.objs, nil)
	return len(p.objs)
}

func (p *pdfBuilder) set(n int, body []byte) { p.objs[n-1] = body }

func (p *pdfBuilder) stream(dict string, data []byte) []byte {
	var b bytes.Buffer
	fmt.Fprintf(&b, "<< %s /Length %d >>\nstream\n", dict, len(data))
	b.Write(data)
	b.WriteString("\nendstream")
	return b.Bytes()
}

func (p *pdfBuilder) bytes(root int) []byte {
	var b bytes.Buffer
	b.WriteString("%PDF-1.4\n%\xe2\xe3\xcf\xd3\n")
	offsets := make([]int, len(p.objs))
	for i, o := range p.objs {
		offsets[i] = b.Len()
		fmt.Fprintf(&b, "%d 0 obj\n", i+1)
		b.Write(o)
		b.WriteString("\nendobj\n")
	}
	xref := b.Len()
	fmt.Fprintf(&b, "xref\n0 %d\n0000000000 65535 f \n", len(p.objs)+1)
	for _, off := range offsets {
		fmt.Fprintf(&b, "%010d 00000 n \n", off)
	}
	fmt.Fprintf(&b, "trailer\n<< /Size %d /Root %d 0 R >>\nstartxref\n%d\n%%%%EOF\n", len(p.objs)+1, root, xref)
	return b.Bytes()
}

// winAnsi converts text to WinAnsiEncoding (cp1252 subset) and escapes PDF
// string delimiters.
func winAnsi(s string) []byte {
	var out []byte
	for _, r := range s {
		switch {
		case r == '€':
			out = append(out, 0x80)
		case r == '’':
			out = append(out, '\'')
		case r < 0x100:
			if r == '(' || r == ')' || r == '\\' {
				out = append(out, '\\')
			}
			out = append(out, byte(r))
		default:
			out = append(out, '?')
		}
	}
	return out
}

// textPDF renders pages of text lines with a real text layer (Helvetica).
func textPDF(pages [][]string) []byte {
	p := &pdfBuilder{}
	catalog := p.reserve()
	pagesObj := p.reserve()
	font := p.add([]byte("<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica /Encoding /WinAnsiEncoding >>"))
	var kids []string
	for _, lines := range pages {
		var cs bytes.Buffer
		cs.WriteString("BT\n/F1 11 Tf\n14 TL\n50 780 Td\n")
		for _, l := range lines {
			cs.WriteString("(")
			cs.Write(winAnsi(l))
			cs.WriteString(") '\n")
		}
		cs.WriteString("ET\n")
		content := p.add(p.stream("", cs.Bytes()))
		page := p.add([]byte(fmt.Sprintf(
			"<< /Type /Page /Parent %d 0 R /MediaBox [0 0 595 842] /Resources << /Font << /F1 %d 0 R >> >> /Contents %d 0 R >>",
			pagesObj, font, content)))
		kids = append(kids, fmt.Sprintf("%d 0 R", page))
	}
	p.set(pagesObj, []byte(fmt.Sprintf("<< /Type /Pages /Kids [%s] /Count %d >>", strings.Join(kids, " "), len(pages))))
	p.set(catalog, []byte(fmt.Sprintf("<< /Type /Catalog /Pages %d 0 R >>", pagesObj)))
	return p.bytes(catalog)
}

// Scan geometry: A4 at 300 dpi, glyphs on a 5x7 grid scaled by 8.
const (
	scanW, scanH   = 2480, 3508
	glyphScale     = 8
	glyphAdvance   = 6 * glyphScale
	glyphLineAdv   = 12 * glyphScale
	scanMarginX    = 240
	scanMarginY    = 280
	scanCharsLine  = (scanW - 2*scanMarginX) / glyphAdvance
	scanLinesPage  = (scanH - 2*scanMarginY) / glyphLineAdv
	scanBlackLevel = 20
)

// scanPDF renders pages of text into raster images (a 5x7 bitmap font) and
// embeds each as the only content of a page: the document has no text layer
// and needs OCR. Text is upper-cased and stripped of accents.
func scanPDF(pages [][]string) []byte {
	p := &pdfBuilder{}
	catalog := p.reserve()
	pagesObj := p.reserve()
	var kids []string
	for _, lines := range pages {
		pix := make([]byte, scanW*scanH)
		for i := range pix {
			pix[i] = 0xFF
		}
		for li, line := range lines {
			if li >= scanLinesPage {
				break
			}
			for ci, r := range []rune(asciiUpper(line)) {
				if ci >= scanCharsLine {
					break
				}
				drawGlyph(pix, r, scanMarginX+ci*glyphAdvance, scanMarginY+li*glyphLineAdv)
			}
		}
		blur(pix, scanW, scanH, 3)
		var z bytes.Buffer
		zw := zlib.NewWriter(&z)
		_, _ = zw.Write(pix)
		_ = zw.Close()
		img := p.add(p.stream(fmt.Sprintf(
			"/Type /XObject /Subtype /Image /Width %d /Height %d /ColorSpace /DeviceGray /BitsPerComponent 8 /Filter /FlateDecode",
			scanW, scanH), z.Bytes()))
		content := p.add(p.stream("", []byte("q 595 0 0 842 0 0 cm /Im0 Do Q\n")))
		page := p.add([]byte(fmt.Sprintf(
			"<< /Type /Page /Parent %d 0 R /MediaBox [0 0 595 842] /Resources << /XObject << /Im0 %d 0 R >> >> /Contents %d 0 R >>",
			pagesObj, img, content)))
		kids = append(kids, fmt.Sprintf("%d 0 R", page))
	}
	p.set(pagesObj, []byte(fmt.Sprintf("<< /Type /Pages /Kids [%s] /Count %d >>", strings.Join(kids, " "), len(pages))))
	p.set(catalog, []byte(fmt.Sprintf("<< /Type /Catalog /Pages %d 0 R >>", pagesObj)))
	return p.bytes(catalog)
}

// wrapScan upper-cases lines and wraps them on word boundaries so that no
// line exceeds what fits on a scanned page.
func wrapScan(lines []string) []string {
	var out []string
	for _, l := range lines {
		cur := ""
		for _, w := range strings.Fields(asciiUpper(l)) {
			switch {
			case cur == "":
				cur = w
			case len(cur)+1+len(w) <= scanCharsLine:
				cur += " " + w
			default:
				out = append(out, cur)
				cur = w
			}
		}
		out = append(out, cur)
	}
	return out
}

// blur applies a separable box blur of the given radius, which rounds the
// corners of the blocky bitmap font so that OCR engines read it like print.
func blur(pix []byte, w, h, radius int) {
	tmp := make([]byte, len(pix))
	n := 2*radius + 1
	for y := range h {
		row := pix[y*w : (y+1)*w]
		out := tmp[y*w : (y+1)*w]
		sum := 0
		for x := -radius; x <= radius; x++ {
			sum += int(row[min(max(x, 0), w-1)])
		}
		for x := range w {
			out[x] = byte(sum / n)
			sum += int(row[min(x+radius+1, w-1)]) - int(row[max(x-radius, 0)])
		}
	}
	for x := range w {
		sum := 0
		for y := -radius; y <= radius; y++ {
			sum += int(tmp[min(max(y, 0), h-1)*w+x])
		}
		for y := range h {
			pix[y*w+x] = byte(sum / n)
			sum += int(tmp[min(y+radius+1, h-1)*w+x]) - int(tmp[max(y-radius, 0)*w+x])
		}
	}
}

func drawGlyph(pix []byte, r rune, x0, y0 int) {
	g, ok := glyphs[r]
	if !ok {
		return
	}
	for row := range 7 {
		for col := range 5 {
			if g[row]&(1<<(4-col)) == 0 {
				continue
			}
			for dy := range glyphScale {
				for dx := range glyphScale {
					pix[(y0+row*glyphScale+dy)*scanW+x0+col*glyphScale+dx] = scanBlackLevel
				}
			}
		}
	}
}

var accentless = strings.NewReplacer(
	"é", "e", "è", "e", "ê", "e", "ë", "e", "à", "a", "â", "a", "ä", "a",
	"î", "i", "ï", "i", "ô", "o", "ö", "o", "ù", "u", "û", "u", "ü", "u",
	"ç", "c", "É", "E", "È", "E", "Ê", "E", "À", "A", "Ç", "C",
	"€", "EUR", "’", "'", "œ", "oe",
)

func asciiUpper(s string) string {
	return strings.Map(func(r rune) rune {
		if r < 0x80 {
			return unicode.ToUpper(r)
		}
		return -1
	}, accentless.Replace(s))
}

// glyphs is a 5x7 bitmap font: seven rows of five bits, most significant bit
// on the left.
var glyphs = map[rune][7]uint8{}

func init() {
	table := map[rune]string{
		'A':  "01110 10001 10001 11111 10001 10001 10001",
		'B':  "11110 10001 10001 11110 10001 10001 11110",
		'C':  "01110 10001 10000 10000 10000 10001 01110",
		'D':  "11110 10001 10001 10001 10001 10001 11110",
		'E':  "11111 10000 10000 11110 10000 10000 11111",
		'F':  "11111 10000 10000 11110 10000 10000 10000",
		'G':  "01110 10001 10000 10111 10001 10001 01111",
		'H':  "10001 10001 10001 11111 10001 10001 10001",
		'I':  "01110 00100 00100 00100 00100 00100 01110",
		'J':  "00111 00010 00010 00010 00010 10010 01100",
		'K':  "10001 10010 10100 11000 10100 10010 10001",
		'L':  "10000 10000 10000 10000 10000 10000 11111",
		'M':  "10001 11011 10101 10101 10001 10001 10001",
		'N':  "10001 11001 10101 10011 10001 10001 10001",
		'O':  "01110 10001 10001 10001 10001 10001 01110",
		'P':  "11110 10001 10001 11110 10000 10000 10000",
		'Q':  "01110 10001 10001 10001 10101 10010 01101",
		'R':  "11110 10001 10001 11110 10100 10010 10001",
		'S':  "01111 10000 10000 01110 00001 00001 11110",
		'T':  "11111 00100 00100 00100 00100 00100 00100",
		'U':  "10001 10001 10001 10001 10001 10001 01110",
		'V':  "10001 10001 10001 10001 10001 01010 00100",
		'W':  "10001 10001 10001 10101 10101 10101 01010",
		'X':  "10001 10001 01010 00100 01010 10001 10001",
		'Y':  "10001 10001 10001 01010 00100 00100 00100",
		'Z':  "11111 00001 00010 00100 01000 10000 11111",
		'0':  "01110 10001 10011 10101 11001 10001 01110",
		'1':  "00100 01100 00100 00100 00100 00100 01110",
		'2':  "01110 10001 00001 00010 00100 01000 11111",
		'3':  "11111 00010 00100 00010 00001 10001 01110",
		'4':  "00010 00110 01010 10010 11111 00010 00010",
		'5':  "11111 10000 11110 00001 00001 10001 01110",
		'6':  "00110 01000 10000 11110 10001 10001 01110",
		'7':  "11111 00001 00010 00100 01000 01000 01000",
		'8':  "01110 10001 10001 01110 10001 10001 01110",
		'9':  "01110 10001 10001 01111 00001 00010 01100",
		'.':  "00000 00000 00000 00000 00000 01100 01100",
		',':  "00000 00000 00000 00000 01100 00100 01000",
		':':  "00000 01100 01100 00000 01100 01100 00000",
		'-':  "00000 00000 00000 11111 00000 00000 00000",
		'/':  "00001 00010 00010 00100 01000 01000 10000",
		'\'': "00100 00100 01000 00000 00000 00000 00000",
		'(':  "00010 00100 01000 01000 01000 00100 00010",
		')':  "01000 00100 00010 00010 00010 00100 01000",
		'%':  "11001 11010 00010 00100 01000 01011 10011",
	}
	for r, rows := range table {
		var g [7]uint8
		for i, row := range strings.Fields(rows) {
			for _, c := range row {
				g[i] <<= 1
				if c == '1' {
					g[i] |= 1
				}
			}
		}
		glyphs[r] = g
	}
}
