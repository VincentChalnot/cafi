package fixtures

import (
	"archive/zip"
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"math"
	"math/rand/v2"
	"time"
)

// Picture variants used to build near-duplicates of one underlying image.
const (
	VariantOriginal     = "original"
	VariantSmall        = "resized 50%"
	VariantRecompressed = "recompressed q35"
	VariantBright       = "brightness +10"
	VariantPNG          = "png re-encode"
	VariantMessaging    = "messaging 480x360 q60"
)

// renderScene draws a smooth, high-contrast abstract picture. Two different ids
// give perceptually unrelated pictures; the same id always gives the same one.
func (b *builder) renderScene(id string, w, h int) *image.RGBA {
	r := b.rng("scene:" + id)
	img := image.NewRGBA(image.Rect(0, 0, w, h))

	// Background: linear gradient along a random direction.
	c1 := randColor(r)
	c2 := randColor(r)
	ang := r.Float64() * 2 * math.Pi
	dx, dy := math.Cos(ang), math.Sin(ang)
	span := math.Abs(dx)*float64(w) + math.Abs(dy)*float64(h)
	for y := range h {
		for x := range w {
			t := (float64(x)*dx+float64(y)*dy)/span + 0.5
			t = math.Max(0, math.Min(1, t))
			img.SetRGBA(x, y, mix(c1, c2, t))
		}
	}
	// Large blobs, drawn as anti-aliasing-free ellipses.
	blobs := 6 + r.IntN(4)
	for range blobs {
		cx := r.Float64() * float64(w)
		cy := r.Float64() * float64(h)
		rx := (0.12 + 0.25*r.Float64()) * float64(w)
		ry := (0.12 + 0.25*r.Float64()) * float64(h)
		col := randColor(r)
		x0, x1 := int(math.Max(0, cx-rx)), int(math.Min(float64(w), cx+rx))
		y0, y1 := int(math.Max(0, cy-ry)), int(math.Min(float64(h), cy+ry))
		for y := y0; y < y1; y++ {
			for x := x0; x < x1; x++ {
				ex, ey := (float64(x)-cx)/rx, (float64(y)-cy)/ry
				if ex*ex+ey*ey <= 1 {
					img.SetRGBA(x, y, col)
				}
			}
		}
	}
	return img
}

func randColor(r *rand.Rand) color.RGBA {
	return color.RGBA{uint8(r.IntN(256)), uint8(r.IntN(256)), uint8(r.IntN(256)), 255}
}

func mix(a, b color.RGBA, t float64) color.RGBA {
	l := func(x, y uint8) uint8 { return uint8(float64(x)*(1-t) + float64(y)*t) }
	return color.RGBA{l(a.R, b.R), l(a.G, b.G), l(a.B, b.B), 255}
}

// resize scales with box/bilinear sampling (area average when shrinking).
func resize(src image.Image, w, h int) *image.RGBA {
	sb := src.Bounds()
	sw, sh := sb.Dx(), sb.Dy()
	dst := image.NewRGBA(image.Rect(0, 0, w, h))
	for y := range h {
		y0 := y * sh / h
		y1 := max((y+1)*sh/h, y0+1)
		for x := range w {
			x0 := x * sw / w
			x1 := max((x+1)*sw/w, x0+1)
			var rs, gs, bs, n uint32
			for yy := y0; yy < y1; yy++ {
				for xx := x0; xx < x1; xx++ {
					r, g, bl, _ := src.At(sb.Min.X+xx, sb.Min.Y+yy).RGBA()
					rs += r >> 8
					gs += g >> 8
					bs += bl >> 8
					n++
				}
			}
			dst.SetRGBA(x, y, color.RGBA{uint8(rs / n), uint8(gs / n), uint8(bs / n), 255})
		}
	}
	return dst
}

func brighten(src image.Image, delta int) *image.RGBA {
	sb := src.Bounds()
	dst := image.NewRGBA(sb)
	cl := func(v uint32) uint8 { return uint8(max(0, min(255, int(v>>8)+delta))) }
	for y := sb.Min.Y; y < sb.Max.Y; y++ {
		for x := sb.Min.X; x < sb.Max.X; x++ {
			r, g, bl, _ := src.At(x, y).RGBA()
			dst.SetRGBA(x, y, color.RGBA{cl(r), cl(g), cl(bl), 255})
		}
	}
	return dst
}

func encodeJPEG(img image.Image, q int) []byte {
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, img, &jpeg.Options{Quality: q}); err != nil {
		panic(err) // encoding to memory cannot fail
	}
	return buf.Bytes()
}

func encodePNG(img image.Image) []byte {
	var buf bytes.Buffer
	enc := png.Encoder{CompressionLevel: png.BestSpeed}
	if err := enc.Encode(&buf, img); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

// photo is a picture family: an original plus derived variants.
type photo struct {
	b  *builder
	id string
	// base is the decoded original JPEG, the source of all variants (so
	// that variants descend from the file a user would actually have).
	base image.Image
	orig []byte
}

func (b *builder) newPhoto(id string) *photo { return b.newPhotoSized(id, 640, 480) }

// newPhotoSized is newPhoto for a picture of w x h pixels; its variants scale
// with it (half for "resized", three quarters for the messaging app).
func (b *builder) newPhotoSized(id string, w, h int) *photo {
	orig := encodeJPEG(b.renderScene(id, w, h), 90)
	img, err := jpeg.Decode(bytes.NewReader(orig))
	if err != nil {
		panic(err)
	}
	return &photo{b: b, id: id, base: img, orig: orig}
}

func (p *photo) label(l *FileLabel, variant string) *FileLabel {
	l.ImageID, l.Variant = p.id, variant
	return l
}

// original writes the original JPEG.
func (p *photo) original(rel string) *FileLabel {
	return p.label(p.b.put(rel, p.orig), VariantOriginal)
}

// variant writes a derived copy: the extension of rel must match the format.
// at overrides the derived modification time.
func (p *photo) variant(rel, variant string, at ...time.Time) *FileLabel {
	return p.label(p.b.put(rel, p.variantData(variant), at...), variant)
}

// variantData is the content of a derived copy.
func (p *photo) variantData(variant string) []byte {
	w, h := p.base.Bounds().Dx(), p.base.Bounds().Dy()
	switch variant {
	case VariantSmall:
		return encodeJPEG(resize(p.base, w/2, h/2), 85)
	case VariantRecompressed:
		return encodeJPEG(p.base, 35)
	case VariantBright:
		return encodeJPEG(brighten(p.base, 10), 80)
	case VariantPNG:
		return encodePNG(p.base)
	case VariantMessaging:
		return encodeJPEG(resize(p.base, w*3/4, h*3/4), 60)
	}
	panic("unknown variant " + variant)
}

// distinct writes a picture with its own identity (not a duplicate of
// anything).
func (b *builder) distinct(rel, id string) *FileLabel {
	return b.newPhoto(id).original(rel)
}

// smallPNG writes a tiny picture used as an asset (texture, figure).
func (b *builder) smallPNG(rel, id string) *FileLabel {
	return b.put(rel, encodePNG(b.renderScene(id, 64, 64)))
}

// fakeBinary returns n deterministic pseudo-random bytes after header.
func (b *builder) fakeBinary(key string, header []byte, n int) []byte {
	r := b.rng("bin:" + key)
	out := make([]byte, 0, len(header)+n)
	out = append(out, header...)
	for range n {
		out = append(out, byte(r.UintN(256)))
	}
	return out
}

var (
	hdrMP4  = []byte{0, 0, 0, 0x18, 'f', 't', 'y', 'p', 'i', 's', 'o', 'm', 0, 0, 2, 0, 'i', 's', 'o', 'm', 'i', 's', 'o', '2'}
	hdrMKV  = []byte{0x1A, 0x45, 0xDF, 0xA3}
	hdrMP3  = []byte("ID3\x03\x00\x00\x00\x00\x00\x00")
	hdrPE   = []byte("MZ\x90\x00\x03\x00\x00\x00")
	hdrBlen = []byte("BLENDER-v300")
	hdrFLP  = []byte("FLhd\x06\x00\x00\x00")
	hdrSQL  = []byte("SQLite format 3\x00")
)

// wav builds a short mono 8-bit PCM sine wave.
func wav(freq float64) []byte {
	const rate, n = 8000, 1600
	var buf bytes.Buffer
	buf.WriteString("RIFF")
	_ = binary.Write(&buf, binary.LittleEndian, uint32(36+n))
	buf.WriteString("WAVEfmt ")
	_ = binary.Write(&buf, binary.LittleEndian, uint32(16))
	_ = binary.Write(&buf, binary.LittleEndian, uint16(1)) // PCM
	_ = binary.Write(&buf, binary.LittleEndian, uint16(1)) // mono
	_ = binary.Write(&buf, binary.LittleEndian, uint32(rate))
	_ = binary.Write(&buf, binary.LittleEndian, uint32(rate))
	_ = binary.Write(&buf, binary.LittleEndian, uint16(1))
	_ = binary.Write(&buf, binary.LittleEndian, uint16(8))
	buf.WriteString("data")
	_ = binary.Write(&buf, binary.LittleEndian, uint32(n))
	for i := range n {
		buf.WriteByte(byte(128 + 100*math.Sin(2*math.Pi*freq*float64(i)/rate)))
	}
	return buf.Bytes()
}

// zipOf builds a zip archive from name/content pairs, with fixed timestamps.
func zipOf(entries ...[2]string) []byte {
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for _, e := range entries {
		h := &zip.FileHeader{Name: e[0], Method: zip.Deflate}
		h.Modified = day(2020, 1, 1)
		w, err := zw.CreateHeader(h)
		if err != nil {
			panic(err)
		}
		_, _ = w.Write([]byte(e[1]))
	}
	if err := zw.Close(); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func gzipOf(s string) []byte {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	_, _ = zw.Write([]byte(s))
	_ = zw.Close()
	return buf.Bytes()
}
