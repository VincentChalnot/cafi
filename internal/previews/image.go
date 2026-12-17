package previews

import (
	"bytes"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/draw"
	"image/jpeg"
	"io"
	"net/http"
	"strings"

	_ "image/gif" // registers the decoder: the first frame of a GIF
	_ "image/png" // registers the decoder

	_ "golang.org/x/image/bmp" // registers the decoder
	xdraw "golang.org/x/image/draw"
	_ "golang.org/x/image/tiff" // registers the decoder
	_ "golang.org/x/image/webp" // registers the decoder
)

// Content types a preview can be made of, sniffed from the bytes (the name and the claimed type are not
// believed). Nothing that executes in a browser (SVG, HTML) is ever on the list.
const (
	typeImage = "image"
	typePDF   = "pdf"
	typeVideo = "video"
)

// sniff tells what a file is from its first bytes; "" when it is not a type previews are made of.
func sniff(head []byte) string {
	if len(head) > 512 {
		head = head[:512]
	}
	switch {
	case bytes.HasPrefix(head, []byte("%PDF-")):
		return typePDF
	case bytes.HasPrefix(head, []byte("II*\x00")), bytes.HasPrefix(head, []byte("MM\x00*")):
		return typeImage // TIFF
	case len(head) >= 12 && string(head[4:8]) == "ftyp", bytes.HasPrefix(head, []byte{0x1A, 0x45, 0xDF, 0xA3}): // MP4/MOV/HEIC family, Matroska/WebM
		if len(head) >= 12 && string(head[4:8]) == "ftyp" && (bytes.Contains(head[8:min(len(head), 32)], []byte("heic")) || bytes.Contains(head[8:min(len(head), 32)], []byte("heix")) || bytes.Contains(head[8:min(len(head), 32)], []byte("mif1"))) {
			return "" // HEIC: no decoder
		}
		return typeVideo
	}
	switch strings.SplitN(http.DetectContentType(head), ";", 2)[0] {
	case "image/jpeg", "image/png", "image/gif", "image/webp", "image/bmp":
		return typeImage
	}
	return ""
}

// Errors of image rendering.
var (
	// ErrTooLarge: the input is over a limit (bytes, or pixels: a decompression bomb).
	ErrTooLarge = errors.New("input over the preview limits")
	// ErrUndecodable: the bytes are not a picture the decoders understand.
	ErrUndecodable = errors.New("not a decodable picture")
)

// renderImage decodes a picture from r (JPEG, PNG, GIF first frame, WebP, BMP, TIFF), turns it upright, scales
// its long edge down to maxEdge (never up) and encodes it as a JPEG of at most maxBytes. The pixels are the only
// thing kept: EXIF, GPS, colour profiles and every other segment are gone with the original encoding.
func renderImage(rs io.ReadSeeker, maxEdge int, maxPixels int64, maxBytes int) ([]byte, error) {
	head := make([]byte, 16)
	n, _ := io.ReadFull(rs, head)
	if _, err := rs.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	jpegSource := n >= 2 && head[0] == 0xFF && head[1] == 0xD8
	cfg, _, err := image.DecodeConfig(rs)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUndecodable, err)
	}
	if int64(cfg.Width)*int64(cfg.Height) > maxPixels || cfg.Width <= 0 || cfg.Height <= 0 {
		return nil, fmt.Errorf("%w: %d × %d pixels", ErrTooLarge, cfg.Width, cfg.Height)
	}
	if _, err := rs.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	orientation := 1
	if jpegSource {
		// Read the metadata segments only: the head of the file, before the image data.
		prefix := make([]byte, 128<<10)
		m, _ := io.ReadFull(rs, prefix)
		orientation = jpegOrientation(prefix[:m])
		if _, err := rs.Seek(0, io.SeekStart); err != nil {
			return nil, err
		}
	}
	src, _, err := image.Decode(rs)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUndecodable, err)
	}
	dst := toRGBA(src, maxEdge)
	dst = orient(dst, orientation)
	var out []byte
	for _, q := range []int{82, 70, 55, 40, 30} {
		var buf bytes.Buffer
		if err := jpeg.Encode(&buf, dst, &jpeg.Options{Quality: q}); err != nil {
			return nil, err
		}
		out = buf.Bytes()
		if len(out) <= maxBytes {
			break
		}
	}
	return out, nil
}

// toRGBA scales to a long edge of at most maxEdge and flattens transparency onto white (JPEG has none).
func toRGBA(src image.Image, maxEdge int) *image.RGBA {
	b := src.Bounds()
	w, h := b.Dx(), b.Dy()
	if m := max(w, h); m > maxEdge {
		w, h = max(w*maxEdge/m, 1), max(h*maxEdge/m, 1)
	}
	dst := image.NewRGBA(image.Rect(0, 0, w, h))
	draw.Draw(dst, dst.Bounds(), &image.Uniform{C: color.White}, image.Point{}, draw.Src)
	xdraw.ApproxBiLinear.Scale(dst, dst.Bounds(), src, b, xdraw.Over, nil)
	return dst
}

// orient applies an EXIF orientation (2 mirrored, 3 upside down, 4 flipped, 5 transposed, 6 turned right, 7
// transversed, 8 turned left).
func orient(img *image.RGBA, o int) *image.RGBA {
	if o <= 1 || o > 8 {
		return img
	}
	b := img.Bounds()
	w, h := b.Dx(), b.Dy()
	nw, nh := w, h
	if o >= 5 {
		nw, nh = h, w
	}
	out := image.NewRGBA(image.Rect(0, 0, nw, nh))
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			var dx, dy int
			switch o {
			case 2:
				dx, dy = w-1-x, y
			case 3:
				dx, dy = w-1-x, h-1-y
			case 4:
				dx, dy = x, h-1-y
			case 5:
				dx, dy = y, x
			case 6:
				dx, dy = h-1-y, x
			case 7:
				dx, dy = h-1-y, w-1-x
			case 8:
				dx, dy = y, w-1-x
			}
			out.SetRGBA(dx, dy, img.RGBAAt(x, y))
		}
	}
	return out
}
