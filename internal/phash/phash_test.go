package phash

import (
	"bytes"
	"image"
	"image/color"
	"image/gif"
	"image/jpeg"
	"image/png"
	"strings"
	"testing"
)

// scene is a picture with structure at several scales.
func scene(w, h int) *image.RGBA {
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			fx, fy := float64(x)/float64(w), float64(y)/float64(h)
			v := 40.0 + 120*fx + 60*fy
			if (fx-0.3)*(fx-0.3)+(fy-0.6)*(fy-0.6) < 0.04 {
				v = 240
			}
			if fy > 0.8 && fx > 0.5 {
				v = 20
			}
			img.Set(x, y, color.RGBA{uint8(v), uint8(v * 0.8), uint8(v * 0.6), 255})
		}
	}
	return img
}

func enc(t *testing.T, format string, img image.Image) []byte {
	var b bytes.Buffer
	var err error
	switch format {
	case "png":
		err = png.Encode(&b, img)
	case "jpeg":
		err = jpeg.Encode(&b, img, &jpeg.Options{Quality: 40})
	case "gif":
		err = gif.Encode(&b, img, nil)
	}
	if err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

// The same picture at another size, in another format, recompressed: a few bits apart at most.
func TestDecodeIsRobustToResizeAndFormat(t *testing.T) {
	base, err := Decode(bytes.NewReader(enc(t, "png", scene(640, 480))))
	if err != nil {
		t.Fatal(err)
	}
	if base.Width != 640 || base.Height != 480 || base.Flat {
		t.Fatalf("%+v", base)
	}
	for name, data := range map[string][]byte{
		"small png":  enc(t, "png", scene(160, 120)),
		"jpeg q40":   enc(t, "jpeg", scene(640, 480)),
		"small jpeg": enc(t, "jpeg", scene(320, 240)),
		"gif":        enc(t, "gif", scene(320, 240)),
		"large png":  enc(t, "png", scene(1280, 960)),
	} {
		r, err := Decode(bytes.NewReader(data))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if d := Distance(base.Hash, r.Hash); d > 6 {
			t.Errorf("%s: %d bits from the original", name, d)
		}
	}
	// A different picture is far.
	other := image.NewRGBA(image.Rect(0, 0, 640, 480))
	for y := 0; y < 480; y++ {
		for x := 0; x < 640; x++ {
			v := uint8(255 * ((x / 40) + (y / 40)) % 2)
			other.Set(x, y, color.RGBA{v, v, v, 255})
		}
	}
	r, _ := Decode(bytes.NewReader(enc(t, "png", other)))
	if d := Distance(base.Hash, r.Hash); d < 14 {
		t.Errorf("a checkerboard is only %d bits from the scene", d)
	}
}

func TestDecodeErrors(t *testing.T) {
	if _, err := Decode(strings.NewReader("not an image")); err == nil {
		t.Error("garbage decoded")
	}
	if _, err := Decode(bytes.NewReader(nil)); err == nil {
		t.Error("empty input decoded")
	}
	// A header that claims a huge image is refused before any pixel is allocated.
	huge := enc(t, "png", image.NewRGBA(image.Rect(0, 0, 4, 4)))
	copy(huge[16:20], []byte{0x7f, 0xff, 0xff, 0xff}) // IHDR width
	if _, err := Decode(bytes.NewReader(huge)); err == nil {
		t.Error("an absurd image size was accepted")
	}
}

func TestFlatImage(t *testing.T) {
	img := image.NewGray(image.Rect(0, 0, 100, 100))
	for i := range img.Pix {
		img.Pix[i] = 128
	}
	if !Compute(img).Flat {
		t.Error("a uniform image must be flat")
	}
	if Compute(scene(100, 100)).Flat {
		t.Error("a scene is not flat")
	}
}

// An image with an alpha channel is compared as it looks on white.
func TestTransparencyOverWhite(t *testing.T) {
	opaque := scene(64, 64)
	transparent := image.NewNRGBA(opaque.Bounds())
	for y := 0; y < 64; y++ {
		for x := 0; x < 64; x++ {
			c := opaque.RGBAAt(x, y)
			transparent.SetNRGBA(x, y, color.NRGBA{c.R, c.G, c.B, 255})
		}
	}
	if d := Distance(Compute(opaque).Hash, Compute(transparent).Hash); d > 2 {
		t.Errorf("NRGBA and RGBA of the same pixels are %d bits apart", d)
	}
}
