// Package phash computes a 64-bit DCT perceptual hash of an image and finds
// images whose hashes are close in Hamming distance.
//
// The hash: the luma of the image is reduced to 32x32 by area averaging, a 2-D
// DCT-II is taken, and the 8x8 block of lowest frequencies, DC term included,
// is compared with the median of its 63 AC terms (the DC term is left out of
// the median: it only carries the mean brightness). Bit 63 is the (0,0)
// coefficient, bit 0 the (7,7) one. Resizing, recompression, small brightness
// changes and format changes move few bits; unrelated pictures are far apart
// (docs/specs/08-duplicates.md §2).
//
// It is not bit-compatible with other pHash libraries (goimagehash...): the hashes
// are only ever compared with each other, never with an external one.
package phash

import (
	"bytes"
	"errors"
	"fmt"
	"image"
	"io"
	"math"
	"math/bits"
	"sort"

	_ "image/gif" // registered decoders
	_ "image/jpeg"
	_ "image/png"

	_ "golang.org/x/image/webp"
)

const (
	size = 32 // side of the reduced image
	low  = 8  // side of the kept DCT block
)

// MaxPixels bounds the decoded size: a few bytes of file can claim billions of
// pixels. 150 MP is above any camera.
const MaxPixels = 150_000_000

// MaxBytes bounds the encoded size read into memory.
const MaxBytes = 256 << 20

// ErrTooLarge is returned for an image above MaxPixels or MaxBytes.
var ErrTooLarge = errors.New("image too large")

// Result is the hash of one image.
type Result struct {
	Hash          uint64
	Width, Height int
	// Flat is true when the image has (almost) no contrast: its hash is
	// noise (every blank page would collide) and must not be used to group.
	Flat bool
}

// flatStdDev is the standard deviation of the 32x32 luma (0..255) under which an
// image is flat.
const flatStdDev = 3.0

// Decode reads an image (JPEG, PNG, GIF, WebP) and hashes it. The first frame
// of an animation is used.
func Decode(r io.Reader) (Result, error) {
	data, err := io.ReadAll(io.LimitReader(r, MaxBytes+1))
	if err != nil {
		return Result{}, fmt.Errorf("reading image: %w", err)
	}
	if len(data) > MaxBytes {
		return Result{}, ErrTooLarge
	}
	cfg, _, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil {
		return Result{}, fmt.Errorf("not a decodable image: %w", err)
	}
	if cfg.Width <= 0 || cfg.Height <= 0 || int64(cfg.Width)*int64(cfg.Height) > MaxPixels {
		return Result{}, ErrTooLarge
	}
	img, _, err := image.Decode(bytes.NewReader(data))
	if err != nil {
		return Result{}, fmt.Errorf("decoding image: %w", err)
	}
	return Compute(img), nil
}

// Compute hashes a decoded image.
func Compute(img image.Image) Result {
	b := img.Bounds()
	luma := reduce(img)
	var mean float64
	for _, v := range luma {
		mean += v
	}
	mean /= float64(len(luma))
	var variance float64
	for _, v := range luma {
		variance += (v - mean) * (v - mean)
	}
	res := Result{Width: b.Dx(), Height: b.Dy(), Flat: math.Sqrt(variance/float64(len(luma))) < flatStdDev}
	res.Hash = dctHash(luma)
	return res
}

// Distance is the Hamming distance between two hashes.
func Distance(a, b uint64) int { return bits.OnesCount64(a ^ b) }

// reduce returns the 32x32 luma of the image, by area averaging.
func reduce(img image.Image) []float64 {
	b := img.Bounds()
	sw, sh := b.Dx(), b.Dy()
	out := make([]float64, size*size)
	get := lumaFunc(img)
	for y := 0; y < size; y++ {
		y0 := y * sh / size
		y1 := max((y+1)*sh/size, y0+1)
		for x := 0; x < size; x++ {
			x0 := x * sw / size
			x1 := max((x+1)*sw/size, x0+1)
			var sum float64
			for yy := y0; yy < y1; yy++ {
				for xx := x0; xx < x1; xx++ {
					sum += get(b.Min.X+xx, b.Min.Y+yy)
				}
			}
			out[y*size+x] = sum / float64((y1-y0)*(x1-x0))
		}
	}
	return out
}

// lumaFunc returns a fast luma accessor: JPEG decodes to YCbCr, whose Y plane
// is the luma, and grayscale images are their own luma.
func lumaFunc(img image.Image) func(x, y int) float64 {
	switch m := img.(type) {
	case *image.YCbCr:
		return func(x, y int) float64 { return float64(m.Y[m.YOffset(x, y)]) }
	case *image.Gray:
		return func(x, y int) float64 { return float64(m.GrayAt(x, y).Y) }
	case *image.RGBA:
		return func(x, y int) float64 {
			c := m.RGBAAt(x, y)
			return rgbLuma(float64(c.R), float64(c.G), float64(c.B))
		}
	case *image.NRGBA:
		return func(x, y int) float64 {
			c := m.NRGBAAt(x, y)
			// Composite over white, like a viewer would.
			a := float64(c.A) / 255
			return rgbLuma(float64(c.R)*a+255*(1-a), float64(c.G)*a+255*(1-a), float64(c.B)*a+255*(1-a))
		}
	default:
		return func(x, y int) float64 {
			r, g, bl, a := img.At(x, y).RGBA() // premultiplied, 16 bits
			white := float64(65535-a) / 257    // composite over white
			return rgbLuma(float64(r)/257+white, float64(g)/257+white, float64(bl)/257+white)
		}
	}
}

func rgbLuma(r, g, b float64) float64 { return 0.299*r + 0.587*g + 0.114*b }

var cosTable = func() (t [low][size]float64) {
	for u := 0; u < low; u++ {
		for x := 0; x < size; x++ {
			t[u][x] = math.Cos((2*float64(x) + 1) * float64(u) * math.Pi / (2 * size))
		}
	}
	return
}()

// dctHash takes the 8x8 low-frequency DCT block of a 32x32 luma image and
// thresholds it at the median of its AC terms.
func dctHash(g []float64) uint64 {
	// Separable DCT: rows first (only the 8 lowest horizontal frequencies), then columns.
	var tmp [size][low]float64
	for y := 0; y < size; y++ {
		for u := 0; u < low; u++ {
			var s float64
			for x := 0; x < size; x++ {
				s += g[y*size+x] * cosTable[u][x]
			}
			tmp[y][u] = s
		}
	}
	var coef [low][low]float64
	for v := 0; v < low; v++ {
		for u := 0; u < low; u++ {
			var s float64
			for y := 0; y < size; y++ {
				s += tmp[y][u] * cosTable[v][y]
			}
			coef[v][u] = s
		}
	}
	ac := make([]float64, 0, low*low-1)
	for v := 0; v < low; v++ {
		for u := 0; u < low; u++ {
			if u != 0 || v != 0 {
				ac = append(ac, coef[v][u])
			}
		}
	}
	sort.Float64s(ac)
	median := ac[len(ac)/2]
	var h uint64
	for v := 0; v < low; v++ {
		for u := 0; u < low; u++ {
			h <<= 1
			if coef[v][u] > median {
				h |= 1
			}
		}
	}
	return h
}
