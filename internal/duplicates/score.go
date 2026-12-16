// Package duplicates computes the perceptual hashes of images, groups
// duplicates into clusters (exact, near, visual) and picks the likely original
// of each (docs/specs/08-duplicates.md).
package duplicates

import (
	"cmp"
	"slices"
)

// Candidate describes one member of a near or visual cluster for scoring.
type Candidate struct {
	BlobID   int
	Size     int64
	Mime     string
	Width    int   // pixels of the original; 0 when unknown
	Height   int   //
	ExifKeys int   // number of EXIF/metadata fields with a value
	Mtime    int64 // oldest mtime among the live paths of the blob
}

// Score components and their weights. They sum to 1: a score is in [0, 1].
const (
	WeightResolution = 0.50 // pixels, relative to the largest in the cluster
	WeightSize       = 0.20 // bytes, relative to the largest
	WeightExif       = 0.20 // metadata fields, relative to the richest
	WeightAge        = 0.10 // 1 for the oldest path, 0 for the newest
)

// Scored is a candidate with its score and components.
type Scored struct {
	Candidate
	Score      float64
	Resolution float64
	SizeRatio  float64
	Exif       float64
	Age        float64
}

// ScoreCandidates scores the members of one cluster and returns them best
// first. The likely original is the first.
//
// Each component is relative to the cluster: resolution = pixels / max pixels,
// size = bytes / max bytes among the members of the same MIME type (a PNG
// re-encode of a JPEG is always larger: sizes of different formats say nothing), exif = fields / max fields (0 when none has any),
// age = (newest mtime - mtime) / (newest - oldest) (1 when all are equal). The
// score is the weighted sum. A copy made by resizing, recompressing or
// stripping a picture is smaller, lighter, poorer in metadata, and newer than
// the file it came from: it loses on all four. Resolution weighs most because
// it cannot be recovered once lost; the age is the weakest signal (copying
// resets mtimes, and a file can be re-saved long after its content was made).
//
// Ties are broken by the older path, then the larger file, then the lower
// blob id, so the result is deterministic.
func ScoreCandidates(cs []Candidate) []Scored {
	var maxPix, maxExif, minM, maxM int64
	maxSize := map[string]int64{} // by MIME type: sizes of different formats are not comparable
	for i, c := range cs {
		maxPix = max(maxPix, int64(c.Width)*int64(c.Height))
		maxSize[c.Mime] = max(maxSize[c.Mime], c.Size)
		maxExif = max(maxExif, int64(c.ExifKeys))
		if i == 0 {
			minM, maxM = c.Mtime, c.Mtime
		}
		minM, maxM = min(minM, c.Mtime), max(maxM, c.Mtime)
	}
	out := make([]Scored, len(cs))
	for i, c := range cs {
		s := Scored{Candidate: c, Age: 1}
		if maxPix > 0 {
			s.Resolution = float64(int64(c.Width)*int64(c.Height)) / float64(maxPix)
		}
		if m := maxSize[c.Mime]; m > 0 {
			s.SizeRatio = float64(c.Size) / float64(m)
		}
		if maxExif > 0 {
			s.Exif = float64(c.ExifKeys) / float64(maxExif)
		}
		if maxM > minM {
			s.Age = float64(maxM-c.Mtime) / float64(maxM-minM)
		}
		s.Score = WeightResolution*s.Resolution + WeightSize*s.SizeRatio + WeightExif*s.Exif + WeightAge*s.Age
		out[i] = s
	}
	slices.SortFunc(out, func(a, b Scored) int {
		// Scores are sums of ratios: compare with a tolerance so that float noise cannot reorder equal scores.
		if d := b.Score - a.Score; d > 1e-9 || d < -1e-9 {
			return cmp.Compare(b.Score, a.Score)
		}
		return cmp.Or(cmp.Compare(a.Mtime, b.Mtime), cmp.Compare(b.Size, a.Size), cmp.Compare(a.BlobID, b.BlobID))
	})
	return out
}

// PathInfo is one path of an exact cluster.
type PathInfo struct {
	FilePathID int64
	Folder     string
	Filename   string
	Mtime      int64
}

// PickOriginalPath returns the index of the path of an exact cluster that is
// the likely original: the oldest mtime, then the shallowest path (fewest
// folders), then the shortest name, then the smallest (folder, filename). A
// copy keeps the content but not necessarily the mtime; when it does, the
// shallower, shorter name ("photo.jpg" over "Copy of photo (2).jpg" deep in
// a download folder) is the better guess.
func PickOriginalPath(ps []PathInfo) int {
	best := 0
	for i := 1; i < len(ps); i++ {
		if lessPath(ps[i], ps[best]) {
			best = i
		}
	}
	return best
}

func depth(p PathInfo) int {
	if p.Folder == "" {
		return 0
	}
	n := 1
	for _, r := range p.Folder {
		if r == '/' {
			n++
		}
	}
	return n
}

func lessPath(a, b PathInfo) bool {
	return cmp.Or(
		cmp.Compare(a.Mtime, b.Mtime),
		cmp.Compare(depth(a), depth(b)),
		cmp.Compare(len(a.Filename), len(b.Filename)),
		cmp.Compare(a.Folder, b.Folder),
		cmp.Compare(a.Filename, b.Filename),
	) < 0
}
