package duplicates

import "testing"

func TestScoreOriginalBeatsDerivedCopies(t *testing.T) {
	// An original (camera file) and its usual derivatives.
	cs := []Candidate{
		{BlobID: 1, Size: 400_000, Width: 4000, Height: 3000, ExifKeys: 20, Mtime: 1_600_000_000}, // original
		{BlobID: 2, Size: 120_000, Width: 2000, Height: 1500, ExifKeys: 20, Mtime: 1_650_000_000}, // resized 50%, EXIF kept
		{BlobID: 3, Size: 90_000, Width: 4000, Height: 3000, ExifKeys: 0, Mtime: 1_700_000_000},   // recompressed, EXIF stripped
		{BlobID: 4, Size: 40_000, Width: 480, Height: 360, ExifKeys: 0, Mtime: 1_710_000_000},     // messaging app
	}
	got := ScoreCandidates(cs)
	if got[0].BlobID != 1 {
		t.Fatalf("likely original is blob %d, want 1: %+v", got[0].BlobID, got)
	}
	for i := 1; i < len(got); i++ {
		if got[i].Score > got[i-1].Score {
			t.Errorf("not sorted by score: %+v", got)
		}
	}
	if got[0].Score > 1 || got[len(got)-1].Score < 0 {
		t.Errorf("score outside [0,1]: %+v", got)
	}
	if w := WeightResolution + WeightSize + WeightExif + WeightAge; w < 0.999999 || w > 1.000001 {
		t.Errorf("weights sum to %v", w)
	}
}

func TestScoreHandlesMissingInformation(t *testing.T) {
	// No dimensions, no EXIF, same mtime: size decides; ties go to the lower id.
	got := ScoreCandidates([]Candidate{{BlobID: 7, Size: 10, Mtime: 5}, {BlobID: 3, Size: 10, Mtime: 5}, {BlobID: 9, Size: 11, Mtime: 5}})
	if got[0].BlobID != 9 || got[1].BlobID != 3 || got[2].BlobID != 7 {
		t.Errorf("order %v %v %v", got[0].BlobID, got[1].BlobID, got[2].BlobID)
	}
	if got := ScoreCandidates(nil); len(got) != 0 {
		t.Errorf("%v", got)
	}
}

// A re-saved copy (bigger file, same pixels) must not beat the older original when the rest is equal.
func TestScoreAgeBreaksTies(t *testing.T) {
	got := ScoreCandidates([]Candidate{
		{BlobID: 1, Size: 100, Width: 10, Height: 10, Mtime: 2000},
		{BlobID: 2, Size: 100, Width: 10, Height: 10, Mtime: 1000},
	})
	if got[0].BlobID != 2 {
		t.Errorf("the older path should win: %+v", got)
	}
}

func TestPickOriginalPath(t *testing.T) {
	ps := []PathInfo{
		{1, "Downloads", "Copy of photo (2).jpg", 2000},
		{2, "Photos/2020", "IMG_1.jpg", 1000},
		{3, "Photos", "IMG_1.jpg", 1000},
		{4, "Photos", "IMG_1.jpg", 1500},
	}
	if i := PickOriginalPath(ps); ps[i].FilePathID != 3 {
		t.Errorf("picked %d, want 3 (oldest, then shallowest)", ps[i].FilePathID)
	}
}
