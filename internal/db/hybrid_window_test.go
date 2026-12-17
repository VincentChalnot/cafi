package db

import "testing"

func TestDistinctWindowGrowsUntilKBlobsAreFound(t *testing.T) {
	// 40 rows of blob 1 rank ahead of the single rows of blobs 2..5.
	rowsAll := func() []armRow {
		var all []armRow
		for range 40 {
			all = append(all, armRow{blob: 1})
		}
		for b := int64(2); b <= 5; b++ {
			all = append(all, armRow{blob: b})
		}
		return all
	}()
	calls := 0
	run := func(all []armRow) func(int) ([]armRow, error) {
		return func(limit int) ([]armRow, error) {
			calls++
			return all[:min(limit, len(all))], nil
		}
	}
	rows, truncated, err := distinctWindow(3, run(rowsAll))
	if err != nil || truncated || calls < 2 {
		t.Fatalf("rows=%d truncated=%v calls=%d err=%v", len(rows), truncated, calls, err)
	}
	seen := map[int64]bool{}
	for _, r := range rows {
		seen[r.blob] = true
	}
	if len(seen) < 3 {
		t.Errorf("only %d distinct blobs in the window", len(seen))
	}

	// Past the cap with fewer than k blobs and rows left to read: the list is marked incomplete.
	endless := func(limit int) ([]armRow, error) { return make([]armRow, limit), nil }
	if _, truncated, err := distinctWindow(3, endless); err != nil || !truncated {
		t.Errorf("endless window: truncated=%v err=%v", truncated, err)
	}
	// Everything read and fewer than k blobs: exact, not truncated.
	few := func(limit int) ([]armRow, error) { return rowsAll[:5], nil }
	if _, truncated, _ := distinctWindow(10, few); truncated {
		t.Error("an exhausted arm is not truncated")
	}
}
