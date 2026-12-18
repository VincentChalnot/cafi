package staging

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func newStore(t *testing.T, max int64) *Transient {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "staging"), max)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func empty(t *testing.T, s *Transient) {
	t.Helper()
	ents, err := os.ReadDir(s.Dir())
	if err != nil || len(ents) != 0 || s.Used() != 0 {
		t.Fatalf("staging not empty: %v entries=%d used=%d err=%v", ents, len(ents), s.Used(), err)
	}
}

func fill(t *testing.T, p *Partial, groups ...int64) {
	t.Helper()
	for _, g := range groups {
		if _, err := p.WriteAt([]byte{byte(g)}, g*10); err != nil {
			t.Fatal(err)
		}
		p.Mark(g)
	}
}

func TestPartialResumesWithItsMarksAndCommitsOnlyWhenComplete(t *testing.T) {
	s := newStore(t, 1000)
	p, resumed, err := s.Partial("k", 40, 10)
	if err != nil || resumed {
		t.Fatalf("new partial: %v resumed=%v", err, resumed)
	}
	if s.Used() != 40 {
		t.Fatalf("the quota holds %d bytes, want the 40 of the blob", s.Used())
	}
	fill(t, p, 0, 2)
	if err := p.Commit("blob"); err == nil {
		t.Fatal("an incomplete partial was committed")
	}
	p.Park()
	if s.Parked() != 1 || s.ParkedGroups() != 2 || s.Used() != 40 {
		t.Fatalf("parked=%d groups=%d used=%d", s.Parked(), s.ParkedGroups(), s.Used())
	}
	q, resumed, err := s.Partial("k", 40, 10)
	if err != nil || !resumed || !q.Has(0) || q.Has(1) || !q.Has(2) || s.Parked() != 0 {
		t.Fatalf("resume: %v resumed=%v", err, resumed)
	}
	fill(t, q, 1, 3)
	if err := q.Commit("blob"); err != nil {
		t.Fatal(err)
	}
	path, ok := s.Path("blob")
	if !ok {
		t.Fatal("the committed blob is not staged")
	}
	got, _ := os.ReadFile(path)
	if len(got) != 40 || got[0] != 0 || got[10] != 1 || got[20] != 2 || got[30] != 3 {
		t.Fatalf("committed bytes %v", got)
	}
	s.Discard("blob")
	empty(t, s)
}

func TestPartialsOfOtherIdentitiesAreSeparate(t *testing.T) {
	s := newStore(t, 1000)
	a, _, err := s.Partial("owner1-blob", 20, 10)
	if err != nil {
		t.Fatal(err)
	}
	fill(t, a, 0)
	a.Park()
	b, resumed, err := s.Partial("owner2-blob", 20, 10)
	if err != nil || resumed || b.Has(0) {
		t.Fatalf("another owner's key resumed the first one's groups: %v resumed=%v", err, resumed)
	}
	b.Drop()
	if _, _, err := s.Partial("owner1-blob", 20, 5); err != nil {
		t.Fatal(err) // another shape: starts over rather than reusing marks
	}
	if s.Parked() != 0 {
		t.Fatal("a partial of another shape was kept")
	}
}

func TestPartialInUseIsRefusedAndAnEmptyPartialIsNotParked(t *testing.T) {
	s := newStore(t, 1000)
	p, _, err := s.Partial("k", 20, 10)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Partial("k", 20, 10); !errors.Is(err, ErrInUse) {
		t.Fatalf("a second holder of the same partial: %v", err)
	}
	if s.Used() != 20 {
		t.Fatalf("the refused attempt leaked quota: %d", s.Used())
	}
	p.Park() // nothing verified yet: nothing worth keeping
	empty(t, s)
}

func TestParkedPartialsExpireAndAnOldTimerNeverDropsARepark(t *testing.T) {
	s := newStore(t, 1000)
	s.SetResume(60*time.Millisecond, 0)
	p, _, _ := s.Partial("k", 20, 10)
	fill(t, p, 0)
	p.Park()
	deadline := time.Now().Add(5 * time.Second)
	for s.Parked() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("the parked partial never expired")
		}
		time.Sleep(10 * time.Millisecond)
	}
	empty(t, s)

	// Taken back and parked again just as its first TTL runs out: the timer of the first park
	// fires late (it was waiting for the lock) and must not drop the fresh park.
	s.SetResume(time.Hour, 0)
	p, _, err := s.Partial("r", 20, 10)
	if err != nil {
		t.Fatal(err)
	}
	fill(t, p, 0)
	p.Park()
	oldGen := p.parkGen
	q, resumed, err := s.Partial("r", 20, 10)
	if err != nil || !resumed {
		t.Fatal(err)
	}
	q.Park()
	s.expire(p, oldGen)
	if s.Parked() != 1 || s.ParkedGroups() != 1 {
		t.Fatal("an old timer dropped a partial parked again")
	}
	s.expire(q, q.parkGen)
	empty(t, s)
}

func TestQuotaIsSharedPullsCannotTakeTheDownloadReserveAndParkedPartialsGiveWay(t *testing.T) {
	s := newStore(t, 100)
	s.SetResume(time.Hour, 30)
	if _, err := s.TryBegin("a", 71); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("a pull into the reserve: %v", err)
	}
	up, err := s.TryBegin("a", 60)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.TryBegin("b", 20); !errors.Is(err, ErrFull) {
		t.Fatalf("a pull over the quota left to pulls: %v", err)
	}
	w, err := s.Window(35) // the reserve and then some of the pulls' room
	if err != nil {
		t.Fatalf("a download window with the reserve free: %v", err)
	}
	if _, err := s.Window(10); !errors.Is(err, ErrFull) {
		t.Fatalf("a window over the whole quota: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil && s.Used() != 60 {
		t.Fatalf("closing twice moved the quota: %d", s.Used())
	}
	up.Abort()

	// A parked partial is the first thing given back.
	p, _, err := s.Partial("old", 60, 10)
	if err != nil {
		t.Fatal(err)
	}
	fill(t, p, 0)
	p.Park()
	if _, err := s.Window(80); err != nil {
		t.Fatalf("a window must evict the parked partial: %v", err)
	}
	if s.Parked() != 0 {
		t.Fatal("the parked partial survived the eviction")
	}
}

func TestWindowIsPrivateAndLeavesNothingBehind(t *testing.T) {
	s := newStore(t, 1000)
	w, err := s.Window(100)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.WriteAt([]byte("verified"), 0); err != nil {
		t.Fatal(err)
	}
	if ents, _ := os.ReadDir(s.Dir()); len(ents) != 0 {
		t.Fatalf("a window is visible in the staging directory: %v", ents)
	}
	if s.Used() != 100 {
		t.Fatalf("used %d", s.Used())
	}
	_ = w.Close()
	empty(t, s)
}

func TestACrashLeavesNothingAfterTheRestart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "staging")
	s, err := Open(dir, 1000)
	if err != nil {
		t.Fatal(err)
	}
	p, _, _ := s.Partial("k", 40, 10)
	fill(t, p, 0, 1)
	p.Park()
	q, _, _ := s.Partial("live", 40, 10)
	fill(t, q, 0)
	up, _ := s.TryBegin("pull", 10)
	_, _ = up.Write([]byte("x"))
	_ = s.lock.Close() // the process dies: no Close, no Drop, no Abort

	s2, err := Open(dir, 1000)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	empty(t, s2)
	if s2.Parked() != 0 {
		t.Fatal("a partial survived the crash")
	}
}

func TestCloseDropsParkedPartials(t *testing.T) {
	s := newStore(t, 1000)
	p, _, _ := s.Partial("k", 20, 10)
	fill(t, p, 0)
	p.Park()
	_ = s.Close()
	ents, _ := os.ReadDir(s.Dir())
	if len(ents) != 0 {
		t.Fatalf("shutdown left %v", ents)
	}
}
