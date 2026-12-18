package staging

import (
	"os"
	"path/filepath"
	"testing"
)

func TestRecoveryOnlyTouchesAnExclusiveOwnedWorkspace(t *testing.T) {
	root := t.TempDir()
	sentinel := filepath.Join(root, "unrelated.part")
	if err := os.WriteFile(sentinel, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(root, 100); err == nil {
		t.Fatal("adopted nonempty staging root")
	}
	dir := filepath.Join(root, "store")
	store, err := Open(dir, 100)
	if err != nil {
		t.Fatal(err)
	}
	held, err := store.TryBegin("req", 10)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := held.Write([]byte("active")); err != nil {
		t.Fatal(err)
	}
	active := filepath.Join(store.Dir(), "req.part")
	for _, opener := range []func(string, int64) (*Transient, error){Open, OpenAdmin} {
		if _, err := opener(dir, 100); err == nil {
			t.Fatal("acquired active staging root")
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "other"), []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(root, filepath.Join(store.WorkDir(), "link")); err != nil {
		t.Fatal(err)
	}
	// Model process exit without calling Abort.
	if err := held.(*upload).f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(root, alias); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{alias, filepath.Join(alias, "store")} {
		if _, err := Open(p, 100); err == nil {
			t.Fatalf("followed alias %s", p)
		}
	}
	admin, err := OpenAdmin(dir, 100)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(active); err != nil || string(got) != "active" {
		t.Fatalf("lost active upload: %q %v", got, err)
	}
	if err := admin.Close(); err != nil {
		t.Fatal(err)
	}
	restarted, err := Open(dir, 100)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	if len(entries(t, restarted.Dir())) != 0 || len(entries(t, restarted.WorkDir())) != 0 {
		t.Fatal("abandoned data survived recovery")
	}
	for _, p := range []string{sentinel, filepath.Join(dir, "other")} {
		if got, err := os.ReadFile(p); err != nil || string(got) != "keep" {
			t.Fatalf("unrelated data lost: %q %v", got, err)
		}
	}
}
