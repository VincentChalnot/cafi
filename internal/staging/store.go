package staging

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

const marker = ".cafi-staging-v1"

// Open exclusively owns a transient store and recovers its previous private
// workspace. Nothing else under the configured directory belongs to Cafi.
func Open(dir string, max int64) (*Transient, error) { return openStore(dir, max, true) }

// OpenAdmin takes the same lock but never runs startup recovery.
func OpenAdmin(dir string, max int64) (*Transient, error) { return openStore(dir, max, false) }

func openStore(dir string, max int64, recoverStore bool) (*Transient, error) {
	if dir == "" || !filepath.IsAbs(dir) || filepath.Clean(dir) != dir || dir == "/" {
		return nil, errors.New("staging requires a clean absolute directory other than /")
	}
	// Open every component without following links, including when creating
	// missing parents. Lock the directory itself before inspecting its contents.
	fd, err := unix.Open("/", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	for part := range strings.SplitSeq(dir[1:], "/") {
		const flags = unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC
		next, err := unix.Openat(fd, part, flags, 0)
		if errors.Is(err, fs.ErrNotExist) {
			if err = unix.Mkdirat(fd, part, 0700); err == nil || errors.Is(err, fs.ErrExist) {
				next, err = unix.Openat(fd, part, flags, 0)
			}
		}
		_ = unix.Close(fd)
		if err != nil {
			return nil, fmt.Errorf("opening staging directory without links: %w", err)
		}
		fd = next
	}
	lock := os.NewFile(uintptr(fd), dir)
	ok := false
	defer func() {
		if !ok {
			_ = lock.Close()
		}
	}()
	if err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return nil, fmt.Errorf("locking staging directory (stop other workers first): %w", err)
	}
	info, err := lock.Stat()
	if err != nil {
		return nil, err
	}
	if info.Mode().Perm()&0022 != 0 || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return nil, errors.New("staging directory must belong to this user and not be writable by others")
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	actual, err := root.Stat(".")
	if err != nil || !os.SameFile(info, actual) {
		return nil, errors.New("staging directory changed while opening")
	}
	name, err := workspace(root, lock)
	if err != nil {
		return nil, err
	}
	if recoverStore {
		// Only this randomly named child was allocated to the store. RemoveAll
		// is relative to the locked directory and never follows the child link.
		if err := root.RemoveAll(name); err != nil {
			return nil, fmt.Errorf("recovering staging workspace: %w", err)
		}
	}
	for _, sub := range []string{name, name + "/blobs", name + "/work"} {
		if err := root.Mkdir(sub, 0700); err != nil {
			if !errors.Is(err, fs.ErrExist) {
				return nil, err
			}
			st, err := root.Lstat(sub)
			if err != nil || !st.IsDir() || st.Mode().Perm()&0077 != 0 {
				return nil, errors.New("unsafe staging workspace")
			}
		}
	}
	ok = true
	return &Transient{dir: filepath.Join(dir, name, "blobs"), lock: lock, max: max, staged: map[string]int64{}, released: make(chan struct{}), parked: map[string]*Partial{}, ttl: DefaultResumeTTL}, nil
}

// The marker contains a random directory key, not an arbitrary pathname.
// A nonempty legacy or unrelated directory is never silently adopted.
func workspace(root *os.Root, lock *os.File) (string, error) {
	var key [16]byte
	info, err := root.Lstat(marker)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		if _, err := lock.Readdirnames(1); !errors.Is(err, io.EOF) {
			return "", errors.New("refusing unowned nonempty staging directory; configure a new empty directory")
		}
		_, _ = rand.Read(key[:])
		f, err := root.OpenFile(marker, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return "", err
		}
		_, err = f.Write(key[:])
		if err = errors.Join(err, f.Close()); err != nil {
			return "", err
		}
	case err != nil:
		return "", err
	case !info.Mode().IsRegular() || info.Size() != int64(len(key)) || info.Mode().Perm()&0077 != 0:
		return "", errors.New("invalid staging ownership marker")
	default:
		f, err := root.Open(marker)
		if err != nil {
			return "", err
		}
		defer f.Close()
		if _, err := io.ReadFull(f, key[:]); err != nil {
			return "", err
		}
	}
	return "cafi-" + hex.EncodeToString(key[:]), nil
}
