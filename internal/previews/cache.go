package previews

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// cache is the store of derived previews, keyed (blake3, kind, generator version): content-addressed, so a
// hit never needs checking, and safe to delete at any time. Its size is bounded by dropping the least recently
// used files; a failure is remembered (negative cache) until a retry time.
type cache struct {
	dir string
	max int64
	// fixed makes the store an artifact store: nothing is ever evicted, and a put that would pass the bound is
	// refused with ErrQuota.
	fixed bool
	mu    sync.Mutex
	size  int64
}

// ErrQuota: the artifact store is full.
var ErrQuota = errors.New("the preview artifact quota is used up")

func newCache(dir string, max int64) (*cache, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	c := &cache{dir: dir, max: max}
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			if info, err := d.Info(); err == nil {
				c.size += info.Size()
			}
		}
		return nil
	})
	return c, nil
}

// path of a key: the key is made of a hex hash, a kind and a version, never of anything a user typed.
func (c *cache) path(key string) string {
	return filepath.Join(c.dir, key[:2], key)
}

func (c *cache) get(key string) ([]byte, bool) {
	p := c.path(key)
	data, err := os.ReadFile(p)
	if err != nil {
		return nil, false
	}
	now := time.Now()
	_ = os.Chtimes(p, now, now) // used: the last to go
	return data, true
}

func (c *cache) put(key string, data []byte) error {
	if c.fixed {
		c.mu.Lock()
		full := c.size+int64(len(data)) > c.max
		c.mu.Unlock()
		if full {
			return ErrQuota
		}
	}
	p := c.path(key)
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(p), ".tmp-")
	if err != nil {
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmp.Name())
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmp.Name())
		return err
	}
	if err := os.Rename(tmp.Name(), p); err != nil {
		_ = os.Remove(tmp.Name())
		return err
	}
	c.mu.Lock()
	c.size += int64(len(data))
	over := c.size > c.max && !c.fixed
	c.mu.Unlock()
	if over {
		c.evict()
	}
	return nil
}

// fail remembers that a generation failed: nothing is retried before until.
func (c *cache) fail(key string, until time.Time) {
	_ = c.put(key+".fail", []byte(strconv.FormatInt(until.Unix(), 10)))
}

// failedUntil returns when a failed generation may be retried; ok is false when none is remembered or it is over.
func (c *cache) failedUntil(key string, now time.Time) (time.Time, bool) {
	data, ok := c.get(key + ".fail")
	if !ok {
		return time.Time{}, false
	}
	n, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
	if err != nil {
		return time.Time{}, false
	}
	until := time.Unix(n, 0)
	if !until.After(now) {
		_ = os.Remove(c.path(key + ".fail"))
		return time.Time{}, false
	}
	return until, true
}

// evict drops the least recently used files until the cache is at 90 % of its bound.
func (c *cache) evict() {
	type entry struct {
		path string
		size int64
		at   time.Time
	}
	var all []entry
	var total int64
	_ = filepath.WalkDir(c.dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if info, err := d.Info(); err == nil {
			all = append(all, entry{p, info.Size(), info.ModTime()})
			total += info.Size()
		}
		return nil
	})
	sort.Slice(all, func(i, j int) bool { return all[i].at.Before(all[j].at) })
	target := c.max / 10 * 9
	for _, e := range all {
		if total <= target {
			break
		}
		if err := os.Remove(e.path); err == nil || errors.Is(err, fs.ErrNotExist) {
			total -= e.size
		}
	}
	c.mu.Lock()
	c.size = total
	c.mu.Unlock()
}

// has reports whether a key is stored, without touching it.
func (c *cache) has(key string) bool {
	_, err := os.Stat(c.path(key))
	return err == nil
}

// each calls fn with the name of every stored file.
func (c *cache) each(fn func(name string, size int64)) {
	_ = filepath.WalkDir(c.dir, func(_ string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && !strings.HasPrefix(d.Name(), ".tmp-") {
			if info, err := d.Info(); err == nil {
				fn(d.Name(), info.Size())
			}
		}
		return nil
	})
}

// remove deletes a stored file.
func (c *cache) remove(key string) {
	p := c.path(key)
	if info, err := os.Stat(p); err == nil {
		if os.Remove(p) == nil {
			c.mu.Lock()
			c.size -= info.Size()
			c.mu.Unlock()
		}
	}
}
