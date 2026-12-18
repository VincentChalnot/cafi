// Package folders keeps the folders table (aggregated per-folder statistics)
// up to date.
//
// Folders are derived data. After a sync session changes the paths of a
// source, the source is scheduled; a background worker coalesces requests and
// recomputes the whole source (db.RebuildFolders). A rebuild is a few set-based
// SQL statements and does not slow the sync session down: the client never
// waits for it. A database populated before folders existed is backfilled the
// same way (Backfill, or `cafi-server folders rebuild`).
package folders

import (
	"context"
	"log"
	"sync"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
)

// DefaultDebounce is how long the worker waits for more changes before it
// rebuilds: a client that syncs several sources in a row triggers one rebuild
// per source, and sessions in quick succession are merged.
const DefaultDebounce = 2 * time.Second

// retryDelay is how long a failed rebuild waits before it is tried again.
const retryDelay = 10 * time.Second

// Maintainer recomputes folders in the background.
type Maintainer struct {
	DB       *db.DB
	Debounce time.Duration

	mu      sync.Mutex
	after   func(ctx context.Context, sourceID int)
	pending map[int]bool
	busy    bool
	wake    chan struct{}
}

// NewMaintainer returns a maintainer; start it with Run.
func NewMaintainer(database *db.DB, debounce time.Duration) *Maintainer {
	if debounce <= 0 {
		debounce = DefaultDebounce
	}
	return &Maintainer{DB: database, Debounce: debounce, pending: map[int]bool{}, wake: make(chan struct{}, 1)}
}

// OnRebuilt sets a function called after the folders of a source were
// recomputed (the classification rescan hangs here). It runs in the rebuilding
// goroutine, so a slow one delays the next rebuild.
func (m *Maintainer) OnRebuilt(f func(ctx context.Context, sourceID int)) {
	m.mu.Lock()
	m.after = f
	m.mu.Unlock()
}

func (m *Maintainer) rebuilt(ctx context.Context, sourceID int) {
	m.mu.Lock()
	f := m.after
	m.mu.Unlock()
	if f != nil {
		f(ctx, sourceID)
	}
}

// Schedule requests a rebuild of a source's folders.
func (m *Maintainer) Schedule(sourceID int) {
	m.mu.Lock()
	m.pending[sourceID] = true
	m.mu.Unlock()
	select {
	case m.wake <- struct{}{}:
	default:
	}
}

// Refresh recomputes the folders of a source now, in the caller's goroutine,
// and cancels the pending background request for it: a sync session about to
// pull file contents needs to know which files are inside projects.
func (m *Maintainer) Refresh(ctx context.Context, sourceID int) error {
	m.mu.Lock()
	delete(m.pending, sourceID)
	m.mu.Unlock()
	start := time.Now()
	n, err := m.DB.RebuildFolders(ctx, sourceID)
	if err != nil {
		return err
	}
	log.Printf("folders: source %d rebuilt: %d folders in %s", sourceID, n, time.Since(start).Round(time.Millisecond))
	m.rebuilt(ctx, sourceID)
	return nil
}

// Backfill schedules every source that has paths but no folders yet.
func (m *Maintainer) Backfill(ctx context.Context) error {
	ids, err := m.DB.SourcesNeedingFolders(ctx)
	if err != nil {
		return err
	}
	for _, id := range ids {
		log.Printf("folders: source %d has no folder statistics yet, scheduling a rebuild", id)
		m.Schedule(id)
	}
	return nil
}

// Run processes rebuild requests until ctx is done.
func (m *Maintainer) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-m.wake:
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(m.Debounce):
		}
		m.mu.Lock()
		ids := make([]int, 0, len(m.pending))
		for id := range m.pending {
			ids = append(ids, id)
		}
		m.pending = map[int]bool{}
		m.busy = len(ids) > 0
		m.mu.Unlock()

		for _, id := range ids {
			start := time.Now()
			n, err := m.DB.RebuildFolders(ctx, id)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Printf("folders: rebuilding source %d failed (retrying in %s): %v", id, retryDelay, err)
				time.AfterFunc(retryDelay, func() { m.Schedule(id) })
				continue
			}
			log.Printf("folders: source %d rebuilt: %d folders in %s", id, n, time.Since(start).Round(time.Millisecond))
			m.rebuilt(ctx, id)
		}
		m.mu.Lock()
		m.busy = false
		m.mu.Unlock()
	}
}

// WaitIdle blocks until no rebuild is pending or running (tests, shutdown).
func (m *Maintainer) WaitIdle(ctx context.Context) error {
	for {
		m.mu.Lock()
		idle := len(m.pending) == 0 && !m.busy && len(m.wake) == 0
		m.mu.Unlock()
		if idle {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}
