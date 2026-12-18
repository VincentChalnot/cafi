package scanner

import (
	"crypto/rand"
	"database/sql"
	"fmt"
	"sync"
	"time"
)

// Defaults for NewStateWriter. Losing a batch to a crash is harmless: rows
// missing from the state are hashed and sent again by the next scan, and the
// server's ingestion is idempotent.
const (
	DefaultBatchOps    = 1000
	DefaultBatchWindow = 500 * time.Millisecond
)

type stateOp struct {
	apply func(tx *sql.Tx) error
	flush chan struct{} // non-nil: commit what is pending, then close it
}

// StateWriter queues state updates and applies them in transactions of up to
// maxOps operations or window of time, whichever comes first, in the order
// they were queued. One commit per file (two with the ack) makes a scan of a
// large tree fsync-bound; one commit per batch does not.
//
// While a batch is open the writer holds the state database's single
// connection: do not call the StateDB's own methods between Flush calls.
type StateWriter struct {
	db         *StateDB
	maxOps     int
	window     time.Duration
	ops        chan stateOp
	done       chan struct{}
	generation [16]byte

	mu  sync.Mutex
	err error
}

// NewWriter starts a writer on the state database. Close it when done.
func (s *StateDB) NewWriter(maxOps int, window time.Duration) *StateWriter {
	if maxOps <= 0 {
		maxOps = DefaultBatchOps
	}
	if window <= 0 {
		window = DefaultBatchWindow
	}
	w := &StateWriter{db: s, maxOps: maxOps, window: window, ops: make(chan stateOp, 4*maxOps), done: make(chan struct{})}
	rand.Read(w.generation[:])
	go w.run()
	return w
}

func (w *StateWriter) setErr(err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err == nil {
		w.err = err
	}
}

func (w *StateWriter) run() {
	defer close(w.done)
	var (
		tx     *sql.Tx
		n      int
		timer  *time.Timer
		timerC <-chan time.Time
	)
	commit := func() {
		if tx == nil {
			return
		}
		if err := tx.Commit(); err != nil {
			w.setErr(fmt.Errorf("committing scan state: %w", err))
		}
		tx, n, timerC = nil, 0, nil
		timer.Stop()
	}
	for {
		select {
		case op, open := <-w.ops:
			if !open {
				commit()
				return
			}
			if op.flush != nil {
				commit()
				close(op.flush)
				continue
			}
			if tx == nil {
				var err error
				if tx, err = w.db.db.Begin(); err != nil {
					w.setErr(fmt.Errorf("starting scan state transaction: %w", err))
					continue
				}
				timer = time.NewTimer(w.window)
				timerC = timer.C
			}
			if err := op.apply(tx); err != nil {
				w.setErr(fmt.Errorf("writing scan state: %w", err))
			}
			if n++; n >= w.maxOps {
				commit()
			}
		case <-timerC:
			commit()
		}
	}
}

// Upsert queues StateDB.Upsert.
func (w *StateWriter) Upsert(sourceID, path, blake3 string, mtime, size int64) {
	w.ops <- stateOp{apply: func(tx *sql.Tx) error {
		_, err := tx.Exec(upsertSQL, sourceID, path, blake3, mtime, size, w.generation[:])
		return err
	}}
}

// MarkSent queues StateDB.MarkSent. The timestamp is taken when it is applied.
func (w *StateWriter) MarkSent(sourceID, path string) {
	w.ops <- stateOp{apply: func(tx *sql.Tx) error {
		_, err := tx.Exec(markSentSQL+` AND generation = ? AND blake3 IS NOT NULL`, time.Now().Unix(), sourceID, path, w.generation[:])
		return err
	}}
}

// PendingDelete records a retryable tombstone. Flush before sending deletes:
// a server commit followed by a lost ACK must also cover a file restored later.
func (w *StateWriter) PendingDelete(sourceID, path string) {
	w.ops <- stateOp{apply: func(tx *sql.Tx) error {
		_, err := tx.Exec(`UPDATE scan_state SET blake3 = NULL, sent_at = NULL, generation = ?
			WHERE source_id = ? AND path = ?`, w.generation[:], sourceID, path)
		return err
	}}
}

// Delete settles an acknowledged deletion of this generation only.
func (w *StateWriter) Delete(sourceID, path string) {
	w.ops <- stateOp{apply: func(tx *sql.Tx) error {
		_, err := tx.Exec(deleteSQL+` AND generation = ? AND blake3 IS NULL`, sourceID, path, w.generation[:])
		return err
	}}
}

// Flush blocks until everything queued so far is committed and returns the
// first error met since the writer started.
func (w *StateWriter) Flush() error {
	ch := make(chan struct{})
	w.ops <- stateOp{flush: ch}
	<-ch
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.err
}

// Close flushes and stops the writer. The writer must not be used afterwards.
func (w *StateWriter) Close() error {
	close(w.ops)
	<-w.done
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.err
}
