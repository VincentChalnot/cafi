// Package triage is the workflow that turns verdicts into human decisions fast (docs/specs/10-triage-workflows.md,
// section A): a queue of the folders worth a person's attention, ordered by what answering them is worth, the
// card with the evidence to decide, bulk application to similar siblings, batches that can be undone, and the
// measures of how it goes. Everything is read and written under the caller's authz.Scope.
package triage

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/VincentChalnot/cafi/internal/classify"
	"github.com/VincentChalnot/cafi/internal/db"
)

// Errors a caller maps to answers.
var (
	ErrNotFound  = errors.New("not found")
	ErrForbidden = errors.New("forbidden")
	ErrInvalid   = errors.New("invalid")
	// ErrNothingToAccept: the folder has no verdict to accept.
	ErrNothingToAccept = errors.New("the folder has no verdict to accept")
	// ErrStaleCard: the verdict the person reviewed is no longer the effective one; nothing was recorded.
	ErrStaleCard = errors.New("the card changed since it was shown")
)

// StaleCardError names the folder whose card must be reloaded. It matches ErrStaleCard.
type StaleCardError struct{ FolderID int64 }

func (e *StaleCardError) Error() string {
	return fmt.Sprintf("%v (folder %d: reload the card; nothing was recorded)", ErrStaleCard, e.FolderID)
}
func (e *StaleCardError) Is(target error) bool { return target == ErrStaleCard }

func invalid(format string, a ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, a...))
}

// Store is the triage workflow of a database.
type Store struct {
	DB   *db.DB
	Pool *pgxpool.Pool
	// Curator records the human decisions and describes folders.
	Curator *classify.Curator
	// SkipPaths are the "<source or *>:<folder>" subtrees another tool manages (Immich): never asked about.
	SkipPaths []string
	// PreviewURL signs the link of a preview for a user; nil when previews are not enabled.
	PreviewURL func(blake3, kind string, userID int) string
	// SimilarThreshold is the cosine above which two siblings look alike (default 0.85).
	SimilarThreshold float64
}

// New returns a store.
func New(database *db.DB, cur *classify.Curator, skipPaths []string) *Store {
	return &Store{DB: database, Pool: database.Pool, Curator: cur, SkipPaths: skipPaths, SimilarThreshold: 0.85}
}

type sqlArgs struct{ vals []any }

func (a *sqlArgs) add(v any) string {
	a.vals = append(a.vals, v)
	return fmt.Sprintf("$%d", len(a.vals))
}

func parentOf(p string) string {
	if i := strings.LastIndex(p, "/"); i >= 0 {
		return p[:i]
	}
	return ""
}

func under(prefix, path string) bool {
	return prefix == "" || path == prefix || strings.HasPrefix(path, prefix+"/")
}

// cursor is where the next page of the queue starts.
type cursor struct {
	Skipped bool    `json:"s"`
	Impact  float64 `json:"i"`
	Files   int64   `json:"f"`
	Source  string  `json:"c"`
	Path    string  `json:"p"`
}

func (c cursor) encode() string {
	b, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(b)
}

func decodeCursor(s string) (*cursor, error) {
	if s == "" {
		return nil, nil
	}
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return nil, invalid("the cursor is not one this server gave")
	}
	var c cursor
	if err := json.Unmarshal(b, &c); err != nil {
		return nil, invalid("the cursor is not one this server gave")
	}
	return &c, nil
}
