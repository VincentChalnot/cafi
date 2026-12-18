// Package download relays an original from exactly one authorized live path.
package download

import (
	"context"
	"io"

	"github.com/VincentChalnot/cafi/internal/transfer"
)

// Target is resolved by the caller under the requesting user's authorization
// scope. Path is relative to SourceID. Never construct a Target from URL fields.
type Target struct {
	SourceID int
	Path     string
	Blake3   string
	Size     int64
}

// Service rechecks the indexed identity and never falls back to another path.
// Open returns a verified snapshot for this request only; callers must Close it.
type Service interface {
	Available(context.Context, Target) (bool, error)
	Open(context.Context, Target) (io.ReadSeekCloser, error)
}

// The errors are those of the transfer, so that what a Reader returns in the
// middle of a stream is the same as what Open returns.
var (
	ErrOffline = transfer.ErrOffline
	ErrChanged = transfer.ErrChanged
	ErrBusy    = transfer.ErrBusy
	// ErrTimeout: the holder went silent for the stall timeout.
	ErrTimeout = transfer.ErrStalled
	// ErrRefused is the holder's own refusal: downloads switched off, a file
	// above its limit, a path it will not read.
	ErrRefused = transfer.ErrRefused
)

type checkKey struct{}

// WithCheck returns a context that makes Open's result call check before the
// first byte it releases and every 30 seconds while a long transfer streams,
// and end the stream with its error: rights are those of the moment bytes
// leave, not of the request that started them.
func WithCheck(ctx context.Context, check func(context.Context) error) context.Context {
	return context.WithValue(ctx, checkKey{}, check)
}

func checkOf(ctx context.Context) func(context.Context) error {
	f, _ := ctx.Value(checkKey{}).(func(context.Context) error)
	return f
}
