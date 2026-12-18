// Package download relays an original from exactly one authorized live path.
package download

import (
	"context"
	"errors"
	"io"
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

var (
	ErrOffline = errors.New("source offline")
	ErrChanged = errors.New("original changed")
	ErrBusy    = errors.New("download capacity exceeded")
	ErrTimeout = errors.New("download timed out")
	// ErrRefused is the holder's own refusal: downloads switched off, a file
	// above its limit, a path it will not read.
	ErrRefused = errors.New("the holder refused the download")
)
