package httpapi

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

// causeAttrs are the log attributes of an internal error. By default they
// describe the error without quoting it: the Go type of every error in the
// chain, the PostgreSQL SQLSTATE and constraint name, and whether a context was
// canceled or timed out. The text of an error can hold a query, a path, a file
// name or a token, so it is logged only with CAFI_LOG_SENSITIVE.
func (s *Server) causeAttrs(err error) []any {
	if err == nil {
		return nil
	}
	attrs := []any{"error_chain", strings.Join(errorTypes(err, nil), " > ")}
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		attrs = append(attrs, "sqlstate", pg.Code)
		if pg.ConstraintName != "" {
			attrs = append(attrs, "constraint", pg.ConstraintName)
		}
	}
	if errors.Is(err, context.Canceled) {
		attrs = append(attrs, "canceled", true)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		attrs = append(attrs, "deadline_exceeded", true)
	}
	if s.cfg.LogSensitive {
		attrs = append(attrs, "error", err.Error())
	}
	return attrs
}

// errorTypes lists the Go types of err and of the errors it wraps.
func errorTypes(err error, out []string) []string {
	for err != nil && len(out) < 16 {
		out = append(out, fmt.Sprintf("%T", err))
		if multi, ok := err.(interface{ Unwrap() []error }); ok {
			for _, e := range multi.Unwrap() {
				out = errorTypes(e, out)
			}
			return out
		}
		err = errors.Unwrap(err)
	}
	return out
}
