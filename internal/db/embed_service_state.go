package db

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// EmbeddingServiceState is what the embedding service was last seen doing.
type EmbeddingServiceState struct {
	State     string
	Since     time.Time
	LastOKAt  *time.Time
	LastError *string
	Model     *string
	Endpoint  *string
	UpdatedAt time.Time
}

// SetEmbeddingServiceState records that the service answered (up) or did not (down). Since moves only when the state
// changes.
func (d *DB) SetEmbeddingServiceState(ctx context.Context, up bool, model, endpoint, errMsg string) error {
	state := "down"
	if up {
		state = "up"
	}
	_, err := d.Pool.Exec(ctx, `
		INSERT INTO embedding_service_state (state, last_ok_at, last_error, model, endpoint)
		VALUES ($1, CASE WHEN $1 = 'up' THEN now() END, nullif($4, ''), nullif($2, ''), nullif($3, ''))
		ON CONFLICT (id) DO UPDATE SET
		   since = CASE WHEN embedding_service_state.state = EXCLUDED.state THEN embedding_service_state.since ELSE now() END,
		   state = EXCLUDED.state,
		   last_ok_at = CASE WHEN EXCLUDED.state = 'up' THEN now() ELSE embedding_service_state.last_ok_at END,
		   last_error = EXCLUDED.last_error,
		   model = coalesce(EXCLUDED.model, embedding_service_state.model),
		   endpoint = coalesce(EXCLUDED.endpoint, embedding_service_state.endpoint),
		   updated_at = now()`, state, model, endpoint, errMsg)
	return err
}

// GetEmbeddingServiceState returns the last state recorded (nil if the workers never reached the service).
func (d *DB) GetEmbeddingServiceState(ctx context.Context) (*EmbeddingServiceState, error) {
	var s EmbeddingServiceState
	err := d.Pool.QueryRow(ctx, `SELECT state, since, last_ok_at, last_error, model, endpoint, updated_at FROM embedding_service_state`).
		Scan(&s.State, &s.Since, &s.LastOKAt, &s.LastError, &s.Model, &s.Endpoint, &s.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return &s, err
}
