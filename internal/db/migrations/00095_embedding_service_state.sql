-- +goose Up
-- +goose StatementBegin

-- What the embedding service was last seen doing, as the embedding workers saw it (one row: the service is the
-- server's, not a user's). The classification endpoint has the same in llm_state, per owner.
CREATE TABLE embedding_service_state (
    id         BOOLEAN PRIMARY KEY DEFAULT true CHECK (id),
    state      TEXT NOT NULL CHECK (state IN ('up', 'down')),
    since      TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_ok_at TIMESTAMPTZ,
    last_error TEXT,
    model      TEXT,
    endpoint   TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

DROP TABLE embedding_service_state;

-- +goose StatementEnd
