-- +goose Up
-- +goose StatementBegin

-- What the model endpoint is doing, as the process that works the classification
-- queue last saw it: the dashboard reads it, whichever process (the server, or
-- "cafi-server classify run") does the work.
CREATE TABLE llm_state (
    id         BOOLEAN PRIMARY KEY DEFAULT true CHECK (id),
    state      TEXT NOT NULL CHECK (state IN ('up', 'down')),
    -- Since when the endpoint has been in this state.
    since      TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_ok_at TIMESTAMPTZ,
    last_error TEXT,
    model      TEXT,
    endpoint   TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- A page of the review lists orders by confidence and filters on the effective
-- decision; the decisions index already serves the lookup per node.
CREATE INDEX decisions_review_idx ON decisions (source_id, id DESC) WHERE source <> 'human';

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

DROP INDEX decisions_review_idx;
DROP TABLE llm_state;

-- +goose StatementEnd
