-- +goose Up
-- +goose StatementBegin

-- The project catalogue (spec 10 §C): what a person says about each project root. Append-only history like
-- decisions: the latest row of a project wins, nothing is ever rewritten.
CREATE TABLE project_states (
    id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_id  INT  NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    path       TEXT NOT NULL,
    state      TEXT NOT NULL CHECK (state IN ('active', 'archived', 'abandoned', 'unsure')),
    note       TEXT NOT NULL DEFAULT '',
    decided_by INT  REFERENCES users(id) ON DELETE SET NULL,
    decided_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX project_states_latest_idx ON project_states (source_id, path, id DESC);

CREATE VIEW current_project_states AS
SELECT DISTINCT ON (source_id, path) *
  FROM project_states
 ORDER BY source_id, path, id DESC;
-- +goose StatementEnd
-- +goose StatementBegin
CREATE TRIGGER project_states_no_update BEFORE UPDATE ON project_states
    FOR EACH ROW EXECUTE FUNCTION append_only();
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

DROP VIEW current_project_states;
DROP TABLE project_states;

-- +goose StatementEnd
