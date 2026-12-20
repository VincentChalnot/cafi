-- +goose Up
-- What a merge of two categories or a move of a label changed, as much as it takes to put it back (D285). The
-- taxonomy is personal: a change belongs to its owner and is only ever undone by them. Undoing marks the row; nothing
-- is rewritten.
CREATE TABLE taxonomy_changes (
    id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    owner_id   INT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    kind       TEXT NOT NULL CHECK (kind IN ('merge', 'move')),
    changed_by INT REFERENCES users(id) ON DELETE SET NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    undone_at  TIMESTAMPTZ,
    undone_by  INT REFERENCES users(id) ON DELETE SET NULL,
    payload    JSONB NOT NULL
);
CREATE INDEX taxonomy_changes_owner_idx ON taxonomy_changes (owner_id, id DESC);

-- +goose Down
DROP TABLE taxonomy_changes;
