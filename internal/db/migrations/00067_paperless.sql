-- +goose Up
-- +goose StatementBegin

-- Admin documents for Paperless (spec 10 §D). A category flagged paperless makes the files of the folders whose verdict
-- falls in it candidates to be sent.
ALTER TABLE theme_categories ADD COLUMN paperless BOOLEAN NOT NULL DEFAULT false;

-- What a person said about a document, by content (BLAKE3): sent to Paperless (a copy_to_paperless operation was made for it), or not
-- an administrative document. Append-only; the latest row of a blob wins. "Sent" is tracked here: Cafi cannot yet ask Paperless
-- what it holds (open question 1 of the spec).
CREATE TABLE paperless_decisions (
    id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    blob_id    INT  NOT NULL REFERENCES blobs(id) ON DELETE CASCADE,
    action     TEXT NOT NULL CHECK (action IN ('send', 'not_admin')),
    op_id      BIGINT REFERENCES tidy_ops(id) ON DELETE SET NULL,
    decided_by INT  REFERENCES users(id) ON DELETE SET NULL,
    decided_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX paperless_decisions_blob_idx ON paperless_decisions (blob_id, id DESC);

CREATE VIEW current_paperless_decisions AS
SELECT DISTINCT ON (blob_id) *
  FROM paperless_decisions
 ORDER BY blob_id, id DESC;
-- +goose StatementEnd
-- +goose StatementBegin
CREATE TRIGGER paperless_decisions_no_update BEFORE UPDATE ON paperless_decisions
    FOR EACH ROW EXECUTE FUNCTION append_only();
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

DROP VIEW current_paperless_decisions;
DROP TABLE paperless_decisions;
ALTER TABLE theme_categories DROP COLUMN paperless;

-- +goose StatementEnd
