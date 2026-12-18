-- +goose Up
-- +goose StatementBegin
-- Paperless is gone from Cafi (D249): a copy to a second index is a second source of truth.
-- A copy_to_paperless operation was never executed, so its rows leave with their events (cascade).
-- Approved tidy_revisions are immutable and keep the kind they recorded; nothing reads it any more.
DROP VIEW current_paperless_decisions;
DROP TABLE paperless_decisions;
ALTER TABLE theme_categories DROP COLUMN paperless;

DELETE FROM tidy_ops WHERE kind = 'copy_to_paperless';
ALTER TABLE tidy_ops DROP CONSTRAINT tidy_ops_kind_check,
    ADD CONSTRAINT tidy_ops_kind_check CHECK (kind IN ('move_folder', 'move_file', 'merge_folders', 'archive_project', 'delete_copy'));

-- The manual "Paperless" plan, once empty and never approved, has no reason to stay.
DELETE FROM tidy_plans p
 WHERE p.name = 'Paperless' AND p.scope @> '{"manual": true}'
   AND NOT EXISTS (SELECT FROM tidy_ops o WHERE o.plan_id = p.id)
   AND NOT EXISTS (SELECT FROM tidy_revisions r WHERE r.plan_id = p.id);
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
-- The schema comes back, the data does not: the decisions, the category flags and the deleted
-- operations are not restored.
ALTER TABLE tidy_ops DROP CONSTRAINT tidy_ops_kind_check,
    ADD CONSTRAINT tidy_ops_kind_check CHECK (kind IN ('move_folder', 'move_file', 'merge_folders', 'archive_project', 'delete_copy', 'copy_to_paperless'));
ALTER TABLE theme_categories ADD COLUMN paperless BOOLEAN NOT NULL DEFAULT false;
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
CREATE TRIGGER paperless_decisions_no_update BEFORE UPDATE ON paperless_decisions
    FOR EACH ROW EXECUTE FUNCTION append_only();
-- +goose StatementEnd
