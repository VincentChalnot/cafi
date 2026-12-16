-- +goose Up
-- +goose StatementBegin

-- Dependency directories (vendor, node_modules…): third-party code that is not
-- the user's work. The detection (internal/markers) computes them with the
-- projects, in db.RebuildFolders.
--
--   dependency_dir          the name of the dependency directory this folder is,
--                           or is below (the outermost): NULL elsewhere. Its files
--                           are left alone by content extraction and the model.
--   project_review_reason   why a project root is flagged needs_review when it is
--                           not the weakness of its markers: "dependency dir
--                           without manifest" for a folder known only by the
--                           vendor/ in it.
ALTER TABLE folders
    ADD COLUMN dependency_dir        TEXT,
    ADD COLUMN project_review_reason TEXT;

CREATE INDEX folders_dependency_idx ON folders (source_id, path) WHERE dependency_dir IS NOT NULL;

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

DROP INDEX folders_dependency_idx;
ALTER TABLE folders
    DROP COLUMN project_review_reason,
    DROP COLUMN dependency_dir;

-- +goose StatementEnd
