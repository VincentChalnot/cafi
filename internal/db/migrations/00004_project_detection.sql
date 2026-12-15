-- +goose Up
-- +goose StatementBegin

-- Project detection (plan C2). The verdict of a folder is derived from its
-- markers (internal/markers) by db.RebuildFolders, like the rest of folders.
--
--   project_role     'root'       topmost project: the unit that is classified
--                    'subproject' a strong project nested in a root (only noted)
--                    'inside'     any other folder below a root
--                    NULL         not in a project
--   project_type, project_category, project_confidence ('high' | 'low'),
--   project_markers  set on roots and subprojects: what was detected and why
--   project_root_id  topmost enclosing root, for subprojects and inside folders
--   subproject_count on roots: nested projects below
--   needs_review     a root detected from weak markers only (low confidence):
--                    sent to the LLM for a verdict
ALTER TABLE folders
    ADD COLUMN project_role       TEXT CHECK (project_role IN ('root', 'subproject', 'inside')),
    ADD COLUMN project_type       TEXT,
    ADD COLUMN project_category   TEXT,
    ADD COLUMN project_confidence TEXT CHECK (project_confidence IN ('high', 'low')),
    ADD COLUMN project_markers    TEXT[] NOT NULL DEFAULT '{}',
    ADD COLUMN project_root_id    BIGINT REFERENCES folders(id) ON DELETE SET NULL,
    ADD COLUMN subproject_count   INT NOT NULL DEFAULT 0,
    ADD COLUMN needs_review       BOOLEAN NOT NULL DEFAULT false;

CREATE INDEX folders_projects_idx ON folders (source_id, project_role) WHERE project_role IN ('root', 'subproject');
CREATE INDEX folders_project_root_idx ON folders (project_root_id) WHERE project_root_id IS NOT NULL;

-- Fingerprint of the marker table the folders of a source were computed with:
-- a different table (new default, CAFI_MARKERS_FILE changed) makes them stale,
-- and the server recomputes them at startup. NULL = computed before C2.
ALTER TABLE sources ADD COLUMN folders_markers_hash TEXT;

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

ALTER TABLE sources DROP COLUMN folders_markers_hash;
DROP INDEX folders_project_root_idx;
DROP INDEX folders_projects_idx;
ALTER TABLE folders
    DROP COLUMN needs_review,
    DROP COLUMN subproject_count,
    DROP COLUMN project_root_id,
    DROP COLUMN project_markers,
    DROP COLUMN project_confidence,
    DROP COLUMN project_category,
    DROP COLUMN project_type,
    DROP COLUMN project_role;

-- +goose StatementEnd
