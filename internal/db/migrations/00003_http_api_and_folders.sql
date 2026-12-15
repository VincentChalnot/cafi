-- +goose Up
-- +goose StatementBegin

-- Phase 1: HTTP API (specs/02-web-api.md) and folders (plan C1).

-- BM25 filename search needs pg_search (ParadeDB ships it preinstalled).
CREATE EXTENSION IF NOT EXISTS pg_search;

-- Web tokens (JWT revocation list, spec 02 §2.2).
CREATE TABLE web_tokens (
    id           INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id      INT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    jti          UUID NOT NULL UNIQUE,
    name         TEXT NOT NULL,
    scope        TEXT NOT NULL DEFAULT 'admin',
    issued_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at   TIMESTAMPTZ NOT NULL,
    revoked_at   TIMESTAMPTZ,
    last_used_at TIMESTAMPTZ
);
-- A name can be reused once its previous token is revoked.
CREATE UNIQUE INDEX web_tokens_user_name_active_idx ON web_tokens (user_id, name) WHERE revoked_at IS NULL;

-- Source bookkeeping.
--   last_seen_at     : last handshake of a client (spec 02 §4.2).
--   index_changed_at : last time a sync session changed the source's paths.
--   folders_built_at : when folders (below) were last computed; NULL = never
--                      (a database populated before this migration).
ALTER TABLE sources
    ADD COLUMN last_seen_at TIMESTAMPTZ,
    ADD COLUMN index_changed_at TIMESTAMPTZ,
    ADD COLUMN folders_built_at TIMESTAMPTZ;

-- Folders are first-class nodes with aggregated statistics. A row exists for
-- every folder that has at least one non-deleted file somewhere below it,
-- the source root (path '') included. They are derived data: recomputed from
-- file_paths and blobs (internal/db/folders.go), never edited.
CREATE TABLE folders (
    id                BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_id         INT NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    path              TEXT NOT NULL,               -- '' for the source root, no leading/trailing slash
    name              TEXT NOT NULL,               -- last path segment, '' for the root
    parent_id         BIGINT REFERENCES folders(id) ON DELETE CASCADE,
    depth             INT NOT NULL,                -- 0 for the root
    folder_count      INT NOT NULL,                -- direct sub-folders
    direct_file_count BIGINT NOT NULL,             -- non-deleted files directly inside
    file_count        BIGINT NOT NULL,             -- ... recursively
    direct_size       BIGINT NOT NULL,             -- bytes, direct files
    total_size        BIGINT NOT NULL,             -- bytes, recursive
    min_mtime         BIGINT,                      -- Unix seconds, recursive
    max_mtime         BIGINT,
    mime_counts       JSONB NOT NULL DEFAULT '{}', -- recursive: {"image/jpeg": 12, ...}
    markers           TEXT[] NOT NULL DEFAULT '{}',-- project markers directly inside (internal/markers keys)
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (source_id, path)
);
CREATE INDEX folders_parent_idx ON folders (parent_id);

-- Search (spec 02 §5.1, §5.2).
CREATE INDEX file_paths_search_idx ON file_paths
USING bm25 (id, (filename::pdb.source_code('ascii_folding=true')), (folder::pdb.source_code('ascii_folding=true')))
WITH (key_field = 'id');
CREATE INDEX file_paths_source_mtime_idx ON file_paths (source_id, mtime DESC);
CREATE INDEX file_paths_source_folder_idx ON file_paths (source_id, folder text_pattern_ops);
CREATE INDEX blobs_mime_type_idx ON blobs (mime_type text_pattern_ops);
CREATE INDEX blobs_size_idx ON blobs (size);

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

DROP INDEX blobs_size_idx;
DROP INDEX blobs_mime_type_idx;
DROP INDEX file_paths_source_folder_idx;
DROP INDEX file_paths_source_mtime_idx;
DROP INDEX file_paths_search_idx;
DROP TABLE folders;
ALTER TABLE sources
    DROP COLUMN folders_built_at,
    DROP COLUMN index_changed_at,
    DROP COLUMN last_seen_at;
DROP TABLE web_tokens;
-- The pg_search extension is left installed: it belongs to the database, not
-- to this schema, and other schemas may use it.

-- +goose StatementEnd
