-- +goose Up
-- +goose StatementBegin

-- Path normalisation (foundations §3).
--
-- The legacy path.Split-based ingestion stored folders WITH a trailing slash
-- (e.g. 'documents/2024/'), or '' for the source root. Reconstructing the full
-- path as `folder || '/' || filename` produced double slashes and leading
-- slashes. Normalise to the canonical form: no leading slash, no trailing
-- slash, '' for the source root.
--
-- This rewrite MUST run before the composite primary key is rebuilt as a
-- UNIQUE constraint below, otherwise two rows that differ only by a trailing
-- slash would collide.
UPDATE file_paths SET folder = rtrim(folder, '/');

-- file_paths surrogate key (foundations §4).
--
-- ParadeDB's BM25 index requires a single key_field, and Phase 1 needs a BM25
-- index on filename. Add a BIGINT identity surrogate and demote the natural
-- key to a UNIQUE constraint. ON CONFLICT (source_id, folder, filename)
-- behaviour in UpsertFilePath is unchanged.
ALTER TABLE file_paths ADD COLUMN id BIGINT GENERATED ALWAYS AS IDENTITY;
ALTER TABLE file_paths DROP CONSTRAINT file_paths_pkey;
ALTER TABLE file_paths ADD PRIMARY KEY (id);
ALTER TABLE file_paths ADD CONSTRAINT file_paths_source_folder_filename_key
    UNIQUE (source_id, folder, filename);

-- blob_content surrogate key (foundations §4).
--
-- blob_content previously had NO primary key at all, so nothing prevented
-- duplicate (blob_id, code, content) rows. Give it an identity surrogate.
ALTER TABLE blob_content ADD COLUMN id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY;

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

ALTER TABLE blob_content DROP COLUMN id;

ALTER TABLE file_paths DROP CONSTRAINT file_paths_source_folder_filename_key;
ALTER TABLE file_paths DROP CONSTRAINT file_paths_pkey;
ALTER TABLE file_paths DROP COLUMN id;
ALTER TABLE file_paths ADD PRIMARY KEY (source_id, folder, filename);

-- Path normalisation is not reversible: the original trailing-slash form is
-- not recoverable from the normalised data, so the Down path leaves folders
-- as-is.

-- +goose StatementEnd
