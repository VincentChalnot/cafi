-- +goose Up
-- +goose StatementBegin

-- Imported data (milestone C3): what other tools already know about the files
-- of a source (Sist2 text/OCR/hash, Immich EXIF/OCR/CLIP/duplicate groups).
--
-- Nothing here is "ours": every row records where it came from (imports) and
-- is attached to a blob only when the external record was matched to an
-- indexed file with the same relative path, size and mtime (imported_files).
-- A file that changed after the external tool saw it does not match, so it
-- inherits nothing.

-- pgvector holds the CLIP embeddings. The extension belongs to the database;
-- it is created in public and referenced schema-qualified.
-- Serialised: two migrators (or test processes) creating it concurrently would collide on pg_extension.
SELECT pg_advisory_xact_lock(hashtext('cafi: create extension vector'));
CREATE EXTENSION IF NOT EXISTS vector SCHEMA public;

CREATE TABLE imports (
    id           INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind         TEXT NOT NULL CHECK (kind IN ('sist2', 'immich')),
    source_id    INT  NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    -- Distinguishes several imports of the same kind into one source. A new
    -- import replaces the previous one with the same (kind, source, label).
    label        TEXT NOT NULL DEFAULT '',
    -- Version of the tool that produced the data (sist2 descriptor, Immich API).
    tool_version TEXT NOT NULL DEFAULT '',
    -- The prefix mapping used to turn external paths into source-relative paths.
    prefix_map   JSONB NOT NULL DEFAULT '[]',
    started_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at  TIMESTAMPTZ,
    -- Aggregate counters of the run (see internal/importer.Report). No paths.
    report       JSONB NOT NULL DEFAULT '{}'
);

CREATE TABLE imported_files (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    import_id       INT  NOT NULL REFERENCES imports(id) ON DELETE CASCADE,
    -- Identifier in the external tool (sist2 document id, Immich asset id).
    external_id     TEXT NOT NULL,
    -- Path of the file relative to the source root, after prefix mapping,
    -- split like file_paths (folder '' for the root).
    folder          TEXT NOT NULL,
    filename        TEXT NOT NULL,
    -- Size is NULL when the external tool does not know it: such a record
    -- cannot be verified and never matches.
    size            BIGINT,
    mtime           BIGINT NOT NULL,
    mime_type       TEXT,
    -- Hash as the external tool computed it. hash_algo is 'sha1' (content),
    -- or 'immich:sha1-path' (Immich external libraries: a hash of the PATH,
    -- not of the content: never use it to identify content).
    hash_algo       TEXT,
    hash_value      TEXT,
    duplicate_group TEXT,
    -- matched: same path, size and mtime as an indexed file;
    -- stale:   the path is indexed but the file differs (changed since);
    -- orphan:  the path is not indexed (deleted, moved, excluded, not yet scanned).
    status          TEXT NOT NULL CHECK (status IN ('matched', 'stale', 'orphan')),
    reason          TEXT NOT NULL,
    file_path_id    BIGINT REFERENCES file_paths(id) ON DELETE SET NULL,
    -- Set only when status = 'matched'.
    blob_id         INT REFERENCES blobs(id) ON DELETE SET NULL,
    UNIQUE (import_id, external_id)
);

CREATE INDEX imported_files_blob_idx ON imported_files (blob_id) WHERE blob_id IS NOT NULL;
CREATE INDEX imported_files_path_idx ON imported_files (import_id, folder, filename);

-- Extracted text. kind 'ocr' is text recognised from an image, 'text' is text
-- extracted from the document itself. Stored for matched files only.
CREATE TABLE imported_texts (
    imported_file_id BIGINT NOT NULL REFERENCES imported_files(id) ON DELETE CASCADE,
    kind             TEXT NOT NULL CHECK (kind IN ('text', 'ocr')),
    content          TEXT NOT NULL,
    char_count       INT  NOT NULL,
    PRIMARY KEY (imported_file_id, kind)
);

-- Technical metadata (EXIF, image size, page count...) as the external tool
-- reports it. May contain GPS coordinates: never log it.
CREATE TABLE imported_metadata (
    imported_file_id BIGINT PRIMARY KEY REFERENCES imported_files(id) ON DELETE CASCADE,
    data             JSONB NOT NULL
);

-- Immich CLIP image embeddings. A DISTINCT table: Immich's model and
-- dimension (512) are not Cafi's text embedding model, and the two vector
-- spaces are not comparable.
CREATE TABLE immich_clip_embeddings (
    imported_file_id BIGINT PRIMARY KEY REFERENCES imported_files(id) ON DELETE CASCADE,
    model            TEXT NOT NULL,
    embedding        public.halfvec(512) NOT NULL
);

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

DROP TABLE IF EXISTS immich_clip_embeddings;
DROP TABLE IF EXISTS imported_metadata;
DROP TABLE IF EXISTS imported_texts;
DROP TABLE IF EXISTS imported_files;
DROP TABLE IF EXISTS imports;

-- The vector extension is left installed: it belongs to the database.

-- +goose StatementEnd
