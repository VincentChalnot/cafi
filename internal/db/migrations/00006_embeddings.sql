-- +goose Up
-- +goose StatementBegin

-- Embeddings (milestone C6, spec 06). Migrations 00006..00019 belong to the main
-- line; C3 (importers) starts at 00020.

-- pgvector holds the vectors. The extension belongs to the database, not to a
-- schema: it is created in public and referenced schema-qualified.
CREATE EXTENSION IF NOT EXISTS vector SCHEMA public;

-- One row per embedding model that ever produced vectors; one is active.
CREATE TABLE embedding_models (
    id         INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    code       TEXT NOT NULL UNIQUE,
    dimension  INT  NOT NULL CHECK (dimension BETWEEN 1 AND 4000),
    normalized BOOL NOT NULL DEFAULT true,
    active     BOOL NOT NULL DEFAULT false,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX embedding_models_one_active_idx ON embedding_models (active) WHERE active;

-- The vectors of content chunks. The column has no fixed dimension: models of
-- different sizes can coexist while a re-embed runs. HNSW needs one, so the
-- indexes are per model, partial and on a cast to the model's dimension
-- (db.EnsureVectorIndex); queries repeat that expression.
CREATE TABLE blob_embeddings (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    content_id  BIGINT NOT NULL REFERENCES blob_content(id) ON DELETE CASCADE,
    model_id    INT    NOT NULL REFERENCES embedding_models(id) ON DELETE CASCADE,
    chunk_index INT    NOT NULL DEFAULT 0,
    char_start  INT    NOT NULL,
    char_end    INT    NOT NULL,
    embedding   public.halfvec NOT NULL,
    UNIQUE (content_id, model_id, chunk_index)
);

-- Embedding is a stage after extraction, off blob_content: it needs neither the
-- original nor an online client. A blob is queued when its content is stored,
-- and by the backfill for content that has no vectors of the active model.
--   status: pending | processing | done | failed
CREATE TABLE embed_queue (
    blob_id         INT PRIMARY KEY REFERENCES blobs(id) ON DELETE CASCADE,
    model_id        INT NOT NULL REFERENCES embedding_models(id) ON DELETE CASCADE,
    status          TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'processing', 'done', 'failed')),
    attempts        SMALLINT NOT NULL DEFAULT 0,
    available_after TIMESTAMPTZ NOT NULL DEFAULT now(),
    locked_by       TEXT,
    locked_at       TIMESTAMPTZ,
    last_error      TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX embed_queue_claim_idx ON embed_queue (status, available_after);

-- Vectors of theme labels (C7 consolidation groups labels by meaning). Few rows:
-- scanned exactly, no index.
CREATE TABLE label_embeddings (
    model_id  INT  NOT NULL REFERENCES embedding_models(id) ON DELETE CASCADE,
    label     TEXT NOT NULL,
    embedding public.halfvec NOT NULL,
    PRIMARY KEY (model_id, label)
);

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

DROP TABLE label_embeddings;
DROP TABLE embed_queue;
DROP TABLE blob_embeddings;
DROP TABLE embedding_models;
-- The vector extension is left installed: it belongs to the database.

-- +goose StatementEnd
