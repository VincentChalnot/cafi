-- +goose Up
-- +goose StatementBegin

-- Content indexation (milestone C4, spec 04 §6). Migrations 00005..00019 belong
-- to the main line; C3 (importers) starts at 00020.

-- blob_content is redesigned around blocks (pages, sheets, segments) with a
-- real key, so search can point at "page 7" and BM25 has a key_field. The old
-- table never held a row: nothing wrote to it.
DROP TABLE blob_content;
CREATE TABLE blob_content (
    id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    blob_id        INT  NOT NULL REFERENCES blobs(id) ON DELETE CASCADE,
    processor_code TEXT NOT NULL,
    block_index    INT  NOT NULL DEFAULT 0,
    block_kind     TEXT NOT NULL DEFAULT 'whole',
    block_label    TEXT,
    content        TEXT NOT NULL,
    char_count     INT  NOT NULL,
    UNIQUE (blob_id, processor_code, block_index)
);
CREATE INDEX blob_content_blob_idx ON blob_content (blob_id);
CREATE INDEX blob_content_search_idx ON blob_content
USING bm25 (id, (content::pdb.unicode_words('ascii_folding=true')))
WITH (key_field = 'id');

-- blob_metadata: one row per (blob, processor, key), with typed values for
-- range filters.
ALTER TABLE blob_metadata
    ADD COLUMN processor_code TEXT NOT NULL DEFAULT '',
    ADD COLUMN value_num DOUBLE PRECISION,
    ADD COLUMN value_ts  TIMESTAMPTZ;
ALTER TABLE blob_metadata DROP CONSTRAINT blob_metadata_pkey;
ALTER TABLE blob_metadata ADD PRIMARY KEY (blob_id, processor_code, code);
CREATE INDEX blob_metadata_num_idx ON blob_metadata (code, value_num) WHERE value_num IS NOT NULL;
CREATE INDEX blob_metadata_ts_idx  ON blob_metadata (code, value_ts)  WHERE value_ts IS NOT NULL;

-- index_queue: priorities, retries with backoff, and leases that survive a
-- restart (a lease is locked_by + locked_at; stale ones are reclaimed).
--
-- status: pending | awaiting_source | staging | staged | processing | done |
--         failed | skipped
--   pending         ready to be acquired (by a worker for a local source, by a
--                   sync session for a remote one)
--   awaiting_source a pull failed for a reason on the source's side; woken when
--                   a client holding the blob connects
--   staging         being pulled, staged  pulled and verified, bytes in staging
--   processing      processors running
--   skipped         reason: no_processor | no_path | policy (see reason)
ALTER TABLE index_queue
    ADD COLUMN priority        SMALLINT NOT NULL DEFAULT 100,
    ADD COLUMN attempts        SMALLINT NOT NULL DEFAULT 0,
    ADD COLUMN available_after TIMESTAMPTZ NOT NULL DEFAULT now(),
    ADD COLUMN locked_by       TEXT,
    ADD COLUMN locked_at       TIMESTAMPTZ,
    ADD COLUMN last_error      TEXT,
    ADD COLUMN reason          TEXT;
ALTER TABLE index_queue ADD CONSTRAINT index_queue_status_check
    CHECK (status IN ('pending', 'awaiting_source', 'staging', 'staged', 'processing', 'done', 'failed', 'skipped'));
CREATE INDEX index_queue_claim_idx ON index_queue (status, priority, available_after);

-- Which processors ran on a blob, with which configuration: a changed
-- processor makes its results stale (re-running is explicit: `reindex`).
CREATE TABLE processor_runs (
    blob_id        INT  NOT NULL REFERENCES blobs(id) ON DELETE CASCADE,
    processor_code TEXT NOT NULL,
    config_hash    TEXT NOT NULL,
    status         TEXT NOT NULL CHECK (status IN ('ok', 'failed', 'skipped')),
    ran_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    duration_ms    INT,
    PRIMARY KEY (blob_id, processor_code)
);

-- errors: per-blob processor failures. jobs was an empty abstraction (spec 04
-- §6.4): dropped, with the column that referenced it.
ALTER TABLE errors DROP COLUMN job_id;
DROP TABLE jobs;
ALTER TABLE errors ADD COLUMN created_at TIMESTAMPTZ NOT NULL DEFAULT now();
CREATE INDEX errors_blob_idx ON errors (blob_id);

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

DROP INDEX errors_blob_idx;
ALTER TABLE errors DROP COLUMN created_at;
CREATE TABLE jobs (
    id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at TIMESTAMPTZ
);
ALTER TABLE errors ADD COLUMN job_id INT REFERENCES jobs(id) ON DELETE CASCADE;

DROP TABLE processor_runs;

DROP INDEX index_queue_claim_idx;
ALTER TABLE index_queue DROP CONSTRAINT index_queue_status_check;
ALTER TABLE index_queue
    DROP COLUMN reason, DROP COLUMN last_error, DROP COLUMN locked_at, DROP COLUMN locked_by,
    DROP COLUMN available_after, DROP COLUMN attempts, DROP COLUMN priority;

DROP INDEX blob_metadata_ts_idx;
DROP INDEX blob_metadata_num_idx;
DELETE FROM blob_metadata WHERE processor_code <> '';
ALTER TABLE blob_metadata DROP CONSTRAINT blob_metadata_pkey;
ALTER TABLE blob_metadata ADD PRIMARY KEY (blob_id, code);
ALTER TABLE blob_metadata DROP COLUMN value_ts, DROP COLUMN value_num, DROP COLUMN processor_code;

DROP TABLE blob_content;
CREATE TABLE blob_content (
    blob_id INT NOT NULL REFERENCES blobs(id) ON DELETE CASCADE,
    code TEXT NOT NULL DEFAULT '',
    content TEXT NOT NULL
);
ALTER TABLE blob_content ADD COLUMN id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY;

-- +goose StatementEnd
