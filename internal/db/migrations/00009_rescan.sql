-- +goose Up
-- +goose StatementBegin

-- Incremental rescan (milestone C9). A rescan re-reads size and mtime on the
-- client and syncs what changed; the server then finds the folders whose
-- content changed since they were classified and puts them, and their
-- ancestors, back in the classification queue. Nothing else is asked again.

-- A signature of what a folder holds directly (names, contents, mtimes),
-- computed with the folders: it changes when a file is added, removed, replaced
-- or modified.
ALTER TABLE folders ADD COLUMN direct_sig TEXT;

-- What a folder looked like when it was last classified (or decided by a human):
-- the baseline a rescan compares with.
CREATE TABLE classify_state (
    source_id    INT  NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    path         TEXT NOT NULL,
    direct_sig   TEXT,
    -- Hashes of the names of the files directly in the folder (at most 512), to
    -- tell a few additions from a folder that is no longer the same.
    direct_names INT[] NOT NULL DEFAULT '{}',
    file_count   BIGINT NOT NULL,
    total_size   BIGINT NOT NULL,
    recorded_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source_id, path)
);

-- A human decision is never overwritten. When the content of the folder changed
-- a lot since it was taken, it is flagged for review instead: the flag is open
-- until a newer human decision (validate or correct) exists.
CREATE TABLE review_flags (
    source_id    INT  NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    path         TEXT NOT NULL,
    reason       TEXT NOT NULL CHECK (reason IN ('content_changed')),
    change_ratio REAL NOT NULL,
    flagged_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source_id, path)
);

-- What each rescan did, for the dashboard and for debugging.
CREATE TABLE rescan_log (
    id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_id  INT  NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Folders whose own files changed (or are new, or whose sub-folder vanished).
    changed    INT NOT NULL,
    -- Folders put back in the queue: the changed ones and their ancestors.
    requeued   INT NOT NULL,
    -- Human decisions flagged to review.
    flagged    INT NOT NULL,
    -- Folders already queued, which keep their place.
    baselined  INT NOT NULL DEFAULT 0
);
CREATE INDEX rescan_log_source_idx ON rescan_log (source_id, id DESC);

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

DROP TABLE rescan_log;
DROP TABLE review_flags;
DROP TABLE classify_state;
ALTER TABLE folders DROP COLUMN direct_sig;

-- +goose StatementEnd
