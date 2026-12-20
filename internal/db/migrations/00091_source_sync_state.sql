-- +goose Up
-- The state of the sync sessions of a source (D282): whether a client is sending events
-- now, when the last session began and ended, how many events it sent and how it failed.
--   sync_active         sessions open now (two clients may scan one source)
--   sync_started_at     when the current or latest burst of sessions began
--   sync_finished_at    when the last open session ended (NULL: never finished)
--   sync_files_received events recorded (upserts and deletions) since the burst began
--   sync_error          the class of the failure that ended a session, never a path or a message
ALTER TABLE sources
    ADD COLUMN sync_active INT NOT NULL DEFAULT 0 CHECK (sync_active >= 0),
    ADD COLUMN sync_started_at TIMESTAMPTZ,
    ADD COLUMN sync_finished_at TIMESTAMPTZ,
    ADD COLUMN sync_files_received BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN sync_error TEXT;

-- +goose Down
ALTER TABLE sources
    DROP COLUMN sync_error,
    DROP COLUMN sync_files_received,
    DROP COLUMN sync_finished_at,
    DROP COLUMN sync_started_at,
    DROP COLUMN sync_active;
