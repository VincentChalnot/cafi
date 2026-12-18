-- +goose Up
ALTER TABLE sources
    ADD COLUMN index_generation bigint NOT NULL DEFAULT 0,
    ADD COLUMN folders_generation bigint NOT NULL DEFAULT 0,
    ADD COLUMN folders_notify_at timestamptz;

-- A pre-upgrade scan could have been acknowledged without touching the old
-- timestamp. Rebuild once, including sources with only tombstones left.
UPDATE sources s SET index_generation = 1, index_changed_at = clock_timestamp()
 WHERE EXISTS (SELECT 1 FROM file_paths fp WHERE fp.source_id = s.id)
    OR EXISTS (SELECT 1 FROM folders f WHERE f.source_id = s.id);

-- +goose Down
ALTER TABLE sources DROP COLUMN folders_notify_at,
    DROP COLUMN folders_generation, DROP COLUMN index_generation;
