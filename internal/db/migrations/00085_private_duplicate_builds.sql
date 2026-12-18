-- +goose Up
-- A single-owner build is already private. A mixed build cannot be split:
-- single-linkage and original scoring both depend on the complete input.
ALTER TABLE duplicate_builds ADD COLUMN owner_id INT REFERENCES users(id);
UPDATE duplicate_builds SET owner_id = (SELECT min(user_id) FROM sources HAVING count(DISTINCT user_id) = 1);
DELETE FROM duplicate_builds WHERE owner_id IS NULL;
ALTER TABLE duplicate_builds ALTER COLUMN owner_id SET NOT NULL;
CREATE UNIQUE INDEX duplicate_builds_owner ON duplicate_builds(owner_id);

-- +goose Down
-- The old reader can only interpret a single, global build.
DELETE FROM duplicate_builds WHERE (SELECT count(*) FROM duplicate_builds) > 1;
ALTER TABLE duplicate_builds DROP COLUMN owner_id;
