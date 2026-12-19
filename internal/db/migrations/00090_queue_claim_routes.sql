-- +goose Up
-- Claiming must not look at every waiting row (D250).
--
-- size: the blob's size, copied so the claim order (priority, smaller first,
-- oldest) is an index order. A blob's size never changes; the copy is set when the
-- row is created and follows the blob if it ever does.
--
-- route: where the claim queries look for the row, a hint kept by the policy
-- sweep (internal/db/index.go PolicySweep) and by the triggers below. The exact
-- eligibility is still checked by every claim; the hint only decides which rows a
-- claim has to look at.
--   -1  reachable only through a source the server pulls from (no local copy)
--    0  not classified yet or a path changed since: every claim may take it
--    1  has an indexable path on a local source
--    9  nothing indexable (the row is skipped: policy, no_path)
-- route_seq counts the invalidations of the hint, so a sweep that read the paths
-- before a change cannot overwrite the invalidation the change made.
ALTER TABLE index_queue
    ADD COLUMN size bigint,
    ADD COLUMN route smallint NOT NULL DEFAULT 0,
    ADD COLUMN route_seq bigint NOT NULL DEFAULT 0;
UPDATE index_queue q SET size = b.size FROM blobs b WHERE b.id = q.blob_id;
ALTER TABLE index_queue ALTER COLUMN size SET NOT NULL;

-- +goose StatementBegin
CREATE FUNCTION index_queue_fill() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.size IS NULL THEN
            SELECT size INTO NEW.size FROM blobs WHERE id = NEW.blob_id;
        END IF;
    ELSIF NEW.status IN ('pending', 'awaiting_source') AND OLD.status IN ('done', 'failed', 'skipped') AND NEW.route = OLD.route THEN
        -- Back in the queue by someone who did not classify it: its paths are to be looked at again.
        NEW.route := 0;
        NEW.route_seq := OLD.route_seq + 1;
    END IF;
    RETURN NEW;
END;
$$;
-- +goose StatementEnd
CREATE TRIGGER index_queue_fill_insert BEFORE INSERT ON index_queue
    FOR EACH ROW EXECUTE FUNCTION index_queue_fill();
CREATE TRIGGER index_queue_fill_status BEFORE UPDATE OF status ON index_queue
    FOR EACH ROW WHEN (NEW.status IS DISTINCT FROM OLD.status) EXECUTE FUNCTION index_queue_fill();

-- +goose StatementBegin
CREATE FUNCTION index_queue_follow_blob() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE index_queue SET size = NEW.size WHERE blob_id = NEW.id;
    RETURN NULL;
END;
$$;
-- +goose StatementEnd
CREATE TRIGGER index_queue_follow_blob AFTER UPDATE OF size ON blobs
    FOR EACH ROW WHEN (OLD.size IS DISTINCT FROM NEW.size) EXECUTE FUNCTION index_queue_follow_blob();

-- A path that appears, moves or disappears invalidates the hint of the rows it can
-- change. Done and failed rows have none to keep (they are reset when they come back).
-- +goose StatementBegin
CREATE FUNCTION index_queue_paths_changed() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE index_queue SET route = 0, route_seq = route_seq + 1
     WHERE (blob_id = NEW.blob_id OR (TG_OP = 'UPDATE' AND blob_id = OLD.blob_id))
       AND (status IN ('pending', 'awaiting_source') OR (status = 'skipped' AND reason IN ('policy', 'no_path')));
    RETURN NULL;
END;
$$;
-- +goose StatementEnd
CREATE TRIGGER index_queue_paths_inserted AFTER INSERT ON file_paths
    FOR EACH ROW EXECUTE FUNCTION index_queue_paths_changed();
CREATE TRIGGER index_queue_paths_changed AFTER UPDATE OF source_id, folder, blob_id, deleted_at ON file_paths
    FOR EACH ROW WHEN (OLD.source_id IS DISTINCT FROM NEW.source_id OR OLD.folder IS DISTINCT FROM NEW.folder
                    OR OLD.blob_id IS DISTINCT FROM NEW.blob_id OR OLD.deleted_at IS DISTINCT FROM NEW.deleted_at)
    EXECUTE FUNCTION index_queue_paths_changed();

-- A folder that becomes (or stops being) a project or a dependency directory changes
-- what the policy says of the files directly in it.
-- +goose StatementBegin
CREATE FUNCTION index_queue_folder_flags_changed() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    f record;
BEGIN
    IF TG_OP = 'DELETE' THEN f := OLD; ELSE f := NEW; END IF;
    UPDATE index_queue SET route = 0, route_seq = route_seq + 1
     WHERE blob_id IN (SELECT blob_id FROM file_paths WHERE source_id = f.source_id AND folder = f.path AND deleted_at IS NULL)
       AND (status IN ('pending', 'awaiting_source') OR (status = 'skipped' AND reason IN ('policy', 'no_path')));
    RETURN NULL;
END;
$$;
-- +goose StatementEnd
CREATE TRIGGER index_queue_folder_flags_inserted AFTER INSERT ON folders
    FOR EACH ROW WHEN (NEW.project_role IS NOT NULL OR NEW.dependency_dir IS NOT NULL) EXECUTE FUNCTION index_queue_folder_flags_changed();
CREATE TRIGGER index_queue_folder_flags_updated AFTER UPDATE OF project_role, dependency_dir ON folders
    FOR EACH ROW WHEN ((OLD.project_role IS NOT NULL OR OLD.dependency_dir IS NOT NULL) IS DISTINCT FROM (NEW.project_role IS NOT NULL OR NEW.dependency_dir IS NOT NULL))
    EXECUTE FUNCTION index_queue_folder_flags_changed();
CREATE TRIGGER index_queue_folder_flags_deleted AFTER DELETE ON folders
    FOR EACH ROW WHEN (OLD.project_role IS NOT NULL OR OLD.dependency_dir IS NOT NULL) EXECUTE FUNCTION index_queue_folder_flags_changed();

-- The last policy and source configuration the queue was classified against: while it is
-- the current one, a sweep only looks at the rows whose paths or folders changed.
CREATE TABLE queue_policy_state (
    id    boolean PRIMARY KEY DEFAULT true CHECK (id),
    stamp text NOT NULL
);

-- What the claims read, in the order they read it.
CREATE INDEX index_queue_claim_local_idx ON index_queue (priority, size, created_at, blob_id)
    WHERE status = 'pending' AND route >= 0;
CREATE INDEX index_queue_claim_pull_idx ON index_queue (priority, size, created_at, blob_id)
    WHERE status IN ('pending', 'awaiting_source') AND route <= 0;
CREATE INDEX index_queue_staged_idx ON index_queue (priority, created_at, blob_id) WHERE status = 'staged';
CREATE INDEX index_queue_unclassified_idx ON index_queue (blob_id)
    WHERE route = 0 AND (status IN ('pending', 'awaiting_source') OR (status = 'skipped' AND reason IN ('policy', 'no_path')));
-- The path lookups of a claim: the live paths of a blob in id order, and the folders that exclude a path.
CREATE INDEX file_paths_live_blob_idx ON file_paths (blob_id, id) WHERE deleted_at IS NULL;
CREATE INDEX folders_excluded_idx ON folders (source_id, path) WHERE project_role IS NOT NULL OR dependency_dir IS NOT NULL;

-- The planner needs the figures of the new columns and indexes before the first claim.
ANALYZE index_queue;

-- +goose Down
DROP INDEX folders_excluded_idx;
DROP INDEX file_paths_live_blob_idx;
DROP INDEX index_queue_unclassified_idx;
DROP INDEX index_queue_staged_idx;
DROP INDEX index_queue_claim_pull_idx;
DROP INDEX index_queue_claim_local_idx;
DROP TABLE queue_policy_state;
DROP TRIGGER index_queue_folder_flags_deleted ON folders;
DROP TRIGGER index_queue_folder_flags_updated ON folders;
DROP TRIGGER index_queue_folder_flags_inserted ON folders;
DROP FUNCTION index_queue_folder_flags_changed();
DROP TRIGGER index_queue_paths_changed ON file_paths;
DROP TRIGGER index_queue_paths_inserted ON file_paths;
DROP FUNCTION index_queue_paths_changed();
DROP TRIGGER index_queue_follow_blob ON blobs;
DROP FUNCTION index_queue_follow_blob();
DROP TRIGGER index_queue_fill_status ON index_queue;
DROP TRIGGER index_queue_fill_insert ON index_queue;
DROP FUNCTION index_queue_fill();
ALTER TABLE index_queue DROP COLUMN route_seq, DROP COLUMN route, DROP COLUMN size;
