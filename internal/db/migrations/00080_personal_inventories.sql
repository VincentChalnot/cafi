-- +goose Up
-- +goose StatementBegin
-- A retired identity is still a valid reference from immutable history.
ALTER TABLE sources ADD COLUMN retired_at timestamptz,
    DROP CONSTRAINT sources_user_id_code_key,
    ADD UNIQUE (id, user_id);
CREATE UNIQUE INDEX live_source_code ON sources(user_id, code) WHERE retired_at IS NULL;

-- Keep an unambiguous single-owner inventory (including its extracted rows)
-- intact. For an ambiguous digest, leave the old derivatives quarantined on
-- a pathless row, never assign them to whichever claimant came first.
ALTER TABLE blobs ADD COLUMN owner_id int REFERENCES users(id),
    DROP CONSTRAINT blobs_blake3_key, ADD UNIQUE (owner_id, blake3);
CREATE TEMP TABLE inventory_owners ON COMMIT DROP AS
 SELECT DISTINCT f.blob_id, s.user_id FROM file_paths f JOIN sources s ON s.id=f.source_id
 UNION SELECT f.blob_id, s.user_id FROM imported_files f JOIN imports i ON i.id=f.import_id
 JOIN sources s ON s.id=i.source_id WHERE f.blob_id IS NOT NULL;
UPDATE blobs b SET owner_id=x.owner_id FROM
 (SELECT blob_id, min(user_id) owner_id FROM inventory_owners GROUP BY blob_id HAVING count(*)=1) x
 WHERE b.id=x.blob_id;
INSERT INTO blobs(owner_id, blake3, size, mime_type, first_seen_at)
 SELECT o.user_id,b.blake3,b.size,b.mime_type,b.first_seen_at FROM inventory_owners o
 JOIN blobs b ON b.id=o.blob_id WHERE b.owner_id IS NULL;
UPDATE file_paths f SET blob_id=n.id FROM sources s, blobs b, blobs n
 WHERE f.blob_id=b.id AND b.owner_id IS NULL AND s.id=f.source_id
 AND n.owner_id=s.user_id AND n.blake3=b.blake3;
UPDATE imported_files f SET blob_id=n.id FROM imports i JOIN sources s ON s.id=i.source_id, blobs b, blobs n
 WHERE f.import_id=i.id AND f.blob_id=b.id AND b.owner_id IS NULL
 AND n.owner_id=s.user_id AND n.blake3=b.blake3;
ALTER TABLE paperless_decisions DISABLE TRIGGER paperless_decisions_no_update;
UPDATE paperless_decisions p SET blob_id=n.id FROM blobs b, blobs n
 WHERE p.blob_id=b.id AND b.owner_id IS NULL AND n.owner_id=p.decided_by AND n.blake3=b.blake3;
ALTER TABLE paperless_decisions ENABLE TRIGGER paperless_decisions_no_update;

ALTER TABLE file_paths ADD COLUMN version_id uuid NOT NULL DEFAULT gen_random_uuid() UNIQUE;
CREATE FUNCTION guard_inventory() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.deleted_at IS NULL THEN
   PERFORM 1 FROM sources s JOIN blobs b ON b.owner_id=s.user_id
   WHERE s.id=NEW.source_id AND b.id=NEW.blob_id AND s.retired_at IS NULL FOR SHARE OF s;
   IF NOT FOUND THEN RAISE EXCEPTION 'invalid inventory binding'; END IF;
 END IF;
 IF TG_OP='UPDATE' AND (OLD.source_id,OLD.folder,OLD.filename,OLD.blob_id,OLD.deleted_at)
     IS DISTINCT FROM (NEW.source_id,NEW.folder,NEW.filename,NEW.blob_id,NEW.deleted_at) THEN
   NEW.version_id := gen_random_uuid();
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER inventory_guard BEFORE INSERT OR UPDATE OF source_id,folder,filename,blob_id,deleted_at ON file_paths
 FOR EACH ROW EXECUTE FUNCTION guard_inventory();

-- Machine tokens cannot bridge trust domains either.
DELETE FROM token_sources ts USING tokens t,sources s WHERE ts.token_id=t.id AND ts.source_id=s.id AND s.user_id<>t.user_id;
CREATE FUNCTION guard_machine_source() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 PERFORM 1 FROM sources s JOIN tokens t ON s.user_id=t.user_id WHERE s.id=NEW.source_id AND t.id=NEW.token_id AND s.retired_at IS NULL FOR SHARE OF s;
 IF NOT FOUND THEN RAISE EXCEPTION 'invalid machine source'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER machine_source_guard BEFORE INSERT OR UPDATE ON token_sources FOR EACH ROW EXECUTE FUNCTION guard_machine_source();
CREATE FUNCTION retire_source() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF OLD.user_id<>NEW.user_id OR OLD.retired_at IS NOT NULL AND NEW.retired_at IS NULL THEN
   RAISE EXCEPTION 'source identity is immutable';
 END IF;
 IF OLD.retired_at IS NULL AND NEW.retired_at IS NOT NULL THEN
   DELETE FROM token_sources WHERE source_id=NEW.id;
   UPDATE file_paths SET deleted_at=NEW.retired_at WHERE source_id=NEW.id AND deleted_at IS NULL;
   DELETE FROM folders WHERE source_id=NEW.id;
   DELETE FROM classify_queue WHERE source_id=NEW.id;
   INSERT INTO audit_log(via,action,source_id) VALUES ('cli','source_removed',NEW.id);
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER source_retired AFTER UPDATE OF retired_at,user_id ON sources FOR EACH ROW EXECUTE FUNCTION retire_source();

-- The old access list is not a sharing space and must never be revived by downgrade.
DELETE FROM grants;
CREATE OR REPLACE FUNCTION is_source_admin(src int,usr int) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS (SELECT 1 FROM sources WHERE id=src AND user_id=usr AND retired_at IS NULL)
$$;
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DROP TRIGGER source_retired ON sources;
DROP FUNCTION retire_source();
DROP TRIGGER machine_source_guard ON token_sources;
DROP FUNCTION guard_machine_source();
DROP TRIGGER inventory_guard ON file_paths;
DROP FUNCTION guard_inventory();
ALTER TABLE file_paths DROP COLUMN version_id;
-- The legacy model can hold only one row per digest. Restore its references,
-- not a second copy of derived data. Only downgrade on a trusted installation.
CREATE TEMP TABLE merge_blobs ON COMMIT DROP AS
 SELECT id, min(id) OVER (PARTITION BY blake3) AS keep FROM blobs;
DELETE FROM merge_blobs WHERE id=keep;
UPDATE file_paths f SET blob_id=m.keep FROM merge_blobs m WHERE f.blob_id=m.id;
UPDATE imported_files f SET blob_id=m.keep FROM merge_blobs m WHERE f.blob_id=m.id;
ALTER TABLE paperless_decisions DISABLE TRIGGER paperless_decisions_no_update;
UPDATE paperless_decisions p SET blob_id=m.keep FROM merge_blobs m WHERE p.blob_id=m.id;
ALTER TABLE paperless_decisions ENABLE TRIGGER paperless_decisions_no_update;
DELETE FROM blobs b USING merge_blobs m WHERE b.id=m.id;
ALTER TABLE blobs DROP COLUMN owner_id, ADD UNIQUE (blake3);
CREATE OR REPLACE FUNCTION is_source_admin(src int,usr int) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT usr IS NOT NULL AND (EXISTS (SELECT 1 FROM sources WHERE id=src AND user_id=usr)
 OR EXISTS (SELECT 1 FROM grants g WHERE g.source_id=src AND g.effect='allow' AND g.path_prefix='' AND 'admin'=ANY(g.permissions)
 AND (g.user_id=usr OR g.group_id IN (SELECT m.group_id FROM group_members m WHERE m.user_id=usr))))
$$;
DROP INDEX live_source_code;
UPDATE sources SET code=code||'-retired-'||id WHERE retired_at IS NOT NULL;
ALTER TABLE sources DROP COLUMN retired_at, DROP CONSTRAINT sources_id_user_id_key, ADD UNIQUE (user_id,code);
-- +goose StatementEnd
