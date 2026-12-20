-- +goose Up
-- +goose StatementBegin

-- The effective decision of every folder, stored. It is DERIVED: the decisions table (append-only, with its undos)
-- stays the source of truth, and the rule is the one of the view current_decisions (a human decision first, then
-- the source owner's under the owner_priority policy, then the latest; undone decisions ignored). The rows are
-- maintained by the triggers below, in the transaction that writes the decision or the undo, and can be
-- recomputed at any time with rebuild_folder_current_decisions() (cafi-server classify rebuild-current).
CREATE TABLE folder_current_decisions (
    source_id   INT    NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    path        TEXT   NOT NULL,
    decision_id BIGINT NOT NULL UNIQUE REFERENCES decisions(id) ON DELETE CASCADE,
    PRIMARY KEY (source_id, path)
);

-- Recomputes the rows of one source (every source when NULL) from the history.
CREATE FUNCTION rebuild_folder_current_decisions(src INT DEFAULT NULL) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE n bigint;
BEGIN
    DELETE FROM folder_current_decisions WHERE src IS NULL OR source_id = src;
    INSERT INTO folder_current_decisions (source_id, path, decision_id)
    SELECT DISTINCT ON (d.source_id, d.path) d.source_id, d.path, d.id
      FROM decisions d JOIN sources s ON s.id = d.source_id
     WHERE d.node_type = 'folder' AND (src IS NULL OR d.source_id = src)
       AND NOT EXISTS (SELECT 1 FROM decision_undos u WHERE u.decision_id = d.id)
     ORDER BY d.source_id, d.path, (d.source = 'human') DESC,
              (s.decision_policy = 'owner_priority' AND d.source = 'human' AND is_source_admin(d.source_id, d.decided_by)) DESC, d.id DESC;
    GET DIAGNOSTICS n = ROW_COUNT;
    RETURN n;
END $$;

-- Recomputes the row of one folder. Writers of the same folder are serialized (a transaction that cannot see the
-- other's uncommitted decision would otherwise store a stale winner after it).
CREATE FUNCTION refresh_folder_current_decision(src INT, p TEXT) RETURNS void LANGUAGE plpgsql AS $$
DECLARE best BIGINT;
BEGIN
    PERFORM pg_advisory_xact_lock(src, hashtext(p));
    SELECT d.id INTO best
      FROM decisions d JOIN sources s ON s.id = d.source_id
     WHERE d.source_id = src AND d.node_type = 'folder' AND d.path = p
       AND NOT EXISTS (SELECT 1 FROM decision_undos u WHERE u.decision_id = d.id)
     ORDER BY (d.source = 'human') DESC,
              (s.decision_policy = 'owner_priority' AND d.source = 'human' AND is_source_admin(d.source_id, d.decided_by)) DESC, d.id DESC
     LIMIT 1;
    IF best IS NULL THEN
        DELETE FROM folder_current_decisions WHERE source_id = src AND path = p;
    ELSE
        INSERT INTO folder_current_decisions (source_id, path, decision_id) VALUES (src, p, best)
        ON CONFLICT (source_id, path) DO UPDATE SET decision_id = EXCLUDED.decision_id;
    END IF;
END $$;

CREATE FUNCTION decisions_refresh_current() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM refresh_folder_current_decision(NEW.source_id, NEW.path);
    RETURN NULL;
END $$;
CREATE TRIGGER decisions_refresh_current AFTER INSERT ON decisions
    FOR EACH ROW WHEN (NEW.node_type = 'folder') EXECUTE FUNCTION decisions_refresh_current();

CREATE FUNCTION decision_undos_refresh_current() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE d decisions%ROWTYPE;
BEGIN
    SELECT * INTO d FROM decisions WHERE id = NEW.decision_id;
    IF FOUND AND d.node_type = 'folder' THEN
        PERFORM refresh_folder_current_decision(d.source_id, d.path);
    END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER decision_undos_refresh_current AFTER INSERT ON decision_undos
    FOR EACH ROW EXECUTE FUNCTION decision_undos_refresh_current();

-- The policy decides the order of a source's decisions, and a retired source is no longer anybody's administrator
-- (is_source_admin): both change which decision wins.
CREATE FUNCTION sources_refresh_current() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM rebuild_folder_current_decisions(NEW.id);
    RETURN NULL;
END $$;
CREATE TRIGGER sources_refresh_current AFTER UPDATE OF decision_policy, retired_at ON sources
    FOR EACH ROW WHEN (OLD.decision_policy IS DISTINCT FROM NEW.decision_policy OR OLD.retired_at IS DISTINCT FROM NEW.retired_at)
    EXECUTE FUNCTION sources_refresh_current();

SELECT rebuild_folder_current_decisions();

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

DROP TRIGGER sources_refresh_current ON sources;
DROP FUNCTION sources_refresh_current();
DROP TRIGGER decision_undos_refresh_current ON decision_undos;
DROP FUNCTION decision_undos_refresh_current();
DROP TRIGGER decisions_refresh_current ON decisions;
DROP FUNCTION decisions_refresh_current();
DROP FUNCTION refresh_folder_current_decision(INT, TEXT);
DROP FUNCTION rebuild_folder_current_decisions(INT);
DROP TABLE folder_current_decisions;

-- +goose StatementEnd
