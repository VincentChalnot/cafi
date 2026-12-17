-- +goose Up
-- +goose StatementBegin

-- Attribution, conflicts and audit (spec 11 §6; milestone I3).

-- Who decided. Markers and models have no author; human decisions made before there
-- were users other than the owner are the owner's.
ALTER TABLE decisions
    ADD COLUMN decided_by INT REFERENCES users(id) ON DELETE SET NULL,
    ADD COLUMN batch_id   BIGINT;
ALTER TABLE decisions DISABLE TRIGGER decisions_no_update;
UPDATE decisions d SET decided_by = s.user_id FROM sources s WHERE s.id = d.source_id AND d.source = 'human';
ALTER TABLE decisions ENABLE TRIGGER decisions_no_update;
CREATE INDEX decisions_human_idx ON decisions (source_id, node_type, path, decided_by, id DESC) WHERE source = 'human';
CREATE SEQUENCE decision_batches;

-- Undoing never rewrites history: a decision that was undone stops being the
-- effective one, the previous verdict (human or not) is effective again.
CREATE TABLE decision_undos (
    decision_id BIGINT PRIMARY KEY REFERENCES decisions(id) ON DELETE CASCADE,
    undone_by   INT NOT NULL REFERENCES users(id),
    undone_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    batch_id    BIGINT
);
-- +goose StatementEnd
-- +goose StatementBegin
CREATE FUNCTION append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% is append-only', TG_TABLE_NAME;
END $$;
-- +goose StatementEnd
-- +goose StatementBegin
CREATE TRIGGER decision_undos_no_update BEFORE UPDATE ON decision_undos
    FOR EACH ROW EXECUTE FUNCTION append_only();

-- What happens when two people decide the same node (spec 11 §6.2).
ALTER TABLE sources
    ADD COLUMN decision_policy TEXT NOT NULL DEFAULT 'last_writer'
        CHECK (decision_policy IN ('last_writer', 'owner_priority', 'quorum'));
-- +goose StatementEnd
-- +goose StatementBegin
-- Owner or administrator (an allow grant of admin on the whole source) of a source.
CREATE FUNCTION is_source_admin(src INT, usr INT) RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT usr IS NOT NULL AND (
        EXISTS (SELECT 1 FROM sources s WHERE s.id = src AND s.user_id = usr)
        OR EXISTS (SELECT 1 FROM grants g
                    WHERE g.source_id = src AND g.effect = 'allow' AND g.path_prefix = '' AND 'admin' = ANY(g.permissions)
                      AND (g.user_id = usr OR g.group_id IN (SELECT m.group_id FROM group_members m WHERE m.user_id = usr)))
    )
$$;
-- +goose StatementEnd
-- +goose StatementBegin
-- The key under which two themes are the same: case, accents, spacing and a plural s,
-- like the theme resolver (internal/classify, Normalize).
CREATE FUNCTION theme_key(t TEXT) RETURNS TEXT LANGUAGE sql IMMUTABLE AS $$
    SELECT regexp_replace(
        regexp_replace(translate(lower(btrim(t)), 'àâäáãåçéèêëíîïìñóôöòõœúùûüýÿ', 'aaaaaaceeeeiiiinoooooouuuuyy'), '[\s_]+', ' ', 'g'),
        's$', '')
$$;
-- +goose StatementEnd
-- +goose StatementBegin

-- The effective decision of a node: a human one beats anything, undone decisions are
-- ignored, and under the owner_priority policy a decision of the owner (or an
-- administrator) outranks the others until they change it.
DROP VIEW current_decisions;
CREATE VIEW current_decisions AS
SELECT DISTINCT ON (d.source_id, d.node_type, d.path) d.*
  FROM decisions d JOIN sources s ON s.id = d.source_id
 WHERE NOT EXISTS (SELECT 1 FROM decision_undos u WHERE u.decision_id = d.id)
 ORDER BY d.source_id, d.node_type, d.path, (d.source = 'human') DESC,
          (s.decision_policy = 'owner_priority' AND d.source = 'human' AND is_source_admin(d.source_id, d.decided_by)) DESC, d.id DESC;

-- Nodes where people disagree: the latest human decision of each author, by kind and
-- theme (accent, case and plural insensitive). A new decision by either closes it:
-- both stay in the history.
CREATE VIEW decision_conflicts AS
WITH latest AS (
    SELECT DISTINCT ON (d.source_id, d.node_type, d.path, d.decided_by) d.*
      FROM decisions d
     WHERE d.source = 'human' AND d.decided_by IS NOT NULL
       AND NOT EXISTS (SELECT 1 FROM decision_undos u WHERE u.decision_id = d.id)
     ORDER BY d.source_id, d.node_type, d.path, d.decided_by, d.id DESC
)
SELECT source_id, node_type, path,
       array_agg(id ORDER BY id) AS decision_ids,
       array_agg(decided_by ORDER BY id) AS user_ids
  FROM latest
 GROUP BY source_id, node_type, path
HAVING count(DISTINCT (kind, theme_key(theme))) > 1;

-- The audit log: security-relevant actions, written by the server. No file content,
-- no excerpt, no token. Append-only: a row is never changed, and deleted only by the
-- explicit retention command.
CREATE TABLE audit_log (
    id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    org_id        INT NOT NULL DEFAULT 1 REFERENCES orgs(id),
    actor_user_id INT REFERENCES users(id) ON DELETE SET NULL,
    via           TEXT NOT NULL,
    action        TEXT NOT NULL,
    source_id     INT REFERENCES sources(id) ON DELETE SET NULL,
    path_prefix   TEXT,
    subject       JSONB NOT NULL DEFAULT '{}',
    ip            INET,
    request_id    TEXT,
    outcome       TEXT NOT NULL DEFAULT 'ok'
);
CREATE INDEX audit_log_at_idx ON audit_log (at DESC);
CREATE INDEX audit_log_actor_idx ON audit_log (actor_user_id, at DESC);
CREATE INDEX audit_log_action_idx ON audit_log (action, at DESC);
-- +goose StatementEnd
-- +goose StatementBegin
CREATE FUNCTION audit_log_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' AND current_setting('cafi.audit_purge', true) = 'on' THEN
        RETURN OLD;
    END IF;
    RAISE EXCEPTION 'audit_log is append-only';
END $$;
-- +goose StatementEnd
-- +goose StatementBegin
CREATE TRIGGER audit_log_no_change BEFORE UPDATE OR DELETE ON audit_log
    FOR EACH ROW EXECUTE FUNCTION audit_log_guard();

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

DROP TABLE audit_log;
DROP FUNCTION audit_log_guard();
DROP VIEW decision_conflicts;
DROP VIEW current_decisions;
DROP INDEX decisions_human_idx;
ALTER TABLE decisions DROP COLUMN batch_id, DROP COLUMN decided_by;
CREATE VIEW current_decisions AS
SELECT DISTINCT ON (source_id, node_type, path) *
  FROM decisions
 ORDER BY source_id, node_type, path, (source = 'human') DESC, id DESC;
DROP FUNCTION theme_key(TEXT);
DROP FUNCTION is_source_admin(INT, INT);
ALTER TABLE sources DROP COLUMN decision_policy;
DROP TABLE decision_undos;
DROP FUNCTION append_only();
DROP SEQUENCE decision_batches;

-- +goose StatementEnd
