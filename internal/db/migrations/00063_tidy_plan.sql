-- +goose Up
-- +goose StatementBegin

-- Tidy plans (spec 09, milestones T1-T4): operations proposed from the verdicts, reviewed by
-- people, versioned against the index, approved into immutable revisions. Nothing here
-- executes: a plan is data (invariant I2).
--
-- Numbered after the identity migrations because plans belong to an organisation (orgs) and
-- are attributed to users: spec 09 proposed 00040, which comes before orgs exist.

CREATE TABLE tidy_plans (
    id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    org_id       INT  NOT NULL DEFAULT 1 REFERENCES orgs(id),
    name         TEXT NOT NULL,
    -- {"sources": ["home"], "path_prefix": "Documents", "kinds": ["thematic_block"], "manual": false}
    scope        JSONB NOT NULL,
    layout_hash  TEXT NOT NULL,
    taxonomy_ver TEXT NOT NULL,
    -- Bumped at each regeneration and each staleness sweep that changed something.
    generation   INT  NOT NULL DEFAULT 1,
    status       TEXT NOT NULL DEFAULT 'draft' CHECK (status IN ('draft', 'reviewing', 'archived')),
    -- The last proposer run: counts of what was skipped, by reason.
    summary      JSONB NOT NULL DEFAULT '{}',
    created_by   INT  NOT NULL REFERENCES users(id),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE tidy_ops (
    id                BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    plan_id           BIGINT NOT NULL REFERENCES tidy_plans(id) ON DELETE CASCADE,
    seq               INT  NOT NULL,
    kind              TEXT NOT NULL CHECK (kind IN ('move_folder', 'move_file', 'merge_folders', 'archive_project', 'delete_copy', 'copy_to_paperless')),
    state             TEXT NOT NULL DEFAULT 'proposed' CHECK (state IN ('proposed', 'accepted', 'edited', 'rejected', 'applied', 'failed', 'undone')),
    node_type         TEXT NOT NULL CHECK (node_type IN ('folder', 'file')),
    src_source_id     INT  NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    src_path          TEXT NOT NULL,
    dst_source_id     INT  REFERENCES sources(id) ON DELETE CASCADE,
    dst_path          TEXT,
    proposed_dst_path TEXT,
    blake3            TEXT,
    basis             JSONB NOT NULL,
    rationale         JSONB NOT NULL,
    impact_bytes      BIGINT NOT NULL DEFAULT 0,
    impact_files      INT    NOT NULL DEFAULT 0,
    uncertainty       REAL   NOT NULL DEFAULT 0,
    conflicts         JSONB  NOT NULL DEFAULT '[]',
    depends_on        BIGINT[] NOT NULL DEFAULT '{}',
    group_id          BIGINT,
    batch_id          BIGINT,
    stale_at          TIMESTAMPTZ,
    stale_reason      TEXT,
    state_by          INT REFERENCES users(id) ON DELETE SET NULL,
    state_at          TIMESTAMPTZ,
    note              TEXT NOT NULL DEFAULT ''
);
-- One live operation per (plan, kind, source path): the identity of an operation (spec 09 §4.2).
CREATE UNIQUE INDEX tidy_ops_key ON tidy_ops (plan_id, kind, src_source_id, src_path) WHERE state <> 'rejected';
CREATE INDEX tidy_ops_review ON tidy_ops (plan_id, state, impact_bytes DESC);
CREATE INDEX tidy_ops_dst ON tidy_ops (plan_id, dst_source_id, dst_path) WHERE dst_path IS NOT NULL;
CREATE INDEX tidy_ops_src ON tidy_ops (plan_id, src_source_id, src_path text_pattern_ops);

-- Every transition and every proposer decision, append-only.
CREATE TABLE tidy_op_events (
    id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    op_id      BIGINT NOT NULL REFERENCES tidy_ops(id) ON DELETE CASCADE,
    at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    user_id    INT REFERENCES users(id) ON DELETE SET NULL,
    event      TEXT NOT NULL,
    from_state TEXT,
    to_state   TEXT,
    patch      JSONB NOT NULL DEFAULT '{}',
    batch_id   BIGINT
);
CREATE INDEX tidy_op_events_op_idx ON tidy_op_events (op_id, id);
CREATE INDEX tidy_op_events_batch_idx ON tidy_op_events (batch_id) WHERE batch_id IS NOT NULL;
CREATE SEQUENCE tidy_batches;
CREATE SEQUENCE tidy_groups;
-- +goose StatementEnd
-- +goose StatementBegin
CREATE TRIGGER tidy_op_events_no_change BEFORE UPDATE ON tidy_op_events
    FOR EACH ROW EXECUTE FUNCTION append_only();
-- Deleting an event is only ever the cascade of deleting its operation.

-- Approved scopes: immutable once inserted.
CREATE TABLE tidy_revisions (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    plan_id     BIGINT NOT NULL REFERENCES tidy_plans(id),
    rev         INT  NOT NULL,
    scope       JSONB NOT NULL,
    ops         JSONB NOT NULL,
    layout_hash TEXT NOT NULL,
    sha256      TEXT NOT NULL,
    -- Ed25519 over sha256 once signing is enabled (v2).
    signature   TEXT,
    note        TEXT NOT NULL DEFAULT '',
    approved_by INT  NOT NULL REFERENCES users(id),
    approved_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (plan_id, rev)
);
-- +goose StatementEnd
-- +goose StatementBegin
CREATE FUNCTION tidy_revisions_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'tidy_revisions are immutable: approve a new revision instead';
END $$;
-- +goose StatementEnd
-- +goose StatementBegin
CREATE TRIGGER tidy_revisions_no_change BEFORE UPDATE OR DELETE ON tidy_revisions
    FOR EACH ROW EXECUTE FUNCTION tidy_revisions_immutable();

-- What a person decided about a duplicate cluster (spec 10 §B). It survives rebuilds: the
-- key is the sorted set of BLAKE3s of the cluster (the blob alone for an exact one).
CREATE TABLE dedup_reviews (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    cluster_key TEXT NOT NULL,
    kind        TEXT NOT NULL CHECK (kind IN ('exact', 'near', 'visual')),
    action      TEXT NOT NULL CHECK (action IN ('keep', 'keep_all', 'not_duplicates')),
    keep        JSONB NOT NULL DEFAULT '[]',
    plan_id     BIGINT REFERENCES tidy_plans(id) ON DELETE SET NULL,
    decided_by  INT  NOT NULL REFERENCES users(id),
    decided_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX dedup_reviews_key_idx ON dedup_reviews (cluster_key, id DESC);
-- +goose StatementEnd
-- +goose StatementBegin
CREATE TRIGGER dedup_reviews_no_update BEFORE UPDATE ON dedup_reviews
    FOR EACH ROW EXECUTE FUNCTION append_only();

ALTER TABLE rescan_log ADD COLUMN tidy_stale INT NOT NULL DEFAULT 0;

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

ALTER TABLE rescan_log DROP COLUMN tidy_stale;
DROP TABLE dedup_reviews;
DROP TABLE tidy_revisions;
DROP FUNCTION tidy_revisions_immutable();
DROP SEQUENCE tidy_groups;
DROP SEQUENCE tidy_batches;
DROP TABLE tidy_op_events;
DROP TABLE tidy_ops;
DROP TABLE tidy_plans;

-- +goose StatementEnd
