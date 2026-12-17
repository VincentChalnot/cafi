-- +goose Up
-- +goose StatementBegin

-- Groups and grants (spec 11 §1, §5; milestone I2). The owner of a source keeps an
-- implicit admin grant (sources.user_id); everything else is a row here.

ALTER TABLE sources ADD COLUMN org_id INT NOT NULL DEFAULT 1 REFERENCES orgs(id);

CREATE TABLE groups (
    id         INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    org_id     INT  NOT NULL DEFAULT 1 REFERENCES orgs(id),
    name       TEXT NOT NULL,
    -- idp: membership is synchronised from the provider's groups claim
    origin     TEXT NOT NULL DEFAULT 'local' CHECK (origin IN ('local', 'idp')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (org_id, name)
);

CREATE TABLE group_members (
    group_id INT  NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
    user_id  INT  NOT NULL REFERENCES users(id)  ON DELETE CASCADE,
    -- local: added by an admin, left alone by the synchronisation; idp: follows the claim
    origin   TEXT NOT NULL DEFAULT 'local' CHECK (origin IN ('local', 'idp')),
    PRIMARY KEY (group_id, user_id)
);
CREATE INDEX group_members_user_idx ON group_members (user_id);

CREATE TABLE grants (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    org_id      INT  NOT NULL DEFAULT 1 REFERENCES orgs(id),
    user_id     INT  REFERENCES users(id)  ON DELETE CASCADE,
    group_id    INT  REFERENCES groups(id) ON DELETE CASCADE,
    source_id   INT  NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    -- whole path elements, no leading or trailing slash; '' is the whole source
    path_prefix TEXT NOT NULL DEFAULT '',
    -- deny always wins; a deny on Perso hides Perso/**
    effect      TEXT NOT NULL DEFAULT 'allow' CHECK (effect IN ('allow', 'deny')),
    permissions TEXT[] NOT NULL CHECK (permissions <@ ARRAY['browse', 'content', 'decide', 'plan', 'approve', 'admin']::text[] AND cardinality(permissions) > 0),
    created_by  INT REFERENCES users(id) ON DELETE SET NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    note        TEXT NOT NULL DEFAULT '',
    CHECK ((user_id IS NULL) <> (group_id IS NULL)),
    CHECK (path_prefix = '' OR (path_prefix !~ '^/' AND path_prefix !~ '/$'))
);
CREATE INDEX grants_source_idx ON grants (source_id, path_prefix);
CREATE INDEX grants_user_idx ON grants (user_id) WHERE user_id IS NOT NULL;
CREATE INDEX grants_group_idx ON grants (group_id) WHERE group_id IS NOT NULL;

-- A web token can only reduce what its user has: [{source_id, prefix, permissions}] or NULL.
ALTER TABLE web_tokens ADD COLUMN narrow JSONB;

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

ALTER TABLE web_tokens DROP COLUMN narrow;
DROP TABLE grants;
DROP TABLE group_members;
DROP TABLE groups;
ALTER TABLE sources DROP COLUMN org_id;

-- +goose StatementEnd
