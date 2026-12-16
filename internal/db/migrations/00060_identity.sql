-- +goose Up
-- +goose StatementBegin

-- Identity (spec 11, milestone I1). People authenticate through a standard OIDC
-- provider; Cafi keeps no password. The user row stays the unit of ownership
-- (sources.user_id) and of attribution; identities link it to the provider.

CREATE TABLE orgs (
    id         INT PRIMARY KEY,
    name       TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
INSERT INTO orgs (id, name) VALUES (1, 'default');

ALTER TABLE users
    ADD COLUMN org_id       INT  NOT NULL DEFAULT 1 REFERENCES orgs(id),
    ADD COLUMN display_name TEXT NOT NULL DEFAULT '',
    ADD COLUMN email        TEXT,
    ADD COLUMN disabled_at  TIMESTAMPTZ;

-- (issuer, subject) -> user. The link is never the e-mail: an e-mail changed at
-- the provider must not hand an account over.
CREATE TABLE identities (
    id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id    INT  NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    issuer     TEXT NOT NULL,
    subject    TEXT NOT NULL,
    email      TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_login TIMESTAMPTZ,
    UNIQUE (issuer, subject)
);
CREATE INDEX identities_user_idx ON identities (user_id);

-- An admin's statement "the next person who logs in as this subject (or with this
-- verified e-mail) is that existing user" (cafi-server auth adopt). Consumed by the
-- first login that matches.
CREATE TABLE identity_links (
    id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id    INT  NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    subject    TEXT,
    email      TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (subject IS NOT NULL OR email IS NOT NULL)
);

-- Browser sessions (the BFF keeps the provider's tokens; the browser only has the
-- opaque cookie, of which only the hash is stored).
CREATE TABLE sessions (
    id_hash           BYTEA PRIMARY KEY,
    user_id           INT  NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at        TIMESTAMPTZ NOT NULL,
    idle_expires_at   TIMESTAMPTZ NOT NULL,
    revalidated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    idp_sid           TEXT,
    refresh_token_enc BYTEA,
    id_token_enc      BYTEA,
    ip                TEXT,
    user_agent        TEXT
);
CREATE INDEX sessions_user_idx ON sessions (user_id);
CREATE INDEX sessions_expiry_idx ON sessions (expires_at);

-- Authorization-code flows in progress: state, nonce and PKCE verifier, single use.
CREATE TABLE auth_flows (
    state_hash   BYTEA PRIMARY KEY,
    nonce        TEXT  NOT NULL,
    verifier_enc BYTEA NOT NULL,
    return_to    TEXT  NOT NULL,
    expires_at   TIMESTAMPTZ NOT NULL
);

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

DROP TABLE auth_flows;
DROP TABLE sessions;
DROP TABLE identity_links;
DROP TABLE identities;
ALTER TABLE users
    DROP COLUMN disabled_at,
    DROP COLUMN email,
    DROP COLUMN display_name,
    DROP COLUMN org_id;
DROP TABLE orgs;

-- +goose StatementEnd
