-- +goose Up
-- +goose StatementBegin

-- Classification (milestone C7). Migrations 00006..00019 belong to the main
-- line; C3 (importers) starts at 00020.

-- Decisions are append-only: a node (a folder, or a file of a mixed folder)
-- gets a new row each time it is classified or corrected, and nothing is ever
-- rewritten, so every verdict can be traced to the prompt, the model and the
-- input that produced it and two prompts can be compared on the same nodes.
-- The effective decision of a node is in current_decisions: a human one beats
-- any other, otherwise the latest wins.
--
--   kind: project | thematic_block | mixed | file (the node is a file) |
--         unknown (the model gave no usable answer: needs_review)
--   source: marker (project detection, C2) | llm | human (a correction: it
--           becomes the ground truth and feeds the few-shot examples)
CREATE TABLE decisions (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_id       INT  NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    node_type       TEXT NOT NULL CHECK (node_type IN ('folder', 'file')),
    -- A folder path ('' is the source root) or the path of a file.
    path            TEXT NOT NULL,
    kind            TEXT NOT NULL CHECK (kind IN ('project', 'thematic_block', 'mixed', 'file', 'unknown')),
    theme           TEXT NOT NULL DEFAULT '',
    confidence      REAL NOT NULL CHECK (confidence >= 0 AND confidence <= 1),
    reasons         JSONB NOT NULL DEFAULT '[]',
    source          TEXT NOT NULL CHECK (source IN ('marker', 'llm', 'human')),
    needs_review    BOOLEAN NOT NULL DEFAULT false,
    prompt_version  TEXT NOT NULL DEFAULT '',
    model           TEXT NOT NULL DEFAULT '',
    -- Hash of what the model saw: the same input, prompt and model give the same
    -- verdict, so asking again is skipped (idempotent).
    input_hash      TEXT NOT NULL DEFAULT '',
    summary_version INT  NOT NULL DEFAULT 0,
    note            TEXT NOT NULL DEFAULT '',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX decisions_node_idx ON decisions (source_id, node_type, path, id DESC);
CREATE INDEX decisions_prompt_idx ON decisions (prompt_version, source_id) WHERE source = 'llm';
CREATE UNIQUE INDEX decisions_idempotent_idx
    ON decisions (source_id, node_type, path, source, prompt_version, model, input_hash) WHERE source <> 'human' AND kind <> 'unknown';

-- +goose StatementEnd
-- +goose StatementBegin
CREATE FUNCTION decisions_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'decisions are append-only: add a new decision instead';
END $$;
-- +goose StatementEnd
-- +goose StatementBegin
CREATE TRIGGER decisions_no_update BEFORE UPDATE ON decisions
    FOR EACH ROW EXECUTE FUNCTION decisions_append_only();

CREATE VIEW current_decisions AS
SELECT DISTINCT ON (source_id, node_type, path) *
  FROM decisions
 ORDER BY source_id, node_type, path, (source = 'human') DESC, id DESC;

-- Embedding of what a human corrected (the signature of its folder): the
-- nearest corrections to a folder become its few-shot examples.
CREATE TABLE decision_signatures (
    decision_id BIGINT PRIMARY KEY REFERENCES decisions(id) ON DELETE CASCADE,
    model_id    INT NOT NULL REFERENCES embedding_models(id) ON DELETE CASCADE,
    signature   TEXT NOT NULL,
    embedding   public.halfvec NOT NULL
);

-- The classification queue: one row per folder to classify. A folder is taken
-- only when the folders below it have been decided (bottom-up); priority lets a
-- subtree go first. Leases survive restarts like the other queues.
--   status: pending | processing | done | skipped | failed
CREATE TABLE classify_queue (
    source_id       INT  NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    path            TEXT NOT NULL,
    depth           INT  NOT NULL,
    priority        SMALLINT NOT NULL DEFAULT 100,
    status          TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'processing', 'done', 'skipped', 'failed')),
    attempts        SMALLINT NOT NULL DEFAULT 0,
    available_after TIMESTAMPTZ NOT NULL DEFAULT now(),
    locked_by       TEXT,
    locked_at       TIMESTAMPTZ,
    last_error      TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source_id, path)
);
CREATE INDEX classify_queue_claim_idx ON classify_queue (status, priority, depth DESC);

-- The score computed without the LLM, next to its verdict: the disagreement of
-- the two is kept, not resolved. Derived data, recomputed when children change.
CREATE TABLE coherence (
    source_id            INT  NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    path                 TEXT NOT NULL,
    score                REAL NOT NULL,
    theme_share          REAL,
    date_score           REAL,
    prefix_score         REAL,
    children_decided     INT  NOT NULL DEFAULT 0,
    -- Above the threshold: a candidate thematic_block.
    candidate            BOOLEAN NOT NULL DEFAULT false,
    -- Every child is a block of the same theme: the parent is a block itself.
    same_theme_children  BOOLEAN NOT NULL DEFAULT false,
    -- candidate_vs_llm: score high, the model says mixed (or project);
    -- low_vs_block: score low, the model says thematic_block.
    disagreement         TEXT CHECK (disagreement IN ('candidate_vs_llm', 'low_vs_block')),
    computed_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source_id, path)
);

-- Taxonomy of themes. Labels are free; consolidation groups the labels of the
-- decisions by the meaning of their embeddings into categories with a canonical
-- name and synonyms, proposed as pending and validated by a human.
CREATE TABLE theme_categories (
    id           INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    canonical    TEXT NOT NULL UNIQUE,
    status       TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'validated', 'rejected')),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    validated_at TIMESTAMPTZ
);
-- label is the normalised label (lower case, accents folded, single spaces).
CREATE TABLE theme_labels (
    label       TEXT PRIMARY KEY,
    display     TEXT NOT NULL,
    category_id INT REFERENCES theme_categories(id) ON DELETE SET NULL,
    -- Cosine similarity to the canonical label when it was attached.
    similarity  REAL,
    -- A label a human put in a category stays there.
    pinned      BOOLEAN NOT NULL DEFAULT false
);
CREATE INDEX theme_labels_category_idx ON theme_labels (category_id);

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

DROP TABLE theme_labels;
DROP TABLE theme_categories;
DROP TABLE coherence;
DROP TABLE classify_queue;
DROP TABLE decision_signatures;
DROP VIEW current_decisions;
DROP TABLE decisions;
DROP FUNCTION decisions_append_only();

-- +goose StatementEnd
