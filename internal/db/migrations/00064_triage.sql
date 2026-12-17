-- +goose Up
-- +goose StatementBegin

-- The triage queue (spec 10 §A): what a person did with a card, for the metrics of §F, and the cards
-- they put back at the end of their own queue.

-- One row per human decision made through triage: accept (the shown verdict recorded as the person's),
-- correct (they changed it) or bulk (applied to a similar sibling).
CREATE TABLE triage_actions (
    decision_id BIGINT PRIMARY KEY REFERENCES decisions(id) ON DELETE CASCADE,
    batch_id    BIGINT NOT NULL,
    user_id     INT    NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    action      TEXT   NOT NULL CHECK (action IN ('accept', 'correct', 'bulk')),
    at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX triage_actions_user_idx ON triage_actions (user_id, at);
CREATE INDEX triage_actions_batch_idx ON triage_actions (batch_id);

-- Per-user, not a decision: the card goes behind the others in that user's queue.
CREATE TABLE triage_skips (
    user_id    INT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    source_id  INT NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    path       TEXT NOT NULL,
    skipped_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (user_id, source_id, path)
);

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

DROP TABLE triage_skips;
DROP TABLE triage_actions;

-- +goose StatementEnd
