-- +goose Up
-- +goose StatementBegin

-- A person can take back a decision on a duplicate cluster: the action "retract" is a review row like the others
-- (the table stays append-only); the latest row of a cluster being "retract" reads as "no decision".
ALTER TABLE dedup_reviews DROP CONSTRAINT dedup_reviews_action_check;
ALTER TABLE dedup_reviews ADD CONSTRAINT dedup_reviews_action_check
    CHECK (action IN ('keep', 'keep_all', 'not_duplicates', 'retract'));

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

-- The old constraint cannot hold a retraction: they go (the decisions they took back stay).
DELETE FROM dedup_reviews WHERE action = 'retract';
ALTER TABLE dedup_reviews DROP CONSTRAINT dedup_reviews_action_check;
ALTER TABLE dedup_reviews ADD CONSTRAINT dedup_reviews_action_check
    CHECK (action IN ('keep', 'keep_all', 'not_duplicates'));

-- +goose StatementEnd
