-- +goose Up
-- Never reuse an instance identifier as ownership of a specific queue claim.
ALTER TABLE index_queue ADD COLUMN claim_id text;
ALTER TABLE embed_queue ADD COLUMN claim_id text;

-- +goose Down
ALTER TABLE embed_queue DROP COLUMN claim_id;
ALTER TABLE index_queue DROP COLUMN claim_id;
