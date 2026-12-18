-- +goose Up
-- +goose StatementBegin
-- The former singleton cannot be attributed if several people had sources.
ALTER TABLE llm_state ADD COLUMN owner_id INT REFERENCES users(id) ON DELETE CASCADE;
UPDATE llm_state SET owner_id = (SELECT min(user_id) FROM sources HAVING count(DISTINCT user_id) = 1);
DELETE FROM llm_state WHERE owner_id IS NULL;
ALTER TABLE llm_state DROP COLUMN id, ADD PRIMARY KEY (owner_id);
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DELETE FROM llm_state WHERE (SELECT count(*) FROM llm_state) > 1;
ALTER TABLE llm_state DROP COLUMN owner_id, ADD COLUMN id BOOLEAN PRIMARY KEY DEFAULT true CHECK (id);
-- +goose StatementEnd
