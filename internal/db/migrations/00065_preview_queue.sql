-- +goose Up
-- +goose StatementBegin

-- A queue row that exists only to make the previews of a blob (spec 10 §G): the bytes are pulled or read,
-- the previews generated, and the extraction processors are not run again.
ALTER TABLE index_queue ADD COLUMN preview_only BOOLEAN NOT NULL DEFAULT false;

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

ALTER TABLE index_queue DROP COLUMN preview_only;

-- +goose StatementEnd
