-- +goose Up
-- +goose StatementBegin

-- A coarse, machine-readable class of the last failure of a queue row, set where the failure is recorded (not parsed
-- from the error text). NULL: none recorded (the classification queue, and rows that failed before this column).
ALTER TABLE index_queue ADD COLUMN error_class TEXT;
ALTER TABLE embed_queue ADD COLUMN error_class TEXT;

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

ALTER TABLE embed_queue DROP COLUMN error_class;
ALTER TABLE index_queue DROP COLUMN error_class;

-- +goose StatementEnd
