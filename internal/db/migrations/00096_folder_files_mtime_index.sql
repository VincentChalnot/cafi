-- +goose Up
-- +goose StatementBegin

-- The files of one folder, newest first (`GET /folders/{id}/files?order=-mtime`): the planner had no index by
-- (folder, mtime) and walked the source's mtime index instead, filtering out the other folders' rows one by one
-- (412k rows read to find the first 42 of an 80k-file folder). Live paths only, like every listing.
CREATE INDEX file_paths_folder_mtime_idx ON file_paths (source_id, folder, mtime DESC) WHERE deleted_at IS NULL;

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

DROP INDEX file_paths_folder_mtime_idx;

-- +goose StatementEnd
