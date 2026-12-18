-- +goose Up
-- +goose StatementBegin
CREATE TABLE spaces (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    owner_id int NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    name text NOT NULL CHECK (length(btrim(name)) BETWEEN 1 AND 120),
    UNIQUE (id, owner_id)
);
CREATE INDEX spaces_owner ON spaces(owner_id);
CREATE TABLE space_members (
    space_id uuid NOT NULL REFERENCES spaces(id) ON DELETE CASCADE,
    user_id int NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    access text NOT NULL CHECK (access IN ('metadata','content')),
    PRIMARY KEY (space_id, user_id)
);
CREATE INDEX space_inbox ON space_members(user_id, space_id);
CREATE TABLE space_items (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    space_id uuid NOT NULL,
    owner_id int NOT NULL,
    source_id int NOT NULL,
    path text NOT NULL,
    -- NULL means the folder and its future descendants. No FK to a mutable
    -- file: the exact pin must go inactive, not follow a replacement.
    version_id uuid,
    FOREIGN KEY (space_id, owner_id) REFERENCES spaces(id, owner_id) ON DELETE CASCADE,
    FOREIGN KEY (source_id, owner_id) REFERENCES sources(id, user_id),
    UNIQUE NULLS NOT DISTINCT (space_id, source_id, path, version_id)
);
CREATE VIEW space_access AS
 SELECT s.id,s.name,s.owner_id,u.username AS owner,s.owner_id AS user_id,'owner'::text AS access
 FROM spaces s JOIN users u ON u.id=s.owner_id WHERE u.disabled_at IS NULL
 UNION ALL
 SELECT s.id,s.name,s.owner_id,u.username,m.user_id,m.access
 FROM spaces s JOIN users u ON u.id=s.owner_id JOIN space_members m ON m.space_id=s.id
 WHERE u.disabled_at IS NULL;

-- Keep real coordinates for authorization only. The public folder is rooted
-- at the selected folder name; explicit files have no ancestor at all.
CREATE VIEW space_files AS
 SELECT a.id AS space_id,a.name,a.owner,a.user_id,a.access,f.id,f.version_id,f.blob_id,f.source_id,
        f.folder AS private_folder,f.filename,f.mtime,
        CASE WHEN i.version_id IS NOT NULL THEN '' WHEN i.path='' THEN f.folder
             ELSE regexp_replace(i.path,'^.*/','') || substr(f.folder,length(i.path)+1) END AS folder
 FROM space_access a JOIN space_items i ON i.space_id=a.id
 JOIN sources s ON s.id=i.source_id AND s.retired_at IS NULL
 JOIN file_paths f ON f.source_id=i.source_id AND f.deleted_at IS NULL AND
   (i.version_id=f.version_id OR (i.version_id IS NULL AND
      (i.path='' OR f.folder=i.path OR starts_with(f.folder,i.path||'/'))));
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DROP VIEW space_files, space_access;
DROP TABLE space_items, space_members, spaces;
-- +goose StatementEnd
