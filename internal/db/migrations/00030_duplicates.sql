-- +goose Up
-- +goose StatementBegin

-- Perceptual hashes and duplicate clusters (milestone C5).

-- One 64-bit DCT pHash per image blob (internal/phash). It is a property of
-- the pixels of the image the hash was computed from: origin says which one
-- ('server': the pulled original, 'client': a probe run next to the file,
-- 'immich-preview': Immich's preview of the asset, never its original).
CREATE TABLE blob_phash (
    blob_id     INT PRIMARY KEY REFERENCES blobs(id) ON DELETE CASCADE,
    -- The 64 bits, stored as the same bit pattern in a signed bigint.
    phash       BIGINT NOT NULL,
    width       INT NOT NULL,
    height      INT NOT NULL,
    -- Almost no contrast: the hash is noise and is never used to group.
    flat        BOOLEAN NOT NULL DEFAULT false,
    origin      TEXT NOT NULL CHECK (origin IN ('server', 'client', 'immich-preview')),
    computed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- The four 16-bit bands of the multi-index (spec 08 §3): a lookup of the
    -- neighbours of one hash probes them instead of scanning the table.
    band0 INT GENERATED ALWAYS AS (((phash >> 48) & 65535)::int) STORED,
    band1 INT GENERATED ALWAYS AS (((phash >> 32) & 65535)::int) STORED,
    band2 INT GENERATED ALWAYS AS (((phash >> 16) & 65535)::int) STORED,
    band3 INT GENERATED ALWAYS AS ((phash & 65535)::int) STORED
);
CREATE INDEX blob_phash_band0_idx ON blob_phash (band0);
CREATE INDEX blob_phash_band1_idx ON blob_phash (band1);
CREATE INDEX blob_phash_band2_idx ON blob_phash (band2);
CREATE INDEX blob_phash_band3_idx ON blob_phash (band3);

-- Images that could not be hashed (corrupt, unsupported, too large): the reason
-- is an error class, never a path or content. Not retried until cleared.
CREATE TABLE blob_phash_errors (
    blob_id      INT PRIMARY KEY REFERENCES blobs(id) ON DELETE CASCADE,
    origin       TEXT NOT NULL,
    reason       TEXT NOT NULL,
    attempted_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- A build computes every cluster again from the current index; only the last
-- build is kept.
CREATE TABLE duplicate_builds (
    id        INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    built_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Parameters (near threshold...) and aggregate statistics.
    params    JSONB NOT NULL DEFAULT '{}',
    stats     JSONB NOT NULL DEFAULT '{}'
);

CREATE TABLE duplicate_clusters (
    id               BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    build_id         INT NOT NULL REFERENCES duplicate_builds(id) ON DELETE CASCADE,
    -- exact:  one blob present at several paths (same BLAKE3);
    -- near:   different blobs with close pHashes (same picture, other encoding);
    -- visual: a duplicate group of Immich (imported, spec 07).
    kind             TEXT NOT NULL CHECK (kind IN ('exact', 'near', 'visual')),
    member_count     INT NOT NULL,
    -- For exact: file paths beyond the first. For near and visual: blobs beyond the original.
    -- Bytes that deleting the copies would free (the original is kept).
    reclaimable_bytes BIGINT NOT NULL,
    -- Near: the largest pairwise pHash distance in the cluster (single linkage can chain).
    max_distance     SMALLINT,
    original_blob_id INT REFERENCES blobs(id) ON DELETE SET NULL,
    original_file_path_id BIGINT REFERENCES file_paths(id) ON DELETE SET NULL
);
CREATE INDEX duplicate_clusters_build_kind_idx ON duplicate_clusters (build_id, kind, reclaimable_bytes DESC);

CREATE TABLE duplicate_members (
    id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    cluster_id   BIGINT NOT NULL REFERENCES duplicate_clusters(id) ON DELETE CASCADE,
    blob_id      INT NOT NULL REFERENCES blobs(id) ON DELETE CASCADE,
    -- Exact clusters list file paths (all of one blob); the others list blobs.
    file_path_id BIGINT REFERENCES file_paths(id) ON DELETE CASCADE,
    is_original  BOOLEAN NOT NULL DEFAULT false,
    -- "Likely original" score in [0,1] and its components (spec 08 §5).
    score        REAL,
    details      JSONB NOT NULL DEFAULT '{}'
);
CREATE INDEX duplicate_members_cluster_idx ON duplicate_members (cluster_id);
CREATE INDEX duplicate_members_blob_idx ON duplicate_members (blob_id);

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

DROP TABLE IF EXISTS duplicate_members;
DROP TABLE IF EXISTS duplicate_clusters;
DROP TABLE IF EXISTS duplicate_builds;
DROP TABLE IF EXISTS blob_phash_errors;
DROP TABLE IF EXISTS blob_phash;

-- +goose StatementEnd
