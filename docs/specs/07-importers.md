# Importers — sist2 and Immich

Reuse what other tools already extracted from the same files: the text and OCR
that sist2 produced, the EXIF, OCR, CLIP embeddings and duplicate groups that
Immich computed. Importing is far cheaper than redoing it (OCR of a photo
library takes days on a CPU), and Cafi's own extraction (phase 3) then only
runs on what is missing.

Nothing here depends on a particular deployment: paths are mapped by a
configurable table, and the importers only read.

## 1. Principles

1. **Read-only on the origin.** The sist2 file is opened `mode=ro&immutable=1`
   (no journal, no lock file, bytes untouched). The Immich connection is opened
   with `default_transaction_read_only=on`, every query runs in a `READ ONLY`
   transaction, and the importer never calls an Immich endpoint that changes
   anything (the API is only asked for the server version).
2. **Imported data is provenance-tagged and never merged into Cafi's own
   tables.** It lives in `imports` / `imported_*`, with the tool, its version,
   the prefix mapping and the date of the import. Phase 3 decides, per blob,
   whether it uses imported text instead of extracting.
3. **Attach only when sure.** An external record is *matched* to an indexed
   file when the **source-relative path** (after prefix mapping), the **size**
   and the **mtime** are all identical. Otherwise the file inherits nothing.
   The external hash is recorded but never used to match: sist2's is a
   SHA-1 of the content that Cafi does not compute, and Immich's checksum of an
   external-library file is a SHA-1 of the *path* (`checksumAlgorithm =
   sha1-path`), not of the content (recorded as `immich:sha1-path`).
4. **A file modified after the external tool saw it inherits nothing**, whether
   it was modified before or after the import:
   - before: its size or mtime differs from the record: status `stale`;
   - after: a rescan gives it a new blob. Imported rows stay attached to the
     *old* blob (the content they describe), so the new blob has none; the next
     import marks the record `stale`.
   A same-size, same-mtime, different-content file cannot be detected: this is
   the cost of matching without hashing the content, accepted in plan §3.18.
5. **An import is one transaction** that replaces the previous import of the
   same (kind, source, label). A failing run leaves everything as it was. Runs of
   the same (kind, source, label) publish one after the other (an advisory lock
   taken before the replacement), so exactly one generation remains.
6. **No content in logs.** Reports and progress lines hold counts only.
   Imported EXIF (GPS included) is stored but never logged.

## 2. Matching

Statuses of an imported record:

| status | reason | meaning |
|---|---|---|
| `matched` | `same_path_size_mtime` | the indexed file has this path, size and mtime; `blob_id` is set, details are imported |
| `stale` | `size_changed`, `mtime_changed`, `size_and_mtime_changed`, `unknown_size` | the path is indexed but the file is not what the tool saw (or the tool did not record its size, so it cannot be verified) |
| `orphan` | `not_indexed` | no indexed file at that path: deleted, moved, excluded, or not scanned yet |
| `orphan` | `deleted` | the path is indexed but soft-deleted |

Records outside every mapped prefix (`outside_map`) are counted and not stored.
Records the importer deliberately does not offer (`skipped`) are counted per
reason: sist2 files inside archives (`archive_member`), Immich assets in the
trash (`deleted`).

Details (text, metadata, embedding) are fetched **only for matched records**:
a stale or orphan record keeps its identity (for the report) and nothing else.

Re-running an import after the scan progressed turns `not_indexed` orphans
into matches; re-running after files changed turns matches into `stale`.

### Prefix mapping

`--map-prefix FROM=TO` (repeatable) rewrites the start of an external path, on
whole path components; the longest `FROM` wins; `TO` may be empty.

- Immich stores container paths: `--map-prefix /mnt/media/homes/vincent=`
  when the library is mounted at the source root.
- Without any mapping, external paths are taken as relative to the source
  root (sist2 stores paths relative to its scan root already). With at least
  one mapping, a path outside every `FROM` does not belong to the source.

The mapping is stored with the import (`imports.prefix_map`).

## 3. Schema (migration `00020`)

| table | content |
|---|---|
| `imports` | one row per run: kind (`sist2`/`immich`), source, label, tool version, prefix map, report (aggregates) |
| `imported_files` | one row per external record: external id, mapped `folder`/`filename`, size, mtime, MIME, hash and algorithm, duplicate group, `status`/`reason`, `file_path_id`, `blob_id` (set when matched) |
| `imported_texts` | `(imported_file_id, kind)`: `text` (extracted from the document) or `ocr` (recognised from an image) |
| `imported_metadata` | JSON: EXIF (Immich: all columns but ids, GPS included), or sist2's other fields (pages, width, ID3 tags…) |
| `immich_clip_embeddings` | Immich's CLIP vector, `halfvec(512)`, with its model name. **A separate table**: Immich's model and dimension are not Cafi's text-embedding model; the two spaces are not comparable and are never mixed |

A consumer asks for "what is imported for blob B" with
`imported_files.blob_id = B AND status = 'matched'`. No `imported_*` row is
attached to a blob otherwise.

## 4. sist2

Target: sist2 **4.x**, SQLite output (not the Elasticsearch backend). Two file
layouts, detected by their tables:

| layout | produced by | text | version |
|---|---|---|---|
| `scan-index` | `sist2 scan` | `document.json_data.content` | `descriptor` table |
| `search-index` | `sist2 sqlite-index` | in `document_index.json_data.content` up to 4.0.2; **absent** in later versions (the search index then only holds the words, the text stays in the scan index) | not recorded |

For the search index the path of a file is `path/name.extension` (extension in
`json_data`); for the scan index it is `document.path`. Files inside archives
(`a.zip#/member`) are skipped.

sist2 has no OCR field: the text of an **image** can only come from OCR and is
imported as `ocr`; any other text as `text`. A PDF that was OCR'd cannot be told
from a native text layer.

The SHA-1 sist2 computes with `--checksums` is kept (`hash_algo = sha1`).

Fixtures: `scripts/gen-sist2-fixture.sh` runs the official `sist2app/sist2`
image (`scan`, then `sqlite-index`) on the tree of `cmd/cafi-fixtures`
(seed 42) and writes both layouts into `internal/importer/sist2/testdata/`
(committed, ~0.5 MB). The CI job `sist2-fixtures` regenerates them and runs
the tests against the result (`CAFI_SIST2_FIXTURE_DIR`). The layout of a
sqlite-index file of the 4.0 era (text inside the search index) is exercised
with a database built in the test from that layout's DDL.

## 5. Immich

Target: Immich **v3.4.2** (last migration
`1792568637987-AddAssetOwnerIdUpdateIdIndex`). The importer **refuses any
other schema** with an explicit message:

1. every column it reads must exist with the expected type (`asset`,
   `asset_exif`, `asset_ocr`, `smart_search`, `kysely_migrations`);
2. the last applied migration must be the target's. `--allow-other-schema`
   accepts another level when (1) holds.

Read per asset that is not in the trash: `originalPath`, `fileSizeInByte`
(`asset_exif`; assets without a size never match), `fileModifiedAt` (whole
seconds), checksum and algorithm, `duplicateId` (kept as the duplicate group),
and, for matched assets: the visible OCR lines (joined in reading order, as
`ocr`), the EXIF row plus type, width, height and duration (as metadata),
and the CLIP embedding. `--api-url` reads `GET /api/server/version`
(read-only); there is no other API use: thumbnails and previews are files, not
database content, and Cafi will fetch them when it needs them (pHash on the
preview, plan §4).

The connection string comes from `$IMMICH_DB_DSN` only, never from a flag.
Use a role that can only `SELECT`; the importer also forces the connection
read-only.

Fixtures: `scripts/gen-immich-schema.sh` runs Immich's own server image on an
empty database, so its migrations build the schema, and extracts the tables
the importer reads into `internal/importer/immich/testdata/` (committed).
Tests fill that schema with assets describing the Cafi fixtures. Nothing is
ever copied from a real Immich database.

## 6. CLI

```
cafi-server import sist2 <index file> --user U --source CODE [--label L] [--map-prefix FROM=TO]...
cafi-server import immich --user U --source CODE [--label L] [--map-prefix FROM=TO]...
        [--api-url URL] [--api-key-env VAR] [--clip-model NAME] [--allow-other-schema]   # DSN in $IMMICH_DB_DSN
cafi-server import report --user U --source CODE [--label L]
```

Output is aggregate: records read, outside the mapping, skipped per reason,
matched / stale / orphan with reasons, what was attached (texts, OCR
characters, metadata, embeddings, duplicate groups), and the match rate per
first-level folder.

## 7. Not in scope

- Importing from the Elasticsearch backend of sist2.
- Choosing between imported and extracted content (phase 3).
- pHash from Immich previews (separate processor).
- An ANN index on `immich_clip_embeddings`: nothing queries it yet.
